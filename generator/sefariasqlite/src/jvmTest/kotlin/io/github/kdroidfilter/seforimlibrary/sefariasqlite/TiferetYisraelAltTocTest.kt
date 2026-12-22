package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateSnapshot
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateWriter
import io.github.kdroidfilter.seforimlibrary.core.models.AltTocEntry
import io.github.kdroidfilter.seforimlibrary.core.models.AltTocStructure
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.core.models.TocEntry
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

private val LETTERS = listOf(
    "א", "ב", "ג", "ד", "ה", "ו", "ז", "ח", "ט", "י", "יא", "יב", "יג", "יד", "טו", "טז", "יז", "יח", "יט", "כ",
    "כא", "כב", "כג", "כד", "כה", "כו", "כז", "כח", "כט", "ל",
)

private fun letter(n: Int) = LETTERS[n - 1]

class TiferetYisraelPlanTest {

    @Test
    fun `a Boaz label is the note's own number in its chapter`() {
        assertEquals(BoazNote("א", "ג"), boazNote("בועז על משנה ברכות, א, ג", "בועז על משנה ברכות"))
        assertEquals(BoazNote("ב", "טו"), boazNote("בועז על משנה כלים, ב, טו", "בועז על משנה כלים"))
        assertNull(boazNote("בועז על משנה כלים, ב, יה", "בועז על משנה כלים"), "not a canonical numeral")
        assertNull(boazNote("בועז על משנה כלים, ב", "בועז על משנה כלים"))
        assertNull(boazNote("בועז על משנה כלאים, א, א", "בועז על משנה כלים"))
        assertNull(boazNote(null, "בועז על משנה כלים"))
    }

    @Test
    fun `a note attaches only to a Yachin comment of its own chapter`() {
        assertTrue(isYachinCommentOfChapter("יכין כלים, א, יד, א", "א", "יכין כלים"))
        assertFalse(isYachinCommentOfChapter("יכין כלים, ב, ד, א", "א", "יכין כלים"))
        assertFalse(isYachinCommentOfChapter("יכין כלאים, א, א, א", "א", "יכין כלים"))
        assertFalse(isYachinCommentOfChapter("יכין כלים, א, יד", "א", "יכין כלים"))
    }

    @Test
    fun `the Yachin anchor sits at the full line end, footnote bodies included`() {
        assertEquals(13, lineEndAnchorOffset("<b>דיבור</b> – פירוש", emptyList()))
        assertEquals(15, lineEndAnchorOffset("<b>דיבור</b> – פירוש  ", emptyList()))
        assertEquals(14, lineEndAnchorOffset("<b>דיבור</b> &amp; פירוש:", emptyList()))
        assertEquals(17, lineEndAnchorOffset("<b>דיבור</b> – פירוש", listOf("<i>הערה</i>")))
        // A removed terminal footnote leaves a meaningful space before its body.
        assertEquals(9, lineEndAnchorOffset("text ", listOf("note")))
    }

    private fun comment(chapter: Int, vararg mishnayot: Int) =
        YachinComment(chapter, TyLine(0, 0, null, null), mishnayot.toSet())

    @Test
    fun `a cross-reference to a later mishna does not jump ahead and an unlinked comment inherits`() {
        val comments = listOf(
            comment(1, 1, 4), // Berakhot Yachin 1:1:1 is linked to 1:1 and, as a cross-reference, to 1:4.
            comment(1),
            comment(1, 1),
            comment(1, 2),
            comment(1, 1), // A link back to an earlier mishna stays in the current one.
            comment(1, 4),
            comment(2),
            comment(2, 1),
        )
        assertEquals(listOf(1, 1, 1, 2, 2, 4, null, 1), assignMishnayot(comments))
    }
}

/** End-to-end over a temp-file DB with the real Yachin/Boaz ref shapes. */
class TiferetYisraelAltTocIntegrationTest {

    private val dbFile = Files.createTempFile("tiferet-yisrael", ".db")
    private val driver = JdbcSqliteDriver(url = "jdbc:sqlite:$dbFile")
    private lateinit var repo: SeforimRepository
    private val stateFiles = mutableListOf<java.nio.file.Path>()

    @AfterTest
    fun tearDown() {
        if (::repo.isInitialized) repo.close()
        Files.deleteIfExists(dbFile)
        stateFiles.forEach(Files::deleteIfExists)
    }

    private var categoryId = 0L
    private var sourceId = 0L

    private class Fixture(val bookId: Long, val lineIds: MutableMap<String, Long> = HashMap())

    private suspend fun book(title: String, collective: String? = null): Fixture =
        Fixture(repo.insertBook(Book(categoryId = categoryId, sourceId = sourceId, title = title, heRef = title, collectiveTitleHe = collective)))

    /** Lines in order; a chapter key "פרק X" or "סעיף X" makes a heading with a TOC entry. */
    private suspend fun lines(fixture: Fixture, title: String, rows: List<Pair<String, String?>>) {
        val titleLine = repo.insertLine(Line(bookId = fixture.bookId, lineIndex = 0, content = "<h1>$title</h1>"))
        val root = repo.insertTocEntry(TocEntry(bookId = fixture.bookId, text = title, level = 0, lineId = titleLine))
        repo.upsertLineToc(titleLine, root)
        var chapter: Long? = null
        var owner = root
        rows.forEachIndexed { i, (content, heRef) ->
            val lineId = repo.insertLine(Line(bookId = fixture.bookId, lineIndex = i + 1, content = content, heRef = heRef))
            when {
                content.startsWith("<h2>") -> {
                    chapter = repo.insertTocEntry(TocEntry(bookId = fixture.bookId, parentId = root,
                        text = content.removeSurrounding("<h2>", "</h2>"), level = 1, lineId = lineId))
                    owner = chapter!!
                }
                content.startsWith("<h3>") -> owner = repo.insertTocEntry(TocEntry(bookId = fixture.bookId, parentId = chapter,
                    text = content.removeSurrounding("<h3>", "</h3>"), level = 2, lineId = lineId))
            }
            repo.upsertLineToc(lineId, owner)
            if (heRef != null) fixture.lineIds[heRef] = lineId
        }
    }

    private suspend fun link(source: Fixture, sourceRef: String, target: Fixture, targetRef: String) {
        repo.insertLink(Link(sourceBookId = source.bookId, targetBookId = target.bookId,
            sourceLineId = source.lineIds.getValue(sourceRef), targetLineId = target.lineIds.getValue(targetRef),
            targetLineIndex = 0, connectionType = ConnectionType.COMMENTARY))
    }

    private lateinit var yachinKelim: Fixture
    private lateinit var boazKelim: Fixture
    private lateinit var yachinBerakhot: Fixture
    private lateinit var boazBerakhot: Fixture
    private lateinit var boazOhalot: Fixture

    private fun seed() = runBlocking {
        SeforimDb.Schema.create(driver)
        repo = SeforimRepository(dbFile.toString(), driver)
        sourceId = repo.insertSource("Sefaria")
        categoryId = repo.insertCategory(Category(0, null, "משנה", level = 0, order = 1))

        // Kelim: Yachin 1:1–9 explain mishna 1:1 and 1:10–20 mishna 1:2; 1:5 and 1:12 have no link.
        val mishnaKelim = book("משנה כלים")
        lines(mishnaKelim, "משנה כלים", listOf("<h2>פרק א</h2>" to null, "א" to "משנה כלים, א, א", "ב" to "משנה כלים, א, ב",
            "<h2>פרק ב</h2>" to null, "א" to "משנה כלים, ב, א"))
        yachinKelim = book("יכין כלים", "יכין")
        repo.insertBookBaseText(yachinKelim.bookId, mishnaKelim.bookId)
        lines(yachinKelim, "יכין כלים", buildList {
            add("<h2>פרק א</h2>" to null)
            for (n in 1..20) {
                add("<h3>סעיף ${letter(n)}</h3>" to null)
                add("<b>דיבור</b> – פירוש" to "יכין כלים, א, ${letter(n)}, א")
            }
            add("<h2>פרק ב</h2>" to null)
            for (n in 1..4) add("<b>דיבור</b> – פירוש" to "יכין כלים, ב, ${letter(n)}, א")
        })
        for (n in 1..20) {
            if (n == 5 || n == 12) continue
            link(mishnaKelim, "משנה כלים, א, ${if (n <= 9) "א" else "ב"}", yachinKelim, "יכין כלים, א, ${letter(n)}, א")
        }
        for (n in 1..4) link(mishnaKelim, "משנה כלים, ב, א", yachinKelim, "יכין כלים, ב, ${letter(n)}, א")

        boazKelim = book("בועז על משנה כלים", "בועז")
        repo.insertBookBaseText(boazKelim.bookId, mishnaKelim.bookId)
        repo.insertBookBaseText(boazKelim.bookId, yachinKelim.bookId)
        lines(boazKelim, "בועז על משנה כלים", listOf(
            "<h2>פרק א</h2>" to null,
            "הערה" to "בועז על משנה כלים, א, א", "הערה" to "בועז על משנה כלים, א, ב", "הערה" to "בועז על משנה כלים, א, ג",
            "הערה" to "בועז על משנה כלים, א, ד", "הערה" to "בועז על משנה כלים, א, ה",
            "<h2>פרק ב</h2>" to null,
            "הערה" to "בועז על משנה כלים, ב, א", "הערה" to "בועז על משנה כלים, ב, ב",
            "<h2>פרק ג</h2>" to null,
            "הערה" to "בועז על משנה כלים, ג, א",
        ))
        for ((note, yachin) in listOf("א, א" to "א, יד", "א, ב" to "א, טו", "א, ג" to "א, יז", "א, ד" to "א, יח", "א, ה" to "א, כ", "ב, א" to "ב, ד")) {
            link(yachinKelim, "יכין כלים, $yachin, א", boazKelim, "בועז על משנה כלים, $note")
            // Boaz is also linked to the mishna; those links carry no Yachin letter.
            link(mishnaKelim, "משנה כלים, א, א", boazKelim, "בועז על משנה כלים, $note")
        }
        // A link to a comment of another chapter is not where the note attaches.
        link(yachinKelim, "יכין כלים, ב, א, א", boazKelim, "בועז על משנה כלים, א, ב")

        // Berakhot: Yachin 1:1:1 is linked to 1:1 and, as a cross-reference, to 1:4.
        val mishnaBerakhot = book("משנה ברכות")
        lines(mishnaBerakhot, "משנה ברכות", listOf("<h2>פרק א</h2>" to null, "א" to "משנה ברכות, א, א",
            "ב" to "משנה ברכות, א, ב", "ד" to "משנה ברכות, א, ד"))
        yachinBerakhot = book("יכין ברכות", "יכין")
        repo.insertBookBaseText(yachinBerakhot.bookId, mishnaBerakhot.bookId)
        lines(yachinBerakhot, "יכין ברכות", buildList {
            add("<h2>פרק א</h2>" to null)
            for (n in 1..5) {
                add("<h3>סעיף ${letter(n)}</h3>" to null)
                add("<b>דיבור</b> – פירוש" to "יכין ברכות, א, ${letter(n)}, א")
                if (n == 1) add("המשך" to "יכין ברכות, א, א, ב")
            }
        })
        link(mishnaBerakhot, "משנה ברכות, א, א", yachinBerakhot, "יכין ברכות, א, א, א")
        link(mishnaBerakhot, "משנה ברכות, א, ד", yachinBerakhot, "יכין ברכות, א, א, א")
        link(mishnaBerakhot, "משנה ברכות, א, א", yachinBerakhot, "יכין ברכות, א, ב, א")
        link(mishnaBerakhot, "משנה ברכות, א, ב", yachinBerakhot, "יכין ברכות, א, ג, א")
        link(mishnaBerakhot, "משנה ברכות, א, ד", yachinBerakhot, "יכין ברכות, א, ד, א")
        link(mishnaBerakhot, "משנה ברכות, א, ד", yachinBerakhot, "יכין ברכות, א, ה, א")
        boazBerakhot = book("בועז על משנה ברכות", "בועז")
        repo.insertBookBaseText(boazBerakhot.bookId, mishnaBerakhot.bookId)
        repo.insertBookBaseText(boazBerakhot.bookId, yachinBerakhot.bookId)
        lines(boazBerakhot, "בועז על משנה ברכות", listOf("<h2>פרק א</h2>" to null, "הערה" to "בועז על משנה ברכות, א, א"))
        link(yachinBerakhot, "יכין ברכות, א, ה, א", boazBerakhot, "בועז על משנה ברכות, א, א")

        // Ohalot Boaz 2:5 explains two Yachin comments; links inserted out of Yachin order.
        val mishnaOhalot = book("משנה אהלות")
        val yachinOhalot = book("יכין אהלות", "יכין")
        repo.insertBookBaseText(yachinOhalot.bookId, mishnaOhalot.bookId)
        lines(yachinOhalot, "יכין אהלות", listOf("<h2>פרק ב</h2>" to null,
            "פירוש" to "יכין אהלות, ב, כז, א", "פירוש" to "יכין אהלות, ב, ל, א"))
        boazOhalot = book("בועז על משנה אהלות", "בועז")
        repo.insertBookBaseText(boazOhalot.bookId, mishnaOhalot.bookId)
        repo.insertBookBaseText(boazOhalot.bookId, yachinOhalot.bookId)
        lines(boazOhalot, "בועז על משנה אהלות", listOf("<h2>פרק ב</h2>" to null, "הערה" to "בועז על משנה אהלות, ב, ה"))
        link(yachinOhalot, "יכין אהלות, ב, ל, א", boazOhalot, "בועז על משנה אהלות, ב, ה")
        link(yachinOhalot, "יכין אהלות, ב, כז, א", boazOhalot, "בועז על משנה אהלות, ב, ה")
    }

    private fun attachEmptyBuildState(conn: Connection) {
        val state = Files.createTempFile("tiferet-buildstate", ".db")
        Files.delete(state)
        stateFiles.add(state)
        BuildStateWriter().write(BuildStateSnapshot.empty(), state)
        conn.prepareStatement("ATTACH DATABASE ? AS seifim_state").use { st ->
            st.setString(1, state.toString())
            st.execute()
        }
    }

    private data class Row(val id: Long, val parentId: Long?, val text: String, val level: Int, val lineIndex: Int, val hasChildren: Boolean)

    private fun entries(conn: Connection, bookId: Long, key: String): List<Row> =
        conn.prepareStatement(
            """
            SELECT e.id, e.parentId, tt.text, e.level, l.lineIndex, e.hasChildren
            FROM alt_toc_structure s JOIN alt_toc_entry e ON e.structureId = s.id
            JOIN tocText tt ON tt.id = e.textId JOIN line l ON l.id = e.lineId
            WHERE s.bookId = ? AND s.key = ? ORDER BY l.lineIndex, e.level
            """.trimIndent(),
        ).use { st ->
            st.setLong(1, bookId)
            st.setString(2, key)
            st.executeQuery().use { rs ->
                buildList {
                    while (rs.next()) {
                        add(Row(rs.getLong(1), rs.getLong(2).takeUnless { rs.wasNull() }, rs.getString(3), rs.getInt(4), rs.getInt(5), rs.getBoolean(6)))
                    }
                }
            }
        }

    /** What the app renders: Seifim leaves as `[label]` markers, Topic entries as headings. */
    private fun leaves(conn: Connection, bookId: Long, key: String) = entries(conn, bookId, key).filter { !it.hasChildren }.map { it.text }

    private fun lineIndexOf(conn: Connection, lineId: Long): Int =
        conn.prepareStatement("SELECT lineIndex FROM line WHERE id = ?").use { st ->
            st.setLong(1, lineId)
            st.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
        }

    /** Point anchors of the Yachin → Boaz links: (Yachin heRef, charStart, charEnd, label), in Yachin order. */
    private fun yachinAnchors(conn: Connection, boazBookId: Long): List<List<Any?>> =
        conn.prepareStatement(
            """
            SELECT sl.heRef, a.charStart, a.charEnd, a.label, a.side
            FROM link k JOIN link_anchor a ON a.linkId = k.id JOIN line sl ON sl.id = k.sourceLineId
            JOIN book sb ON sb.id = k.sourceBookId
            WHERE k.targetBookId = ? AND sb.collectiveTitleHe = 'יכין'
            ORDER BY sl.lineIndex, a.label
            """.trimIndent(),
        ).use { st ->
            st.setLong(1, boazBookId)
            st.executeQuery().use { rs ->
                buildList { while (rs.next()) add(listOf(rs.getString(1), rs.getInt(2), rs.getObject(3), rs.getString(4), rs.getInt(5))) }
            }
        }

    private fun structureHeTitle(conn: Connection, bookId: Long, key: String): String? =
        conn.prepareStatement("SELECT heTitle FROM alt_toc_structure WHERE bookId = ? AND key = ?").use { st ->
            st.setLong(1, bookId)
            st.setString(2, key)
            st.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
        }

    @Test
    fun `Boaz notes are numbered in their chapter, Yachin marks where each attaches, and Yachin gets a heading per mishna`() {
        seed()
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            // The Yachin comment כ of Kelim chapter א carries a footnote body moved out of its text.
            conn.prepareStatement("INSERT INTO line_note (lineId, noteIndex, charPos, hasMarker, body) VALUES (?, 0, 5, 1, '<i>הערה</i>')").use { st ->
                st.setLong(1, yachinKelim.lineIds.getValue("יכין כלים, א, כ, א"))
                st.executeUpdate()
            }
            val result = writeTiferetYisraelAltTocs(conn)
            assertEquals(3, result.boazBooks)
            assertEquals(10, result.boazLeaves)
            assertEquals(2, result.yachinBooks)
            assertEquals(6, result.yachinLeaves)
            assertEquals(9, result.yachinAnchors)
            assertEquals(1, result.otherChapterLinks)

            // Every note is labelled with its own number in the chapter (Otzaria/otzaria#7611), linked or not.
            assertEquals(listOf("א", "ב", "ג", "ד", "ה", "א", "ב", "א"), leaves(conn, boazKelim.bookId, SEIFIM_STRUCTURE_KEY))
            val boaz = entries(conn, boazKelim.bookId, SEIFIM_STRUCTURE_KEY)
            assertEquals(listOf("פרק א", "פרק ב", "פרק ג"), boaz.filter { it.hasChildren }.map { it.text })
            val firstNote = lineIndexOf(conn, boazKelim.lineIds.getValue("בועז על משנה כלים, א, א"))
            assertEquals(Row(boaz[1].id, boaz[0].id, "א", 1, firstNote, false), boaz[1])
            assertEquals(listOf("א"), leaves(conn, boazBerakhot.bookId, SEIFIM_STRUCTURE_KEY))
            assertEquals(listOf("ה"), leaves(conn, boazOhalot.bookId, SEIFIM_STRUCTURE_KEY))
            assertEquals(BOAZ_STRUCTURE_HE_TITLE, structureHeTitle(conn, boazKelim.bookId, SEIFIM_STRUCTURE_KEY))
            assertFalse("יכין" in BOAZ_STRUCTURE_HE_TITLE, "the labels are no longer Yachin letters")

            // Yachin gets the note's number at the end of the comment it is linked to ("דיבור – פירוש" = 13
            // visible chars; a footnote body counts at its place, like every link_anchor offset).
            assertEquals(
                listOf(
                    listOf("יכין כלים, א, יד, א", 13, null, "א", 0),
                    listOf("יכין כלים, א, טו, א", 13, null, "ב", 0),
                    listOf("יכין כלים, א, יז, א", 13, null, "ג", 0),
                    listOf("יכין כלים, א, יח, א", 13, null, "ד", 0),
                    listOf("יכין כלים, א, כ, א", 17, null, "ה", 0),
                    listOf("יכין כלים, ב, ד, א", 13, null, "א", 0),
                ),
                yachinAnchors(conn, boazKelim.bookId),
            )
            assertEquals(listOf(listOf<Any?>("יכין ברכות, א, ה, א", 13, null, "א", 0)), yachinAnchors(conn, boazBerakhot.bookId))
            // A note on two Yachin comments is marked in both.
            assertEquals(
                listOf(listOf<Any?>("יכין אהלות, ב, כז, א", 5, null, "ה", 0), listOf<Any?>("יכין אהלות, ב, ל, א", 5, null, "ה", 0)),
                yachinAnchors(conn, boazOhalot.bookId),
            )
            // The mishna's links to Boaz get no anchor.
            conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT COUNT(*) FROM link_anchor a JOIN link k ON k.id = a.linkId WHERE k.sourceBookId NOT IN " +
                        "(SELECT id FROM book WHERE collectiveTitleHe = 'יכין')",
                ).use { rs -> rs.next(); assertEquals(0, rs.getInt(1)) }
            }

            val yachin = entries(conn, yachinKelim.bookId, TOPIC_STRUCTURE_KEY)
            assertEquals(listOf("פרק א", "משנה א", "משנה ב", "פרק ב", "משנה א"), yachin.map { it.text })
            assertEquals(
                listOf("יכין כלים, א, א, א", "יכין כלים, א, י, א", "יכין כלים, ב, א, א")
                    .map { lineIndexOf(conn, yachinKelim.lineIds.getValue(it)) },
                yachin.filter { !it.hasChildren }.map { it.lineIndex },
            )
            // 1:1:1 stays in mishna א despite its link to 1:4; 1:2 (linked to 1:1) and 1:3 follow.
            val berakhot = entries(conn, yachinBerakhot.bookId, TOPIC_STRUCTURE_KEY).filter { !it.hasChildren }
            assertEquals(listOf("משנה א", "משנה ב", "משנה ד"), berakhot.map { it.text })
            assertEquals(
                listOf("יכין ברכות, א, א, א", "יכין ברכות, א, ג, א", "יכין ברכות, א, ד, א")
                    .map { lineIndexOf(conn, yachinBerakhot.lineIds.getValue(it)) },
                berakhot.map { it.lineIndex },
            )

            // A chapter heading line belongs to its chapter, not to the previous chapter's last leaf.
            val owner = conn.prepareStatement(
                """
                SELECT tt.text FROM line_alt_toc m JOIN line l ON l.id = m.lineId
                JOIN alt_toc_entry e ON e.id = m.altTocEntryId JOIN tocText tt ON tt.id = e.textId
                JOIN alt_toc_structure s ON s.id = m.structureId
                WHERE l.bookId = ? AND s.key = ? AND l.content = '<h2>פרק ב</h2>'
                """.trimIndent(),
            ).use { st ->
                st.setLong(1, boazKelim.bookId)
                st.setString(2, SEIFIM_STRUCTURE_KEY)
                st.executeQuery().use { rs -> rs.next(); rs.getString(1) }
            }
            assertEquals("פרק ב", owner)
            runBlocking {
                assertTrue(repo.getBook(boazKelim.bookId)!!.hasAltStructures)
                assertTrue(repo.getBook(yachinKelim.bookId)!!.hasAltStructures)
            }
        }
    }

    @Test
    fun `a rerun replaces the structures with identical ids and keeps other structures`() {
        seed()
        val other = runBlocking {
            val id = repo.upsertAltTocStructure(AltTocStructure(bookId = yachinKelim.bookId, key = "Remez", title = "Remez", heTitle = "רמזים"))
            repo.insertAltTocEntry(AltTocEntry(structureId = id, text = "רמז", level = 0, lineId = yachinKelim.lineIds.values.first()))
            id
        }
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            attachEmptyBuildState(conn)
            fun snapshot() = conn.createStatement().use { st ->
                st.executeQuery(
                    """
                    SELECT s.id, s.bookId, s.key, e.id, e.parentId, e.textId, e.lineId, e.isLastChild, e.hasChildren
                    FROM alt_toc_structure s JOIN alt_toc_entry e ON e.structureId = s.id ORDER BY s.id, e.id
                    """.trimIndent(),
                ).use { rs -> buildList { while (rs.next()) add((1..9).map { rs.getObject(it) }) } }
            }
            fun owners() = conn.createStatement().use { st ->
                st.executeQuery("SELECT lineId, structureId, altTocEntryId FROM line_alt_toc ORDER BY lineId, structureId")
                    .use { rs -> buildList { while (rs.next()) add(Triple(rs.getLong(1), rs.getLong(2), rs.getLong(3))) } }
            }
            fun anchors() = conn.createStatement().use { st ->
                st.executeQuery("SELECT linkId, side, charStart, charEnd, label FROM link_anchor ORDER BY linkId, side, charStart")
                    .use { rs -> buildList { while (rs.next()) add((1..5).map { rs.getObject(it) }) } }
            }
            val first = writeTiferetYisraelAltTocs(conn, AttachedBuildStateIds(conn))
            val entries = snapshot()
            val lineOwners = owners()
            val linkAnchors = anchors()
            assertEquals(9, linkAnchors.size)
            assertEquals(first, writeTiferetYisraelAltTocs(conn, AttachedBuildStateIds(conn)))
            assertEquals(entries, snapshot())
            assertEquals(lineOwners, owners())
            assertEquals(linkAnchors, anchors())
            assertTrue(entries.any { (it[0] as Number).toLong() == other && it[2] == "Remez" })
        }
    }

    @Test
    fun `empty plans remove owned structures and restoring links restores their stable ids`() {
        seed()
        val other = runBlocking {
            val line = yachinKelim.lineIds.values.first()
            val structure = repo.upsertAltTocStructure(
                AltTocStructure(bookId = yachinKelim.bookId, key = "Remez", title = "Remez", heTitle = "רמזים"),
            )
            val entry = repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = "רמז", level = 0, lineId = line))
            repo.upsertLineAltToc(line, structure, entry)
            structure
        }
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            attachEmptyBuildState(conn)
            fun rerun() = writeTiferetYisraelAltTocs(conn, AttachedBuildStateIds(conn))
            val first = rerun()
            val books = listOf(boazKelim.bookId to SEIFIM_STRUCTURE_KEY, yachinKelim.bookId to TOPIC_STRUCTURE_KEY)
            val initialEntries = books.associateWith { (book, key) -> entries(conn, book, key) }
            val initialStructures = runBlocking {
                books.associateWith { (book, key) -> repo.getAltTocStructuresForBook(book).single { it.key == key } }
            }
            val initialMappings = runBlocking {
                initialStructures.mapValues { (_, structure) -> repo.getLineAltTocMappings(structure.id) }
            }
            val otherEntries = runBlocking { repo.getAltTocEntriesForStructure(other) }
            val otherMappings = runBlocking { repo.getLineAltTocMappings(other) }

            conn.createStatement().use { st ->
                st.executeUpdate(
                    "CREATE TEMP TABLE saved_links AS SELECT * FROM link " +
                        "WHERE targetBookId IN (${boazKelim.bookId}, ${yachinKelim.bookId})",
                )
                st.executeUpdate("DELETE FROM link WHERE id IN (SELECT id FROM saved_links)")
                // Boaz labels come from the notes' own refs, so without them its plan is empty.
                st.executeUpdate("CREATE TEMP TABLE saved_refs AS SELECT id, heRef FROM line WHERE bookId = ${boazKelim.bookId}")
                st.executeUpdate("UPDATE line SET heRef = NULL WHERE bookId = ${boazKelim.bookId}")
            }
            val emptied = rerun()
            for ((book, key) in books) {
                assertEquals(emptyList(), entries(conn, book, key))
                val structure = initialStructures.getValue(book to key)
                runBlocking {
                    assertTrue(repo.getAltTocStructuresForBook(book).none { it.key == key }, "no empty structure for $key")
                    assertEquals(emptyList(), repo.getAltTocEntriesForStructure(structure.id))
                    assertEquals(emptyList(), repo.getLineAltTocMappings(structure.id))
                }
            }
            runBlocking {
                assertFalse(repo.getBook(boazKelim.bookId)!!.hasAltStructures)
                assertTrue(repo.getBook(yachinKelim.bookId)!!.hasAltStructures)
                assertEquals(otherEntries, repo.getAltTocEntriesForStructure(other))
                assertEquals(otherMappings, repo.getLineAltTocMappings(other))
            }
            assertEquals(emptied, rerun())

            conn.createStatement().use {
                it.executeUpdate("INSERT INTO link SELECT * FROM saved_links")
                it.executeUpdate("UPDATE line SET heRef = (SELECT r.heRef FROM saved_refs r WHERE r.id = line.id) WHERE id IN (SELECT id FROM saved_refs)")
            }
            assertEquals(first, rerun())
            for ((book, key) in books) {
                assertEquals(initialEntries.getValue(book to key), entries(conn, book, key))
                runBlocking {
                    val restored = repo.getAltTocStructuresForBook(book).single { it.key == key }
                    assertEquals(initialStructures.getValue(book to key), restored)
                    assertEquals(initialMappings.getValue(book to key), repo.getLineAltTocMappings(restored.id))
                    assertTrue(repo.getBook(book)!!.hasAltStructures)
                }
            }
            conn.createStatement().use { st ->
                st.executeQuery("PRAGMA foreign_key_check").use { assertFalse(it.next()) }
            }
        }
    }

    @Test
    fun `a later failure rolls back empty-plan cleanup together with the other writes`() {
        seed()
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            writeTiferetYisraelAltTocs(conn)
            val original = entries(conn, boazKelim.bookId, SEIFIM_STRUCTURE_KEY)
            val originalMappings = runBlocking {
                val structure = repo.getAltTocStructuresForBook(boazKelim.bookId).single()
                repo.getLineAltTocMappings(structure.id)
            }
            conn.createStatement().use { st ->
                st.executeUpdate("UPDATE line SET heRef = NULL WHERE bookId = ${boazKelim.bookId}")
                // The Boaz pass clears its empty structure before the Yachin pass rejects this ambiguity.
                st.executeUpdate(
                    "INSERT INTO book_base_text (bookId, baseBookId) VALUES (${yachinKelim.bookId}, ${yachinBerakhot.bookId})",
                )
            }
            assertFailsWith<IllegalArgumentException> { writeTiferetYisraelAltTocs(conn) }
            assertTrue(conn.autoCommit)
            assertEquals(original, entries(conn, boazKelim.bookId, SEIFIM_STRUCTURE_KEY))
            runBlocking {
                assertTrue(repo.getBook(boazKelim.bookId)!!.hasAltStructures)
                val structure = repo.getAltTocStructuresForBook(boazKelim.bookId).single()
                assertEquals(originalMappings, repo.getLineAltTocMappings(structure.id))
            }
        }
    }

    @Test
    fun `a book outside the declared-base selector keeps its source structures`() {
        seed()
        val sourceStructure = runBlocking {
            val structure = repo.upsertAltTocStructure(
                AltTocStructure(bookId = yachinKelim.bookId, key = TOPIC_STRUCTURE_KEY, title = "Topic", heTitle = "נושאים מהמקור"),
            )
            repo.insertAltTocEntry(
                AltTocEntry(structureId = structure, text = "נושא מהמקור", level = 0, lineId = yachinKelim.lineIds.values.first()),
            )
            structure
        }
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.createStatement().use { it.executeUpdate("DELETE FROM book_base_text WHERE bookId = ${yachinKelim.bookId}") }
            val before = runBlocking { repo.getAltTocEntriesForStructure(sourceStructure) }
            writeTiferetYisraelAltTocs(conn)
            runBlocking { assertEquals(before, repo.getAltTocEntriesForStructure(sourceStructure)) }
        }
    }

    @Test
    fun `a book's links are read through its own index even without planner statistics`() {
        SeforimDb.Schema.create(driver)
        val plan = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.prepareStatement("EXPLAIN QUERY PLAN $COMMENTARY_LINK_REFS_SQL").use { st ->
                for (parameter in 1..2) st.setLong(parameter, 1)
                st.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.getString(4)) } }
            }
        }.joinToString("\n")
        assertTrue("idx_link_target_book" in plan, plan)
    }

    @Test
    fun `both keys are reserved, so no ForDB marker rule can claim them`() {
        assertTrue(SEIFIM_STRUCTURE_KEY in RESERVED_STRUCTURE_KEYS)
        assertTrue(TOPIC_STRUCTURE_KEY in RESERVED_STRUCTURE_KEYS)
    }
}

class SefariaYachinSectionNamesTest {
    private val reader = SefariaBookPayloadReader(Json, Logger.withTag("YachinSectionNamesTest"))

    // The schema of every "Yachin on Mishnah X" index in the 2026-10-08 Sefaria export.
    private val schema = Json.parseToJsonElement("""
        {"key":"Yachin on Mishnah Kelim","depth":3,
         "sectionNames":["Chapter","Seif","Comment"],"heSectionNames":["פרק","סעיף","פירוש"],
         "addressTypes":["Perek","Seif","Integer"]}
    """).jsonObject

    private val text = JsonArray(listOf(JsonArray((1..2).map { n ->
        JsonArray(listOf(JsonPrimitive("<b>דיבור $n</b> – פירוש")))
    })))

    @Test
    fun `Yachin's comment headings read as letters and keep their line and TOC keys`() {
        val yachin = reader.walkTextWithSchema(schema, text, "יכין כלים", "Yachin on Mishnah Kelim")
        assertEquals(
            listOf("<h1>יכין כלים</h1>", "<h2>פרק א</h2>", "<h3>אות א</h3>", "<b>דיבור 1</b> – פירוש", "<h3>אות ב</h3>", "<b>דיבור 2</b> – פירוש"),
            yachin.lines,
        )
        val comments = yachin.headings.filter { it.level == 2 }
        assertEquals(listOf("אות א", "אות ב"), comments.map { it.title })
        assertEquals(listOf("סעיף א", "סעיף ב"), comments.map { it.keyTitleOverride })
        assertEquals(setOf(2, 4), yachin.lineKeyHashOverrides.keys)

        val other = reader.walkTextWithSchema(schema, text, "ספר אחר", "Other on Mishnah Kelim")
        assertEquals(listOf("סעיף א", "סעיף ב"), other.headings.filter { it.level == 2 }.map { it.title })
        assertTrue(other.lineKeyHashOverrides.isEmpty())
    }
}
