package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Regression shapes and excerpts checked against the v43 Sefaria-derived database. */
class DeclaredBaseSeifNarrowingTest {
    private val title = "שפתי כהן על שולחן ערוך יורה דעה"
    private val entries = listOf(SeifimEntry(1, null, "סימן קפט"), SeifimEntry(2, 1, "סעיף יח"))
    private val lines = mapOf(7458L to SeifimLine(17458, 2, "$title, קפט, נ, א", 50))
    private val links = listOf(link(1, "יח", anchored = true), link(2, "כה"))
    private val texts = mapOf(
        17458L to "<b>וחוששת לכל פעם כו'.</b> ... כדלקמן סכ\"ה",
        1891L to """בסיס <i data-commentator="Siftei Kohen" data-order="50"></i>""",
        1898L to "מובאה",
    )

    private fun link(id: Long, seif: String, first: Long = 7458, last: Long = first, anchored: Boolean = false) =
        DeclaredBaseLink(id, 383, 1873L + gematriaValue(seif)!!, "שולחן ערוך, יורה דעה, קפט, $seif", first, last,
            hasSourceAnchor = anchored)

    private fun plan(
        entries: List<SeifimEntry> = this.entries,
        lines: Map<Long, SeifimLine> = this.lines,
        links: List<DeclaredBaseLink> = this.links,
        texts: Map<Long, String> = this.texts,
        commentator: String? = "Siftei Kohen",
    ) = planSeifNarrowing(entries, lines, links, commentator, "$title,", texts::get)

    @Test
    fun `Shach 189 comment 50 keeps only the independently anchored section`() {
        assertEquals(SeifNarrowingPlan(1, 1, listOf(2L)), plan())
    }

    @Test
    fun `a link-derived label without independent evidence cannot decide`() {
        assertEquals(emptyList(), plan(texts = mapOf(17458L to "טקסט ללא סמן" )).demotedLinkIds)
    }

    @Test
    fun `wrong first leaf cannot demote the explicitly printed section`() {
        // עזר מקודש אה"ע יג, v43 index 12: label א came from a citation, body says יא.
        // חכמת שלמה או"ח לב, index 37: label א, body says כה and cites לעיל סעיף א.
        for ((seif, body) in listOf("יא" to "<b>סעיף יא (מניקת חבירו עחמ״ח)</b>", "כה" to "<b>סעיף כ\"ה</b> לעיל סעיף א")) {
            val wrong = listOf(SeifimEntry(1, null, "סימן קפט"), SeifimEntry(2, 1, "סעיף א"))
            assertEquals(emptyList(), plan(entries = wrong, links = listOf(link(1, "א"), link(2, seif)),
                texts = mapOf(17458L to body)).demotedLinkIds)
        }
    }

    @Test
    fun `a wrong forward leaf and a heading on a later line also remain ambiguous`() {
        val forward = listOf(SeifimEntry(1, null, "סימן קפט"), SeifimEntry(2, 1, "סעיף יח"))
        assertEquals(emptyList(), plan(entries = forward, texts = texts + (17458L to "סעיף כה ...")).demotedLinkIds)
        val later = mapOf(7458L to SeifimLine(17458, 2, "$title, קפט, נ, א", 50),
            7459L to SeifimLine(17459, 2, "$title, קפט, נא, א", 51))
        val laterLinks = links + listOf(link(3, "יח", 7459), link(4, "כה", 7459))
        assertEquals(listOf(2L), plan(lines = later, links = laterLinks, texts = texts + (17459L to "סעיף כה ...")).demotedLinkIds)
    }

    @Test
    fun `printed evidence works without a collective title`() {
        assertEquals(listOf(2L), plan(texts = mapOf(17458L to "<small>סעיף יח</small> ..."), commentator = null).demotedLinkIds)
    }

    @Test
    fun `conflicting printed and inline evidence cannot narrow provenance`() {
        assertEquals(emptyList(), plan(texts = texts + (17458L to "סעיף כה ...")).demotedLinkIds)
        assertEquals(emptyList(), plan(texts = texts + (17458L to "סעיף יח ...") +
            (1898L to """<i data-commentator="Siftei Kohen" data-order="50"></i>"""),
            links = links.map { it.copy(hasSourceAnchor = true) }).demotedLinkIds)
    }

    @Test
    fun `numbered inline evidence needs the correct commentator and a link anchor`() {
        assertEquals(emptyList(), plan(links = links.map { it.copy(hasSourceAnchor = false) }).demotedLinkIds)
        assertEquals(emptyList(), plan(commentator = "Other Commentator").demotedLinkIds)
    }

    @Test
    fun `printed sections cannot select between different declared base books`() {
        val otherBase = links.map { it.copy(linkId = it.linkId + 10, baseBookId = 384, baseLineId = it.baseLineId + 10000) }
        assertEquals(emptyList(), plan(links = links + otherBase,
            texts = mapOf(17458L to "סעיף יח ...")).demotedLinkIds)
    }

    @Test
    fun `paragraph depth requires a main TOC comment number`() {
        assertEquals(emptyList(), plan(lines = lines.mapValues { it.value.copy(commentNumber = null) }).demotedLinkIds)
        assertEquals(emptyList(), plan(lines = lines.mapValues { it.value.copy(commentNumber = 49) }).demotedLinkIds)
        assertEquals(listOf(2L), plan(lines = lines.mapValues { it.value.copy(heRef = "$title, קפט, נ") }).demotedLinkIds)
    }

    @Test
    fun `missing leaf siman ref or text and unsupported ref depth are conservative`() {
        assertEquals(emptyList(), plan(lines = emptyMap()).demotedLinkIds)
        assertEquals(emptyList(), plan(entries = entries.map { if (it.id == 1L) it.copy(text = "מבוא") else it }).demotedLinkIds)
        for (ref in listOf(null, "ספר אחר, קפט, נ", "$title, קצ, נ", "$title, קפט, נ, א, א")) {
            assertEquals(emptyList(), plan(lines = lines.mapValues { it.value.copy(heRef = ref) }).demotedLinkIds, ref)
        }
        assertEquals(emptyList(), plan(texts = texts - 17458L).demotedLinkIds)
        assertEquals(emptyList(), plan(links = links.take(1)).demotedLinkIds)
        assertEquals(emptyList(), plan(links = links.map { it.copy(baseHeRef = null) }).demotedLinkIds)
    }

    @Test
    fun `base ranges and target ranges needed by another line are preserved`() {
        assertEquals(emptyList(), plan(links = links.map { it.copy(baseRanged = true) }).demotedLinkIds)
        assertEquals(emptyList(), plan(links = listOf(links[0], links[1].copy(lastLineIndex = 7459))).demotedLinkIds)
        assertEquals(listOf(2L), plan(links = listOf(links[0].copy(lastLineIndex = 7459), links[1])).demotedLinkIds)
    }

    @Test
    fun `a target range is demoted only with matching evidence on every covered line`() {
        val second = SeifimLine(17459, 2, "$title, קפט, נא, א", 51)
        val ranged = listOf(links[0], links[1].copy(lastLineIndex = 7459), link(3, "יח", 7459))
        val allLines = lines + (7459L to second)
        assertEquals(emptyList(), plan(lines = allLines, links = ranged).demotedLinkIds)
        val allTexts = texts + (17459L to "סעיף יח ...")
        assertEquals(listOf(2L), plan(lines = allLines, links = ranged, texts = allTexts).demotedLinkIds)
    }

    private val dbFile = Files.createTempFile("declared-base-seif", ".db")
    @AfterTest fun tearDown() { Files.deleteIfExists(dbFile) }
    private fun Connection.exec(vararg sql: String) = createStatement().use { st -> sql.forEach(st::executeUpdate) }

    private data class SeedLine(val id: Long, val bookId: Long, val index: Long, val ref: String)

    private fun seedDb(conn: Connection, split: Boolean = false) {
        conn.exec(
            "CREATE TABLE book (id INTEGER PRIMARY KEY, title TEXT NOT NULL, heRef TEXT, collectiveTitleEn TEXT)",
            "CREATE TABLE line (id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, lineIndex INTEGER NOT NULL, heRef TEXT" +
                (if (split) ")" else ", content TEXT)"),
            "CREATE TABLE connection_type (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE link (id INTEGER PRIMARY KEY, sourceBookId INTEGER NOT NULL, targetBookId INTEGER NOT NULL, " +
                "sourceLineId INTEGER NOT NULL, targetLineId INTEGER NOT NULL, connectionTypeId INTEGER NOT NULL, " +
                "baseProvenance INTEGER NOT NULL DEFAULT 0)",
            "CREATE TABLE link_range (linkId INTEGER NOT NULL, side INTEGER NOT NULL, endLineId INTEGER NOT NULL, " +
                "endLineIndex INTEGER NOT NULL, PRIMARY KEY (linkId, side))",
            "CREATE TABLE link_anchor (linkId INTEGER, side INTEGER, label TEXT)",
            "CREATE TABLE tocText (id INTEGER PRIMARY KEY, text TEXT NOT NULL UNIQUE)",
            "CREATE TABLE tocEntry (id INTEGER PRIMARY KEY, textId INTEGER)",
            "CREATE TABLE line_toc (lineId INTEGER PRIMARY KEY, tocEntryId INTEGER)",
            "CREATE TABLE alt_toc_structure (id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, key TEXT NOT NULL)",
            "CREATE TABLE alt_toc_entry (id INTEGER PRIMARY KEY, structureId INTEGER NOT NULL, parentId INTEGER, textId INTEGER)",
            "CREATE TABLE line_alt_toc (lineId INTEGER NOT NULL, structureId INTEGER NOT NULL, altTocEntryId INTEGER NOT NULL, " +
                "PRIMARY KEY (lineId, structureId))",
            "INSERT INTO connection_type VALUES (1, 'COMMENTARY'), (2, 'REFERENCE')",
            "INSERT INTO book VALUES (383, 'שולחן ערוך, יורה דעה', NULL, NULL), (3855, '$title', '$title', 'Siftei Kohen'), " +
                "(900, 'טור, יורה דעה', NULL, NULL), (7919, 'חוות דעת ביאורים', 'חוות דעת ביאורים', NULL)",
            "INSERT INTO tocText VALUES (1, 'סימן קפט'), (2, 'סעיף יח'), (3, 'סעיף קטן נ')",
            "INSERT INTO tocEntry VALUES (1, 3)",
            "INSERT INTO alt_toc_structure VALUES (50, 3855, 'Seifim'), (60, 7919, 'Seifim')",
            "INSERT INTO alt_toc_entry VALUES (500, 50, NULL, 1), (501, 50, 500, 2), (601, 60, NULL, 2)",
        )
        if (split) conn.exec("CREATE TABLE line_content (id INTEGER PRIMARY KEY, content TEXT NOT NULL)")
        val contentById = texts + (9001L to "טור") + (27919L to "סעיף יח")
        conn.prepareStatement(if (split) "INSERT INTO line VALUES (?, ?, ?, ?)" else "INSERT INTO line VALUES (?, ?, ?, ?, ?)").use { st ->
            for ((id, book, index, ref) in listOf(
                SeedLine(1891L, 383L, 1890L, "שולחן ערוך, יורה דעה, קפט, יח"),
                SeedLine(1898L, 383L, 1897L, "שולחן ערוך, יורה דעה, קפט, כה"),
                SeedLine(17458L, 3855L, 7458L, "$title, קפט, נ, א"),
                SeedLine(9001L, 900L, 1L, "טור, יורה דעה, קפט, א"),
                SeedLine(27919L, 7919L, 1L, "חוות דעת ביאורים, קפט, א"),
            )) {
                st.setLong(1, id); st.setLong(2, book); st.setLong(3, index); st.setString(4, ref)
                if (!split) st.setString(5, contentById[id])
                st.executeUpdate()
            }
        }
        if (split) conn.prepareStatement("INSERT INTO line_content VALUES (?, ?)").use { st ->
            contentById.forEach { (id, text) -> st.setLong(1, id); st.setString(2, text); st.executeUpdate() }
        }
        conn.exec(
            "INSERT INTO line_toc VALUES (17458, 1)",
            "INSERT INTO line_alt_toc VALUES (17458, 50, 501), (27919, 60, 601)",
            "INSERT INTO link VALUES (1, 383, 3855, 1891, 17458, 1, 2), (2, 383, 3855, 1898, 17458, 1, 2), " +
                "(3, 900, 3855, 9001, 17458, 1, 2), (4, 383, 3855, 1898, 17458, 2, 0), " +
                "(5, 383, 7919, 1891, 27919, 1, 0), (6, 383, 7919, 1898, 27919, 1, 0)",
            "INSERT INTO link_anchor VALUES (1, 0, 'נ')",
        )
    }

    private fun provenance(conn: Connection): Map<Long, Int> = conn.createStatement().use { st ->
        st.executeQuery("SELECT id, baseProvenance FROM link ORDER BY id").use { rs ->
            buildMap { while (rs.next()) put(rs.getLong(1), rs.getInt(2)) }
        }
    }

    @Test
    fun `JDBC narrows only supported Sefaria links and a second run changes nothing`() {
        for (split in listOf(false, true)) {
            DriverManager.getConnection("jdbc:sqlite::memory:").use { conn ->
                seedDb(conn, split)
                assertEquals(DeclaredBaseNarrowingResult(1, 1, 1), narrowDeclaredBasesToSeif(conn))
                assertEquals(mapOf(1L to 2, 2L to 0, 3L to 2, 4L to 0, 5L to 0, 6L to 0), provenance(conn))
                assertEquals(DeclaredBaseNarrowingResult(0, 0, 0), narrowDeclaredBasesToSeif(conn))
            }
        }
    }

    @Test
    fun `JDBC includes every covered target line before demoting a ranged link`() {
        DriverManager.getConnection("jdbc:sqlite::memory:").use { conn ->
            seedDb(conn)
            conn.exec(
                "INSERT INTO line VALUES (17459, 3855, 7459, '$title, קפט, נא, א', 'סעיף יח ...')",
                "INSERT INTO line_alt_toc VALUES (17459, 50, 501)",
                "INSERT INTO link_range VALUES (2, 1, 17459, 7459)",
            )
            // The ranged link is the only base on 7459, so it cannot be demoted.
            assertEquals(DeclaredBaseNarrowingResult(1, 0, 0), narrowDeclaredBasesToSeif(conn))
            conn.exec("INSERT INTO link VALUES (7, 383, 3855, 1891, 17459, 1, 2)")
            assertEquals(DeclaredBaseNarrowingResult(2, 2, 1), narrowDeclaredBasesToSeif(conn))
            assertEquals(0, provenance(conn)[2L])
        }
    }

    @Test
    fun `compressed comments are not read as printed evidence`() {
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            seedDb(conn)
            conn.exec("UPDATE line SET content = CAST(content AS BLOB) WHERE id = 17458")
            assertEquals(DeclaredBaseNarrowingResult(1, 0, 0), narrowDeclaredBasesToSeif(conn))
            assertTrue(provenance(conn).values.take(2).all { it == 2 })
        }
    }
}
