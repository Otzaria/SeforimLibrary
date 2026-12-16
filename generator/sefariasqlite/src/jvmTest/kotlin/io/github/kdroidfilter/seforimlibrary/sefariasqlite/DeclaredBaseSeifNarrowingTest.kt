package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Otzaria/otzaria#7315: a cited se'if is not the ס"ק's declared base. */
class DeclaredBaseSeifNarrowingTest {

    private fun yd189(linkId: Long, seif: String) =
        DeclaredBaseLink(linkId = linkId, baseLineId = 1873L + gematriaValue(seif)!!, baseHeRef = "שולחן ערוך, יורה דעה, קפט, $seif")

    @Test
    fun `two declared bases and the se'if matches one - only that one stays declared`() {
        // ש"ך יו"ד קפט ס"ק נ (v43 line 7458): "סעיף יח", the text cites "כדלקמן סכ"ה".
        val links = listOf(yd189(1891, "יח"), yd189(1898, "כה"))
        assertEquals(listOf(1898L), linksOutsideSeif(links, seif = 18, siman = 189))
    }

    @Test
    fun `a single declared base is unchanged`() {
        assertEquals(emptyList(), linksOutsideSeif(listOf(yd189(1891, "יח")), seif = 18, siman = 189))
    }

    @Test
    fun `no candidate in the se'if, or two, leaves the line unchanged`() {
        val links = listOf(yd189(1891, "יח"), yd189(1898, "כה"))
        assertEquals(emptyList(), linksOutsideSeif(links, seif = 19, siman = 189))
        val twoSimanim = listOf(
            DeclaredBaseLink(1, 10, "שולחן ערוך, יורה דעה, קפט, יח"),
            DeclaredBaseLink(2, 20, "שולחן ערוך, יורה דעה, קצ, יח"),
        )
        assertEquals(emptyList(), linksOutsideSeif(twoSimanim, seif = 18, siman = null))
        assertEquals(listOf(2L), linksOutsideSeif(twoSimanim, seif = 18, siman = 189))
    }

    @Test
    fun `a line with no Seifim leaf is unchanged`() {
        val group = DeclaredBaseGroup(lineId = 7458, baseBookId = 383, links = listOf(yd189(1891, "יח"), yd189(1898, "כה")))
        val plan = planSeifNarrowing(entries = shachYd189Entries(), entryOfLine = emptyMap(), groups = listOf(group))
        assertEquals(SeifNarrowingPlan(ambiguousLines = 1, resolvedLines = 0, demotedLinkIds = emptyList()), plan)
    }

    // ש"ך יו"ד סימן קפט, v43 lines 7448-7470: the Seifim leaves and declared bases as
    // the release has them (probe-3855-7440-7475.txt of Otzaria/otzaria#7315).
    private fun shachYd189Entries() = listOf(
        SeifimEntry(1, null, "סימן קפט", 7000, 7000),
        SeifimEntry(16, 1, "סעיף טז", 7448, 7448),
        SeifimEntry(17, 1, "סעיף יז", 7452, 7452),
        SeifimEntry(18, 1, "סעיף יח", 7458, 7458),
        SeifimEntry(19, 1, "סעיף יט", 7460, 7460),
        // Opened by the first link of 7468, "לעיל סעיף י"ז": a citation.
        SeifimEntry(20, 1, "סעיף יז", 7468, 7468),
        SeifimEntry(21, 1, "סעיף יט", 7470, 7470),
    )

    private val shachYd189Lines = mapOf(
        7448L to 16L, 7450L to 16L, 7452L to 17L, 7454L to 17L, 7456L to 17L, 7458L to 18L,
        7460L to 19L, 7462L to 19L, 7468L to 20L, 7470L to 21L,
    )

    private fun group(line: Long, vararg links: DeclaredBaseLink) = DeclaredBaseGroup(line, 383, links.toList())

    private val shachYd189Groups = listOf(
        group(7448, yd189(100, "טז")),
        group(7452, yd189(101, "יז"), yd189(102, "יח")),
        group(7454, yd189(103, "יז"), yd189(104, "יח")),
        group(7456, yd189(105, "יז"), yd189(106, "כו")),
        group(7458, yd189(107, "יח"), yd189(108, "כה")),
        group(7460, yd189(109, "יט")),
        group(7468, yd189(110, "יז"), yd189(111, "יט")),
        group(7470, yd189(112, "יט"), yd189(113, "כא")),
    )

    @Test
    fun `Shach Yoreh De'ah 189 - each ס"ק keeps the base of its se'if`() {
        val plan = planSeifNarrowing(shachYd189Entries(), shachYd189Lines, shachYd189Groups)
        assertEquals(6, plan.ambiguousLines)
        assertEquals(5, plan.resolvedLines)
        // 7452/7454/7456 → יז, 7458 → יח, 7470 → יט.
        assertEquals(listOf(102L, 104L, 106L, 108L, 113L), plan.demotedLinkIds)
    }

    @Test
    fun `a leaf opened by a citation of an earlier se'if does not decide`() {
        val plan = planSeifNarrowing(shachYd189Entries(), shachYd189Lines, shachYd189Groups)
        // 7468 continues סעיף יט; its "סעיף יז" label came from the citation, so neither link changes.
        assertTrue(110L !in plan.demotedLinkIds && 111L !in plan.demotedLinkIds)
    }

    @Test
    fun `a printed se'if at the start of the line is a deliberate move back`() {
        val plan = planSeifNarrowing(shachYd189Entries(), shachYd189Lines, shachYd189Groups) { lineId ->
            if (lineId == 7468L) "<small>סעיף יז</small> <b>ה\"ז וסת.</b>" else "<b>ה\"ז וסת.</b>"
        }
        assertTrue(111L in plan.demotedLinkIds)
    }

    private val dbFile = Files.createTempFile("declared-base-seif", ".db")

    @AfterTest
    fun tearDown() {
        Files.deleteIfExists(dbFile)
    }

    private fun Connection.exec(vararg sql: String) = createStatement().use { st -> sql.forEach(st::executeUpdate) }

    private fun seedDb(conn: Connection) {
        conn.exec(
            "CREATE TABLE book (id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
            "CREATE TABLE line (id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, lineIndex INTEGER NOT NULL, heRef TEXT, content TEXT)",
            "CREATE TABLE connection_type (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE link (id INTEGER PRIMARY KEY, sourceBookId INTEGER NOT NULL, targetBookId INTEGER NOT NULL, " +
                "sourceLineId INTEGER NOT NULL, targetLineId INTEGER NOT NULL, connectionTypeId INTEGER NOT NULL, " +
                "baseProvenance INTEGER NOT NULL DEFAULT 0)",
            "CREATE TABLE tocText (id INTEGER PRIMARY KEY, text TEXT NOT NULL UNIQUE)",
            "CREATE TABLE alt_toc_structure (id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, key TEXT NOT NULL)",
            "CREATE TABLE alt_toc_entry (id INTEGER PRIMARY KEY, structureId INTEGER NOT NULL, parentId INTEGER, " +
                "textId INTEGER NOT NULL, level INTEGER NOT NULL, lineId INTEGER)",
            "CREATE TABLE line_alt_toc (lineId INTEGER NOT NULL, structureId INTEGER NOT NULL, altTocEntryId INTEGER NOT NULL, " +
                "PRIMARY KEY (lineId, structureId))",
            "INSERT INTO connection_type VALUES (1, 'COMMENTARY'), (2, 'REFERENCE')",
            "INSERT INTO book VALUES (383, 'שולחן ערוך, יורה דעה'), (3855, 'שפתי כהן על שולחן ערוך יורה דעה'), (900, 'ספר אחר')",
            // Base lines: קפט, יח (1891) / כה (1898); a non-SA base line (9001).
            "INSERT INTO line VALUES (1891, 383, 1891, 'שולחן ערוך, יורה דעה, קפט, יח', 'בסיס'), " +
                "(1898, 383, 1898, 'שולחן ערוך, יורה דעה, קפט, כה', 'בסיס'), (9001, 900, 1, 'ספר אחר, א', 'אחר'), " +
                "(9002, 900, 2, 'ספר אחר, ב', 'אחר')",
            // Commentary lines: 7458 (ambiguous, in סעיף יח), 7600 (ambiguous, no Seifim leaf).
            "INSERT INTO line VALUES (7458, 3855, 7458, NULL, 'וחוששת לכל פעם כו'' כדלקמן סכ\"ה'), (7600, 3855, 7600, NULL, 'אחר')",
            "INSERT INTO tocText VALUES (1, 'סימן קפט'), (2, 'סעיף יח')",
            "INSERT INTO alt_toc_structure VALUES (50, 3855, 'Seifim')",
            "INSERT INTO alt_toc_entry VALUES (500, 50, NULL, 1, 0, NULL), (501, 50, 500, 2, 1, 7458)",
            "INSERT INTO line_alt_toc VALUES (7458, 50, 501)",
            "INSERT INTO link VALUES " +
                "(1, 383, 3855, 1891, 7458, 1, 2), (2, 383, 3855, 1898, 7458, 1, 2), " +
                "(3, 383, 3855, 1891, 7600, 1, 2), (4, 383, 3855, 1898, 7600, 1, 2), " +
                "(5, 900, 3855, 9001, 7458, 1, 2), (6, 900, 3855, 9002, 7458, 1, 2), " +
                "(7, 383, 3855, 1898, 7458, 2, 0)",
        )
    }

    private fun provenance(conn: Connection): Map<Long, Int> =
        conn.createStatement().use { st ->
            st.executeQuery("SELECT id, baseProvenance FROM link ORDER BY id").use { rs ->
                buildMap { while (rs.next()) put(rs.getLong(1), rs.getInt(2)) }
            }
        }

    @Test
    fun `the build step changes only the cited link's provenance and is idempotent`() {
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            seedDb(conn)
            val first = narrowDeclaredBasesToSeif(conn)
            assertEquals(DeclaredBaseNarrowingResult(ambiguousLines = 2, resolvedLines = 1, demotedLinks = 1), first)
            // Only link 2 (קפט, כה cited from 7458) changes. 7600 has no Seifim leaf; links
            // from a book that is not שולחן ערוך and the REFERENCE link are not considered.
            assertEquals(mapOf(1L to 2, 2L to 0, 3L to 2, 4L to 2, 5L to 2, 6L to 2, 7L to 0), provenance(conn))

            val second = narrowDeclaredBasesToSeif(conn)
            assertEquals(DeclaredBaseNarrowingResult(ambiguousLines = 1, resolvedLines = 0, demotedLinks = 0), second)
            assertEquals(mapOf(1L to 2, 2L to 0, 3L to 2, 4L to 2, 5L to 2, 6L to 2, 7L to 0), provenance(conn))
        }
    }
}
