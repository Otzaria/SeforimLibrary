package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Otzaria/otzaria#7315: a cited se'if is not the declared base of a ס"ק. */
class DeclaredBaseSeifNarrowingTest {

    private val yorehDeah = 383L

    private fun yd189(linkId: Long, line: Long, seif: String, last: Long = line) = DeclaredBaseLink(
        linkId = linkId,
        baseBookId = yorehDeah,
        baseLineId = 1873L + gematriaValue(seif)!!,
        baseHeRef = "שולחן ערוך, יורה דעה, קפט, $seif",
        firstLineIndex = line,
        lastLineIndex = last,
    )

    @Test
    fun `two declared bases and the se'if matches one - only that one stays declared`() {
        // ש"ך יו"ד קפט ס"ק נ (v43 line 7458): "סעיף יח", the text cites "כדלקמן סכ"ה".
        val links = listOf(yd189(1891, 7458, "יח"), yd189(1898, 7458, "כה"))
        assertEquals(listOf(1898L), linksOutsideSeif(links, seif = 18, siman = 189))
    }

    @Test
    fun `a single declared base is unchanged`() {
        assertEquals(emptyList(), linksOutsideSeif(listOf(yd189(1891, 7458, "יח")), seif = 18, siman = 189))
    }

    @Test
    fun `no candidate in the se'if, or two, leaves the line unchanged`() {
        val links = listOf(yd189(1891, 7458, "יח"), yd189(1898, 7458, "כה"))
        assertEquals(emptyList(), linksOutsideSeif(links, seif = 19, siman = 189))
        val twoSimanim = listOf(
            DeclaredBaseLink(1, yorehDeah, 10, "שולחן ערוך, יורה דעה, קפט, יח", 5),
            DeclaredBaseLink(2, yorehDeah, 20, "שולחן ערוך, יורה דעה, קצ, יח", 5),
        )
        assertEquals(emptyList(), linksOutsideSeif(twoSimanim, seif = 18, siman = null))
        assertEquals(listOf(2L), linksOutsideSeif(twoSimanim, seif = 18, siman = 189))
    }

    @Test
    fun `a line with no Seifim leaf is unchanged`() {
        val links = listOf(yd189(1891, 7458, "יח"), yd189(1898, 7458, "כה"))
        val plan = planSeifNarrowing(entries = shachYd189Entries(), entryOfLine = emptyMap(), links = links)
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

    private val shachYd189Links = listOf(
        yd189(100, 7448, "טז"),
        yd189(101, 7452, "יז"), yd189(102, 7452, "יח"),
        yd189(103, 7454, "יז"), yd189(104, 7454, "יח"),
        yd189(105, 7456, "יז"), yd189(106, 7456, "כו"),
        yd189(107, 7458, "יח"), yd189(108, 7458, "כה"),
        yd189(109, 7460, "יט"),
        yd189(110, 7468, "יז"), yd189(111, 7468, "יט"),
        yd189(112, 7470, "יט"), yd189(113, 7470, "כא"),
    )

    @Test
    fun `Shach Yoreh De'ah 189 - each ס"ק keeps the base of its se'if`() {
        val plan = planSeifNarrowing(shachYd189Entries(), shachYd189Lines, shachYd189Links)
        assertEquals(6, plan.ambiguousLines)
        assertEquals(5, plan.resolvedLines)
        // 7452/7454/7456 → יז, 7458 → יח, 7470 → יט.
        assertEquals(listOf(102L, 104L, 106L, 108L, 113L), plan.demotedLinkIds)
    }

    @Test
    fun `a leaf opened by a citation of an earlier se'if does not decide`() {
        val plan = planSeifNarrowing(shachYd189Entries(), shachYd189Lines, shachYd189Links)
        // 7468 continues סעיף יט; its "סעיף יז" label came from the citation, so neither link changes.
        assertTrue(110L !in plan.demotedLinkIds && 111L !in plan.demotedLinkIds)
    }

    @Test
    fun `a printed se'if with the label's number is a deliberate move back`() {
        val printedLabel = planSeifNarrowing(shachYd189Entries(), shachYd189Lines, shachYd189Links) { lineId ->
            if (lineId == 7468L) "<small>סעיף יז</small> <b>ה\"ז וסת.</b>" else "<b>ה\"ז וסת.</b>"
        }
        assertTrue(111L in printedLabel.demotedLinkIds)
        // טורי זהב חו"מ קעו (v43 line 1138): "(סעיף ל' ..." printed under a leaf "סעיף י".
        val printedOther = planSeifNarrowing(shachYd189Entries(), shachYd189Lines, shachYd189Links) { lineId ->
            if (lineId == 7468L) "<b>(סעיף יט ...)</b>" else null
        }
        assertTrue(110L !in printedOther.demotedLinkIds && 111L !in printedOther.demotedLinkIds)
    }

    @Test
    fun `a label that jumps back while another base goes on is a citation`() {
        // אליה רבה או"ח נג (v43 lines 544-551): כא, כב, כג, then "סעיף ד" on 547 ("כמו שנתבאר
        // בסעיף ד'"), whose other base כה also covers 548-550 through a target range.
        val oc = 382L
        fun oc53(id: Long, line: Long, seif: String, last: Long = line) = DeclaredBaseLink(
            id, oc, 453L + gematriaValue(seif)!!, "שולחן ערוך, אורח חיים, נג, $seif", line, last,
        )
        val entries = listOf(
            SeifimEntry(1, null, "סימן נג", 500, 500),
            SeifimEntry(23, 1, "סעיף כג", 546, 546),
            SeifimEntry(24, 1, "סעיף ד", 547, 547),
            SeifimEntry(26, 1, "סעיף כו", 551, 551),
        )
        val lines = mapOf(546L to 23L, 547L to 24L, 548L to 24L, 549L to 24L, 550L to 24L, 551L to 26L)
        val links = listOf(oc53(1, 546, "כג"), oc53(2, 547, "ד"), oc53(3, 547, "כה", last = 550), oc53(4, 551, "כו"))
        val plan = planSeifNarrowing(entries, lines, links)
        assertEquals(SeifNarrowingPlan(ambiguousLines = 1, resolvedLines = 0, demotedLinkIds = emptyList()), plan)
    }

    @Test
    fun `a ranged link stays declared while it is the base of another line`() {
        // 7458-7459 share link 200 (יח) as their only base; 7458 also cites כה. If the leaf of 7458
        // were כה, link 200 is outside there but still the base of 7459: it keeps 2.
        val entries = listOf(SeifimEntry(1, null, "סימן קפט", 7000, 7000), SeifimEntry(25, 1, "סעיף כה", 7458, 7458))
        val links = listOf(yd189(200, 7458, "יח", last = 7459), yd189(201, 7458, "כה"))
        val plan = planSeifNarrowing(entries, mapOf(7458L to 25L, 7459L to 25L), links)
        assertEquals(SeifNarrowingPlan(ambiguousLines = 1, resolvedLines = 0, demotedLinkIds = emptyList()), plan)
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
            "CREATE TABLE link_range (linkId INTEGER NOT NULL, side INTEGER NOT NULL, endLineId INTEGER NOT NULL, " +
                "endLineIndex INTEGER NOT NULL, PRIMARY KEY (linkId, side))",
            "CREATE TABLE tocText (id INTEGER PRIMARY KEY, text TEXT NOT NULL UNIQUE)",
            "CREATE TABLE alt_toc_structure (id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, key TEXT NOT NULL)",
            "CREATE TABLE alt_toc_entry (id INTEGER PRIMARY KEY, structureId INTEGER NOT NULL, parentId INTEGER, " +
                "textId INTEGER NOT NULL, level INTEGER NOT NULL, lineId INTEGER)",
            "CREATE TABLE line_alt_toc (lineId INTEGER NOT NULL, structureId INTEGER NOT NULL, altTocEntryId INTEGER NOT NULL, " +
                "PRIMARY KEY (lineId, structureId))",
            "INSERT INTO connection_type VALUES (1, 'COMMENTARY'), (2, 'REFERENCE')",
            "INSERT INTO book VALUES (383, 'שולחן ערוך, יורה דעה'), (3855, 'שפתי כהן על שולחן ערוך יורה דעה'), (900, 'ספר אחר')",
            // Base lines: קפט, יח (1891) / כה (1898); a non-SA base (9001, 9002).
            "INSERT INTO line VALUES (1891, 383, 1890, 'שולחן ערוך, יורה דעה, קפט, יח', 'בסיס'), " +
                "(1898, 383, 1897, 'שולחן ערוך, יורה דעה, קפט, כה', 'בסיס'), (9001, 900, 1, 'ספר אחר, א', 'אחר'), " +
                "(9002, 900, 2, 'ספר אחר, ב', 'אחר')",
            // Commentary lines: 7458 (ambiguous, in סעיף יח), 7600 (ambiguous, no Seifim leaf).
            "INSERT INTO line VALUES (17458, 3855, 7458, NULL, 'וחוששת לכל פעם כו'' כדלקמן סכ\"ה'), (17600, 3855, 7600, NULL, 'אחר')",
            "INSERT INTO tocText VALUES (1, 'סימן קפט'), (2, 'סעיף יח')",
            "INSERT INTO alt_toc_structure VALUES (50, 3855, 'Seifim')",
            "INSERT INTO alt_toc_entry VALUES (500, 50, NULL, 1, 0, NULL), (501, 50, 500, 2, 1, 17458)",
            "INSERT INTO line_alt_toc VALUES (17458, 50, 501)",
            "INSERT INTO link VALUES " +
                "(1, 383, 3855, 1891, 17458, 1, 2), (2, 383, 3855, 1898, 17458, 1, 2), " +
                "(3, 383, 3855, 1891, 17600, 1, 2), (4, 383, 3855, 1898, 17600, 1, 2), " +
                "(5, 900, 3855, 9001, 17458, 1, 2), (6, 900, 3855, 9002, 17458, 1, 2), " +
                "(7, 383, 3855, 1898, 17458, 2, 0)",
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
            val expected = mapOf(1L to 2, 2L to 0, 3L to 2, 4L to 2, 5L to 2, 6L to 2, 7L to 0)
            assertEquals(expected, provenance(conn))

            val second = narrowDeclaredBasesToSeif(conn)
            assertEquals(DeclaredBaseNarrowingResult(ambiguousLines = 1, resolvedLines = 0, demotedLinks = 0), second)
            assertEquals(expected, provenance(conn))
        }
    }

    @Test
    fun `a link whose target range reaches another line is read as covering it`() {
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            seedDb(conn)
            // Link 2 (כה) now also covers 7459, which has no other base: it must stay declared.
            conn.exec(
                "INSERT INTO line VALUES (17459, 3855, 7459, NULL, 'המשך')",
                "INSERT INTO line_alt_toc VALUES (17459, 50, 501)",
                "INSERT INTO link_range VALUES (2, 1, 17459, 7459)",
            )
            assertEquals(DeclaredBaseNarrowingResult(ambiguousLines = 2, resolvedLines = 0, demotedLinks = 0), narrowDeclaredBasesToSeif(conn))
            assertEquals(2, provenance(conn)[2L])
        }
    }

    // A book whose base comes from ForDB book_base_texts.csv (Otzaria/SeforimLibrary#225), e.g.
    // חוות דעת ביאורים on יו"ד: synthesizeSeifimAltToc now gives it Seifim, but its links come from
    // the Otzaria library and carry baseProvenance 0, so it has no declared base line to narrow.
    @Test
    fun `a book whose base is declared only in ForDB keeps its links as they are`() {
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            seedDb(conn)
            conn.exec(
                "INSERT INTO book VALUES (7919, 'חוות דעת ביאורים')",
                "INSERT INTO line VALUES (27919, 7919, 10, NULL, 'סעיף יח ... כדלקמן סכ\"ה')",
                "INSERT INTO alt_toc_structure VALUES (60, 7919, 'Seifim')",
                "INSERT INTO alt_toc_entry VALUES (600, 60, NULL, 1, 0, NULL), (601, 60, 600, 2, 1, 27919)",
                "INSERT INTO line_alt_toc VALUES (27919, 60, 601)",
                "INSERT INTO link VALUES (20, 383, 7919, 1891, 27919, 1, 0), (21, 383, 7919, 1898, 27919, 1, 0)",
            )
            assertEquals(DeclaredBaseNarrowingResult(ambiguousLines = 2, resolvedLines = 1, demotedLinks = 1), narrowDeclaredBasesToSeif(conn))
            val provenance = provenance(conn)
            assertEquals(0, provenance[20L])
            assertEquals(0, provenance[21L])
        }
    }

    // טורי זהב on חושן משפט also declares the Tur (base_text_corrections.tsv, Otzaria/otzaria#6029).
    // Its Tur link is declared too, but it is not a שולחן ערוך se'if: it neither makes the line
    // ambiguous nor is lowered; only the cited se'if of the שולחן ערוך is.
    @Test
    fun `a declared Tur base beside the Shulchan Aruch is left as it is`() {
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.exec(
                "CREATE TABLE book (id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
                "CREATE TABLE line (id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, lineIndex INTEGER NOT NULL, heRef TEXT, content TEXT)",
                "CREATE TABLE connection_type (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
                "CREATE TABLE link (id INTEGER PRIMARY KEY, sourceBookId INTEGER NOT NULL, targetBookId INTEGER NOT NULL, " +
                    "sourceLineId INTEGER NOT NULL, targetLineId INTEGER NOT NULL, connectionTypeId INTEGER NOT NULL, " +
                    "baseProvenance INTEGER NOT NULL DEFAULT 0)",
                "CREATE TABLE link_range (linkId INTEGER NOT NULL, side INTEGER NOT NULL, endLineId INTEGER NOT NULL, " +
                    "endLineIndex INTEGER NOT NULL, PRIMARY KEY (linkId, side))",
                "CREATE TABLE tocText (id INTEGER PRIMARY KEY, text TEXT NOT NULL UNIQUE)",
                "CREATE TABLE alt_toc_structure (id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, key TEXT NOT NULL)",
                "CREATE TABLE alt_toc_entry (id INTEGER PRIMARY KEY, structureId INTEGER NOT NULL, parentId INTEGER, " +
                    "textId INTEGER NOT NULL, level INTEGER NOT NULL, lineId INTEGER)",
                "CREATE TABLE line_alt_toc (lineId INTEGER NOT NULL, structureId INTEGER NOT NULL, altTocEntryId INTEGER NOT NULL, " +
                    "PRIMARY KEY (lineId, structureId))",
                "INSERT INTO connection_type VALUES (1, 'COMMENTARY')",
                "INSERT INTO book VALUES (385, 'שולחן ערוך, חושן משפט'), (3842, 'טורי זהב על שולחן ערוך חושן משפט'), " +
                    "(400, 'טור, חושן משפט')",
                "INSERT INTO line VALUES (3851, 385, 1, 'שולחן ערוך, חושן משפט, א, א', 'בסיס'), " +
                    "(3852, 385, 2, 'שולחן ערוך, חושן משפט, א, ב', 'בסיס'), (4001, 400, 1, 'טור, חושן משפט, א, א', 'טור')",
                "INSERT INTO line VALUES (13842, 3842, 5, NULL, 'בטור ... כדלקמן ס\"ב'), (13843, 3842, 6, NULL, 'בטור')",
                "INSERT INTO tocText VALUES (1, 'סימן א'), (2, 'סעיף א')",
                "INSERT INTO alt_toc_structure VALUES (70, 3842, 'Seifim')",
                "INSERT INTO alt_toc_entry VALUES (700, 70, NULL, 1, 0, NULL), (701, 70, 700, 2, 1, 13842)",
                "INSERT INTO line_alt_toc VALUES (13842, 70, 701), (13843, 70, 701)",
                // 13842: סעיף א, cites סעיף ב, and the Tur; 13843: סעיף א and the Tur only.
                "INSERT INTO link VALUES (30, 385, 3842, 3851, 13842, 1, 2), (31, 385, 3842, 3852, 13842, 1, 2), " +
                    "(32, 400, 3842, 4001, 13842, 1, 2), (33, 385, 3842, 3851, 13843, 1, 2), (34, 400, 3842, 4001, 13843, 1, 2)",
            )
            assertEquals(DeclaredBaseNarrowingResult(ambiguousLines = 1, resolvedLines = 1, demotedLinks = 1), narrowDeclaredBasesToSeif(conn))
            assertEquals(mapOf(30L to 2, 31L to 0, 32L to 2, 33L to 2, 34L to 2), provenance(conn))
        }
    }
}
