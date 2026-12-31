package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import co.touchlab.kermit.StaticConfig
import io.github.kdroidfilter.seforimlibrary.common.reports.GeneratorReport
import org.junit.Rule
import org.junit.rules.TemporaryFolder
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** ForDB book_banners.csv / book_protection.csv / partial_books.csv → banner + book_banner / book_protection / book_partial. */
class SeedBookNoticesTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    private val logger = Logger(StaticConfig(Severity.Error, emptyList()), "test")

    /** The archive reader hands over physical lines, like readForDbZip. */
    private fun resourceLines(name: String): List<String> =
        javaClass.getResourceAsStream("/fordb_notices/$name")!!.bufferedReader(Charsets.UTF_8).readLines()

    @Test
    fun `the real banner file keeps its multi-line quoted texts`() {
        val rows = parseBookBanners(forDbText(resourceLines("book_banners.csv")))

        val defaults = rows.filter { it.bookName.isEmpty() }
        val bySource = defaults.associateBy { it.sourceName }
        assertEquals(setOf("BeitAharonVeYisraelToOtzaria", "National-LibraryToOtzaria", "wikiJewishBooksToOtzaria"), bySource.keys)
        assertEquals(listOf(1L, 2L, 3L), defaults.map { it.value.id })
        // Per-book wiki rows: the default wording with an explicit, encoded page path for {title}.
        val overrides = rows - defaults.toSet()
        assertEquals((4L..12L).toList(), overrides.map { it.value.id })
        val wikiText = bySource.getValue("wikiJewishBooksToOtzaria").value.text
        val wikiPrefix = "https://wiki.jewishbooks.org.il/mediawiki/wiki/"
        val linkTarget = Regex("""\]\(([^)\s]+)\)""")
        for (row in overrides) {
            assertEquals("wikiJewishBooksToOtzaria", row.sourceName)
            val url = linkTarget.find(row.value.text)!!.groupValues[1]
            val page = url.removePrefix(wikiPrefix)
            assertTrue(page != url && wikiPrefix !in page && "{title}" !in page, url)
            assertEquals(wikiText.replace("{title}", page), row.value.text)
        }
        assertEquals(
            "כל הזכויות שמורות למכון בית אהרן וישראל שע\"י מרכז סטאלין קארלין.\n" +
                "אין להעתיק ולשכפל בכל צורה שהיא ללא אישור מפורש בכתב מהמו\"ל",
            bySource.getValue("BeitAharonVeYisraelToOtzaria").value.text,
        )
        assertContains(bySource.getValue("wikiJewishBooksToOtzaria").value.text, "\n")
    }

    @Test
    fun `the real protection file parses source defaults and per-book rows`() {
        val rows = parseBookProtection(forDbText(resourceLines("book_protection.csv")))
        assertEquals(
            listOf(
                BookNoticeRow("KSK", "", 1),
                BookNoticeRow("MoreBooks", "שמירת שבת כהלכתה - א", 1),
            ),
            rows,
        )
    }

    @Test
    fun `a ForDB archive without either notices file fails instead of seeding empty tables`() {
        val files = mapOf(
            BOOK_BANNERS_FILE to resourceLines("book_banners.csv"),
            BOOK_PROTECTION_FILE to resourceLines("book_protection.csv"),
        )
        assertEquals(12, loadBookNoticeRows(logger, files::get) { requiredForDbFile(files, it) }.banners.size)
        for (missing in files.keys) {
            val error = assertFailsWith<IllegalStateException> {
                loadBookNoticeRows(logger, files::get) { requiredForDbFile(files - missing, it) }
            }
            assertContains(error.message.orEmpty(), "is missing required file $missing")
        }
    }

    @Test
    fun `malformed files fail early`() {
        assertFailsWith<IllegalArgumentException> { parseBookProtection("\"a\",\"b\",\"c\"\n") }
        assertFailsWith<IllegalArgumentException> { parseBookProtection("sourceName,bookName,level\nKSK,,0\n") }
        assertFailsWith<IllegalArgumentException> { parseBookProtection("sourceName,bookName,level\nKSK,,x\n") }
        assertFailsWith<IllegalArgumentException> { parseBookProtection("sourceName,bookName,level\nKSK,,1\nKSK,,2\n") }
        assertFailsWith<IllegalArgumentException> { parseBookBanners("id,sourceName,bookName,text\n1,\"S\",\"\",\"\"\n") }
        assertFailsWith<IllegalArgumentException> { parseBookBanners("id,sourceName,bookName,text\n1,\"S\",\"\",\"open\n") }
        assertFailsWith<IllegalArgumentException> { parseBookBanners("sourceName,bookName,text\n\"S\",\"\",\"x\"\n") }
        for (id in listOf("", "0", "-1", " 1", "01", "1.0", "x")) {
            assertFailsWith<IllegalArgumentException>(id) { parseBookBanners("id,sourceName,bookName,text\n\"$id\",S,,x\n") }
        }
        val conflicting = assertFailsWith<IllegalArgumentException> {
            parseBookBanners("id,sourceName,bookName,text\n7,S,,x\n7,S,ב,y\n")
        }
        assertContains(conflicting.message.orEmpty(), "gives id(s) 7 more than one text")
        assertEquals(emptyList(), parseBookBanners(""))
    }

    @Test
    fun `source defaults expand per book and a per-book row overrides them`() {
        val conn = db()
        conn.use {
            val result = applyBookNotices(
                it,
                BookNoticeRows(
                    banners = listOf(
                        BookNoticeRow("Wiki", "", BannerText(5, "באדיבות\n[כאן](https://w.org/{title})")),
                        BookNoticeRow("Wiki", "ספר ב", BannerText(2, "מיוחד ל{title}")),
                        BookNoticeRow("Other", "חסר", BannerText(9, "לא יימצא")),
                    ),
                    protections = listOf(
                        BookNoticeRow("KSK", "", 1),
                        BookNoticeRow("KSK", "קסק ב", 2),
                    ),
                ),
                logger,
            )
            assertEquals(listOf("Other / חסר"), result.unmatchedBanners)
            assertEquals(emptyList(), result.unmatchedProtection)
            // Texts stay verbatim under their CSV ids; only texts some book uses are kept.
            assertEquals(
                listOf(listOf<Any?>(2, "מיוחד ל{title}"), listOf<Any?>(5, "באדיבות\n[כאן](https://w.org/{title})")),
                rows(it, "SELECT id, text FROM banner ORDER BY id"),
            )
            assertEquals(
                listOf(listOf<Any?>(1, 5), listOf<Any?>(2, 2)),
                rows(it, "SELECT bookId, bannerId FROM book_banner ORDER BY bookId"),
            )
            assertEquals(
                listOf(listOf<Any?>(3, 1), listOf<Any?>(4, 2)),
                rows(it, "SELECT bookId, level FROM book_protection ORDER BY bookId"),
            )
        }
    }

    @Test
    fun `a migrated banner must use the current title within its own source`() {
        db().use { conn ->
            conn.createStatement().use { st ->
                st.execute("UPDATE book SET title = 'שו״ת א', heRef = 'שו״ת א' WHERE id = 1")
                st.execute("UPDATE book SET title = 'שות א', heRef = 'שות א' WHERE id = 3")
            }
            val notices = BookNoticeRows(
                banners = listOf(
                    BookNoticeRow("Wiki", "", BannerText(1, "source default")),
                    BookNoticeRow("Wiki", "שות א", BannerText(2, "stale title")),
                    BookNoticeRow("KSK", "שות א", BannerText(3, "correct title in another source")),
                ),
                protections = listOf(BookNoticeRow("Wiki", "שו״ת א", 1)),
            )
            val legacy = applyBookNotices(conn, notices, logger)
            assertEquals(listOf("Wiki / שות א"), legacy.unmatchedBanners)
            val before = rows(conn, "SELECT * FROM book_banner ORDER BY bookId")

            val error = assertFailsWith<IllegalStateException> {
                applyBookNotices(conn, notices, logger, checkRestoredQuoteTitles = true)
            }
            assertContains(error.message.orEmpty(), "book_banners.csv (Wiki)")
            assertContains(error.message.orEmpty(), "'שות א' → 'שו״ת א'")
            assertEquals(before, rows(conn, "SELECT * FROM book_banner ORDER BY bookId"))
        }
    }

    @Test
    fun `books that share a text share one banner row`() {
        val shared = parseBookBanners(
            "id,sourceName,bookName,text\n" +
                "\"8\",\"Wiki\",\"ספר א\",\"כל הזכויות\nשמורות\"\n" +
                "\"8\",\"Wiki\",\"ספר ב\",\"כל הזכויות\nשמורות\"\n",
        )
        db().use {
            applyBookNotices(it, BookNoticeRows(shared, emptyList()), logger)
            assertEquals(listOf(listOf<Any?>(8, "כל הזכויות\nשמורות")), rows(it, "SELECT id, text FROM banner"))
            assertEquals(
                listOf(listOf<Any?>(1, 8), listOf<Any?>(2, 8)),
                rows(it, "SELECT bookId, bannerId FROM book_banner ORDER BY bookId"),
            )
        }
    }

    @Test
    fun `a rerun replaces the rows and empty inputs leave the tables empty`() {
        db().use {
            val input = BookNoticeRows(listOf(BookNoticeRow("Wiki", "", BannerText(1, "x"))), listOf(BookNoticeRow("KSK", "", 1)))
            applyBookNotices(it, input, logger)
            applyBookNotices(it, input, logger)
            assertEquals(listOf(listOf<Any?>(1, "x")), rows(it, "SELECT * FROM banner"))
            assertEquals(listOf(listOf<Any?>(1, 1), listOf<Any?>(2, 1)), rows(it, "SELECT * FROM book_banner"))
            applyBookNotices(it, BookNoticeRows(emptyList(), emptyList()), logger)
            assertEquals(emptyList(), rows(it, "SELECT * FROM banner"))
            assertEquals(emptyList(), rows(it, "SELECT * FROM book_banner"))
            assertEquals(emptyList(), rows(it, "SELECT * FROM book_protection"))
        }
    }

    @Test
    fun `a protection default for an unknown source fails the build and only warns at the ForDB gate`() {
        val input = BookNoticeRows(emptyList(), listOf(BookNoticeRow("Private", "", 1), BookNoticeRow("KSK", "חדש", 1)))
        db().use {
            val error = assertFailsWith<IllegalStateException> { applyBookNotices(it, input, logger) }
            assertContains(error.message.orEmpty(), "Private / *")
        }
        db().use {
            val result = applyBookNotices(it, input, logger, strict = false)
            assertEquals(listOf("Private / *", "KSK / חדש"), result.unmatchedProtection)
            assertEquals(emptyList(), rows(it, "SELECT * FROM book_protection"))
        }
    }

    @Test
    fun `a BOM and CRLF line endings do not change the parsed rows`() {
        val plain = "id,sourceName,bookName,text\n\"4\",\"S\",\"\",\"שורה א\nשורה ב\"\n"
        val expected = listOf(BookNoticeRow("S", "", BannerText(4, "שורה א\nשורה ב")))
        assertEquals(expected, parseBookBanners(forDbText(plain.lines())))
        // readForDbZip's readLines() strips CR; the BOM survives it and must go.
        val bomCrlf = "\uFEFF" + plain.replace("\n", "\r\n")
        assertEquals(expected, parseBookBanners(forDbText(bomCrlf.byteInputStream().bufferedReader().readLines())))
    }

    @Test
    fun `a protection row whose book is missing fails`() {
        db().use {
            val error = assertFailsWith<IllegalStateException> {
                applyBookNotices(it, BookNoticeRows(emptyList(), listOf(BookNoticeRow("KSK", "אין כזה", 1))), logger)
            }
            assertContains(error.message.orEmpty(), "KSK / אין כזה")
        }
    }

    @Test
    fun `an archive without a partial list, or with an empty one, marks no book`() {
        val required = mapOf(
            BOOK_BANNERS_FILE to resourceLines("book_banners.csv"),
            BOOK_PROTECTION_FILE to resourceLines("book_protection.csv"),
        )
        fun load(partial: List<String>?) =
            loadBookNoticeRows(logger, mapOf(PARTIAL_BOOKS_FILE to partial)::get) { requiredForDbFile(required, it) }.partials

        assertEquals(emptyList(), load(null))
        assertEquals(emptyList(), load(emptyList()))
        assertEquals(emptyList(), load(listOf(PARTIAL_HEADER)))
        assertEquals(listOf(BookNoticeRow("KSK", "קסק א", Unit)), load(listOf(PARTIAL_HEADER, "\"KSK\",\"קסק א\"")))
        db().use {
            assertEquals(0, applyBookNotices(it, partials(), logger).partials)
            assertEquals(emptyList(), rows(it, "SELECT * FROM book_partial"))
        }
    }

    @Test
    fun `malformed partial rows fail and quote the row`() {
        fun failure(vararg lines: String) = assertFailsWith<IllegalArgumentException> {
            parsePartialBooks((listOf(PARTIAL_HEADER) + lines).joinToString("\n"))
        }.message.orEmpty()

        assertContains(failure("\"KSK\",\"\""), "partial_books.csv record 2 names no book")
        assertContains(failure("\"KSK\",\" \""), "[KSK,  ]")
        assertContains(failure("\"\",\"קסק א\""), "record 2 is malformed: [, קסק א]")
        assertContains(failure("\"KSK\",\"קסק א\",\"1\""), "record 2 is malformed: [KSK, קסק א, 1]")
        assertContains(
            failure("\"KSK\",\"קסק א\"", "\"KSK\",\"קסק ב\"", "\"KSK\",\"קסק א\""),
            "partial_books.csv record 4 repeats source 'KSK' book 'קסק א'",
        )
        assertFailsWith<IllegalArgumentException> { parsePartialBooks("\"bookName\",\"sourceName\"\n") }
    }

    @Test
    fun `partial rows mark their own books, and a removed row unmarks its book on a rerun`() {
        db().use {
            // The same title in another source is a different book.
            it.createStatement().use { st -> st.execute("INSERT INTO book (id, title, sourceId) VALUES (5, 'ספר ב', 2)") }
            assertEquals(2, applyBookNotices(it, partials("KSK" to "קסק א", "Wiki" to "ספר ב"), logger).partials)
            assertEquals(listOf(listOf<Any?>(2), listOf<Any?>(3)), rows(it, "SELECT bookId FROM book_partial ORDER BY bookId"))
            applyBookNotices(it, partials("KSK" to "קסק א"), logger)
            assertEquals(listOf(listOf<Any?>(3)), rows(it, "SELECT bookId FROM book_partial"))
            applyBookNotices(it, partials(), logger)
            assertEquals(emptyList(), rows(it, "SELECT * FROM book_partial"))
        }
    }

    @Test
    fun `a partial row that does not name exactly one book fails the build and only warns at the ForDB gate`() {
        val input = partials("KSK" to "אין כזה", "Private" to "קסק א", "Wiki" to "קסק א", "KSK" to "כפול", "KSK" to "קסק ב")
        val unmatched = listOf("KSK / אין כזה (0 books)", "Private / קסק א (0 books)", "Wiki / קסק א (0 books)", "KSK / כפול (2 books)")
        db().use {
            it.createStatement().use { st -> st.execute("INSERT INTO book (id, title, sourceId) VALUES (5, 'כפול', 2), (6, 'כפול', 2)") }
            val error = assertFailsWith<IllegalStateException> { applyBookNotices(it, input, logger) }
            assertContains(error.message.orEmpty(), PARTIAL_BOOKS_FILE)
            for (row in unmatched) assertContains(error.message.orEmpty(), row)

            val result = applyBookNotices(it, input, logger, strict = false)
            assertEquals(unmatched, result.unmatchedPartials)
            assertEquals(listOf(listOf<Any?>(4)), rows(it, "SELECT bookId FROM book_partial"))
        }
    }

    @Test
    fun `a partial row must use the current title of a renamed book`() {
        db().use {
            it.createStatement().use { st -> st.execute("UPDATE book SET title = 'שו״ת א', heRef = 'שות א' WHERE id = 1") }
            val error = assertFailsWith<IllegalStateException> {
                applyBookNotices(it, partials("Wiki" to "שות א"), logger, strict = false, checkRestoredQuoteTitles = true)
            }
            assertContains(error.message.orEmpty(), "partial_books.csv (Wiki)")
            assertContains(error.message.orEmpty(), "'שות א' → 'שו״ת א'")
            assertEquals(
                1, applyBookNotices(it, partials("Wiki" to "שו״ת א"), logger, checkRestoredQuoteTitles = true).partials,
            )
        }
    }

    private fun partials(vararg books: Pair<String, String>) =
        BookNoticeRows(emptyList(), emptyList(), books.map { (source, book) -> BookNoticeRow(source, book, Unit) })

    private fun db(): Connection {
        System.setProperty(GeneratorReport.DIR_PROPERTY, tmp.newFolder().absolutePath)
        val conn = DriverManager.getConnection("jdbc:sqlite:${tmp.newFolder().toPath().resolve("s.db")}")
        conn.createStatement().use { st ->
            st.execute("CREATE TABLE source (id INTEGER PRIMARY KEY NOT NULL, name TEXT NOT NULL UNIQUE)")
            st.execute("CREATE TABLE book (id INTEGER PRIMARY KEY NOT NULL, title TEXT NOT NULL, sourceId INTEGER NOT NULL, heRef TEXT)")
            st.execute("INSERT INTO source VALUES (1, 'Wiki'), (2, 'KSK')")
            st.execute("INSERT INTO book (id, title, sourceId) VALUES (1, 'ספר א', 1), (2, 'ספר ב', 1), (3, 'קסק א', 2), (4, 'קסק ב', 2)")
        }
        return conn
    }

    private fun rows(conn: Connection, sql: String): List<List<Any?>> = conn.createStatement().use { st ->
        st.executeQuery(sql).use { rs ->
            val n = rs.metaData.columnCount
            buildList { while (rs.next()) add((1..n).map { rs.getObject(it) }) }
        }
    }

    private companion object {
        const val PARTIAL_HEADER = "\"sourceName\",\"bookName\""
    }
}
