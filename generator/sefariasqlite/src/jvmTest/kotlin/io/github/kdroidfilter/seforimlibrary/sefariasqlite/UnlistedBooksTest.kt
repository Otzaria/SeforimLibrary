package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.db.BookUnlisted
import io.github.kdroidfilter.seforimlibrary.common.ids.CategoryLabels
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** book.unlisted: books kept out of the library tree but used as commentaries. */
class UnlistedBooksTest {
    private val dbFile = Files.createTempFile("unlisted-test", ".db")
    private val logger = Logger.withTag("test")
    private val header = "name,Category path,search"

    @AfterTest
    fun tearDown() {
        Files.deleteIfExists(dbFile)
    }

    @Test
    fun `a header-only file unlists nothing, and a bad value fails`() {
        assertEquals(emptyList(), parseUnlistedBooks(listOf(header)))
        assertEquals(listOf(BookPathFlag("א", "ב/ג", false)), parseUnlistedBooks(listOf(header, "א,ב/ג,0")))
        assertFailsWith<IllegalArgumentException> { parseUnlistedBooks(listOf("name,Category path,leads", "א,ב,1")) }
        assertFailsWith<IllegalArgumentException> { parseUnlistedBooks(listOf(header, "א,ב,2")) }
    }

    @Test
    fun `writes both levels for books of any source, idempotently, and lists a book whose row was removed`() {
        seed()
        connection().use { conn ->
            conn.createStatement().use { it.execute("ALTER TABLE book DROP COLUMN unlisted") }
            val rows = parseUnlistedBooks(
                listOf(header, "הערות על בראשית,מפרשים/הערות,1", "ביאור,מפרשים/הערות,0"),
            )
            val plan = planUnlistedBooks(conn, rows, emptyList(), logger)
            assertEquals(mapOf(1L to 1, 2L to 2), plan)
            repeat(2) {
                assertEquals(2, applyUnlistedBooks(conn, plan, logger))
                assertEquals(mapOf(1L to 1, 2L to 2, 3L to 0), levels(conn))
            }
            assertTrue(BookUnlisted.hasColumn(conn))
            applyUnlistedBooks(conn, mapOf(2L to 1), logger)
            assertEquals(mapOf(1L to 0, 2L to 1, 3L to 0), levels(conn))
        }
    }

    @Test
    fun `the build fails on every row that hides nothing, in one error`() {
        seed()
        connection().use { conn ->
            conn.createStatement().use {
                it.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (4, 1, 1, 'כפול'), (5, 1, 2, 'כפול')")
            }
            val failure = assertFailsWith<IllegalStateException> {
                plan(conn, "ביאור,מפרשים/הערות,0", "חסר,מפרשים,1", "כפול,מפרשים,1", "כפול,מפרשים/הערות,1")
            }.message.orEmpty()
            assertTrue("3 row(s)" in failure, failure)
            assertTrue("'חסר' in 'מפרשים': אין ספר כזה" in failure, failure)
            assertTrue("'כפול' in 'מפרשים' (2 books): כמה ספרים" in failure, failure)
            assertTrue("'כפול' in 'מפרשים/הערות': כמה ספרים" in failure, failure)
            assertTrue("ביאור" !in failure, failure)
        }
    }

    @Test
    fun `the build applies an out-of-date row that can mean only one book`() {
        seed()
        connection().use { conn ->
            assertEquals(mapOf(2L to 1), plan(conn, "ביאור,מדף ישן,1"))
            assertEquals(mapOf(3L to 2), plan(conn, "\"רש\"\"י\",מפרשים,0"))
            assertEquals(mapOf(2L to 1), plan(conn, "ביאור ישן,מפרשים/הערות,1", retitled = listOf(RetitledBook(2, "ביאור", "ביאור ישן"))))
            // The current row wins over a stale one of the same book, in either order.
            assertEquals(mapOf(2L to 2), plan(conn, "ביאור,מדף ישן,1", "ביאור,מפרשים/הערות,0"))
            assertEquals(mapOf(2L to 2), plan(conn, "ביאור,מפרשים/הערות,0", "ביאור,מדף ישן,1"))
        }
    }

    @Test
    fun `a companion-notes file merged into its base book leaves nothing to hide`() {
        seed()
        connection().use { conn -> assertEquals(emptyMap(), plan(conn, "הערות על שמות,מפרשים/הערות,1")) }
    }

    @Test
    fun `the released DB rejects an out-of-date row with the book's title and path`() {
        seed()
        connection().use { conn ->
            for (row in listOf("ביאור,מדף ישן,1", "רש״י,מדף ישן,0")) {
                assertFailsWith<IllegalStateException>(row) { released(conn, row, files = setOf("מפרשים/אחר.txt")) }
            }
            val failure = assertFailsWith<IllegalStateException> { released(conn, "ביאור,מדף ישן,1", files = null) }.message.orEmpty()
            assertTrue("'ביאור' in 'מפרשים/הערות'" in failure, failure)
            assertEquals(mapOf(2L to 1), released(conn, "ביאור,מפרשים/הערות,1", files = null))
        }
    }

    @Test
    fun `the released DB lets through what only the next build can hold`() {
        seed()
        connection().use { conn ->
            // A new library book, a book whose folder moved in the same push, and a new Sefaria book.
            val files = setOf("מפרשים/ספר חדש.txt", "תנך/ביאור.txt")
            assertEquals(emptyMap(), released(conn, "ספר חדש,מפרשים,1", "ביאור,תנ״ך,1", "ספר ספריא חדש,מפרשים,1", files = files))
            assertFailsWith<IllegalStateException> { released(conn, "ביאור,הלכה,1", files = files) }
            // The library copy of a Sefaria book leaves, so its row already carries the Sefaria title.
            assertEquals(emptyMap(), released(conn, "\"רש\"\"י\",תנ״ך,1", files = files, departing = setOf("רש״י")))
        }
    }

    @Test
    fun `on the released DB a title that differs only in quote marks is another book`() {
        seed()
        connection().use { conn ->
            conn.createStatement().use { it.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (4, 2, 2, 'הגר״א')") }
            // 'הגר"א' is a new Sefaria book; the library's 'הגר״א' neither rejects its shelf nor takes its row.
            val files = setOf("מפרשים/הערות/הגרא.txt", "הלכה/רשי.txt")
            for (shelf in listOf("הלכה", "מפרשים/הערות")) {
                assertEquals(mapOf(4L to 1), released(conn, "\"הגר\"\"א\",$shelf,0", "הגר״א,מפרשים/הערות,1", files = files))
            }
            // A published Sefaria book is not excused by the folder of a library book with a similar title.
            assertFailsWith<IllegalStateException> { released(conn, "רש״י,הלכה,1", files = files) }
        }
    }

    @Test
    fun `a former title fails on the released DB`() {
        seed()
        connection().use { conn ->
            val failure = assertFailsWith<IllegalStateException> {
                planUnlistedBooks(
                    conn, parseUnlistedBooks(listOf(header, "ביאור ישן,מפרשים/הערות,1")),
                    listOf(RetitledBook(2, "ביאור", "ביאור ישן")), logger, releasedDb = true,
                )
            }.message.orEmpty()
            assertTrue("'ביאור' in 'מפרשים/הערות'" in failure, failure)
        }
    }

    @Test
    fun `a library folder is compared after the category renames and moves`() {
        val library = NextLibrary(
            setOf("ישן/ספר.txt"), emptySet(),
            listOf(CategoryRename("ישן", "חדש", CategoryMatchMode.Exact)), listOf(CategoryMove("חדש", "הלכה")),
        )
        assertTrue(library.files(BookPathFlag("ספר", "הלכה/חדש", true)))
        assertTrue(!library.files(BookPathFlag("ספר", "ישן", true)))
    }

    @Test
    fun `the early check knows every title a build can give a book`() {
        val library = Files.createTempDirectory("unlisted-library")
        try {
            Files.createDirectories(library.resolve("הלכה"))
            Files.writeString(library.resolve("הלכה/שות אחד.txt"), "")
            Files.writeString(library.resolve("הלכה/סרוק.pdf"), "")
            val titles = buildableBareTitles(
                listOf("הגהות הגר\"א", "חידושי אגדות על ברכות", "ישן", PERI_MEGADIM_SOURCE_TITLE), listOf("ישן" to "חדש", "שו״ת אחד" to "שו״ת אחד (מהדורה)"), library,
            )
            for (title in listOf("הגהות הגר״א", "מהרש\"א - חידושי אגדות על ברכות", "חדש", PERI_MEGADIM_ESHEL_TITLE, "שו״ת אחד", "שו״ת אחד (מהדורה)")) {
                assertTrue(CategoryLabels.stripQuoteMarks(title) in titles, title)
            }
            assertTrue("סרוק" !in titles && "אחר" !in titles)
        } finally {
            library.toFile().deleteRecursively()
        }
    }

    private fun plan(conn: Connection, vararg rows: String, retitled: List<RetitledBook> = emptyList()): Map<Long, Int> =
        planUnlistedBooks(conn, parseUnlistedBooks(listOf(header) + rows), retitled, logger)

    private fun released(
        conn: Connection,
        vararg rows: String,
        files: Set<String>?,
        departing: Set<String> = emptySet(),
    ): Map<Long, Int> = planUnlistedBooks(
        conn, parseUnlistedBooks(listOf(header) + rows), emptyList(), logger,
        releasedDb = true, nextLibrary = files?.let { NextLibrary(it, departing) },
    )

    private fun connection(): Connection = DriverManager.getConnection("jdbc:sqlite:$dbFile")

    private fun seed() {
        JdbcSqliteDriver("jdbc:sqlite:$dbFile").use { SeforimDb.Schema.create(it) }
        connection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("INSERT INTO source(id, name) VALUES (1, 'Sefaria'), (2, 'Otzaria')")
                st.execute("INSERT INTO category(id, parentId, title) VALUES (1, NULL, 'מפרשים'), (2, 1, 'הערות')")
                st.execute(
                    "INSERT INTO book(id, categoryId, sourceId, title) VALUES " +
                        "(1, 2, 1, 'הערות על בראשית'), (2, 2, 2, 'ביאור'), (3, 1, 1, 'רש״י')",
                )
            }
        }
    }

    private fun levels(conn: Connection): Map<Long, Int> = conn.createStatement().use { st ->
        st.executeQuery("SELECT id, unlisted FROM book ORDER BY id").use { rs ->
            buildMap { while (rs.next()) put(rs.getLong(1), rs.getInt(2)) }
        }
    }
}
