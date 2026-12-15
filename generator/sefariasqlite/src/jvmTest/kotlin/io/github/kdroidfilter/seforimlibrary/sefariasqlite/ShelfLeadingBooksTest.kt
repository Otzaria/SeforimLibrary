package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.db.BookLeadsShelf
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** book.leadsShelf: base books listed before their commentary folder (Otzaria/otzaria#6232). */
class ShelfLeadingBooksTest {

    private val dbFile = Files.createTempFile("shelf-leading-test", ".db")
    private val logger = Logger.withTag("test")

    @AfterTest
    fun tearDown() {
        Files.deleteIfExists(dbFile)
    }

    @Test
    fun `parses the three columns and rejects malformed rows`() {
        val header = "name,Category path,leads"
        assertEquals(
            listOf(
                ShelfLeadingBookRow("חובות הלבבות", "מחשבת ישראל/מוסר", true),
                ShelfLeadingBookRow("מסילת ישרים", "מחשבת ישראל/מוסר", false),
            ),
            parseShelfLeadingBooks(
                listOf(header, "\"חובות הלבבות\",\"מחשבת ישראל/מוסר\",1", "מסילת ישרים,מחשבת ישראל/מוסר,0"),
            ),
        )
        assertEquals(emptyList(), parseShelfLeadingBooks(listOf(header)))
        // Lenient like book_order.csv: trimmed name and segments, `"` read as `״`.
        assertEquals(
            listOf(ShelfLeadingBookRow("ספר יצירה נוסח הגר\"א", "קבלה/פירושי רמ״ק", true)),
            parseShelfLeadingBooks(listOf(header, "\" ספר יצירה נוסח הגר\"\"א \",\" קבלה / פירושי רמ\"\"ק \",1")),
        )
        for (bad in listOf(
            listOf("name,categoryPath,leads", "א,ב,1"),
            listOf("name,Category path", "א,ב"),
            listOf(header, "א,ב"),
            listOf(header, "א,ב,1,2"),
            listOf(header, "\"\",ב,1"),
            listOf(header, "א,\"\",1"),
            listOf(header, "א,\" \",1"),
            listOf(header, "א,ב,2"),
            listOf(header, "א,ב,"),
            listOf(header, "א,/ב,1"),
            listOf(header, "א,ב//ג,1"),
            listOf(header, "א,ב/,1"),
            listOf(header, "א,ב,1", "א,ב,0"),
            listOf(header, "א,\"ב\"\"ג/ד\",1", " א ,\"ב״ג / ד\",0"),
        )) {
            assertFailsWith<IllegalArgumentException>(bad.joinToString(" | ")) { parseShelfLeadingBooks(bad) }
        }
    }

    @Test
    fun `a base book leads when more than half of a direct subcategory comments on it`() {
        // 1 מוסר: חובות הלבבות (100), 2 מפרשים: 201 (on 100), 202 (on 201), 203 (none)
        // 3 קדומים: 301 (none); 4 נושאים under 1 with nested 5: one of two books on 100.
        val parents = mapOf(1L to null, 2L to 1L, 3L to 1L, 4L to 1L, 5L to 4L)
        val books = mapOf(100L to 1L, 101L to 1L, 201L to 2L, 202L to 2L, 203L to 2L, 301L to 3L, 501L to 5L, 502L to 5L)
        val bases = mapOf(201L to setOf(100L), 202L to setOf(201L), 501L to setOf(100L))
        assertEquals(setOf(100L), automaticShelfLeaders(parents, books, bases))

        // Exactly half is not more than half.
        assertEquals(emptySet(), automaticShelfLeaders(parents, books, mapOf(501L to setOf(100L))))
        // Nested: the folder counts every book under it.
        assertEquals(setOf(101L), automaticShelfLeaders(parents, books, mapOf(501L to setOf(101L), 502L to setOf(101L))))
        // A base outside the shelf, or no relations at all, changes nothing.
        assertEquals(emptySet(), automaticShelfLeaders(parents, books + (900L to 3L), mapOf(201L to setOf(900L), 202L to setOf(900L))))
        assertEquals(emptySet(), automaticShelfLeaders(parents, books, emptyMap()))
    }

    @Test
    fun `the pure rule survives base and parent cycles`() {
        // Only the rule itself: readLibraryTree rejects a category cycle before the rule runs.
        val parents = mapOf(1L to null, 2L to 1L, 7L to 8L, 8L to 7L, 9L to 9L)
        val books = mapOf(100L to 1L, 201L to 2L, 701L to 7L)
        val bases = mapOf(201L to setOf(202L, 201L), 202L to setOf(201L, 100L), 100L to setOf(100L), 701L to setOf(701L))
        assertEquals(setOf(100L), automaticShelfLeaders(parents, books, bases))
    }

    @Test
    fun `writes the rule and the overrides, idempotently, and adds the column to an older DB`() {
        seed()
        connection().use { conn ->
            conn.createStatement().use { it.execute("ALTER TABLE book DROP COLUMN leadsShelf") }
            val rows = listOf(
                ShelfLeadingBookRow("שערי תשובה", "מחשבת ישראל/מוסר", true),
                ShelfLeadingBookRow("חובות הלבבות", "מחשבת ישראל/מוסר", false),
                ShelfLeadingBookRow("מסילת ישרים", "מחשבת ישראל/מוסר", true),
                ShelfLeadingBookRow("אורחות צדיקים", "מחשבת ישראל/מוסר", true),
                ShelfLeadingBookRow("שערי תשובה", "מחשבת ישראל", true),
            )
            val overrides = planShelfLeadingOverrides(conn, rows, emptyList(), logger)
            assertEquals(2, overrides.unmatched.size)
            // מסילת ישרים=1 already leads by the rule: kept and counted as redundant.
            assertEquals(
                ShelfLeadingResult(automatic = 2, forced = 1, suppressed = 1, redundant = 1, leading = 2, unmatched = 2),
                applyShelfLeadingBooks(conn, overrides, logger),
            )
            assertTrue(BookLeadsShelf.hasColumn(conn))
            assertEquals(listOf("מסילת ישרים", "שערי תשובה"), leaders(conn))

            assertEquals(ShelfLeadingResult(2, 1, 1, 1, 2, 2), applyShelfLeadingBooks(conn, overrides, logger))
            assertEquals(listOf("מסילת ישרים", "שערי תשובה"), leaders(conn))

            // Without overrides the rule alone decides, and stale values are cleared.
            applyShelfLeadingBooks(conn, ShelfLeadingOverrides.NONE, logger)
            assertEquals(listOf("חובות הלבבות", "מסילת ישרים"), leaders(conn))
        }
    }

    @Test
    fun `a row naming a book by its former title fails before any write`() {
        seed()
        connection().use { conn ->
            val retitled = listOf(RetitledBook(100, "חובות הלבבות", "חובת הלבבות"))
            assertFailsWith<IllegalStateException> {
                planShelfLeadingOverrides(conn, listOf(ShelfLeadingBookRow("חובת הלבבות", "מחשבת ישראל/מוסר", true)), retitled, logger)
            }
            assertEquals(emptyList(), leaders(conn))
        }
    }

    @Test
    fun `the column is not touched when the DB has it with another type`() {
        seed()
        connection().use { conn ->
            conn.createStatement().use {
                it.execute("ALTER TABLE book DROP COLUMN leadsShelf")
                it.execute("ALTER TABLE book ADD COLUMN leadsShelf TEXT")
            }
            assertFalse(BookLeadsShelf.hasColumn(conn))
            assertFailsWith<IllegalStateException> { applyShelfLeadingBooks(conn, ShelfLeadingOverrides.NONE, logger) }
        }
    }

    private fun connection(): Connection = DriverManager.getConnection("jdbc:sqlite:$dbFile")

    // מוסר: 100, 101, 102. מפרשים: two books on 100, one on 101 (both lead);
    // מפרשי מסילה: on 101, one of them through a super-commentary.
    private fun seed() {
        JdbcSqliteDriver("jdbc:sqlite:$dbFile").use { SeforimDb.Schema.create(it) }
        connection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("INSERT INTO source(id, name) VALUES (1, 'Sefaria')")
                st.execute(
                    "INSERT INTO category(id, parentId, title) VALUES (1, NULL, 'מחשבת ישראל'), (2, 1, 'מוסר'), " +
                        "(3, 2, 'מפרשים'), (4, 2, 'מפרשי מסילה')",
                )
                st.execute(
                    "INSERT INTO book(id, categoryId, sourceId, title) VALUES " +
                        "(100, 2, 1, 'חובות הלבבות'), (101, 2, 1, 'מסילת ישרים'), (102, 2, 1, 'שערי תשובה'), " +
                        "(301, 3, 1, 'טוב הלבנון'), (302, 3, 1, 'מרפא לנפש'), (303, 3, 1, 'פירוש על מסילה'), " +
                        "(401, 4, 1, 'ביאור'), (402, 4, 1, 'הערות על ביאור')",
                )
                st.execute(
                    "INSERT INTO book_base_text(bookId, baseBookId) VALUES (301, 100), (302, 100), (303, 101), " +
                        "(401, 101), (402, 401)",
                )
            }
        }
    }

    private fun leaders(conn: Connection): List<String> = conn.createStatement().use { st ->
        st.executeQuery("SELECT title FROM book WHERE leadsShelf = 1 ORDER BY title").use { rs ->
            buildList { while (rs.next()) add(rs.getString(1)) }
        }
    }
}
