package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** ForDB/book_order.csv and ForDB/category_order.csv: explicit orderIndex of books and categories. */
class BookCategoryOrderTest {

    private val conn: Connection = DriverManager.getConnection("jdbc:sqlite::memory:")
    private val logger = Logger.withTag("test")

    @AfterTest
    fun tearDown() = conn.close()

    @Test
    fun `parses book rows, canonicalizing the category path`() {
        assertEquals(
            listOf(
                BookOrderRow(2, "מדרש רבה, בראשית", "מדרש/מדרש רבה", 1),
                BookOrderRow(3, "ספר", "תנ״ך/ראשונים", 4),
            ),
            parseBookOrder(
                listOf(
                    "name,Category path,orderIndex",
                    "\"מדרש רבה, בראשית\",מדרש/מדרש רבה,1",
                    " ספר ,\"תנ\"\"ך / ראשונים\", 4 ",
                ),
            ),
        )
        assertEquals(emptyList(), parseBookOrder(listOf("name,Category path,orderIndex")))
    }

    @Test
    fun `rejects a malformed or repeated book row`() {
        val header = "name,Category path,orderIndex"
        for (bad in listOf(
            listOf("name,categoryPath,orderIndex", "א,ב,1"),
            listOf("Category path,name,orderIndex", "ב,א,1"),
            listOf(header, "א,ב"),
            listOf(header, "א,ב,1,2"),
            listOf(header, " ,ב,1"),
            listOf(header, "א,ב//ג,1"),
            listOf(header, "א,,1"),
            listOf(header, "א,ב,"),
            listOf(header, "א,ב,1.5"),
            listOf(header, "א,ב,-1"),
            listOf(header, "א,ב,1", "א,ב,2"),
            listOf(header, "א,\"תנ\"\"ך\",1", "א,תנ״ך,2"),
        )) {
            assertFailsWith<IllegalArgumentException>(bad.joinToString(" | ")) { parseBookOrder(bad) }
        }
        // The same title in two categories is two books.
        assertEquals(2, parseBookOrder(listOf(header, "א,ב,1", "א,ג,1")).size)
    }

    @Test
    fun `parses category rows and rejects malformed or repeated ones`() {
        assertEquals(
            listOf(CategoryOrderRow(2, "מדרש/מדרש רבה", 3)),
            parseCategoryOrder(listOf("Category path,orderIndex", "מדרש/מדרש רבה,3")),
        )
        for (bad in listOf(
            listOf("categoryPath,orderIndex", "א,1"),
            listOf("Category path,orderIndex", "א"),
            listOf("Category path,orderIndex", "/א,1"),
            listOf("Category path,orderIndex", "א,x"),
            listOf("Category path,orderIndex", "א/ב,1", " א / ב ,2"),
        )) {
            assertFailsWith<IllegalArgumentException>(bad.joinToString(" | ")) { parseCategoryOrder(bad) }
        }
    }

    /** מדרש (1) → מדרש רבה (2) with three books, אחרונים (3); an unrelated "בראשית" under תנ״ך (4).
     * The rule orders the shelf by Tanach (802, 804, 806) wherever no row names its book. */
    private fun seed() {
        conn.createStatement().use { st ->
            st.executeUpdate(
                "CREATE TABLE category (id INTEGER PRIMARY KEY, parentId INTEGER, title TEXT NOT NULL, " +
                    "orderIndex INTEGER NOT NULL DEFAULT 999)",
            )
            st.executeUpdate(
                "CREATE TABLE book (id INTEGER PRIMARY KEY, categoryId INTEGER NOT NULL, title TEXT NOT NULL, " +
                    "heRef TEXT, orderIndex INTEGER NOT NULL DEFAULT 999)",
            )
            st.executeUpdate(
                "INSERT INTO category (id, parentId, title, orderIndex) VALUES " +
                    "(1, NULL, 'מדרש', 5), (2, 1, 'מדרש רבה', 999), (3, 1, 'אחרונים', 12), (4, NULL, 'תנ\"ך', 1)",
            )
            st.executeUpdate(
                "INSERT INTO book (id, categoryId, title) VALUES " +
                    "(10, 2, 'בראשית רבה'), (11, 2, 'שמות רבה'), (12, 2, 'ויקרא רבה'), (13, 4, 'בראשית רבה')",
            )
        }
    }

    private fun orders(table: String): Map<Long, Int> = conn.createStatement().use { st ->
        st.executeQuery("SELECT id, orderIndex FROM $table").use { rs ->
            buildMap { while (rs.next()) put(rs.getLong(1), rs.getInt(2)) }
        }
    }

    private val bookRows = listOf(
        BookOrderRow(2, "בראשית רבה", "מדרש/מדרש רבה", 1),
        BookOrderRow(3, "שמות רבה", "מדרש/מדרש רבה", 2),
    )

    @Test
    fun `sets the order of the named books and categories only, idempotently`() {
        seed()
        val categoryRows = listOf(CategoryOrderRow(2, "מדרש/מדרש רבה", 7), CategoryOrderRow(3, "תנ״ך", 1))
        val first = applyBookCategoryOrder(conn, bookRows, categoryRows, emptyList(), logger)
        assertEquals(BookCategoryOrderResult(2, 2, 2, 1, emptyList(), 1, 1), first)
        assertEquals(mapOf(10L to 1, 11L to 2, 12L to 806, 13L to 999), orders("book"))
        assertEquals(mapOf(1L to 5, 2L to 7, 3L to 12, 4L to 1), orders("category"))
        assertTrue(conn.autoCommit)

        val rerun = applyBookCategoryOrder(conn, bookRows, categoryRows, emptyList(), logger)
        assertEquals(BookCategoryOrderResult(2, 0, 2, 0, emptyList()), rerun)
    }

    @Test
    fun `an unknown category or a book missing from its category is skipped and the rest applies`() {
        seed()
        val result = applyBookCategoryOrder(
            conn,
            bookRows + listOf(
                BookOrderRow(4, "חדש", "מדרש/מדרש רבה", 3),
                BookOrderRow(5, "בראשית רבה", "מדרש/אחרונים", 3),
                BookOrderRow(6, "בראשית רבה", "חסר", 3),
            ),
            listOf(CategoryOrderRow(2, "מדרש/חסר", 1), CategoryOrderRow(3, "מדרש", 6)),
            emptyList(),
            logger,
        )
        assertEquals(2, result.booksChanged)
        assertEquals(1, result.categoriesChanged)
        assertEquals(4, result.unmatched.size)
        assertTrue(result.unmatched.all { "record" in it }, result.unmatched.toString())
        assertEquals(mapOf(10L to 1, 11L to 2, 12L to 806, 13L to 999), orders("book"))
        assertEquals(6, orders("category").getValue(1L))
    }

    @Test
    fun `an ambiguous category path or book title is skipped, like book_base_texts`() {
        seed()
        conn.createStatement().use { st ->
            st.executeUpdate("INSERT INTO category (id, parentId, title) VALUES (5, 1, 'מדרש רבה ')")
            st.executeUpdate("INSERT INTO book (id, categoryId, title) VALUES (14, 5, 'בראשית רבה')")
            st.executeUpdate("INSERT INTO category (id, parentId, title) VALUES (6, 4, 'תורה')")
            st.executeUpdate(
                "INSERT INTO book (id, categoryId, title) VALUES (20, 6, 'רש\"י'), (21, 6, ' רש\"י')",
            )
        }
        val result = applyBookCategoryOrder(
            conn,
            bookRows + BookOrderRow(4, "רש\"י", "תנ״ך/תורה", 1),
            listOf(CategoryOrderRow(2, "מדרש/מדרש רבה", 7)),
            emptyList(),
            logger,
        )
        assertEquals(0, result.booksChanged + result.categoriesChanged)
        assertEquals(4, result.unmatched.size)
        assertEquals(listOf(10L, 11L, 12L), orders("book").filterValues { it != 999 }.keys.sorted())
        assertEquals(999, orders("category").getValue(2L))
    }

    @Test
    fun `a failure while writing rolls every update back`() {
        seed()
        conn.createStatement().use { st ->
            st.executeUpdate(
                "CREATE TRIGGER fail_book AFTER UPDATE OF orderIndex ON book WHEN NEW.id = 11 " +
                    "BEGIN SELECT RAISE(ABORT, 'boom'); END",
            )
        }
        assertFailsWith<SQLException> {
            val categories = listOf(CategoryOrderRow(2, "מדרש/מדרש רבה", 7))
            applyBookCategoryOrder(conn, bookRows, categories, emptyList(), logger)
        }
        assertTrue(conn.autoCommit)
        assertEquals(999, orders("category").getValue(2L))
        assertEquals(999, orders("book").getValue(10L))
    }

    @Test
    fun `planning resolves rows without writing and application leaves caller transaction open`() {
        seed()
        val plan = planBookCategoryOrder(conn, bookRows, emptyList(), emptyList(), logger)
        assertTrue(orders("book").values.all { it == 999 })
        conn.autoCommit = false
        conn.createStatement().use { it.executeUpdate("UPDATE category SET orderIndex = 42 WHERE id = 1") }
        applyPlannedBookCategoryOrder(conn, plan, logger)
        assertEquals(1, orders("book").getValue(10L))
        assertTrue(!conn.autoCommit)
        conn.rollback()
        assertEquals(5, orders("category").getValue(1L))
        assertEquals(999, orders("book").getValue(10L))
        conn.autoCommit = true
    }

    @Test
    fun `failure inside caller transaction preserves earlier caller writes`() {
        seed()
        conn.autoCommit = false
        conn.createStatement().use { st ->
            st.executeUpdate("UPDATE category SET orderIndex = 42 WHERE id = 1")
            st.executeUpdate(
                "CREATE TRIGGER fail_order AFTER UPDATE OF orderIndex ON book WHEN NEW.id = 11 " +
                    "BEGIN SELECT RAISE(ABORT, 'boom'); END",
            )
        }
        assertFailsWith<SQLException> {
            applyBookCategoryOrder(conn, bookRows, emptyList(), emptyList(), logger)
        }
        assertEquals(42, orders("category").getValue(1L))
        assertEquals(999, orders("book").getValue(10L))
        conn.rollback()
        conn.autoCommit = true
    }

    @Test
    fun `applies on the real schema`() = runBlocking {
        val file = Files.createTempFile("book-order-test", ".db")
        try {
            val driver = JdbcSqliteDriver(url = "jdbc:sqlite:$file")
            SeforimDb.Schema.create(driver)
            val repo = SeforimRepository(file.toString(), driver)
            val source = repo.insertSource("Otzaria")
            val root = repo.insertCategory(Category(0, null, "מדרש", level = 0, order = 3))
            val rabbah = repo.insertCategory(Category(0, root, "מדרש רבה", level = 1))
            val bookId = repo.insertBook(Book(categoryId = rabbah, sourceId = source, title = "בראשית רבה"))
            repo.close()
            DriverManager.getConnection("jdbc:sqlite:$file").use { real ->
                val result = applyBookCategoryOrder(
                    real,
                    listOf(BookOrderRow(2, "בראשית רבה", "מדרש/מדרש רבה", 1)),
                    listOf(CategoryOrderRow(2, "מדרש/מדרש רבה", 2)),
                    emptyList(),
                    logger,
                )
                assertEquals(BookCategoryOrderResult(1, 1, 1, 1, emptyList()), result)
                val (book, category) = real.createStatement().use { st ->
                    st.executeQuery(
                        "SELECT b.orderIndex, c.orderIndex FROM book b JOIN category c ON c.id = b.categoryId " +
                            "WHERE b.id = $bookId",
                    ).use { rs -> rs.next(); rs.getInt(1) to rs.getInt(2) }
                }
                assertEquals(1 to 2, book to category)
            }
        } finally {
            Files.deleteIfExists(file)
        }
    }

    @Test
    fun `a row naming a book by its former title fails before any write`() {
        seed()
        val retitled = listOf(RetitledBook(10, "בראשית רבה", "מדרש רבה, בראשית"))
        assertFailsWith<IllegalStateException> {
            applyBookCategoryOrder(
                conn, listOf(BookOrderRow(2, "מדרש רבה, בראשית", "מדרש/מדרש רבה", 1)), emptyList(), retitled, logger,
            )
        }
        assertEquals(999, orders("book").getValue(10L))
    }
}
