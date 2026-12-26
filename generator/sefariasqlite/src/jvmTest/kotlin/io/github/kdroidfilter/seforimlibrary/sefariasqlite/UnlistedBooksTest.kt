package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.db.BookUnlisted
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
                listOf(header, "הערות על בראשית,מפרשים/הערות,1", "ביאור,מפרשים/הערות,0", "ביאור,מפרשים,1", "חסר,מפרשים,1"),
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
    fun `a row naming a book by its former title fails before any write`() {
        seed()
        connection().use { conn ->
            assertFailsWith<IllegalStateException> {
                planUnlistedBooks(
                    conn, listOf(BookPathFlag("ביאור ישן", "מפרשים/הערות", true)),
                    listOf(RetitledBook(2, "ביאור", "ביאור ישן")), logger,
                )
            }
        }
    }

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
