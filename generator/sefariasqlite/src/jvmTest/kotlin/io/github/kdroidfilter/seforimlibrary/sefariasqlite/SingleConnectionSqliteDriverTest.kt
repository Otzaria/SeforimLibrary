package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.TransacterImpl
import app.cash.sqldelight.db.QueryResult
import app.cash.sqldelight.db.SqlDriver
import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.db.SEFORIM_DB_PAGE_SIZE_PRAGMA
import io.github.kdroidfilter.seforimlibrary.dao.repository.SingleConnectionSqliteDriver
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals

class SingleConnectionSqliteDriverTest {
    private fun SqlDriver.long(sql: String): Long =
        executeQuery(null, sql, { c -> QueryResult.Value(if (c.next().value) c.getLong(0)!! else -1L) }, 0).value

    private class Tx(driver: SqlDriver) : TransacterImpl(driver)

    @Test
    fun `per-connection settings hold for the whole file database`() {
        val dir = Files.createTempDirectory("single-connection")
        val url = "jdbc:sqlite:${dir.resolve("a.db")}"
        try {
            SingleConnectionSqliteDriver(url).use { driver ->
                driver.execute(null, SEFORIM_DB_PAGE_SIZE_PRAGMA, 0)
                driver.execute(null, "PRAGMA cache_size = -12345", 0)
                driver.execute(null, "CREATE TABLE t (id INTEGER PRIMARY KEY)", 0)
                assertEquals(-12345L, driver.long("PRAGMA cache_size"))
                assertEquals(16384L, driver.long("PRAGMA page_size"))
            }
            // The per-statement driver reopens the file, losing the same setting.
            JdbcSqliteDriver(url).use { driver ->
                driver.execute(null, "PRAGMA cache_size = -12345", 0)
                assertNotEquals(-12345L, driver.long("PRAGMA cache_size"))
            }
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun `transactions commit and roll back on the shared connection`() {
        val dir = Files.createTempDirectory("single-connection")
        try {
            SingleConnectionSqliteDriver("jdbc:sqlite:${dir.resolve("b.db")}").use { driver ->
                driver.execute(null, "CREATE TABLE t (id INTEGER PRIMARY KEY)", 0)
                val tx = Tx(driver)
                tx.transaction { driver.execute(null, "INSERT INTO t VALUES (1)", 0) }
                assertFailsWith<IllegalStateException> {
                    tx.transaction {
                        driver.execute(null, "INSERT INTO t VALUES (2)", 0)
                        error("abort")
                    }
                }
                assertEquals(1L, driver.long("SELECT count(*) FROM t"))
                assertEquals(1L, driver.long("SELECT max(id) FROM t"))
            }
        } finally {
            dir.toFile().deleteRecursively()
        }
    }
}
