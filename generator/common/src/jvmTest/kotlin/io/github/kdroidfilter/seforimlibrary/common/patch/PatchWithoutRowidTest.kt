package io.github.kdroidfilter.seforimlibrary.common.patch

import app.cash.sqldelight.db.QueryResult
import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

/** Tables that store their key once (`WITHOUT ROWID`), and the delta that brings installed copies there. */
class PatchWithoutRowidTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    @Test
    fun `the link side tables and line_alt_toc keep their key once`() {
        val db = path("live.db")
        build(db, schemaDdl())
        connect(db).use { conn -> for (table in TABLES) assertEquals("1", withoutRowid(conn, table), table) }
    }

    @Test
    fun `a delta rebuilds tables that still keep the key twice and applies its rows on top`() {
        val prev = path("prev.db")
        val next = path("next.db")
        val patch = path("patch.db")
        build(prev, schemaDdl().map(::asRowidTable) + ROWS)
        build(next, schemaDdl() + ROWS + CHANGES)
        assertNotEquals(hash(prev), hash(next))

        PatchDbProducer().produce(prev, next, patch, fromVersion = 1, toVersion = 2)
        val target = path("target.db").also { Files.copy(prev, it) }
        connect(target).use { conn ->
            conn.createStatement().use { it.execute("PRAGMA foreign_keys = ON") } // as the app applies it
            PatchApplier().apply(conn, patch)
        }

        assertEquals(hash(next), hash(target))
        assertEquals(schemaOf(next), schemaOf(target))
    }

    @Test
    fun `no rebuild when both sides already keep the key once`() {
        val prev = path("prev.db")
        val next = path("next.db")
        val patch = path("patch.db")
        build(prev, schemaDdl() + ROWS)
        build(next, schemaDdl() + ROWS + CHANGES)

        PatchDbProducer().produce(prev, next, patch, fromVersion = 1, toVersion = 2)

        connect(patch).use { assertEquals(emptyList(), strings(it, "SELECT sql FROM migrations")) }
    }

    private fun asRowidTable(ddl: String): String =
        if (TABLES.any { Regex("^CREATE TABLE $it\\b").containsMatchIn(ddl) }) ddl.replace("WITHOUT ROWID", "") else ddl

    /** The live schema's DDL, in creation order. */
    private fun schemaDdl(): List<String> {
        val driver = JdbcSqliteDriver(JdbcSqliteDriver.IN_MEMORY)
        try {
            SeforimDb.Schema.create(driver)
            return driver.executeQuery(
                identifier = null,
                sql = "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY rowid",
                mapper = { cursor ->
                    QueryResult.Value(buildList { while (cursor.next().value) add(cursor.getString(0)!!) })
                },
                parameters = 0,
            ).value
        } finally {
            driver.close()
        }
    }

    private fun build(path: Path, statements: List<String>) = connect(path).use { conn ->
        conn.createStatement().use { st -> statements.forEach { st.executeUpdate(it) } }
    }

    private fun schemaOf(path: Path): List<String> = connect(path).use {
        strings(it, "SELECT name || ': ' || coalesce(sql, '') FROM sqlite_master ORDER BY name")
    }

    private fun withoutRowid(conn: Connection, table: String): String =
        strings(conn, "SELECT wr FROM pragma_table_list('$table')").single()

    private fun strings(conn: Connection, sql: String): List<String> = conn.createStatement().use { st ->
        st.executeQuery(sql).use { rs -> buildList { while (rs.next()) add(rs.getString(1)) } }
    }

    private fun hash(path: Path): String =
        connect(path).use { LogicalContentHasher.forSchemaVersion(CURRENT_DB_SCHEMA_VERSION).compute(it) }

    private fun connect(path: Path): Connection = DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}")

    private fun path(name: String): Path = tmp.newFolder().toPath().resolve(name)

    private companion object {
        val TABLES = listOf("link_anchor", "link_range", "link_coverage", "line_alt_toc")

        val ROWS = listOf(
            "INSERT INTO line(id, bookId, lineIndex, content) VALUES (1,1,0,''), (2,1,1,''), (3,1,2,''), (4,1,3,'')",
            "INSERT INTO link(id, sourceBookId, targetBookId, sourceLineId, targetLineId, targetLineIndex, " +
                "targetBookOrderIndex, connectionTypeId) VALUES (1,1,1,1,2,1,0,1), (2,1,1,2,2,1,0,1), (3,1,1,3,1,0,0,1)",
            "INSERT INTO alt_toc_structure(id, bookId, key) VALUES (1,1,'Parasha')",
            "INSERT INTO alt_toc_entry(id, structureId, textId, level, lineId) VALUES (1,1,1,0,1), (2,1,1,0,3)",
            // Not in key order, as the build writes them.
            "INSERT INTO link_anchor VALUES (2,1,0,3,'ב'), (1,0,9,12,NULL), (1,0,5,NULL,'א')",
            "INSERT INTO link_range VALUES (2,1,3,2), (1,0,2,1)",
            "INSERT INTO link_coverage VALUES (3,2,1), (2,1,0)",
            "INSERT INTO line_alt_toc VALUES (3,1,2), (1,1,1), (2,1,1)",
        )

        val CHANGES = listOf(
            "UPDATE link_anchor SET label = 'ג' WHERE linkId = 1 AND charStart = 5",
            "INSERT INTO link_range VALUES (3,0,4,3)",
            "DELETE FROM link_coverage WHERE linkId = 2",
            "UPDATE line_alt_toc SET altTocEntryId = 2 WHERE lineId = 2",
        )
    }
}
