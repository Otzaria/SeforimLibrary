package io.github.kdroidfilter.seforimlibrary.common.db

import java.sql.Connection

/** A `book` column, declared in Database.sq as `INTEGER NOT NULL DEFAULT 0`, that a later schema added. */
abstract class BookIntColumn(val column: String) {
    /** The column exactly as Database.sq declares it. */
    val definition: String = "$column INTEGER NOT NULL DEFAULT 0"

    fun hasColumn(conn: Connection): Boolean =
        conn.prepareStatement(
            "SELECT 1 FROM pragma_table_info('book') WHERE name = ? AND upper(type) = 'INTEGER' " +
                "AND \"notnull\" = 1 AND dflt_value = '0'",
        ).use { ps ->
            ps.setString(1, column)
            ps.executeQuery().use { it.next() }
        }

    private fun hasAnyColumn(conn: Connection): Boolean =
        conn.prepareStatement("SELECT 1 FROM pragma_table_info('book') WHERE name = ?").use { ps ->
            ps.setString(1, column)
            ps.executeQuery().use { it.next() }
        }

    /** Adds the column to a DB created before it existed (e.g. a released DB being validated). */
    fun ensureColumn(conn: Connection) {
        if (hasColumn(conn)) return
        check(!hasAnyColumn(conn)) { "book.$column exists but is not $definition" }
        conn.createStatement().use { it.execute("ALTER TABLE book ADD COLUMN $definition") }
    }

    /** Removes the column, so a DB stamped as an older schema has exactly that schema's columns. */
    fun dropColumn(conn: Connection): Boolean {
        if (!hasAnyColumn(conn)) return false
        conn.createStatement().use { it.execute("ALTER TABLE book DROP COLUMN $column") }
        return true
    }
}
