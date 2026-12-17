package io.github.kdroidfilter.seforimlibrary.common.db

import java.sql.Connection

/**
 * Schema 8 `book.leadsShelf`: 1 when the app lists the book before the subcategories of its
 * category, e.g. "חובות הלבבות" before its "מפרשים" folder (Otzaria/otzaria#6232).
 */
object BookLeadsShelf {
    const val COLUMN: String = "leadsShelf"

    /** The column exactly as Database.sq declares it. */
    const val DEFINITION: String = "$COLUMN INTEGER NOT NULL DEFAULT 0"

    fun hasColumn(conn: Connection): Boolean =
        conn.prepareStatement(
            "SELECT 1 FROM pragma_table_info('book') WHERE name = ? AND upper(type) = 'INTEGER' " +
                "AND \"notnull\" = 1 AND dflt_value = '0'",
        ).use { ps ->
            ps.setString(1, COLUMN)
            ps.executeQuery().use { it.next() }
        }

    private fun hasAnyColumn(conn: Connection): Boolean =
        conn.prepareStatement("SELECT 1 FROM pragma_table_info('book') WHERE name = ?").use { ps ->
            ps.setString(1, COLUMN)
            ps.executeQuery().use { it.next() }
        }

    /** Adds the column to a DB created before it existed (e.g. a released DB being validated). */
    fun ensureColumn(conn: Connection) {
        if (hasColumn(conn)) return
        check(!hasAnyColumn(conn)) { "book.$COLUMN exists but is not $DEFINITION" }
        conn.createStatement().use { it.execute("ALTER TABLE book ADD COLUMN $DEFINITION") }
    }

    /** Removes the column, so a DB stamped as an older schema has exactly that schema's columns. */
    fun dropColumn(conn: Connection): Boolean {
        if (!hasAnyColumn(conn)) return false
        conn.createStatement().use { it.execute("ALTER TABLE book DROP COLUMN $COLUMN") }
        return true
    }
}
