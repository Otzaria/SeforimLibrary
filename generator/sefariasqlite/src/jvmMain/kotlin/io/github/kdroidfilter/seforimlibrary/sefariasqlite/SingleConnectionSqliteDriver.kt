package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.Query
import app.cash.sqldelight.driver.jdbc.ConnectionManager
import app.cash.sqldelight.driver.jdbc.JdbcDriver
import java.sql.Connection
import java.sql.DriverManager

/**
 * One connection for the whole import, as JdbcSqliteDriver keeps for `:memory:`.
 * For a file URL it opens and closes a connection per statement or transaction,
 * which also discards every per-connection PRAGMA and the page cache.
 */
internal class SingleConnectionSqliteDriver(url: String) : JdbcDriver() {
    private val connection: Connection = DriverManager.getConnection(url)
    private val listeners = LinkedHashMap<String, MutableSet<Query.Listener>>()

    override var transaction: ConnectionManager.Transaction? = null

    override fun getConnection(): Connection = connection

    override fun closeConnection(connection: Connection) = Unit

    override fun close() = connection.close()

    override fun Connection.beginTransaction() = execute("BEGIN TRANSACTION")

    override fun Connection.endTransaction() = execute("END TRANSACTION")

    override fun Connection.rollbackTransaction() = execute("ROLLBACK TRANSACTION")

    private fun Connection.execute(sql: String) {
        prepareStatement(sql).use { it.execute() }
    }

    override fun addListener(vararg queryKeys: String, listener: Query.Listener) {
        synchronized(listeners) { queryKeys.forEach { listeners.getOrPut(it) { LinkedHashSet() }.add(listener) } }
    }

    override fun removeListener(vararg queryKeys: String, listener: Query.Listener) {
        synchronized(listeners) { queryKeys.forEach { listeners[it]?.remove(listener) } }
    }

    override fun notifyListeners(vararg queryKeys: String) {
        val toNotify = synchronized(listeners) { queryKeys.flatMapTo(LinkedHashSet()) { listeners[it].orEmpty() } }
        toNotify.forEach(Query.Listener::queryResultsChanged)
    }
}
