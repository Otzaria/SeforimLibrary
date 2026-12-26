package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.db.BookUnlisted
import java.sql.Connection

/**
 * Optional ForDB list of the books with `book.unlisted` > 0, from any source: display title, final
 * category path, and 1 to keep the book in the full-text search or 0 to take it out of it too.
 */
internal const val UNLISTED_BOOKS_FILE = "unlisted_books.csv"

/** Parses [UNLISTED_BOOKS_FILE]; [BookPathFlag.flag] is its `search` column. */
internal fun parseUnlistedBooks(lines: List<String>): List<BookPathFlag> =
    parseBookPathFlags(UNLISTED_BOOKS_FILE, "search", lines)

/** Resolves [rows] to `book.unlisted` by book id, before this stage writes anything. */
internal fun planUnlistedBooks(
    conn: Connection,
    rows: List<BookPathFlag>,
    retitledBooks: List<RetitledBook>,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean = false,
): Map<Long, Int> =
    resolveBookPathFlags(
        conn, UNLISTED_BOOKS_FILE, "fordb-unlisted-unmatched", rows, retitledBooks, logger, checkRestoredQuoteTitles,
    ).flagByBook.mapValues { (_, search) -> if (search) BookUnlisted.SEARCHABLE else BookUnlisted.NOT_SEARCHABLE }

/** Rewrites `book.unlisted` for the whole DB, so a removed row lists its book again; returns the number of unlisted books. */
internal fun applyUnlistedBooks(conn: Connection, unlistedByBook: Map<Long, Int>, logger: Logger): Int {
    BookUnlisted.ensureColumn(conn)
    val ownsTransaction = conn.autoCommit
    if (ownsTransaction) conn.autoCommit = false
    try {
        conn.createStatement().use { it.executeUpdate("UPDATE book SET unlisted = 0 WHERE unlisted <> 0") }
        conn.prepareStatement("UPDATE book SET unlisted = ? WHERE id = ?").use { ps ->
            for ((id, unlisted) in unlistedByBook) {
                ps.setInt(1, unlisted)
                ps.setLong(2, id)
                ps.addBatch()
            }
            ps.executeBatch()
        }
        if (ownsTransaction) conn.commit()
    } catch (failure: Throwable) {
        if (ownsTransaction) runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        if (ownsTransaction) conn.autoCommit = true
    }
    val notSearchable = unlistedByBook.values.count { it == BookUnlisted.NOT_SEARCHABLE }
    logger.i { "unlisted: ${unlistedByBook.size} book(s) out of the library tree, $notSearchable of them out of the search too" }
    return unlistedByBook.size
}
