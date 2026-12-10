package io.github.kdroidfilter.seforimlibrary.common.fordb

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.CategoryLabels
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager

/** Shared display-title rule filename within the pinned ForDB archive. */
const val BOOK_RENAMES_FILE = "book_renames.csv"

/** Existing ForDB old,new rules; no source filters or canonical-key rewriting. */
fun parseBookTitleRenames(lines: List<String>): List<Pair<String, String>> =
    parseRequiredCsvRows(lines, BOOK_RENAMES_FILE, minFields = 2).map { it[0] to it[1] }

/** Required single-line CSV fields, preserved verbatim for exact database matching. */
fun parseRequiredCsvRows(lines: List<String>, sourceName: String, minFields: Int): List<List<String>> =
    lines.mapIndexedNotNull { index, line ->
        val fields = parseForDbCsvLine(line)
        if (fields.all { it.isBlank() }) return@mapIndexedNotNull null
        require(fields.size >= minFields && fields.take(minFields).none { it.isBlank() }) {
            "$sourceName row ${index + 1} is malformed: $line"
        }
        fields
    }

/** The existing ForDB single-line CSV syntax, including quoted commas and escaped quotes. */
fun parseForDbCsvLine(line: String): List<String> {
    val result = mutableListOf<String>()
    val sb = StringBuilder()
    var inQuotes = false
    var i = 0
    while (i < line.length) {
        val c = line[i]
        if (inQuotes) {
            if (c == '"') {
                if (i + 1 < line.length && line[i + 1] == '"') {
                    sb.append('"')
                    i++
                } else {
                    inQuotes = false
                }
            } else {
                sb.append(c)
            }
        } else {
            when (c) {
                '"' -> if (sb.isEmpty()) inQuotes = true else sb.append(c)
                ',' -> {
                    result += sb.toString()
                    sb.setLength(0)
                }
                else -> sb.append(c)
            }
        }
        i++
    }
    result += sb.toString()
    return result
}


/**
 * Renames one exact display title, retaining its id, canonical refs and all other columns.
 * [departingTitles]: books the next build drops, which a rule's former title need not follow.
 */
fun renameBookTitle(
    conn: Connection,
    oldTitle: String,
    newTitle: String,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean = false,
    departingTitles: Set<String> = emptySet(),
): Int = applyBookTitleRename(conn, oldTitle, newTitle, logger, checkRestoredQuoteTitles, departingTitles).changed

private data class BookTitleRenameResult(val bookIds: List<Long>, val changed: Int)

private fun applyBookTitleRename(
    conn: Connection,
    oldTitle: String,
    newTitle: String,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean,
    departingTitles: Set<String> = emptySet(),
): BookTitleRenameResult {
    val ids = findBookIdsByTitle(conn, oldTitle)
    if (ids.isEmpty()) {
        val alreadyRenamed = findBookIdsByTitle(conn, newTitle)
        if (alreadyRenamed.isNotEmpty()) {
            require(alreadyRenamed.size == 1) {
                "Book rename '$oldTitle' -> '$newTitle': target title matched ${alreadyRenamed.size} books"
            }
            logger.i { "Book rename '$oldTitle' -> '$newTitle' already applied (${alreadyRenamed.size} row(s))" }
            return BookTitleRenameResult(alreadyRenamed, changed = 0)
        }
        if (checkRestoredQuoteTitles) {
            val (departing, gainedQuotes) = allBookTitles(conn)
                .filter { it != oldTitle && CategoryLabels.onlyAddsQuoteMarks(it, oldTitle) }
                .partition { it in departingTitles }
            for (title in departing) {
                logger.w { "Book rename '$oldTitle' -> '$newTitle': '$title' leaves with its library file; not the rule's book" }
            }
            check(gainedQuotes.isEmpty()) {
                "Book rename '$oldTitle' -> '$newTitle': the book is now titled ${gainedQuotes.joinToString { "'$it'" }}; " +
                    "update book_renames.csv to that title"
            }
        }
        logger.w { "Book rename: '$oldTitle' not found; no rows changed" }
        return BookTitleRenameResult(emptyList(), changed = 0)
    }
    require(ids.size == 1) {
        "Book rename '$oldTitle' -> '$newTitle' matched ${ids.size} books"
    }
    val occupiedTargets = findBookIdsByTitle(conn, newTitle).filter { it != ids.single() }
    require(occupiedTargets.isEmpty()) {
        "Book rename '$oldTitle' -> '$newTitle': target title already belongs to book id(s) " +
            occupiedTargets.joinToString()
    }
    val n = conn.prepareStatement("UPDATE book SET title = ? WHERE id = ?").use { stmt ->
        stmt.setString(1, newTitle)
        stmt.setLong(2, ids.single())
        stmt.executeUpdate()
    }
    check(n == 1) { "Book ${ids.single()} disappeared during rename '$oldTitle' -> '$newTitle'" }
    logger.i { "Renamed book '$oldTitle' -> '$newTitle' ($n rows)" }
    return BookTitleRenameResult(ids, changed = n)
}

private fun findBookIdsByTitle(conn: Connection, title: String): List<Long> =
    conn.prepareStatement("SELECT id FROM book WHERE title = ?").use { stmt ->
        stmt.setString(1, title)
        stmt.executeQuery().use { rs ->
            buildList {
                while (rs.next()) add(rs.getLong(1))
            }
        }
    }

private fun allBookTitles(conn: Connection): List<String> =
    conn.createStatement().use { st ->
        st.executeQuery("SELECT title FROM book").use { rs -> buildList { while (rs.next()) add(rs.getString(1)) } }
    }


/**
 * Applies display-title rules atomically to a completed database candidate.
 *
 * The early Sefaria/category pass runs before Otzaria books exist. This pass
 * also sees newly appended books, before phase-2 links and downstream ForDB
 * metadata consume the finished titles. The caller publishes DB and allocator
 * together only after this transaction and their normal verification succeed.
 *
 * [reconcileResolvedBooks] runs inside the same transaction after all rules,
 * with each resolved book id once and its final title already stored. Already
 * applied rules are included because preceding import stages may have changed
 * dependent data. A reconciliation failure rolls back the entire pass.
 */
fun renameBookTitlesInDatabase(
    database: Path,
    rules: List<Pair<String, String>>,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean = false,
    reconcileResolvedBooks: (Connection, Set<Long>) -> Unit = { _, _ -> },
): Int {
    check(Files.isRegularFile(database)) { "Book rename candidate does not exist: $database" }
    return DriverManager.getConnection("jdbc:sqlite:$database").use { conn ->
        conn.autoCommit = false
        try {
            val resolvedBookIds = LinkedHashSet<Long>()
            var changed = 0
            for ((oldTitle, newTitle) in rules) {
                val result = applyBookTitleRename(conn, oldTitle, newTitle, logger, checkRestoredQuoteTitles)
                resolvedBookIds += result.bookIds
                changed += result.changed
            }
            if (resolvedBookIds.isNotEmpty()) reconcileResolvedBooks(conn, resolvedBookIds)
            conn.commit()
            logger.i { "Post-append book display titles renamed=$changed" }
            changed
        } catch (failure: Throwable) {
            runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
            throw failure
        }
    }
}
