package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.reports.GeneratorReport
import io.github.kdroidfilter.seforimlibrary.core.text.normalizeCategoryPath
import io.github.kdroidfilter.seforimlibrary.core.text.normalizeCategoryPathSegment
import java.sql.Connection

/** A ForDB row `name,Category path,<0|1>`: display title and final category path (titles joined by `/`). */
internal data class BookPathFlag(val name: String, val categoryPath: String, val flag: Boolean)

/** Parses [file] like book_order.csv; a bad header, width, empty field or segment, value
 * or repeated book (after `"` → `״` and trimming) fails the build. */
internal fun parseBookPathFlags(file: String, flagColumn: String, lines: List<String>): List<BookPathFlag> {
    val header = listOf("name", "Category path", flagColumn)
    val records = parseForDbCsvRecords(lines.joinToString("\n"))
    require(records.firstOrNull() == header) { "$file must start with the header ${header.joinToString(",")}" }
    val seen = HashMap<Pair<String, String>, Int>()
    return records.drop(1).mapIndexed { index, record ->
        val recordNumber = index + 2
        val where = "$file record $recordNumber"
        require(record.size == header.size) { "$where must contain exactly three fields" }
        val name = record[0].trim()
        require(name.isNotEmpty()) { "$where has an empty name" }
        // The canonical form getAllCategoryDescriptionRows gives a path, as BookCategoryOrder parses it.
        val segments = record[1].trim().split('/').map(::normalizeCategoryPathSegment)
        require(segments.none { it.isEmpty() }) { "$where has an empty category-path segment: '${record[1]}'" }
        val path = normalizeCategoryPath(segments)
        val flag = when (record[2].trim()) {
            "1" -> true
            "0" -> false
            else -> throw IllegalArgumentException("$where has $flagColumn '${record[2]}'; expected 1 or 0")
        }
        val previous = seen.putIfAbsent(name to path, recordNumber)
        require(previous == null) { "$file records $previous and $recordNumber repeat '$name' in '$path'" }
        BookPathFlag(name, path, flag)
    }
}

internal data class ResolvedBookPathFlags(val flagByBook: Map<Long, Boolean>, val unmatched: List<String>)

/**
 * Resolves each row by exact title and final category path. A row naming a book by its former
 * title fails (see [requireForDbUsesDisplayTitles]); any other unmatched row is skipped.
 */
internal fun resolveBookPathFlags(
    conn: Connection,
    file: String,
    report: String,
    rows: List<BookPathFlag>,
    retitledBooks: List<RetitledBook>,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean,
): ResolvedBookPathFlags {
    if (rows.isEmpty()) return ResolvedBookPathFlags(emptyMap(), emptyList())
    val tree = readLibraryTree(conn)
    requireForDbUsesDisplayTitles(
        file,
        rows.map { it.name },
        tree.bookTitles.values.toSet(),
        retitledBooks,
        checkRestoredQuoteTitles,
    )
    val booksByKey = tree.bookTitles.entries.groupBy(
        { (id, title) -> title to tree.categoryPaths[tree.bookCategories.getValue(id)] },
        { it.key },
    )
    val flagByBook = LinkedHashMap<Long, Boolean>()
    val unmatched = ArrayList<String>()
    for (row in rows) {
        val ids = booksByKey[row.name to row.categoryPath].orEmpty()
        if (ids.size != 1) {
            unmatched += "'${row.name}' in '${row.categoryPath}'" + if (ids.size > 1) " (${ids.size} books)" else ""
            continue
        }
        flagByBook[ids.single()] = row.flag
    }
    if (unmatched.isNotEmpty()) {
        logger.w {
            "$file: ${unmatched.size} row(s) matched no single book (skipped): " + unmatched.take(20).joinToString()
        }
        GeneratorReport.write(report, logger) {
            put("unmatched", unmatched.size.toLong())
            putStrings("rows", unmatched)
        }
    }
    return ResolvedBookPathFlags(flagByBook, unmatched)
}

internal class LibraryTree(
    val categoryParents: Map<Long, Long?>,
    val categoryPaths: Map<Long, String>,
    val bookCategories: Map<Long, Long>,
    val bookTitles: Map<Long, String>,
)

internal fun readLibraryTree(conn: Connection): LibraryTree {
    val parents = LinkedHashMap<Long, Long?>()
    val titles = HashMap<Long, String>()
    conn.createStatement().use { st ->
        st.executeQuery("SELECT id, parentId, title FROM category").use { rs ->
            while (rs.next()) {
                val id = rs.getLong(1)
                parents[id] = rs.getLong(2).takeUnless { rs.wasNull() }
                titles[id] = rs.getString(3)
            }
        }
    }
    val paths = HashMap<Long, String>()
    for (id in parents.keys) {
        val segments = ArrayList<String>()
        val seen = HashSet<Long>()
        var current: Long? = id
        while (current != null) {
            check(seen.add(current)) { "Cycle in category hierarchy at id=$id" }
            segments += normalizeCategoryPathSegment(titles[current] ?: break)
            current = parents[current]
        }
        paths[id] = segments.asReversed().joinToString("/")
    }
    val bookCategories = HashMap<Long, Long>()
    val bookTitles = HashMap<Long, String>()
    conn.createStatement().use { st ->
        st.executeQuery("SELECT id, categoryId, title FROM book").use { rs ->
            while (rs.next()) {
                bookCategories[rs.getLong(1)] = rs.getLong(2)
                bookTitles[rs.getLong(1)] = rs.getString(3).trim()
            }
        }
    }
    return LibraryTree(parents, paths, bookCategories, bookTitles)
}
