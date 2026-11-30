package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.ids.CategoryLabels
import java.sql.Connection

/** A book whose title is no longer its heRef: a prefixed display title or a book_renames.csv rename. */
internal data class RetitledBook(
    val id: Long,
    val title: String,
    val heRef: String,
    val splitSourceTitle: String? = null,
)

/** Every [RetitledBook] in the DB, compared trimmed like the ForDB matchers. */
internal fun loadRetitledBooks(conn: Connection): List<RetitledBook> {
    val splitBooks = loadSplitForDbBooks(conn).associateBy { it.id }
    return conn.createStatement().use { st ->
        st.executeQuery(
            "SELECT id, title, heRef FROM book WHERE heRef IS NOT NULL AND trim(title) <> trim(heRef) ORDER BY id",
        ).use { rs ->
            buildList {
                while (rs.next()) {
                    val id = rs.getLong(1)
                    add(RetitledBook(id, rs.getString(2).trim(), rs.getString(3).trim(),
                        splitBooks[id]?.splitSourceTitle))
                }
            }
        }
    }
}

private fun loadSplitForDbBooks(conn: Connection): List<RetitledBook> {
    val split = loadVerifiedPeriMegadimSplit(conn) ?: return emptyList()
    return listOf(
        RetitledBook(split.sourceBookId, PERI_MEGADIM_MISHBEZOT_TITLE, PERI_MEGADIM_SOURCE_TITLE, PERI_MEGADIM_SOURCE_TITLE),
        RetitledBook(split.eshelBookId, PERI_MEGADIM_ESHEL_TITLE, "$PERI_MEGADIM_SOURCE_TITLE, אשל אברהם", PERI_MEGADIM_SOURCE_TITLE),
    )
}

internal fun expandSplitBookMoves(conn: Connection, moves: List<BookMove>): List<BookMove> =
    expandSplitForDbRows(moves, loadSplitForDbBooks(conn), { it.name }) { row, title -> row.copy(name = title) }

/**
 * The immutable ForDB archive may predate a generated split. Inherit its source
 * rows only for a split verified by [loadRetitledBooks]; an explicit part row in
 * the same input wins. Other former titles still go through the normal gate.
 */
internal fun <T> expandSplitForDbRows(
    rows: List<T>,
    retitledBooks: List<RetitledBook>,
    titleOf: (T) -> String,
    withTitle: (T, String) -> T,
): List<T> {
    val partsBySource = retitledBooks.filter { it.splitSourceTitle != null }
        .groupBy({ it.splitSourceTitle!! }, { it.title })
    if (partsBySource.isEmpty()) return rows
    val explicit = rows.map(titleOf).toSet()
    return rows.flatMap { row ->
        val parts = partsBySource[titleOf(row)]
        if (parts == null) listOf(row) else parts.filter { it !in explicit }.map { withTitle(row, it) }
    }
}

internal fun <T> expandSplitForDbValues(values: Map<String, T>, retitledBooks: List<RetitledBook>): Map<String, T> =
    expandSplitForDbRows(values.toList(), retitledBooks, { it.first }) { row, title -> title to row.second }.toMap()

/**
 * Fails when a ForDB [file] names a book only by its former title (its heRef, or the title
 * without the gershayim an Otzaria title gained from its book): that row matches no book, so
 * its data would be silently dropped. A row whose book also has a row under its current title
 * is a stale duplicate and passes.
 */
internal fun requireForDbUsesDisplayTitles(
    file: String,
    rowTitles: Collection<String>,
    bookTitles: Set<String>,
    retitledBooks: List<RetitledBook>,
    checkRestoredQuoteTitles: Boolean = false,
) {
    val titles = rowTitles.toSet()
    val byHeRef = retitledBooks.groupBy({ it.heRef }, { it.title })
    val unmatched = titles.filter { it !in bookTitles }
    val byBareTitle = if (checkRestoredQuoteTitles) bookTitles.groupBy(CategoryLabels::stripQuoteMarks) else emptyMap()
    val stale = unmatched.sorted().flatMap { former ->
        val withGershayim = if (byBareTitle.isEmpty()) emptyList() else {
            byBareTitle[CategoryLabels.stripQuoteMarks(former)].orEmpty()
                .filter { it != former && CategoryLabels.onlyAddsQuoteMarks(it, former) }
        }
        (byHeRef[former].orEmpty() + withGershayim).distinct()
            .filter { it !in titles }.map { "'$former' → '$it'" }
    }
    check(stale.isEmpty()) {
        "$file names ${stale.size} book(s) by their former title, so their rows would match nothing: " +
            "${stale.joinToString()}. Update ForDB to the display titles the generator now writes."
    }
}
