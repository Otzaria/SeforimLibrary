package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.db.BookUnlisted
import io.github.kdroidfilter.seforimlibrary.common.ids.CategoryLabels
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import kotlin.io.path.extension
import kotlin.io.path.nameWithoutExtension

/**
 * Optional ForDB list of the books with `book.unlisted` > 0, from any source: display title, final
 * category path, and 1 to keep the book in the full-text search results or 0 to leave it out of them too.
 */
internal const val UNLISTED_BOOKS_FILE = "unlisted_books.csv"

/** Parses [UNLISTED_BOOKS_FILE]; [BookPathFlag.flag] is its `search` column. */
internal fun parseUnlistedBooks(lines: List<String>): List<BookPathFlag> =
    parseBookPathFlags(UNLISTED_BOOKS_FILE, "search", lines)

/** The Otzaria stage may merge a file with this prefix into its base book, which leaves no book to hide. */
private const val COMPANION_NOTES_PREFIX = "הערות על "

/** The library the next build imports, for rows the last released DB cannot confirm yet. */
internal class NextLibrary(
    files: Set<String>,
    private val departingTitles: Set<String>,
    categoryRenames: List<CategoryRename> = emptyList(),
    categoryMoves: List<CategoryMove> = emptyList(),
) {
    private val foldersByBareTitle = libraryBooks(files, emptyList()).groupBy(
        { CategoryLabels.stripQuoteMarks(it.title) },
        { finalShelfPath(it.folder.split('/'), categoryRenames, categoryMoves).joinToString("/") },
    )

    fun files(row: BookPathFlag): Boolean =
        CategoryLabels.comparablePath(row.categoryPath) in foldersByBareTitle[CategoryLabels.stripQuoteMarks(row.name)].orEmpty()

    fun drops(title: String): Boolean = title in departingTitles
}

/** Resolves [rows] to `book.unlisted` by book id, before this stage writes anything; a row that hides nothing fails.
 * An out-of-date row naming one book fails only on the released DB: the build, an hour in, applies it and warns.
 * There a row belongs to a book by exact title: a title differing only in quote marks may be another book, so
 * otzaria-library's validate_fordb_book_names.py checks such a row against the library and Sefaria's live index. */
internal fun planUnlistedBooks(
    conn: Connection,
    rows: List<BookPathFlag>,
    retitledBooks: List<RetitledBook>,
    logger: Logger,
    releasedDb: Boolean = false,
    nextLibrary: NextLibrary? = null,
): Map<Long, Int> {
    if (rows.isEmpty()) return emptyMap()
    val tree = readLibraryTree(conn)
    val idsByTitle = tree.bookTitles.entries.groupBy({ it.value }, { it.key })
    val idsByBareTitle = tree.bookTitles.entries.groupBy({ CategoryLabels.stripQuoteMarks(it.value) }, { it.key })
    val idsByFormerTitle = retitledBooks.groupBy({ it.heRef }, { it.id })

    val sefariaIds = if (releasedDb) sefariaBookIds(conn) else emptySet()

    val resolved = resolveBookPathFlags(tree, UNLISTED_BOOKS_FILE, "fordb-unlisted-unmatched", rows, logger) { row ->
        val named = idsByTitle[row.name] ?: idsByFormerTitle[row.name].orEmpty()
        val books = idsByTitle[row.name] ?: (named + idsByBareTitle[CategoryLabels.stripQuoteMarks(row.name)].orEmpty()).distinct()
        val where = books.joinToString { "'${tree.bookTitles[it]}' in '${tree.pathOf(it)}'" }
        when {
            releasedDb && named.isEmpty() -> UnmatchedRow.Skip(
                "אין עדיין ספר בכותרת הזו במסד שפורסם; ייבדק בבנייה" + if (books.isEmpty()) "" else " (כותרת דומה: $where)",
            )
            releasedDb && named.none { it in sefariaIds } && nextLibrary?.files(row) == true ->
                UnmatchedRow.Skip("הספר הועבר בספרייה; ייבדק בבנייה")
            releasedDb && books.all { nextLibrary?.drops(tree.bookTitles.getValue(it)) == true } ->
                UnmatchedRow.Skip("$where עוזב את הספרייה; ייבדק בבנייה")
            releasedDb -> UnmatchedRow.Fail("יש לעדכן את השורה, הספר נמצא במסד כ-$where")
            books.size == 1 -> UnmatchedRow.Apply(books.single(), "הוחל על $where; יש לעדכן את השורה")
            books.size > 1 -> UnmatchedRow.Fail("כמה ספרים מתאימים: $where")
            row.name.startsWith(COMPANION_NOTES_PREFIX) -> UnmatchedRow.Skip("קובץ ההערות מוזג לספר הבסיס, ואין ספר להסתיר")
            else -> UnmatchedRow.Fail("אין ספר כזה במסד; אם שמו השתנה יש לעדכן את השורה, ואם הוסר יש למחוק אותה")
        }
    }
    return resolved.flagByBook.mapValues { (_, search) -> if (search) BookUnlisted.SEARCHABLE else BookUnlisted.NOT_SEARCHABLE }
}

private fun sefariaBookIds(conn: Connection): Set<Long> =
    conn.prepareStatement("SELECT b.id FROM book b JOIN source s ON s.id = b.sourceId WHERE s.name = ?").use { stmt ->
        stmt.setString(1, SEFARIA_SOURCE_NAME)
        stmt.executeQuery().use { rs -> buildSet { while (rs.next()) add(rs.getLong(1)) } }
    }

/** Every title, without quote marks, a book of this build can carry: Sefaria's plus the library's `.txt` files. */
internal fun buildableBareTitles(
    sefariaTitles: Collection<String>,
    bookRenames: List<Pair<String, String>>,
    otzariaLibraryRoot: Path,
): Set<String> {
    val titles = sefariaTitles.flatMapTo(HashSet(), ::sefariaDisplayTitles)
    Files.walk(otzariaLibraryRoot).use { paths ->
        paths.filter { it.extension == "txt" }.forEach { titles += CategoryLabels.bookTitle(it.nameWithoutExtension) }
    }
    if (PERI_MEGADIM_SOURCE_TITLE in titles) titles += listOf(PERI_MEGADIM_MISHBEZOT_TITLE, PERI_MEGADIM_ESHEL_TITLE)
    // A library title gains its quote marks only at import, so the renames too are matched without them.
    val bareTitles = titles.mapTo(HashSet(), CategoryLabels::stripQuoteMarks)
    for ((old, new) in bookRenames) {
        if (CategoryLabels.stripQuoteMarks(old) in bareTitles) bareTitles += CategoryLabels.stripQuoteMarks(new)
    }
    return bareTitles
}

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
