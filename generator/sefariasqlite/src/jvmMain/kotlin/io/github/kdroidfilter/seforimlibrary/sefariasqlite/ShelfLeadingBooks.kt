package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.db.BookLeadsShelf
import java.sql.Connection

/**
 * Optional ForDB overrides of `book.leadsShelf`: display title, final category path (titles
 * joined by `/`), and 1 to force the book before the subcategories or 0 to suppress the rule.
 */
internal const val SHELF_LEADING_BOOKS_FILE = "shelf_leading_books.csv"

internal data class ShelfLeadingBookRow(val name: String, val categoryPath: String, val leads: Boolean)

internal fun parseShelfLeadingBooks(lines: List<String>): List<ShelfLeadingBookRow> =
    parseBookPathFlags(SHELF_LEADING_BOOKS_FILE, "leads", lines).map { ShelfLeadingBookRow(it.name, it.categoryPath, it.flag) }

/** Per direct subcategory S of C: if over half the books under S have a book of C among their transitive bases,
 * every book of C they point to leads, even one with a single commentary there (Otzaria/otzaria#7438). */
internal fun automaticShelfLeaders(
    categoryParents: Map<Long, Long?>,
    bookCategories: Map<Long, Long>,
    declaredBases: Map<Long, Set<Long>>,
): Set<Long> {
    if (declaredBases.isEmpty()) return emptySet()
    val children = HashMap<Long, MutableList<Long>>()
    for ((id, parent) in categoryParents) if (parent != null && parent != id) children.getOrPut(parent) { ArrayList() } += id
    val directBooks = bookCategories.entries.groupBy({ it.value }, { it.key })

    val subtreeBooks = HashMap<Long, List<Long>>()
    fun booksUnder(root: Long): List<Long> {
        subtreeBooks[root]?.let { return it }
        // Iterative and visited-guarded, so a parentId cycle cannot loop.
        val out = ArrayList<Long>()
        val visited = HashSet<Long>()
        val pending = ArrayDeque(listOf(root))
        while (pending.isNotEmpty()) {
            val category = pending.removeLast()
            if (!visited.add(category)) continue
            out += directBooks[category].orEmpty()
            pending.addAll(children[category].orEmpty())
        }
        return out.also { subtreeBooks[root] = it }
    }

    val ancestors = HashMap<Long, Set<Long>>()
    fun basesOf(bookId: Long): Set<Long> = ancestors.getOrPut(bookId) {
        val result = HashSet<Long>()
        val pending = ArrayList(declaredBases[bookId].orEmpty())
        while (pending.isNotEmpty()) {
            val base = pending.removeAt(pending.lastIndex)
            if (base != bookId && result.add(base)) pending.addAll(declaredBases[base].orEmpty())
        }
        result
    }

    val leaders = HashSet<Long>()
    for ((category, shelf) in directBooks) {
        val subcategories = children[category] ?: continue
        val shelfIds = shelf.toHashSet()
        for (sub in subcategories) {
            val books = booksUnder(sub)
            var commentaries = 0
            val bases = HashSet<Long>()
            for (book in books) {
                val shelfBases = basesOf(book).filterTo(HashSet()) { it in shelfIds }
                if (shelfBases.isEmpty()) continue
                commentaries++
                bases += shelfBases
            }
            if (commentaries * 2 > books.size) leaders += bases
        }
    }
    return leaders
}

/** The rows of [SHELF_LEADING_BOOKS_FILE] resolved to book ids, before this stage writes anything. */
internal data class ShelfLeadingOverrides(val leadsByBook: Map<Long, Boolean>, val unmatched: List<String>) {
    companion object {
        val NONE = ShelfLeadingOverrides(emptyMap(), emptyList())
    }
}

internal data class ShelfLeadingResult(
    val automatic: Int,
    val forced: Int,
    val suppressed: Int,
    /** Overrides that agree with the rule: leads=1 on an automatic leader, or leads=0 on another book. */
    val redundant: Int,
    val leading: Int,
    val unmatched: Int,
)

/** Resolves [rows]; a former title fails (see [requireForDbUsesDisplayTitles]), any other unmatched row is skipped. */
internal fun planShelfLeadingOverrides(
    conn: Connection,
    rows: List<ShelfLeadingBookRow>,
    retitledBooks: List<RetitledBook>,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean = false,
): ShelfLeadingOverrides {
    if (rows.isEmpty()) return ShelfLeadingOverrides.NONE
    val tree = readLibraryTree(conn)
    requireForDbUsesDisplayTitles(
        SHELF_LEADING_BOOKS_FILE, rows.map { it.name }, tree.bookTitles.values.toSet(), retitledBooks, checkRestoredQuoteTitles,
    )
    val resolved = resolveBookPathFlags(
        tree, SHELF_LEADING_BOOKS_FILE, "fordb-shelf-leading-unmatched",
        rows.map { BookPathFlag(it.name, it.categoryPath, it.leads) }, logger,
    ) { UnmatchedRow.Skip() }
    return ShelfLeadingOverrides(resolved.flagByBook, resolved.unmatched)
}

/**
 * Rewrites `book.leadsShelf` for the whole DB: [automaticShelfLeaders] plus [overrides].
 * Run after every `book_base_text`, category and title writer; idempotent.
 */
internal fun applyShelfLeadingBooks(conn: Connection, overrides: ShelfLeadingOverrides, logger: Logger): ShelfLeadingResult {
    BookLeadsShelf.ensureColumn(conn)
    val tree = readLibraryTree(conn)
    val bases = HashMap<Long, MutableSet<Long>>()
    conn.createStatement().use { st ->
        st.executeQuery("SELECT bookId, baseBookId FROM book_base_text").use { rs ->
            while (rs.next()) bases.getOrPut(rs.getLong(1)) { HashSet() } += rs.getLong(2)
        }
    }
    val automatic = automaticShelfLeaders(tree.categoryParents, tree.bookCategories, bases)
    val forced = overrides.leadsByBook.filter { (id, leads) -> leads && id !in automatic }.keys
    val suppressed = overrides.leadsByBook.filter { (id, leads) -> !leads && id in automatic }.keys
    val leading = (automatic + forced - suppressed).sorted()

    val ownsTransaction = conn.autoCommit
    if (ownsTransaction) conn.autoCommit = false
    try {
        conn.createStatement().use { it.executeUpdate("UPDATE book SET leadsShelf = 0 WHERE leadsShelf <> 0") }
        conn.prepareStatement("UPDATE book SET leadsShelf = 1 WHERE id = ?").use { ps ->
            for (id in leading) {
                ps.setLong(1, id)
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

    val redundant = overrides.leadsByBook.size - forced.size - suppressed.size
    for (id in leading) {
        val how = if (id in forced) "forced" else "automatic"
        logger.i { "leadsShelf: '${tree.bookTitles[id]}' in '${tree.categoryPaths[tree.bookCategories[id]]}' ($how)" }
    }
    for (id in suppressed.sorted()) {
        logger.i { "leadsShelf: '${tree.bookTitles[id]}' in '${tree.categoryPaths[tree.bookCategories[id]]}' suppressed" }
    }
    logger.i {
        "leadsShelf: ${leading.size} book(s) lead their shelf (automatic=${automatic.size}, forced=${forced.size}, " +
            "suppressed=${suppressed.size}, redundant overrides=$redundant, unmatched rows=${overrides.unmatched.size})"
    }
    return ShelfLeadingResult(automatic.size, forced.size, suppressed.size, redundant, leading.size, overrides.unmatched.size)
}
