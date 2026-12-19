package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.reports.GeneratorReport
import io.github.kdroidfilter.seforimlibrary.core.text.normalizeCategoryPath
import io.github.kdroidfilter.seforimlibrary.core.text.normalizeCategoryPathSegment
import java.sql.Connection

/** book_order.csv (`name,Category path,orderIndex`), category_order.csv (`Category path,orderIndex`): optional;
 * set `orderIndex` over the default 999. A low book value also drives search boost and commentary order. */
internal const val BOOK_ORDER_FILE = "book_order.csv"
internal const val CATEGORY_ORDER_FILE = "category_order.csv"

private val BOOK_ORDER_HEADER = listOf("name", "Category path", "orderIndex")
private val CATEGORY_ORDER_HEADER = listOf("Category path", "orderIndex")

/** One [BOOK_ORDER_FILE] row: the book titled [name] in the category at [categoryPath]. */
internal data class BookOrderRow(val record: Int, val name: String, val categoryPath: String, val orderIndex: Int)

internal data class CategoryOrderRow(val record: Int, val categoryPath: String, val orderIndex: Int)

internal data class BookCategoryOrderResult(
    val bookRows: Int,
    val booksChanged: Int,
    val categoryRows: Int,
    val categoriesChanged: Int,
    val unmatched: List<String>,
    val multipartShelves: Int = 0,
    val multipartBooks: Int = 0,
)

/** Parses [BOOK_ORDER_FILE]; a bad header, width, blank field, number or repeated book fails the build. */
internal fun parseBookOrder(lines: List<String>): List<BookOrderRow> {
    val records = parseOrderRecords(lines, BOOK_ORDER_FILE, BOOK_ORDER_HEADER)
    val firstRecord = HashMap<Pair<String, String>, Int>()
    return records.map { (record, fields) ->
        val where = "$BOOK_ORDER_FILE record $record"
        val name = fields[0].trim()
        require(name.isNotEmpty()) { "$where has an empty name" }
        val row = BookOrderRow(record, name, categoryPathOf(fields[1], where), orderIndexOf(fields[2], where))
        val previous = firstRecord.putIfAbsent(row.name to row.categoryPath, record)
        require(previous == null) {
            "$BOOK_ORDER_FILE records $previous and $record repeat '${row.name}' in '${row.categoryPath}'"
        }
        row
    }
}

/** Parses [CATEGORY_ORDER_FILE]; a bad header, width, path, number or repeated path fails the build. */
internal fun parseCategoryOrder(lines: List<String>): List<CategoryOrderRow> {
    val records = parseOrderRecords(lines, CATEGORY_ORDER_FILE, CATEGORY_ORDER_HEADER)
    val firstRecord = HashMap<String, Int>()
    return records.map { (record, fields) ->
        val where = "$CATEGORY_ORDER_FILE record $record"
        val row = CategoryOrderRow(record, categoryPathOf(fields[0], where), orderIndexOf(fields[1], where))
        val previous = firstRecord.putIfAbsent(row.categoryPath, record)
        require(previous == null) { "$CATEGORY_ORDER_FILE records $previous and $record repeat '${row.categoryPath}'" }
        row
    }
}

private fun parseOrderRecords(lines: List<String>, file: String, header: List<String>): List<Pair<Int, List<String>>> {
    val records = parseForDbCsvRecords(lines.joinToString("\n"))
    require(records.firstOrNull() == header) {
        "$file must start with the header ${header.joinToString(",")}"
    }
    return records.drop(1).mapIndexed { index, fields ->
        val record = index + 2
        require(fields.size == header.size) { "$file record $record must contain exactly ${header.size} fields" }
        record to fields
    }
}

/** The canonical form getAllCategoryDescriptionRows gives a path (trimmed segments, `"` as `״`). */
private fun categoryPathOf(raw: String, where: String): String {
    val segments = raw.trim().split('/').map(::normalizeCategoryPathSegment)
    require(segments.none { it.isEmpty() }) { "$where has an empty category-path segment: '$raw'" }
    return normalizeCategoryPath(segments)
}

private fun orderIndexOf(raw: String, where: String): Int {
    val value = requireNotNull(raw.trim().toIntOrNull()) { "$where has a non-integer orderIndex '$raw'" }
    require(value >= 0) { "$where has a negative orderIndex $value" }
    return value
}

/** Resolves and validates every order override before any metadata is written. */
internal data class BookCategoryOrderPlan(
    val bookRows: Int,
    val categoryRows: Int,
    val unmatched: List<String>,
    val multipart: List<MultipartShelf>,
    val multipartUpdates: List<Pair<Long, Int>>,
    val categoryUpdates: List<Pair<Long, Int>>,
    val bookUpdates: List<Pair<Long, Int>>,
)

/** Sets order in one transaction. Explicit rows override automatic part ordering. */
internal fun applyBookCategoryOrder(
    conn: Connection,
    bookRows: List<BookOrderRow>,
    categoryRows: List<CategoryOrderRow>,
    retitledBooks: List<RetitledBook>,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean = false,
): BookCategoryOrderResult = applyPlannedBookCategoryOrder(
    conn, planBookCategoryOrder(conn, bookRows, categoryRows, retitledBooks, logger, checkRestoredQuoteTitles), logger,
)

/** Plans automatic and explicit ordering, including the former-title gate, without writing to the DB. */
internal fun planBookCategoryOrder(
    conn: Connection,
    bookRows: List<BookOrderRow>,
    categoryRows: List<CategoryOrderRow>,
    retitledBooks: List<RetitledBook>,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean = false,
): BookCategoryOrderPlan {
    val categoryIdsByPath = loadCategoryIdsByPath(conn)
    val books = loadBooks(conn)
    requireForDbUsesDisplayTitles(
        BOOK_ORDER_FILE,
        bookRows.map { it.name },
        books.mapTo(HashSet()) { it.title },
        retitledBooks,
        checkRestoredQuoteTitles,
    )
    val bookIdsByCategoryAndTitle = books.groupBy({ it.categoryId to it.title }, { it.id })

    val unmatched = ArrayList<String>()
    fun categoryId(path: String, where: String): Long? {
        val ids = categoryIdsByPath[path].orEmpty()
        if (ids.size != 1) {
            unmatched += "$where: " + if (ids.isEmpty()) "no category '$path'" else "${ids.size} categories at '$path'"
        }
        return ids.singleOrNull()
    }

    val categoryUpdates = categoryRows.mapNotNull { row ->
        categoryId(row.categoryPath, "$CATEGORY_ORDER_FILE record ${row.record}")?.let { it to row.orderIndex }
    }
    val bookUpdates = bookRows.mapNotNull { row ->
        val where = "$BOOK_ORDER_FILE record ${row.record}"
        val categoryId = categoryId(row.categoryPath, where) ?: return@mapNotNull null
        val ids = bookIdsByCategoryAndTitle[categoryId to row.name].orEmpty()
        if (ids.size != 1) {
            unmatched += "$where: " + if (ids.isEmpty()) {
                "no book '${row.name}' in '${row.categoryPath}'"
            } else {
                "${ids.size} books '${row.name}' in '${row.categoryPath}'"
            }
        }
        ids.singleOrNull()?.let { it to row.orderIndex }
    }
    if (unmatched.isNotEmpty()) {
        logger.w {
            "ForDB order: ${unmatched.size} row(s) matched no single category or book (skipped): " +
                unmatched.take(20).joinToString()
        }
        GeneratorReport.write("fordb-order-unmatched", logger) {
            put("unmatched", unmatched.size.toLong())
            putStrings("rows", unmatched)
        }
    }

    val rowBookIds = bookUpdates.mapTo(HashSet()) { it.first }
    val categoryPaths = categoryIdsByPath.entries.flatMap { (path, ids) -> ids.map { it to path } }.toMap()
    val multipart = planMultipartOrder(books, categoryPaths).mapNotNull { shelf ->
        shelf.copy(updates = shelf.updates.filter { (book, _) -> book.id !in rowBookIds })
            .takeIf { it.updates.isNotEmpty() }
    }
    val multipartUpdates = multipart.flatMap { shelf -> shelf.updates.map { (book, order) -> book.id to order } }

    return BookCategoryOrderPlan(
        bookRows.size, categoryRows.size, unmatched, multipart, multipartUpdates, categoryUpdates, bookUpdates,
    )
}

/** Applies an already validated plan; an existing caller transaction remains under its control. */
internal fun applyPlannedBookCategoryOrder(
    conn: Connection,
    plan: BookCategoryOrderPlan,
    logger: Logger,
): BookCategoryOrderResult {
    val ownsTransaction = conn.autoCommit
    if (ownsTransaction) conn.autoCommit = false
    val savepoint = if (ownsTransaction) null else conn.setSavepoint()
    try {
        val multipartBooks = updateOrder(conn, "book", plan.multipartUpdates)
        val categoriesChanged = updateOrder(conn, "category", plan.categoryUpdates)
        val booksChanged = updateOrder(conn, "book", plan.bookUpdates)
        if (ownsTransaction) conn.commit() else conn.releaseSavepoint(savepoint)
        if (plan.multipart.isNotEmpty()) reportMultipartOrder(plan.multipart, logger)
        val result = BookCategoryOrderResult(
            plan.bookRows, booksChanged, plan.categoryRows, categoriesChanged, plan.unmatched,
            plan.multipart.size, multipartBooks,
        )
        logger.i {
            "ForDB order: $CATEGORY_ORDER_FILE rows=${result.categoryRows} changed=$categoriesChanged; " +
                "$BOOK_ORDER_FILE rows=${result.bookRows} changed=$booksChanged; unmatched=${plan.unmatched.size}; " +
                "multi-part shelves=${plan.multipart.size} books=$multipartBooks"
        }
        return result
    } catch (failure: Throwable) {
        runCatching {
            if (ownsTransaction) conn.rollback() else conn.rollback(savepoint)
        }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        if (ownsTransaction) conn.autoCommit = true
    }
}

// Existing link.targetBookOrderIndex keeps its old value (links inserted later get the new one): the app
// does not read it, and syncing it would bloat delta patches.
private fun updateOrder(conn: Connection, table: String, updates: List<Pair<Long, Int>>): Int =
    conn.prepareStatement("UPDATE $table SET orderIndex = ? WHERE id = ? AND orderIndex IS NOT ?").use { stmt ->
        updates.sumOf { (id, order) ->
            stmt.setInt(1, order)
            stmt.setLong(2, id)
            stmt.setInt(3, order)
            stmt.executeUpdate()
        }
    }

private fun reportMultipartOrder(shelves: List<MultipartShelf>, logger: Logger) {
    val books = shelves.sumOf { it.updates.size }
    logger.i { "Multi-part order: ${shelves.size} shelf(s), $books book(s) set to canonical part order" }
    GeneratorReport.write("multipart-order-applied", logger) {
        put("shelves", shelves.size)
        put("books", books)
        putRows(
            "rows",
            shelves.flatMap { shelf ->
                shelf.updates.map { (book, order) ->
                    mapOf("category" to shelf.categoryPath, "book" to book.title, "orderIndex" to order)
                }
            },
        )
    }
}

private fun loadBooks(conn: Connection): List<OrderedBook> = conn.createStatement().use { st ->
    st.executeQuery("SELECT id, categoryId, title, orderIndex FROM book").use { rs ->
        buildList {
            while (rs.next()) add(OrderedBook(rs.getLong(1), rs.getLong(2), rs.getString(3).trim(), rs.getInt(4)))
        }
    }
}

/** Category ids by canonical full path; a path two categories share maps to both. */
private fun loadCategoryIdsByPath(conn: Connection): Map<String, List<Long>> {
    data class Row(val parentId: Long?, val title: String)
    val rows = conn.createStatement().use { st ->
        st.executeQuery("SELECT id, parentId, title FROM category").use { rs ->
            buildMap {
                while (rs.next()) {
                    val parent = rs.getLong(2).takeUnless { rs.wasNull() }
                    put(rs.getLong(1), Row(parent, rs.getString(3)))
                }
            }
        }
    }
    val paths = HashMap<Long, String>(rows.size)
    fun path(id: Long, depth: Int = 0): String = paths.getOrPut(id) {
        check(depth <= rows.size) { "Cycle in category hierarchy at id=$id" }
        val row = checkNotNull(rows[id]) { "Missing category id=$id in the hierarchy" }
        val segment = normalizeCategoryPathSegment(row.title)
        row.parentId?.let { "${path(it, depth + 1)}/$segment" } ?: segment
    }
    return rows.keys.groupBy { path(it) }
}
