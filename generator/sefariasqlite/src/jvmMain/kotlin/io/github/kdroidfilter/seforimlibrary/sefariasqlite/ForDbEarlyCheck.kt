package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.CategoryLabels
import java.nio.file.Files
import java.nio.file.Path

/**
 * Runs before the Sefaria import writes its first row. Parses the ForDB files exactly as
 * renameCategories does before its first transaction, and fails on category paths that
 * renameCategories or seedAllMetadata require but that nothing in this build can create, and
 * on unlisted or partial books it cannot have.
 * Those stages run half an hour later and keep their own, exact checks.
 */
internal object ForDbEarlyCheck {
    fun run(
        sefariaCategoryPaths: Collection<List<String>>,
        sefariaTitles: Collection<String>,
        otzariaLibraryRoot: Path,
        logger: Logger,
    ) {
        val categoryRenames =
            parseCategoryRenames(downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("categoryRenames"), logger))
        forDbUsesRestoredQuoteTitles(logger)
        val bookRenames = parsePairs(
            downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("bookRenames"), logger),
            FOR_DB_CSV_FILES.getValue("bookRenames"),
        )
        val bookMoves = parseBookMoves(downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("bookMoves"), logger), logger)
        val categoryMoves =
            parseCategoryMoves(downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("categoryMoves"), logger), logger)
        loadGenerationRows(logger)
        parseBulkMetadata(downloadRequiredForDbFile("all_metadata.json", logger))
        parseDescriptionOverrides(downloadRequiredForDbFile("sefaria_metadata_changes.csv", logger))
        val descriptions = parseCategoryDescriptionOverrides(downloadRequiredForDbFile(CATEGORY_DESCRIPTIONS_FILE, logger))
        val partials = loadBookNoticeRows(logger).partials
        downloadOptionalForDbFile(SHELF_LEADING_BOOKS_FILE, logger)?.let(::parseShelfLeadingBooks)
        val unlisted = downloadOptionalForDbFile(UNLISTED_BOOKS_FILE, logger)?.let(::parseUnlistedBooks).orEmpty()
        downloadOptionalForDbFile(BOOK_BASE_TEXTS_FILE, logger)?.let(::parseBookBaseTexts)
        val bookOrder = downloadOptionalForDbFile(BOOK_ORDER_FILE, logger)?.let(::parseBookOrder).orEmpty()
        val categoryOrder = downloadOptionalForDbFile(CATEGORY_ORDER_FILE, logger)?.let(::parseCategoryOrder).orEmpty()
        val orderPaths = categoryOrder.map { "$CATEGORY_ORDER_FILE record ${it.record}" to it.categoryPath } +
            bookOrder.map { "$BOOK_ORDER_FILE record ${it.record} ('${it.name}')" to it.categoryPath }

        val bound = CategoryTreeBound()
        sefariaCategoryPaths.forEach(bound::add)
        otzariaFolderCategoryPaths(otzariaLibraryRoot).forEach(bound::add)
        val failures = bound.unreachableForDbRows(categoryRenames, categoryMoves, bookMoves, descriptions)
        check(failures.isEmpty()) {
            "ForDB early check FAILED: ${failures.size} row(s) address a category this build cannot create:\n" +
                failures.joinToString("\n")
        }
        // seedAllMetadata and seedBookNotices would fail on such a row, over an hour later.
        val namedBooks = mapOf(
            UNLISTED_BOOKS_FILE to unlisted.map { it.name to it.categoryPath },
            PARTIAL_BOOKS_FILE to partials.map { it.bookName to it.sourceName },
        ).filterValues { it.isNotEmpty() }
        if (namedBooks.isNotEmpty()) {
            val titles = buildableBareTitles(sefariaTitles, bookRenames, otzariaLibraryRoot)
            for ((file, rows) in namedBooks) {
                val missing = rows.filter { (name, _) -> CategoryLabels.stripQuoteMarks(name) !in titles }
                check(missing.isEmpty()) {
                    "ForDB early check FAILED: ${missing.size} row(s) of $file name a book that neither " +
                        "the Sefaria export nor the library has:\n" + missing.joinToString("\n") { (name, where) -> "'$name' in '$where'" }
                }
            }
        }
        // ForDB covers the whole library, so seedAllMetadata skips such an order row; only warn here.
        val unreachableOrder = bound.unreachableOrderPaths(categoryRenames, categoryMoves, bookMoves, orderPaths)
        if (unreachableOrder.isNotEmpty()) {
            logger.w {
                "ForDB early check: ${unreachableOrder.size} order row(s) address a category this build cannot " +
                    "create (skipped by seedAllMetadata): ${unreachableOrder.take(20).joinToString()}"
            }
        }
        logger.i {
            "ForDB early check passed: ${descriptions.size} category descriptions, ${categoryMoves.size} category moves, " +
                "${bookMoves.size} book moves against ${bound.size} category paths"
        }
    }
}

/** The category titles the Otzaria stage creates for every folder, as processDirectory walks them. */
internal fun otzariaFolderCategoryPaths(libraryRoot: Path): List<List<String>> {
    check(Files.isDirectory(libraryRoot)) { "The directory ${libraryRoot.fileName} does not exist in ${libraryRoot.parent}" }
    val out = ArrayList<List<String>>()
    fun visit(directory: Path, parent: List<String>) {
        val entries = Files.list(directory).use { stream -> stream.toList() }
        for (entry in entries) {
            if (!Files.isDirectory(entry)) continue
            val path = parent + CategoryLabels.folderSegments(entry.fileName.toString())
            out += path
            visit(entry, path)
        }
    }
    visit(libraryRoot, emptyList())
    return out
}

/**
 * A superset of the category paths the DB can hold at any point up to seedAllMetadata,
 * compared as [CategoryLabels.comparable] (the Otzaria stage files a folder into a
 * comparable category). A path missing here is missing from the build.
 */
internal class CategoryTreeBound {
    private class Node {
        val titles = LinkedHashSet<String>()
        val children = LinkedHashMap<String, Node>()
    }

    private val root = Node()

    /** Paths found by the last [unreachableForDbRows]. */
    var size = 0
        private set

    fun add(titles: List<String>) {
        var node = root
        for (title in titles) {
            node = node.children.getOrPut(CategoryLabels.comparable(title)) { Node() }
            node.titles += title
        }
    }

    fun unreachableForDbRows(
        renames: List<CategoryRename>,
        categoryMoves: List<CategoryMove>,
        bookMoves: List<BookMove>,
        descriptions: List<CategoryDescriptionOverride>,
    ): List<String> {
        val reachable = reachablePaths(renames, categoryMoves, bookMoves)
        val failures = ArrayList<String>()
        for (move in categoryMoves) {
            val source = keys(move.sourcePath)
            val dest = keys(move.destParentPath)
            if (dest.isEmpty() || dest !in reachable) {
                failures += "category_moves.csv: destination parent '${move.destParentPath}' of '${move.sourcePath}'"
            } else if (source.isEmpty() || (source !in reachable && dest + source.last() !in reachable)) {
                failures += "category_moves.csv: source '${move.sourcePath}'"
            }
        }
        for (move in bookMoves) {
            val source = keys(move.sourcePath)
            val dest = keys(move.destPath)
            if (source.isEmpty() || source !in reachable) {
                failures += "book_moves.csv: source '${move.sourcePath}' of '${move.name}'"
            }
            if (dest.isEmpty() || (dest.size > 1 && dest.dropLast(1) !in reachable)) {
                failures += "book_moves.csv: destination parent of '${move.destPath}' for '${move.name}'"
            }
        }
        for (description in descriptions) {
            if (keys(description.canonicalPath) !in reachable) {
                failures += "$CATEGORY_DESCRIPTIONS_FILE record ${description.csvRecordNumber}: '${description.canonicalPath}'"
            }
        }
        return failures
    }

    /** The labelled category paths of book_order.csv / category_order.csv that no source can create. */
    fun unreachableOrderPaths(
        renames: List<CategoryRename>,
        categoryMoves: List<CategoryMove>,
        bookMoves: List<BookMove>,
        orderPaths: List<Pair<String, String>>,
    ): List<String> {
        if (orderPaths.isEmpty()) return emptyList()
        val reachable = reachablePaths(renames, categoryMoves, bookMoves)
        return orderPaths.filter { (_, path) -> keys(path) !in reachable }.map { (where, path) -> "$where: '$path'" }
    }

    private fun reachablePaths(
        renames: List<CategoryRename>,
        categoryMoves: List<CategoryMove>,
        bookMoves: List<BookMove>,
    ): Set<List<String>> {
        val reachable = HashSet<List<String>>()
        fun visit(node: Node, prefixes: List<List<String>>) {
            for (child in node.children.values) {
                val keys = renamedTitles(child.titles, renames).mapTo(LinkedHashSet(), CategoryLabels::comparable)
                val next = prefixes.flatMap { prefix -> keys.map { prefix + it } }
                reachable += next
                visit(child, next)
            }
        }
        visit(root, listOf(emptyList()))
        // A category move creates only its destination parent's leaf, like a book move.
        fun parentReachable(path: List<String>) = path.size == 1 || path.dropLast(1) in reachable
        for (move in categoryMoves) {
            val source = keys(move.sourcePath)
            if (source.isEmpty()) continue
            val dest = keys(move.destParentPath)
            if (dest.isNotEmpty() && parentReachable(dest)) reachable += dest
            reachable += reachable.filter { it.size >= source.size && it.subList(0, source.size) == source }
                .map { dest + it.drop(source.size - 1) }
        }
        // Only a book move's leaf is created; its parents must already exist.
        bookMoves.forEach { reachable += keys(it.destPath) }
        size = reachable.size
        return reachable
    }

    private fun keys(path: String): List<String> =
        path.split('/').map { it.trim() }.filter { it.isNotEmpty() }.map(CategoryLabels::comparable)

    /** Every title a category can carry after the renames, applied in order to any match. */
    private fun renamedTitles(titles: Set<String>, renames: List<CategoryRename>): Set<String> {
        val all = LinkedHashSet(titles)
        for (rule in renames) {
            val matches = all.any { title ->
                when (rule.matchMode) {
                    CategoryMatchMode.Exact -> title == rule.oldName
                    CategoryMatchMode.Prefix -> title.startsWith(rule.oldName, ignoreCase = true)
                }
            }
            if (matches) all += rule.newName
        }
        return all
    }
}
