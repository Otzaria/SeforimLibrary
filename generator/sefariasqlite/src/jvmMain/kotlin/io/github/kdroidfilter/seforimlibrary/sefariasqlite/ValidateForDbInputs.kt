package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import java.sql.Connection
import java.sql.DriverManager
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import kotlin.io.path.exists
import kotlinx.coroutines.runBlocking
import kotlin.system.exitProcess

/**
 * Dry-run validation of EVERY ForDB rename/move rule against a real seforim.db —
 * the exact appliers, in the exact build order (category renames → category moves →
 * book renames → book moves), inside a transaction that is ALWAYS rolled back.
 *
 * Unlike the build's apply pass, a failing rule does not abort: every failure is
 * collected and reported together, so one broken path (the "מהרש"ם" class: a
 * source/destination category path that no longer resolves) yields a complete,
 * actionable report instead of a deep single-row crash hours into a build.
 *
 * Consumers:
 *  - `./gradlew :sefariasqlite:validateForDbInputs -PseforimDb=… [-PforDbArchive=… -PforDbSha256=…]`
 *    (update-fordb runs this against the candidate archive + the last released DB
 *    BEFORE advancing the immutable pointer, so a broken rule set never gets published);
 *  - the build's renameCategories pass runs the same collector as a PREFLIGHT and
 *    fails with the full report before any mutation is committed.
 *
 * Rules apply-as-they-go inside the rolled-back transaction, so later rules see
 * earlier successful rules' effects — identical semantics to the real pass. Each
 * failing rule is isolated by a savepoint, preventing its partial writes from
 * contaminating later diagnostics.
 */

internal data class ForDbRuleFailure(val section: String, val rule: String, val message: String)

internal fun collectForDbRuleFailures(
    conn: Connection,
    categoryRenames: List<CategoryRename>,
    categoryMoves: List<CategoryMove>,
    bookRenames: List<Pair<String, String>>,
    bookMoves: List<BookMove>,
    logger: Logger,
    categoryDescriptionOverrides: List<CategoryDescriptionOverride> = emptyList(),
    checkRestoredQuoteTitles: Boolean = false,
    departingTitles: Set<String> = emptySet(),
): List<ForDbRuleFailure> {
    val failures = mutableListOf<ForDbRuleFailure>()
    val descriptionOverridesByPath = categoryDescriptionOverrides.associateBy { it.canonicalPath }
    val mergeConflicts = CategoryMergeConflicts()

    fun <T> section(name: String, items: List<T>, describe: (T) -> String, apply: (T) -> Unit) {
        for ((index, item) in items.withIndex()) {
            // Keep the effects of earlier successful rules (real build order), but
            // never let a partially-applied failing rule contaminate the checks that
            // follow it.  applyBookMove can create a destination leaf before a later
            // assertion fails, so catch-without-savepoint produces false cascades.
            val savepoint = conn.setSavepoint("fordb_${name.replace('.', '_')}_$index")
            val conflictsBeforeRule = mergeConflicts.snapshot()
            try {
                apply(item)
                conn.releaseSavepoint(savepoint)
            } catch (e: Exception) {
                conn.rollback(savepoint)
                conn.releaseSavepoint(savepoint)
                mergeConflicts.restore(conflictsBeforeRule)
                failures += ForDbRuleFailure(name, describe(item), e.message ?: e.toString())
            }
        }
    }

    // Deferred description conflicts are judged only on the final tree. A failure
    // there invalidates the whole pass, including the merges that discarded values.
    val passSavepoint = conn.setSavepoint("fordb_rule_pass")
    try {
        // EXACT build order — RenameCategoriesPostProcess.main applies in this sequence.
        section("category_renames.csv", categoryRenames, { "'${it.oldName}' -> '${it.newName}'" }) {
            renameOrMergeCategory(conn, it, logger, descriptionOverridesByPath, mergeConflicts)
        }
        section("category_moves.csv", categoryMoves, { "'${it.sourcePath}' -> '${it.destParentPath}'" }) {
            applyCategoryMove(conn, it, logger)
        }
        section("book_renames.csv", bookRenames, { "'${it.first}' -> '${it.second}'" }) {
            renameBookTitle(conn, it.first, it.second, logger, checkRestoredQuoteTitles, departingTitles)
        }
        val resolvedBookMoves = expandSplitBookMoves(conn, bookMoves)
        section("book_moves.csv", resolvedBookMoves, { "'${it.name}': '${it.sourcePath}' -> '${it.destPath}'" }) {
            applyBookMove(conn, it, logger)
        }
        val unresolved = mergeConflicts.failures(conn, descriptionOverridesByPath)
        if (unresolved.isNotEmpty()) {
            conn.rollback(passSavepoint)
            failures += unresolved.map { ForDbRuleFailure("category_renames.csv", "merged descriptions", it) }
        }
    } finally {
        conn.releaseSavepoint(passSavepoint)
    }
    return failures
}

internal fun reportForDbRuleFailures(failures: List<ForDbRuleFailure>, logger: Logger) {
    for (failure in failures) {
        logger.e { "[${failure.section}] ${failure.rule}: ${failure.message}" }
    }
}

fun main(args: Array<String>) {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("ValidateForDbInputs")

    val dbPath = resolveSeforimDbPath(args)
    if (!dbPath.exists()) {
        logger.e { "DB not found at $dbPath" }
        exitProcess(1)
    }

    val categoryRenames =
        parseCategoryRenames(downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("categoryRenames"), logger))
    val bookRenames =
        parsePairs(
            downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("bookRenames"), logger),
            FOR_DB_CSV_FILES.getValue("bookRenames"),
        )
    val bookMoves =
        parseBookMoves(downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("bookMoves"), logger), logger)
    val categoryMoves =
        parseCategoryMoves(downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("categoryMoves"), logger), logger)
    // Parse every remaining ForDB consumer before opening a writable DB. A malformed
    // generations/metadata file can therefore never pass this gate merely because
    // the rename/move subset was valid.
    val generations = loadGenerationRows(logger)
    val bookInfoRecords = loadBookInfo(logger).orEmpty()
    val baseTexts = downloadOptionalForDbFile(BOOK_BASE_TEXTS_FILE, logger)?.let(::parseBookBaseTexts).orEmpty()
    val bulkMetadata = parseBulkMetadata(downloadRequiredForDbFile("all_metadata.json", logger))
    val descriptionOverrides = parseDescriptionOverrides(
        downloadRequiredForDbFile("sefaria_metadata_changes.csv", logger),
    )
    val categoryDescriptionOverrides = parseCategoryDescriptionOverrides(
        downloadRequiredForDbFile(FOR_DB_CSV_FILES.getValue("categoryDescriptions"), logger),
    )
    // Optional: an archive published before the file existed simply has none.
    // Parsed here all the same, so a malformed row fails this gate instead of
    // the Sefaria import, hours into a release build.
    val authorCanonicalNames = SefariaAuthorCanonicalNames.load(logger)
    // Library file lists at the release's library commit and at the candidate commit.
    val baseTreePath = System.getProperty("libraryTreeBase")?.takeIf { it.isNotBlank() }
    val candidateTreePath = System.getProperty("libraryTreeCandidate")?.takeIf { it.isNotBlank() }
    require((baseTreePath == null) == (candidateTreePath == null)) {
        "libraryTreeBase and libraryTreeCandidate must be given together"
    }
    val libraryTrees = baseTreePath?.let { readLibraryTree(Path.of(it)) to readLibraryTree(Path.of(candidateTreePath!!)) }
    if (libraryTrees == null) logger.w { "No library trees given: categories of removed library folders are not checked" }
    val checkRestoredQuoteTitles = forDbUsesRestoredQuoteTitles(logger)
    val bookNotices = loadBookNoticeRows(logger)
    val inlineMarkerRules = downloadOptionalForDbFile(INLINE_MARKER_ALT_TOC_FILE, logger)
        ?.let(::parseInlineMarkerRules).orEmpty()
    val gemaraDafRules = downloadOptionalForDbFile(GEMARA_DAF_ALT_TOC_FILE, logger)
        ?.let(::parseGemaraDafRules).orEmpty()
    val shelfLeadingRows = downloadOptionalForDbFile(SHELF_LEADING_BOOKS_FILE, logger)
        ?.let(::parseShelfLeadingBooks).orEmpty()
    val unlistedRows = downloadOptionalForDbFile(UNLISTED_BOOKS_FILE, logger)?.let(::parseUnlistedBooks).orEmpty()
    val bookOrder = downloadOptionalForDbFile(BOOK_ORDER_FILE, logger)?.let(::parseBookOrder).orEmpty()
    val categoryOrder =
        downloadOptionalForDbFile(CATEGORY_ORDER_FILE, logger)?.let(::parseCategoryOrder).orEmpty()

    var departingTitles: Set<String> = emptySet()
    DriverManager.getConnection("jdbc:sqlite:$dbPath").use { conn ->
        // Released books whose file is gone (e.g. a library copy dropped for its Sefaria twin).
        departingTitles = libraryTrees?.let { (base, candidate) -> findBooksLeavingWithLibraryFiles(conn, base, candidate) }.orEmpty()
        for (title in departingTitles.sorted()) logger.i { "Leaves with its library file: '$title'" }
        conn.autoCommit = false
        val failures = try {
            collectForDbRuleFailures(
                conn, categoryRenames, categoryMoves, bookRenames, bookMoves, logger, categoryDescriptionOverrides,
                checkRestoredQuoteTitles = checkRestoredQuoteTitles,
                departingTitles = departingTitles,
            )
        } finally {
            conn.rollback() // dry-run only — the DB is NEVER mutated by this task
        }
        if (failures.isNotEmpty()) {
            reportForDbRuleFailures(failures, logger)
            logger.e {
                "ForDB validation FAILED: ${failures.size} rule(s) cannot apply against $dbPath. " +
                    "Fix the rows above (nothing was modified, nothing may be auto-deleted)."
            }
            exitProcess(1)
        }
    }

    // Exercise the actual downstream appliers on a physical copy. This catches
    // schema, duplicate-title, allocator/buildstate and category-description errors
    // without mutating even one byte of the supplied DB/buildstate.
    val tempDir = Files.createTempDirectory("validate-all-fordb-")
    try {
        val tempDb = tempDir.resolve("seforim.db")
        Files.copy(dbPath, tempDb, StandardCopyOption.REPLACE_EXISTING)
        val sourceBuildState = Path.of("$dbPath.buildstate")
        val tempBuildState = Path.of("$tempDb.buildstate")
        if (Files.exists(sourceBuildState)) {
            Files.copy(sourceBuildState, tempBuildState, StandardCopyOption.REPLACE_EXISTING)
        }
        var lostCategories: Map<Long, String> = emptyMap()
        DriverManager.getConnection("jdbc:sqlite:$tempDb").use { conn ->
            conn.autoCommit = false
            val replayFailures = collectForDbRuleFailures(
                conn, categoryRenames, categoryMoves, bookRenames, bookMoves, logger, categoryDescriptionOverrides,
                checkRestoredQuoteTitles = checkRestoredQuoteTitles,
                departingTitles = departingTitles,
            )
            check(replayFailures.isEmpty()) { "rename/move replay unexpectedly diverged on the validation copy" }
            lostCategories = libraryTrees?.let { (base, candidate) ->
                findCategoriesLostWithLibraryFolders(
                    conn, base, candidate, categoryRenames, bookRenames, categoryMoves, expandSplitBookMoves(conn, bookMoves),
                )
            }.orEmpty()
            applyGenerations(conn, generations, logger, checkRestoredQuoteTitles)
            conn.commit()
        }
        val retitledBooks = DriverManager.getConnection("jdbc:sqlite:$tempDb").use(::loadRetitledBooks)
        val bookInfoFields = bookInfoExtensions(bookInfoRecords, logger, retitledBooks)
        runBlocking {
            val driver = JdbcSqliteDriver("jdbc:sqlite:$tempDb")
            val repository = SeforimRepository(tempDb.toString(), driver)
            try {
                val allocator = InMemoryIdAllocator.load(
                    tempBuildState.takeIf { Files.exists(it) },
                    Logger.withTag("ValidateForDbAllocator"),
                )
                val bindings = IdAllocatorBindings(allocator, repository)
                failOnLostCategoryDescriptions(repository, categoryDescriptionOverrides, lostCategories)
                applyBookBaseTexts(repository, baseTexts, retitledBooks, logger, checkRestoredQuoteTitles)
                applyMetadata(repository, bindings, bulkMetadata, descriptionOverrides, retitledBooks, logger, checkRestoredQuoteTitles)
                applyBookInfoExtensions(repository, bindings, bookInfoFields, retitledBooks, logger, checkRestoredQuoteTitles)
                applyCategoryDescriptionOverrides(repository, categoryDescriptionOverrides, logger)
            } finally {
                repository.close()
            }
        }
        // The repository init silences the global logger; the rows below only warn.
        Logger.setMinSeverity(Severity.Info)
        // An unmatched order row only warns, here as in the build; a former book title fails.
        DriverManager.getConnection("jdbc:sqlite:$tempDb").use { conn ->
            applyBookCategoryOrder(conn, bookOrder, categoryOrder, retitledBooks, logger, checkRestoredQuoteTitles)
        }
        // Warnings only: this DB is the last published one, without new or private books.
        // The build itself (seedBookNotices) fails on an unmatched protection or partial row.
        DriverManager.getConnection("jdbc:sqlite:$tempDb").use { conn ->
            conn.autoCommit = false
            applyBookNotices(
                conn, bookNotices, logger, strict = false, checkRestoredQuoteTitles = checkRestoredQuoteTitles,
            )
            conn.commit()
        }
        // Parsed above; a book this published DB lacks (a new one) only warns. Its line text is
        // compressed here, so the markers themselves are checked by the build stage.
        DriverManager.getConnection("jdbc:sqlite:$tempDb").use { conn ->
            val titles = conn.createStatement().use { st ->
                st.executeQuery("SELECT title FROM book").use { rs -> buildSet { while (rs.next()) add(rs.getString(1)) } }
            }
            for (rule in inlineMarkerRules.filter { it.bookTitle !in titles }) {
                logger.w { "ForDB $INLINE_MARKER_ALT_TOC_FILE: no book titled '${rule.bookTitle}' in this DB" }
            }
            for (rule in gemaraDafRules.filter { it.bookTitle !in titles }) {
                logger.w { "ForDB $GEMARA_DAF_ALT_TOC_FILE: no book titled '${rule.bookTitle}' in this DB" }
            }
        }
        // Like the build: a former title fails, an unmatched row only warns (a new book is not here yet).
        val shelfLeading = DriverManager.getConnection("jdbc:sqlite:$tempDb").use { conn ->
            val overrides = planShelfLeadingOverrides(
                conn, shelfLeadingRows, loadRetitledBooks(conn), logger, checkRestoredQuoteTitles,
            )
            applyShelfLeadingBooks(conn, overrides, logger)
        }
        val unlistedCount = DriverManager.getConnection("jdbc:sqlite:$tempDb").use { conn ->
            val nextLibrary = libraryTrees?.let { (_, candidate) -> NextLibrary(candidate, departingTitles, categoryRenames, categoryMoves) }
            val unlisted = planUnlistedBooks(
                conn, unlistedRows, loadRetitledBooks(conn), logger, releasedDb = true, nextLibrary = nextLibrary,
            )
            applyUnlistedBooks(conn, unlisted, logger)
        }
        // Fails like the build on a missing list or an unreadable row; unmatched refs only warn.
        val divineNameOverrides = DriverManager.getConnection("jdbc:sqlite:$tempDb").use {
            validateDivineNameOverrides(it, logger)
        }
        logger.i {
            "ForDB validation passed all real consumers: ${categoryRenames.size} category renames, " +
                "${categoryMoves.size} category moves, ${bookRenames.size} book renames, " +
                "${bookMoves.size} book moves, ${generations.size} generation rows, " +
                "${bookInfoFields.size} book-info extension rows, ${baseTexts.size} book-base-text rows, " +
                "${bulkMetadata.size} bulk metadata rows, ${descriptionOverrides.size} description overrides, " +
                "${categoryDescriptionOverrides.size} category-description overrides, " +
                "${authorCanonicalNames.size} author renames, ${bookNotices.banners.size} banner rows, " +
                "${bookNotices.protections.size} protection rows, " +
                "${bookNotices.partials.size} partial-book rows, $divineNameOverrides divine-name override rows, " +
                "${inlineMarkerRules.size} inline-marker alt-TOC rules, ${gemaraDafRules.size} Gemara-daf alt-TOC rules, " +
                "${shelfLeadingRows.size} shelf-leading overrides (${shelfLeading.leading} books lead), " +
                "${unlistedRows.size} unlisted-book rows ($unlistedCount books), " +
                "${bookOrder.size} book-order rows, ${categoryOrder.size} category-order rows. " +
                "Original DB/buildstate untouched."
        }
    } finally {
        tempDir.toFile().deleteRecursively()
    }
}
