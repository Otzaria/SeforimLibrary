package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateVerifier
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.reports.GeneratorReport
import io.github.kdroidfilter.seforimlibrary.core.text.normalizeCategoryPath
import io.github.kdroidfilter.seforimlibrary.dao.repository.CategoryDescriptionUpdate
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.dao.repository.SingleConnectionSqliteDriver
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonPrimitive
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.sql.DriverManager
import java.time.Instant
import kotlin.io.path.exists
import kotlin.system.exitProcess

/**
 * Enriches book metadata in an already-built seforim.db from two assets in the
 * the immutable release selected by `fordb_latest_pointer.json` (same source as
 * renameCategories/seedGenerations):
 *
 *  - ForDB/all_metadata.json — publication dates/places per book.
 *  - ForDB/sefaria_metadata_changes.csv — per-title description overrides
 *    (columns: categoryPath,title,author,heShortDesc,heDesc,heDescNew).
 *  - ForDB/book_info.csv — its topics/pubDate/pubPlace/description columns, applied
 *    last so they win over both files above (see [applyBookInfoExtensions]).
 *  - ForDB/shelf_leading_books.csv — overrides of book.leadsShelf, which this stage then
 *    rewrites from the final book_base_text and tree (see [applyShelfLeadingBooks]); optional.
 *  - ForDB/unlisted_books.csv — the books with book.unlisted > 0 (see [applyUnlistedBooks]); optional.
 *  - ForDB/book_base_texts.csv — declared base texts of non-Sefaria books, into
 *    book_base_text (see [applyBookBaseTexts]); optional in older archives.
 *  - ForDB/book_order.csv, ForDB/category_order.csv — explicit `orderIndex` of books
 *    and categories (see [applyBookCategoryOrder]); optional in older archives.
 *
 * Runs after appendOtzaria and renameCategories so every book exists under its
 * final title. Matching is exact by book title. The metadata covers the whole
 * library (a superset of any single generated DB), so unmatched titles are
 * skipped and counted — not fatal. Download/parse failures ARE fatal.
 *
 * Per matched book: heShortDesc/heDesc changed only by an explicit edit; pub dates/place
 * linked via the IdAllocator (stable ids for delta). The book's source is NOT set
 * here — it is authoritative from the manifest at import; all_metadata's Sourcefolder
 * is stale and ignored. build_state is snapshotted at the end.
 *
 * Usage:
 *   ./gradlew :sefariasqlite:seedAllMetadata -PseforimDb=/path/to/seforim.db
 * Env: SEFORIM_DB
 */
private const val ALL_METADATA_FILE = "all_metadata.json"
private const val METADATA_CHANGES_FILE = "sefaria_metadata_changes.csv"
internal val CATEGORY_DESCRIPTIONS_FILE = FOR_DB_CSV_FILES.getValue("categoryDescriptions")

private val json = Json { ignoreUnknownKeys = true }

fun main(args: Array<String>) = runBlocking {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("SeedAllMetadata")

    val dbPath = resolveSeforimDbPath(args)
    if (!dbPath.exists()) {
        logger.e { "DB not found at $dbPath" }
        exitProcess(1)
    }
    logger.i { "Seeding all-metadata in $dbPath" }

    val checkRestoredQuoteTitles = forDbUsesRestoredQuoteTitles(logger)
    val bulk = parseBulkMetadata(downloadRequiredForDbFile(ALL_METADATA_FILE, logger))
    val descriptions = parseDescriptionOverrides(downloadRequiredForDbFile(METADATA_CHANGES_FILE, logger))
    val categoryOverrides = parseCategoryDescriptionOverrides(
        downloadRequiredForDbFile(CATEGORY_DESCRIPTIONS_FILE, logger),
    )
    val retitledBooks = DriverManager.getConnection("jdbc:sqlite:$dbPath").use(::loadRetitledBooks)
    val bookInfo = loadBookInfo(logger)?.let { bookInfoExtensions(it, logger, retitledBooks) }
    if (bookInfo == null) logger.w { "$BOOK_INFO_FILE is not in this ForDB archive; no book-info fields to apply" }
    val shelfLeading = downloadOptionalForDbFile(SHELF_LEADING_BOOKS_FILE, logger)?.let(::parseShelfLeadingBooks)
    if (shelfLeading == null) logger.w { "$SHELF_LEADING_BOOKS_FILE is not in this ForDB archive; leadsShelf by rule only" }
    val unlistedRows = downloadOptionalForDbFile(UNLISTED_BOOKS_FILE, logger)?.let(::parseUnlistedBooks)
    if (unlistedRows == null) logger.w { "$UNLISTED_BOOKS_FILE is not in this ForDB archive; every book is listed" }
    // Both title gates fail before any write of this stage; book ids and titles do not change here.
    val shelfLeadingOverrides = DriverManager.getConnection("jdbc:sqlite:$dbPath").use { conn ->
        planShelfLeadingOverrides(conn, shelfLeading.orEmpty(), retitledBooks, logger, checkRestoredQuoteTitles)
    }
    val unlistedBooks = DriverManager.getConnection("jdbc:sqlite:$dbPath").use { conn ->
        planUnlistedBooks(conn, unlistedRows.orEmpty(), retitledBooks, logger, checkRestoredQuoteTitles)
    }
    val baseTexts = downloadOptionalForDbFile(BOOK_BASE_TEXTS_FILE, logger)?.let(::parseBookBaseTexts)
    if (baseTexts == null) logger.w { "$BOOK_BASE_TEXTS_FILE is not in this ForDB archive; no base texts to declare" }
    val bookOrder = downloadOptionalForDbFile(BOOK_ORDER_FILE, logger)?.let(::parseBookOrder)
    if (bookOrder == null) logger.w { "$BOOK_ORDER_FILE is not in this ForDB archive; no book order to apply" }
    val categoryOrder = downloadOptionalForDbFile(CATEGORY_ORDER_FILE, logger)?.let(::parseCategoryOrder)
    if (categoryOrder == null) {
        logger.w { "$CATEGORY_ORDER_FILE is not in this ForDB archive; no category order to apply" }
    }
    val driver = SingleConnectionSqliteDriver("jdbc:sqlite:$dbPath")
    val repository = SeforimRepository(dbPath.toString(), driver)
    // The repository init downgrades the GLOBAL kermit severity to Assert;
    // restore Info so this CLI's logs stay visible.
    Logger.setMinSeverity(Severity.Info)

    try {
        val buildStatePath = resolveBuildStatePath(dbPath)
        // An empty allocator restarts pub_date/pub_place ids at 1, onto rows this DB
        // already holds — and this stage writes with no transaction to roll back.
        check(Files.exists(buildStatePath)) {
            "build_state not found at $buildStatePath; run the DB generation pipeline first"
        }
        // Only topic/pub-place/pub-date ids are allocated here; line and link keys stay on disk.
        val allocator = InMemoryIdAllocator.loadForLookups(buildStatePath, Logger.withTag("IdAllocator"))
        val bindings = IdAllocatorBindings(allocator, repository)

        // Resolve every fatal category-path assertion before the first metadata
        // write.  Otherwise a missing late category could leave earlier book/pub
        // metadata committed even though the task reports failure.
        val categoryPlan = planCategoryDescriptionOverrides(repository, categoryOverrides)
        // Resolve order titles before base declarations write anything; the base-text
        // applier likewise checks all its titles before inserting the first relation.
        DriverManager.getConnection("jdbc:sqlite:$dbPath").use { conn ->
            val orderPlan = planBookCategoryOrder(
                conn, bookOrder.orEmpty(), categoryOrder.orEmpty(), retitledBooks, logger, checkRestoredQuoteTitles,
            )
            applyBookBaseTexts(repository, baseTexts.orEmpty(), retitledBooks, logger, checkRestoredQuoteTitles)
            applyPlannedBookCategoryOrder(conn, orderPlan, logger)
        }
        val result = applyMetadata(repository, bindings, bulk, descriptions, retitledBooks, logger, checkRestoredQuoteTitles)
        val bookInfoResult =
            applyBookInfoExtensions(repository, bindings, bookInfo.orEmpty(), retitledBooks, logger, checkRestoredQuoteTitles)
        val categoryResult = applyCategoryDescriptionPlan(repository, categoryPlan, logger)
        // Last: it reads the final book_base_text, which this stage may extend.
        val shelfResult = DriverManager.getConnection("jdbc:sqlite:$dbPath").use { conn ->
            applyShelfLeadingBooks(conn, shelfLeadingOverrides, logger)
        }
        val unlistedCount = DriverManager.getConnection("jdbc:sqlite:$dbPath").use { conn ->
            applyUnlistedBooks(conn, unlistedBooks, logger)
        }
        // This stage writes straight to the on-disk DB (no VACUUM INTO), so there
        // is no persist step for the snapshot to run ahead of.
        val buildStateMeta = mapOf(
            "generator" to "seedallmetadata",
            "generated_at" to Instant.now().toString(),
        )
        runCatching {
            allocator.snapshotTo(target = buildStatePath, extraMeta = buildStateMeta)
        }.onFailure { e ->
            // Fail closed: a build that cannot write its allocator state would
            // publish last week's — and the build after it would re-issue ids
            // this one already handed out. The catch below turns this into
            // exitProcess(1).
            logger.e(e) { "Failed to write build_state to $buildStatePath" }
            throw e
        }
        BuildStateVerifier.verifyFreshSnapshot(
            buildStatePath = buildStatePath,
            dbPath = dbPath,
            expectedMeta = buildStateMeta,
            logger = logger,
        )
        logger.i {
            "All-metadata done: updated=${result.updated} unmatched=${result.unmatched}; " +
                "book-info updated=${bookInfoResult.updated} unmatched=${bookInfoResult.unmatched}; " +
                "category records=${categoryResult.records} updates=${categoryResult.updated} " +
                "unchanged=${categoryResult.unchanged}; leadsShelf=${shelfResult.leading}; unlisted=$unlistedCount"
        }
        reportUnmatchedMetadataTitles(result.unmatchedTitles, logger)
    } catch (e: Exception) {
        logger.e(e) { "Failed to seed all-metadata; aborting" }
        exitProcess(1)
    } finally {
        repository.close()
    }
}

/** Resolves the build_state path: -DbuildStatePath / BUILD_STATE_PATH, else `<db>.buildstate`. */
private fun resolveBuildStatePath(dbPath: Path): Path {
    val explicit = System.getProperty("buildStatePath") ?: System.getenv("BUILD_STATE_PATH")
    return if (explicit != null) Paths.get(explicit) else Paths.get("$dbPath.buildstate")
}

internal data class BulkMetadata(
    val pubDates: List<Int>,
    val pubPlaceHe: String?,
)

internal data class Description(
    val shortEdit: DescriptionEdit = DescriptionEdit.Keep,
    val longEdit: DescriptionEdit = DescriptionEdit.Keep,
)

internal data class MetadataResult(
    val updated: Int,
    val unmatched: Int,
    /** The titles behind [unmatched], in iteration order. See [reportUnmatchedMetadataTitles]. */
    val unmatchedTitles: List<String> = emptyList(),
)

/** How many unmatched titles the summary names before deferring to the report file. */
private const val MAX_REPORTED_UNMATCHED_TITLES = 20

/**
 * One bounded WARN naming the ForDB metadata records that matched no book, plus
 * the complete list in a report file. The records are skipped exactly as before
 * — the metadata corpus legitimately covers the whole library, which is a
 * superset of any single generated DB — but "unmatched=1116" alone gave nobody
 * a way to tell a benign superset from a title-normalisation regression.
 */
internal fun reportUnmatchedMetadataTitles(titles: List<String>, logger: Logger) {
    if (titles.isEmpty()) return
    logger.w {
        "all-metadata: ${titles.size} ForDB metadata record(s) matched no book " +
            "(skipped): ${titles.take(MAX_REPORTED_UNMATCHED_TITLES).joinToString()}" +
            if (titles.size > MAX_REPORTED_UNMATCHED_TITLES) {
                ", … and ${titles.size - MAX_REPORTED_UNMATCHED_TITLES} more"
            } else {
                ""
            }
    }
    GeneratorReport.write("sefaria-all-metadata-unmatched", logger) {
        put("unmatched", titles.size.toLong())
        putStrings("titles", titles)
    }
}

internal sealed interface DescriptionEdit {
    data object Keep : DescriptionEdit
    data object Clear : DescriptionEdit
    data class Replace(val value: String) : DescriptionEdit
}

internal data class CategoryDescriptionOverride(
    val csvRecordNumber: Int,
    val canonicalPath: String,
    val shortEdit: DescriptionEdit,
    val longEdit: DescriptionEdit,
)

internal data class CategoryDescriptionApplyResult(
    val records: Int,
    val updated: Int,
    val unchanged: Int,
)

internal fun parseDescriptionEdit(raw: String): DescriptionEdit {
    val value = raw.trim()
    return when {
        value.isEmpty() -> DescriptionEdit.Keep
        value == "[מחק]" -> DescriptionEdit.Clear
        else -> DescriptionEdit.Replace(value)
    }
}

internal fun parseCategoryDescriptionOverrides(lines: List<String>): List<CategoryDescriptionOverride> {
    val records = parseForDbCsvRecords(lines.joinToString("\n"))
    val expectedHeader = listOf(
        "categoryPath",
        "heShortDesc",
        "heDesc",
        "heShortDescNew",
        "heDescNew",
    )
    require(records.firstOrNull() == expectedHeader) {
        buildString {
            append("$CATEGORY_DESCRIPTIONS_FILE must start with exactly ")
            append(expectedHeader.joinToString(","))
        }
    }

    val firstRecordByPath = mutableMapOf<String, Int>()
    return records.drop(1).mapIndexed { index, record ->
        val recordNumber = index + 2
        require(record.size == expectedHeader.size) {
            "$CATEGORY_DESCRIPTIONS_FILE record $recordNumber must contain exactly five fields"
        }
        val path = record[0]
        require(path.isNotBlank()) {
            "$CATEGORY_DESCRIPTIONS_FILE record $recordNumber has an empty categoryPath"
        }
        require(!path.startsWith('/') && !path.endsWith('/') && "//" !in path) {
            "$CATEGORY_DESCRIPTIONS_FILE record $recordNumber has empty category-path segment: '$path'"
        }
        val normalized = normalizeCategoryPath(path.split('/'))
        require(normalized == path) {
            "$CATEGORY_DESCRIPTIONS_FILE record $recordNumber has non-normalized categoryPath '$path'; " +
                "expected '$normalized'"
        }
        val previousRecord = firstRecordByPath.putIfAbsent(path, recordNumber)
        require(previousRecord == null) {
            "$CATEGORY_DESCRIPTIONS_FILE records $previousRecord and $recordNumber duplicate categoryPath '$path'"
        }
        CategoryDescriptionOverride(
            csvRecordNumber = recordNumber,
            canonicalPath = path,
            shortEdit = parseDescriptionEdit(record[3]),
            longEdit = parseDescriptionEdit(record[4]),
        )
    }
}

internal fun applyDescriptionEdit(current: String?, edit: DescriptionEdit): String? = when (edit) {
    DescriptionEdit.Keep -> current
    DescriptionEdit.Clear -> null
    is DescriptionEdit.Replace -> edit.value
}

internal suspend fun applyCategoryDescriptionOverrides(
    repository: SeforimRepository,
    overrides: List<CategoryDescriptionOverride>,
    logger: Logger,
): CategoryDescriptionApplyResult =
    applyCategoryDescriptionPlan(repository, planCategoryDescriptionOverrides(repository, overrides), logger)

internal data class CategoryDescriptionPlan(
    val records: Int,
    val updates: List<CategoryDescriptionUpdate>,
)

internal suspend fun planCategoryDescriptionOverrides(
    repository: SeforimRepository,
    overrides: List<CategoryDescriptionOverride>,
): CategoryDescriptionPlan {
    val rowsByPath = repository.getAllCategoryDescriptionRows().associateBy { it.canonicalPath }
    val updates = overrides.mapNotNull { override ->
        val current = requireNotNull(rowsByPath[override.canonicalPath]) {
            "$CATEGORY_DESCRIPTIONS_FILE record ${override.csvRecordNumber} references missing " +
                "category '${override.canonicalPath}'"
        }
        val shortValue = applyDescriptionEdit(current.heShortDesc, override.shortEdit)
        val longValue = applyDescriptionEdit(current.heDesc, override.longEdit)
        if (shortValue == current.heShortDesc && longValue == current.heDesc) {
            null
        } else {
            CategoryDescriptionUpdate(current.categoryId, shortValue, longValue)
        }
    }
    return CategoryDescriptionPlan(overrides.size, updates)
}

internal suspend fun applyCategoryDescriptionPlan(
    repository: SeforimRepository,
    plan: CategoryDescriptionPlan,
    logger: Logger,
): CategoryDescriptionApplyResult {
    val updates = plan.updates
    repository.setCategoryDescriptionsBatch(updates)
    val result = CategoryDescriptionApplyResult(
        records = plan.records,
        updated = updates.size,
        unchanged = plan.records - updates.size,
    )
    logger.i {
        "Category description overrides: records=${result.records}, " +
            "updates=${result.updated}, unchanged=${result.unchanged}"
    }
    return result
}

internal fun parseBulkMetadata(lines: List<String>): Map<String, BulkMetadata> =
    json.parseToJsonElement(lines.joinToString("\n")).jsonArray.mapNotNull { element ->
        val obj = element as? JsonObject ?: return@mapNotNull null
        val title = obj.string("title") ?: return@mapNotNull null
        title to BulkMetadata(
            pubDates = (obj["pubDate"] as? JsonArray)?.mapNotNull { it.jsonPrimitive.intOrNull } ?: emptyList(),
            pubPlaceHe = obj.string("pubPlaceStringHe"),
        )
    }.toMap()

/**
 * Parses per-title overrides from the changes CSV. Columns:
 * categoryPath,title,author,heShortDesc,heDesc,heDescNew. Only heShortDesc and
 * heDescNew are used (heDescNew is the corrected text that becomes the book's
 * heDesc); the original heDesc column and the rest are ignored.
 *
 * Each of the two cells follows [parseDescriptionEdit], as in the category file:
 * an empty cell keeps the book's existing text, `[מחק]` clears it, and any other
 * value replaces it.
 */
internal fun parseDescriptionOverrides(lines: List<String>): Map<String, Description> {
    if (lines.isEmpty()) return emptyMap()
    require("title" in lines.first().lowercase()) {
        "$METADATA_CHANGES_FILE must start with a header row"
    }
    // Rejoin the readLines() split so the record parser can stitch quoted fields
    // that span multiple physical lines (heShortDesc/heDesc carry embedded newlines).
    return parseForDbCsvRecords(lines.joinToString("\n")).drop(1).mapNotNull { record ->
        val title = record.getOrNull(1)?.trim()?.takeIf { it.isNotEmpty() } ?: return@mapNotNull null
        title to Description(
            shortEdit = parseDescriptionEdit(record.getOrNull(3).orEmpty()),
            longEdit = parseDescriptionEdit(record.getOrNull(5).orEmpty()),
        )
    }.toMap()
}

internal suspend fun applyMetadata(
    repository: SeforimRepository,
    bindings: IdAllocatorBindings,
    bulk: Map<String, BulkMetadata>,
    descriptions: Map<String, Description>,
    retitledBooks: List<RetitledBook>,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean = false,
): MetadataResult {
    val resolvedBulk = expandSplitForDbValues(bulk, retitledBooks)
    val resolvedDescriptions = expandSplitForDbValues(descriptions, retitledBooks)
    // Keys on both sides are trimmed: the CSV/JSON parsers trim every title, but a
    // Sefaria heTitle can arrive with a trailing space (one v28 book did), and an
    // untrimmed DB key could then never match its own ForDB row.
    val bookIdsByTitle = repository.getAllBookTitleIds().groupBy({ it.second.trim() }, { it.first })
    // Before any write: this stage has no transaction to roll back.
    requireForDbUsesDisplayTitles(ALL_METADATA_FILE, resolvedBulk.keys, bookIdsByTitle.keys, retitledBooks, checkRestoredQuoteTitles)
    requireForDbUsesDisplayTitles(METADATA_CHANGES_FILE, resolvedDescriptions.keys, bookIdsByTitle.keys, retitledBooks, checkRestoredQuoteTitles)

    var updated = 0
    // Names, not just a count: `unmatched=1116` (24.5% of the ForDB metadata
    // corpus) said nothing about WHICH books were missing their publication
    // data, so nobody downstream — otzaria-library's own metadata pass in
    // particular — could act on it. Iteration order is the deterministic
    // `bulk.keys + descriptions.keys` set order, so the list is stable
    // build-to-build.
    val unmatchedTitles = ArrayList<String>()

    for (title in resolvedBulk.keys + resolvedDescriptions.keys) {
        val ids = bookIdsByTitle[title]
        if (ids == null) {
            unmatchedTitles += title
            continue
        }
        if (ids.size > 1) {
            logger.w { "all-metadata: '$title' has ${ids.size} matches; skipping" }
            continue
        }
        val bookId = ids.single()
        val meta = resolvedBulk[title]
        val description = resolvedDescriptions[title]

        if (description != null) {
            val longDescription = if (description.longEdit == DescriptionEdit.Keep) null else
                SefariaKetubotSourceCompletion.preserveAttribution(
                    repository, bookId, title, (description.longEdit as? DescriptionEdit.Replace)?.value,
                )
            repository.updateBookMetadata(
                bookId = bookId,
                heShortDesc = (description.shortEdit as? DescriptionEdit.Replace)?.value,
                heDesc = longDescription,
                clearShortDesc = description.shortEdit == DescriptionEdit.Clear,
                clearDesc = description.longEdit == DescriptionEdit.Clear && longDescription == null,
            )
        }

        // pub_date / pub_place go through the allocator for stable ids (delta-safety).
        meta?.pubDates?.forEach { year ->
            repository.linkPubDateToBook(bindings.upsertPubDate(year.toString()), bookId)
        }
        meta?.pubPlaceHe?.let { place ->
            repository.linkPubPlaceToBook(bindings.upsertPubPlace(place), bookId)
        }
        updated++
    }
    return MetadataResult(updated, unmatchedTitles.size, unmatchedTitles)
}

private fun JsonObject.string(key: String): String? =
    this[key].stringOrNull()?.trim()?.takeIf { it.isNotBlank() }
