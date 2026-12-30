package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.encodeBareAngleBrackets
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.BookVersion
import io.github.kdroidfilter.seforimlibrary.core.models.VersionLine
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.name
import kotlin.io.path.readText

/** קובץ מהדורה בלי actualLanguage — נפילה רועשת, בלי ניחוש שפה. */
internal class MissingVersionLanguageException(message: String) : IllegalStateException(message)

/**
 * Imports alternative book editions into book_version / version_line.
 *
 * Two deterministic sources, files always win:
 *  - Per-version sibling files (`<bookdir>/<versionTitle>.json`, produced by
 *    SefariaExport for multi-version titles): full text stored, hasContent=1.
 *    Each version's text is walked with the BOOK's schema (the exact merged
 *    walk) and joined to the book's lines by canonical ref.
 *  - merged.json's `versions` array otherwise: metadata-only rows, hasContent=0
 *    (single-version books — the book's own lines ARE the edition).
 *
 * Runs after all book lines are inserted, so every joined lineId exists.
 * Versions listed in black_versions.txt are skipped entirely (no row at all),
 * and so are version files whose actualLanguage isn't Hebrew.
 * Hebrew display names from version_titles_he.txt apply after the blacklist.
 *
 * Version files declared together in combined_versions.txt are parts of one
 * edition: they share a single row, under the declared names.
 *
 * Versions declared in preferred_versions.txt lead the list: their priority is set
 * above every other edition of the same book (the list is ordered by priority DESC).
 * A declared file after the first only fills gaps in the book's text, so its lines
 * join the first declared edition as one version, without a row of its own.
 */
internal class SefariaVersionsImporter(
    private val repository: SeforimRepository,
    private val allocator: IdAllocator,
    private val json: Json,
    private val payloadReader: SefariaBookPayloadReader,
    private val logger: Logger = Logger.withTag("SefariaVersionsImporter"),
    private val blacklist: VersionsBlacklist = VersionsBlacklist.Empty,
    hebrewTitles: VersionHebrewTitles = VersionHebrewTitles.Empty,
    private val combinedVersions: SefariaCombinedVersions = SefariaCombinedVersions.Empty,
) {
    internal data class BookInput(
        val bookId: Long,
        val bookPath: String,
        val heTitle: String,
        val enTitle: String,
        val sourceDirPath: String?,
        val schemaFilePath: String?,
        val versionsMeta: List<VersionMeta>,
        val refEntries: List<RefEntry>,
        val titleSegmentHeadingLines: Set<Int>,
        val preferredVersionFileNames: List<String>,
        val sameTractateHeTitle: String?,
        val boldDashDibburim: Boolean,
    ) {
        constructor(
            payload: BookPayload,
            bookId: Long,
            bookPath: String,
            refEntries: List<RefEntry> = payload.refEntries,
        ) : this(
            bookId, bookPath, payload.heTitle, payload.enTitle, payload.sourceDirPath,
            payload.schemaFilePath, payload.versionsMeta, refEntries, payload.titleSegmentHeadingLines,
            payload.preferredVersionFileNames, payload.sameTractateHeTitle, payload.boldDashDibburim,
        )
    }

    /** The parts of one combined edition that were read so far. */
    private class CombinedEdition {
        var row: BookVersion? = null
        val partTitles = HashSet<String>()
        val lineIds = HashSet<Long>()
        val lines = mutableListOf<VersionLine>()
    }

    private val matchedCombinations = HashSet<CombinedVersion>()
    private var versionsWithContent = 0
    private var metadataOnlyVersions = 0
    private var versionLineRows = 0L
    private var segmentsUnmatched = 0L
    private var duplicateRefs = 0L
    private var emptyWalks = 0
    private var filesSkipped = 0
    private var versionsBlacklisted = 0
    private var versionsForeignLanguage = 0

    private val titlesUsage = VersionTitlesUsage(hebrewTitles, logger)

    private val versionBatch = mutableListOf<BookVersion>()
    private val lineBatch = mutableListOf<VersionLine>()

    /** What a reader found in one version file; the importer decides, in file order, what becomes of it. */
    private sealed interface VersionFile {
        class Unusable(val reason: String) : VersionFile
        class Foreign(val versionTitle: String, val language: String) : VersionFile
        class Blocked(val versionTitle: String) : VersionFile

        /** [version] and [rows] carry the file's own data; their ids are given by the importer. */
        class Edition(
            val version: BookVersion,
            val rows: List<VersionLine>,
            val duplicateRefs: Int,
            val segmentsUnmatched: Int,
        ) : VersionFile
    }

    /** A book's version files as read, the declared ones last; [files] is null when its schema is unreadable. */
    private class BookEditions(val files: List<Pair<Path, VersionFile>>?, val duplicateRefs: Int = 0)

    /** The version files are read and walked on several readers; ids and rows are still given in book and file order. */
    suspend fun import(inputs: Iterable<BookInput>, lineKeyToId: Map<Pair<String, Int>, Long>) {
        SefariaBoundedInput.readAhead(
            items = inputs.map { it to discoverSefariaVersionFiles(it.sourceDirPath) },
            bytes = { (_, versionFiles) -> versionFiles.sumOf(Files::size) },
            read = { (input, versionFiles) ->
                if (versionFiles.isEmpty()) null else readEditions(input, versionFiles, lineKeyToId)
            },
        ) { (input, versionFiles), editions ->
            if (editions == null) {
                importMetadataOnly(input)
            } else {
                importEditions(input, versionFiles, editions)
            }
            flushIfNeeded()
        }
        flush()
        logger.i {
            "Versions import: withContent=$versionsWithContent, metadataOnly=$metadataOnlyVersions, " +
                "versionLines=$versionLineRows, segmentsUnmatched=$segmentsUnmatched, " +
                "duplicateRefs=$duplicateRefs, emptyWalks=$emptyWalks, filesSkipped=$filesSkipped, " +
                "blacklisted=$versionsBlacklisted, foreignLanguage=$versionsForeignLanguage"
        }
        titlesUsage.logSummary()
        combinedVersions.entries.filter { it !in matchedCombinations }.forEach {
            logger.w { "$COMBINED_VERSIONS_RESOURCE: no imported version matched: ${it.bookKey} / ${it.versionTitle}" }
        }
    }

    // merged.json's `versions` pairs carry no language field at all, so these rows
    // are not language-gated; they are metadata-only (hasContent=0, no foreign text).
    private fun importMetadataOnly(input: BookInput) {
        input.versionsMeta.distinctBy { it.title }.forEach { meta ->
            if (isBlocked(input, meta.title, heVersionTitle = null)) {
                skipBlacklisted(input, meta.title)
                return@forEach
            }
            versionBatch += BookVersion(
                id = allocator.bookVersionId(input.bookId, meta.title),
                bookId = input.bookId,
                versionTitle = meta.title,
                heVersionTitle = titlesUsage.resolve(input.heTitle, input.enTitle, meta.title, null),
                versionSource = meta.source,
                hasContent = false,
            )
            metadataOnlyVersions++
        }
    }

    private fun readEditions(
        input: BookInput,
        versionFiles: List<Path>,
        lineKeyToId: Map<Pair<String, Int>, Long>,
    ): BookEditions {
        val schemaFile = input.schemaFilePath?.let(Path::of)
        val schemaObj = schemaFile
            ?.let { runCatching { json.parseToJsonElement(it.readText()).jsonObject["schema"]?.jsonObject }.getOrNull() }
            ?: return BookEditions(files = null)

        // ref -> lineId of the book's (merged) lines; first occurrence wins,
        // mirrored by the first-wins on the version-walk side below.
        var duplicateRefs = 0
        val mergedLineIdByRef = HashMap<String, Long>(input.refEntries.size)
        input.refEntries.forEach { entry ->
            val lineId = lineKeyToId[input.bookPath to (entry.lineIndex - 1)] ?: return@forEach
            if (mergedLineIdByRef.putIfAbsent(entry.ref, lineId) != null) duplicateRefs++
        }
        val titleSegmentRefs = input.refEntries
            .filter { it.lineIndex - 1 in input.titleSegmentHeadingLines }
            .mapTo(HashSet()) { it.ref }

        // Declared files go last so their priority can be set above all the others.
        val orderedFiles = versionFiles.sortedBy { input.preferredVersionFileNames.lastIndexOf(it.fileName.name) }
        return BookEditions(
            orderedFiles.map { it to readVersionFile(input, it, schemaObj, mergedLineIdByRef, titleSegmentRefs) },
            duplicateRefs,
        )
    }

    private fun readVersionFile(
        input: BookInput,
        file: Path,
        schemaObj: JsonObject,
        mergedLineIdByRef: Map<String, Long>,
        titleSegmentRefs: Set<String>,
    ): VersionFile {
        val doc = runCatching { json.parseToJsonElement(file.readText()).jsonObject }.getOrNull()
            ?: return VersionFile.Unusable("Version file unparsable, skipped")
        val versionTitle = doc["versionTitle"]?.stringOrNull()?.trim()?.takeIf { it.isNotEmpty() }
        val textElement = doc["text"]
        if (versionTitle == null || textElement == null) {
            return VersionFile.Unusable("Version file missing versionTitle/text, skipped")
        }
        // `language` הוא "he" בכל קובץ מהדורה בייצוא; השפה בפועל היא actualLanguage בלבד.
        val actualLanguage = doc["actualLanguage"]?.stringOrNull()?.trim()?.takeIf { it.isNotEmpty() }
            ?: throw MissingVersionLanguageException(
                "actualLanguage חסר בקובץ המהדורה, ובלעדיו אי אפשר לקבוע את שפתה: $file. " +
                    "יש לתקן את הייצוא."
            )
        // עברית בלבד נכנסת ל-DB; כל שפה אחרת נחסמת, יידיש בכלל זה.
        if (actualLanguage != "he") return VersionFile.Foreign(versionTitle, actualLanguage)
        val heVersionTitle = doc["versionTitleInHebrew"]?.stringOrNull()?.trim()?.takeIf { it.isNotEmpty() }
        if (isBlocked(input, versionTitle, heVersionTitle)) return VersionFile.Blocked(versionTitle)

        val walk = payloadReader.walkTextWithSchema(
            schemaObj = schemaObj,
            textElement = textElement,
            bookHeTitle = input.heTitle,
            bookEnTitle = input.enTitle,
            collectLineKeyOverrides = false,
            // Each edition retains its own text, including title segments
            // whose corresponding main-text segment was not folded.
            foldTitleSegments = false,
            versionTitle = versionTitle,
        )
        var duplicateRefs = 0
        var segmentsUnmatched = 0
        val rows = ArrayList<VersionLine>(walk.refs.size)
        val seenRefs = HashSet<String>(walk.refs.size)
        val correction = sefariaLineCorrection(input.enTitle, versionTitle, walk.cleanShifts, walk.generatedInsertions)
        walk.refs.forEach { ref ->
            // The reader checked all Hebrew editions before folding these
            // main-text refs. Other refs always retain their edition text.
            if (ref.ref in titleSegmentRefs) return@forEach
            if (!seenRefs.add(ref.ref)) {
                duplicateRefs++
                return@forEach
            }
            val lineId = mergedLineIdByRef[ref.ref]
            if (lineId == null) {
                // טקסט ראשי ממהדורה מוצהרת אינו איחוד המהדורות — כתובת שאין לה
                // שורה נופלת בקול, כי אין לאן לשמור אותה.
                val declared = input.preferredVersionFileNames
                if (declared.isNotEmpty()) throw PreferredVersionRefGapException(
                    "preferred_versions.txt: ${input.heTitle} נקרא מ-${declared.joinToString(" + ")}, " +
                        "ולמהדורה \"$versionTitle\" יש כתובת ללא שורה מקבילה: ${ref.ref}. " +
                        "לחסום את המהדורה ב-black_versions.txt או לתקן את המיפוי."
                )
                // A merged-based book keeps the original invariant (merged = union
                // of versions); an unmatched address is counted, never guessed.
                segmentsUnmatched++
                return@forEach
            }
            val idx = ref.lineIndex - 1
            val sourceContent = SefariaSameTractateRefs.strip(walk.lines[idx], input.sameTractateHeTitle)
            val content = correction?.invoke(sourceContent, idx, ref.ref) ?: sourceContent
            rows += VersionLine(
                versionId = 0,
                lineId = lineId,
                content = encodeBareAngleBrackets(content).let {
                    if (input.boldDashDibburim) SefariaTalmudDibburBold.bold(it) else it
                }.let { stripSefariaRefLinks(it).content },
                charCount = countVisibleChars(content),
            )
        }
        return VersionFile.Edition(
            BookVersion(
                id = 0,
                bookId = input.bookId,
                versionTitle = versionTitle,
                heVersionTitle = heVersionTitle,
                versionSource = doc["versionSource"]?.stringOrNull(),
                priority = doc["priority"]?.stringOrNull()?.toDoubleOrNull(),
                license = doc["license"]?.stringOrNull(),
                versionNotes = doc["versionNotes"]?.stringOrNull(),
                heVersionNotes = doc["versionNotesInHebrew"]?.stringOrNull(),
            ),
            rows, duplicateRefs, segmentsUnmatched,
        )
    }

    private suspend fun importEditions(input: BookInput, versionFiles: List<Path>, editions: BookEditions) {
        if (editions.files == null) {
            logger.w { "Versions of ${input.enTitle} skipped: schema unreadable at ${input.schemaFilePath}" }
            filesSkipped += versionFiles.size
            return
        }
        duplicateRefs += editions.duplicateRefs
        val declared = input.preferredVersionFileNames
        var maxOtherPriority: Double? = null
        // The first declared edition's row; later declared files fill its gaps in the
        // book's text, so their lines join that same edition instead of a row of their own.
        var primaryVersionId: Long? = null
        var primaryVersion: BookVersion? = null
        val primaryLineIds = HashSet<Long>()
        val combinedEditions = LinkedHashMap<CombinedVersion, CombinedEdition>()

        for ((file, read) in editions.files) {
            val edition = when (read) {
                is VersionFile.Unusable -> {
                    logger.w { "${read.reason}: $file" }
                    filesSkipped++
                    continue
                }
                is VersionFile.Foreign -> {
                    versionsForeignLanguage++
                    logger.i { "Version skipped, actualLanguage=${read.language}: ${input.heTitle} / ${read.versionTitle}" }
                    continue
                }
                is VersionFile.Blocked -> {
                    skipBlacklisted(input, read.versionTitle)
                    continue
                }
                is VersionFile.Edition -> read
            }
            duplicateRefs += edition.duplicateRefs
            segmentsUnmatched += edition.segmentsUnmatched
            val versionTitle = edition.version.versionTitle
            val rank = declared.lastIndexOf(file.fileName.name).takeIf { it >= 0 }
            val foldInto = primaryVersionId.takeIf { rank != null && rank > 0 }
            val combination = combinedVersions.find(input.heTitle, input.enTitle, versionTitle)
            check(combination == null || rank == null) {
                "${input.heTitle} / $versionTitle מוצהרת גם ב-preferred_versions.txt וגם ב-$COMBINED_VERSIONS_RESOURCE"
            }
            val combinedEdition = combination?.let { combinedEditions.getOrPut(it) { CombinedEdition() } }
            val editionTitle = combination?.versionTitle ?: versionTitle
            val versionId = foldInto ?: allocator.bookVersionId(input.bookId, editionTitle)
            // Same rule as the text merge: the first declared edition wins.
            val rows = edition.rows.filterNot { foldInto != null && it.lineId in primaryLineIds }
                .filter { combinedEdition?.lineIds?.add(it.lineId) ?: true }
                .map { it.copy(versionId = versionId) }
            if (rows.isEmpty()) {
                emptyWalks++
                logger.w { "Version walk yielded no lines: ${input.enTitle} / $versionTitle" }
            }
            if (foldInto != null) {
                logger.i { "Version folded into the declared edition: ${input.heTitle} / $versionTitle" }
                rows.mapTo(primaryLineIds) { it.lineId }
                versionLineRows += rows.size
                lineBatch += rows
                continue
            }
            if (rank == 0) {
                primaryVersionId = versionId
                rows.mapTo(primaryLineIds) { it.lineId }
            }
            val sefariaPriority = edition.version.priority
            val priority = if (rank == null) {
                if (sefariaPriority != null) {
                    maxOtherPriority = maxOf(maxOtherPriority ?: sefariaPriority, sefariaPriority)
                }
                sefariaPriority
            } else {
                (maxOtherPriority ?: 0.0) + (declared.size - rank)
            }
            val version = edition.version.copy(
                id = versionId,
                versionTitle = editionTitle,
                heVersionTitle = combination?.heVersionTitle ?: titlesUsage.resolve(
                    input.heTitle, input.enTitle, versionTitle, edition.version.heVersionTitle,
                ),
                priority = priority,
                hasContent = rows.isNotEmpty(),
            )
            if (combinedEdition != null) {
                // Row and lines wait for all the parts, so the row still lands first.
                if (combinedEdition.row == null) combinedEdition.row = version
                combinedEdition.partTitles += versionTitle
                combinedEdition.lines += rows
                continue
            }
            if (rank == 0) {
                // Delay this row until all supplements have contributed. Even an
                // empty first file owns the combined edition and its metadata.
                primaryVersion = version
            } else {
                versionBatch += version
                if (rows.isNotEmpty()) versionsWithContent++
            }
            versionLineRows += rows.size
            lineBatch += rows
            // Ordinary editions flush independently. Declared files retain at
            // most one combined edition until its final hasContent is known.
            if (rank == null) flushIfNeeded()
        }
        primaryVersion?.let { version ->
            val hasContent = primaryLineIds.isNotEmpty()
            versionBatch += version.copy(hasContent = hasContent)
            if (hasContent) versionsWithContent++
        }
        combinedEditions.forEach { (combination, edition) ->
            val row = edition.row ?: return@forEach
            matchedCombinations += combination
            val missing = combination.partTitles - edition.partTitles
            if (missing.isNotEmpty()) {
                logger.w { "$COMBINED_VERSIONS_RESOURCE: ${input.heTitle}: parts not imported: $missing" }
            }
            val hasContent = edition.lines.isNotEmpty()
            versionBatch += row.copy(hasContent = hasContent)
            if (hasContent) versionsWithContent++
            versionLineRows += edition.lines.size
            lineBatch += edition.lines
        }
    }

    private fun isBlocked(input: BookInput, versionTitle: String, heVersionTitle: String?): Boolean {
        if (blacklist.isEmpty()) return false
        val bookKeys = setOfNotNull(normalizeTitleKey(input.heTitle), normalizeTitleKey(input.enTitle))
        val versionKeys = setOfNotNull(normalizeTitleKey(versionTitle), normalizeTitleKey(heVersionTitle))
        return blacklist.isBlocked(bookKeys, versionKeys)
    }

    private fun skipBlacklisted(input: BookInput, versionTitle: String) {
        versionsBlacklisted++
        logger.i { "Version blacklisted: ${input.heTitle} / $versionTitle" }
    }

    private suspend fun flushIfNeeded() {
        // book_version rows always land before their version_line rows.
        if (versionBatch.size >= SefariaImportTuning.LINE_BATCH_SIZE ||
            lineBatch.size >= SefariaImportTuning.LINE_BATCH_SIZE
        ) {
            flush()
        }
    }

    private suspend fun flush() {
        if (versionBatch.isNotEmpty()) {
            repository.insertBookVersionsBatch(versionBatch)
            versionBatch.clear()
        }
        if (lineBatch.isNotEmpty()) {
            repository.insertVersionLinesBatch(lineBatch)
            lineBatch.clear()
        }
    }
}

/** The same deterministic edition file set for title validation and text import. */
internal fun discoverSefariaVersionFiles(sourceDirPath: String?): List<Path> {
    val dir = sourceDirPath?.let(Path::of) ?: return emptyList()
    if (!Files.isDirectory(dir)) return emptyList()
    return Files.list(dir).use { stream ->
        stream.filter { Files.isRegularFile(it) }
            .filter { it.fileName.name.endsWith(".json", ignoreCase = true) }
            .filter { !it.fileName.name.equals("merged.json", ignoreCase = true) }
            .sorted()
            .toList()
    }
}
