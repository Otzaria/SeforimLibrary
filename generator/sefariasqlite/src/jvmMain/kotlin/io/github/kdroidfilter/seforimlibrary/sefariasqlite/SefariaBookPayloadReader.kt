package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.changes.SefariaJsonInventory
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.JsonToken
import io.github.kdroidfilter.seforimlibrary.core.models.PubDate
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap
import kotlin.io.path.exists
import kotlin.io.path.name
import kotlin.io.path.readText

/** A shared author mapping failure must abort the import, never discard a book. */
internal class SefariaAuthorMappingException(cause: Exception) :
    IllegalStateException("Failed to load or apply the Sefaria author mapping", cause)

internal class SefariaBookPayloadReader(
    private val json: Json,
    private val logger: Logger,
    // Sefaria's wider author-name vocabulary. Defaults to empty so an export
    // without authors.json — and every existing caller — behaves as before.
    private val authorTitles: SefariaAuthorTitles = SefariaAuthorTitles.EMPTY,
    // מיפוי מוצהר של ספרים שמיובאים מקובץ גרסה ולא מ-merged.json.
    // ריק כברירת מחדל, כך שכל ספר שאינו במיפוי נקרא בדיוק כמו קודם.
    private val preferredVersions: SefariaPreferredVersions = SefariaPreferredVersions.Empty,
    // ForDB/sefaria_author_changes.csv, applied to the author line in the body
    // so it reads exactly as the `author` table does. Identity by default.
    private val canonicalAuthorName: (String) -> String? = { it },
    // Reviewed fixes to `base_text_titles`; empty, so each schema is read as Sefaria ships it.
    private val baseTextCorrections: SefariaBaseTextCorrections = SefariaBaseTextCorrections.Empty,
    // ForDB/book_renames.csv, applied to the book's own heading. The `book` row is
    // renamed after the import, by the same rules (see renameBookTitle).
    private val bookTitleRenames: List<Pair<String, String>> = emptyList(),
    private val selection: SefariaSelection = SefariaSelection.AllowAll,
    private val sectionTopics: SefariaSectionTopics = SefariaSectionTopics.Empty,
) {
    // Set by the read entry points before any book is walked (see readBaseTexts).
    @Volatile
    private var baseTextLetters: BaseTextLetters = BaseTextLetters.EMPTY

    internal data class SelectedBookReadStats(
        val mergedFilesScanned: Int,
        val payloadsLoaded: Int,
    )

    fun buildSchemaLookup(schemaDir: Path): Map<String, Path> {
        val lookup = ConcurrentHashMap<String, Path>()
        Files.newDirectoryStream(schemaDir) { it.fileName.toString().endsWith(".json") }.use { ds ->
            for (schemaPath in ds) {
                runCatching {
                    val obj = json.parseToJsonElement(schemaPath.readText()).jsonObject
                    val schemaObj = obj["schema"]?.jsonObject ?: return@runCatching
                    listOf(schemaObj["title"]?.stringOrNull(), schemaObj["heTitle"]?.stringOrNull()).forEach { key ->
                        normalizeTitleKey(key)?.let { normalized ->
                            lookup.putIfAbsent(normalized, schemaPath)
                        }
                    }
                }
            }
        }
        return lookup
    }

    /**
     * Preserve the legacy Files.walk discovery order: new book/line IDs are
     * allocated sequentially, so sorting by path would renumber books without
     * any content change. The bounded writer consumes precisely this order.
     * Full cross-filesystem reproducibility still needs a pinned source tree
     * and matching enumeration order.
     */
    internal fun mergedFiles(jsonDir: Path): List<Path> = SefariaJsonInventory.scan(jsonDir).mergedFiles

    /** One-time preparation of the handful of base texts needed for letter matching. */
    internal fun prepareBaseTexts(
        mergedFiles: List<Path>,
        schemaDir: Path,
        schemaLookup: Map<String, Path>,
    ) {
        readBaseTexts(mergedFiles, schemaDir, schemaLookup)
    }

    /**
     * Compatibility helper for small fixtures/tests. Production uses the
     * metadata scan and SefariaBoundedInput, never a list of all BookPayloads.
     */
    suspend fun readBooksInParallel(
        jsonDir: Path,
        schemaDir: Path,
        schemaLookup: Map<String, Path>
    ): List<BookPayload> {
        val files = mergedFiles(jsonDir)
        logger.i { "Found ${files.size} merged.json files to process" }
        val baseTexts = readBaseTexts(files, schemaDir, schemaLookup)
        return files.mapNotNull { path ->
            (baseTexts[path] ?: parseBookFile(path, schemaDir, schemaLookup))?.precomputeLineData()
        }
    }

    /**
     * Streams only top-level titles for all merged files and materializes
     * candidate payloads one at a time. Payload construction remains identical
     * to the regular importer, while unrelated book text never enters memory.
     */
    internal fun readSelectedBooks(
        jsonDir: Path,
        schemaDir: Path,
        schemaLookup: Map<String, Path>,
        candidatePrimaryHeTitles: Set<String>,
        consume: (BookPayload) -> Unit,
    ): SelectedBookReadStats {
        var scanned = 0
        var loaded = 0
        val mergedFiles = Files.walk(jsonDir).use { stream ->
            stream.filter { Files.isRegularFile(it) && it.fileName.name.equals("merged.json", ignoreCase = true) }
                .sorted()
                .toList()
        }
        readBaseTexts(mergedFiles, schemaDir, schemaLookup)
        for (textPath in mergedFiles) {
            scanned++
            val header = readTopLevelTitles(textPath)
            val schemaPath = resolveSchemaPath(
                title = header.first,
                heTitle = header.second,
                folderName = textPath.parent?.fileName?.name,
                schemaDir = schemaDir,
                lookup = schemaLookup,
            ) ?: continue
            val schemaHeader = readSchemaTitles(schemaPath)
            if (sequenceOf(header.second, schemaHeader.second).filterNotNull()
                    .none { it in candidatePrimaryHeTitles }
            ) continue
            parseBookFile(textPath, schemaDir, schemaLookup)?.let {
                loaded++
                consume(it)
            }
        }
        return SelectedBookReadStats(scanned, loaded)
    }

    /** Reads the books whose itags letter another book's notes, ahead of that book. */
    private fun readBaseTexts(
        mergedFiles: List<Path>,
        schemaDir: Path,
        schemaLookup: Map<String, Path>,
    ): Map<Path, BookPayload> {
        val bases = mergedFiles
            .filter { readLeadingTitle(it) in BASE_TEXT_LETTERING_BASES }
            .mapNotNull { path -> parseBookFile(path, schemaDir, schemaLookup)?.let { path to it } }
            .filter { (_, payload) -> payload.enTitle in BASE_TEXT_LETTERING_BASES }
            .toMap()
        baseTextLetters = BaseTextLetters.from(bases.values)
        return bases
    }

    // "title" opens every merged.json, so this reads a few bytes of each file.
    private fun readLeadingTitle(path: Path): String? {
        JsonFactory().createParser(path.toFile()).use { parser ->
            if (parser.nextToken() != JsonToken.START_OBJECT) return null
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                val name = parser.currentName
                val token = parser.nextToken()
                if (name == "title") return if (token == JsonToken.VALUE_STRING) parser.text else null
                parser.skipChildren()
            }
        }
        return null
    }

    private fun readTopLevelTitles(path: Path): Pair<String?, String?> {
        var title: String? = null
        var heTitle: String? = null
        JsonFactory().createParser(path.toFile()).use { parser ->
            require(parser.nextToken() == JsonToken.START_OBJECT) { "Expected object in $path" }
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                require(parser.currentToken == JsonToken.FIELD_NAME) { "Expected field in $path" }
                val name = parser.currentName
                val token = parser.nextToken()
                if (token == JsonToken.VALUE_STRING && name == "title") title = parser.text
                if (token == JsonToken.VALUE_STRING && name == "heTitle") heTitle = parser.text
                parser.skipChildren()
            }
        }
        return title to heTitle
    }

    private fun readSchemaTitles(path: Path): Pair<String?, String?> {
        val root = json.parseToJsonElement(path.readText()).jsonObject
        val schema = root["schema"]?.jsonObject ?: return null to null
        return schema["title"]?.stringOrNull() to schema["heTitle"]?.stringOrNull()
    }

    internal fun parseBookFile(
        textPath: Path,
        schemaDir: Path,
        schemaLookup: Map<String, Path>
    ): BookPayload? = prepareBook(textPath) {
        readHeader(textPath, schemaDir, schemaLookup)?.let(::buildPayload)
    }

    /**
     * Everything [parseBookFile] reads except the text walk, with the same failure
     * handling: null when it would be null before walking, the same fatal exceptions.
     */
    internal fun readBookHeader(
        textPath: Path,
        schemaDir: Path,
        schemaLookup: Map<String, Path>,
    ): BookHeader? = prepareBook(textPath) { readHeader(textPath, schemaDir, schemaLookup) }

    private inline fun <T : Any> prepareBook(textPath: Path, read: () -> T?): T? =
        runCatching(read).onFailure { e ->
            // גרסה מוצהרת שחסרה בייצוא היא שגיאת קלט — לא בולעים אותה.
            if (e is MissingPreferredVersionException) throw e
            if (e is SefariaSchemaException) throw e
            if (e is SefariaAuthorMappingException) throw e
            if (e is SefariaSelectionException) throw e
            logger.w(e) { "Failed to prepare book from $textPath" }
        }.getOrNull()

    internal class BookHeader(
        val textPath: Path,
        val preferredPath: Path?,
        /** All declared files, in order; [preferredPath] is the first. */
        val preferredPaths: List<Path>,
        val textJson: JsonObject,
        val textElement: JsonElement,
        val schemaPath: Path,
        val schemaObj: JsonObject,
        val heTitle: String,
        val enTitle: String,
        val categoriesHe: List<String>,
        val categoriesEn: List<String>,
        val authorLines: List<String>,
        val authors: List<String>,
        val sameTractateHeTitle: String?,
        val singleVersionTitle: String?,
        val versionsMeta: List<VersionMeta>,
        val description: String?,
        val heShortDesc: String?,
        val pubDates: List<PubDate>,
        val altStructures: List<AltStructurePayload>,
        val rawDependence: String?,
        val dependence: Dependence?,
        val declaredBaseTextTitleKeys: List<String>,
        val baseTextMapping: String?,
        val inferredBaseTextTitleKeys: List<String>,
        val collectiveTitleHe: String?,
        val collectiveTitleEn: String?,
        val titleAliasKeys: List<String>,
        val isReferenceWork: Boolean,
    )

    /** merged.json, with its text rebuilt from the approved editions when others supplied part of it. */
    private fun approvedText(textPath: Path, mergedJson: JsonObject): JsonObject {
        val files = selection.textFrom(textPath) ?: return mergedJson
        val editions = files.map { file ->
            runCatching { json.parseToJsonElement(file.readText()).jsonObject }
                .getOrElse { throw SefariaSelectionException("$file, part of an approved text, cannot be read: $it") }
        }
        val text = editions.map { it["text"] }.reduceOrNull(::mergeVersionTexts)
            ?: throw SefariaSelectionException("$textPath: the approved editions hold no text")
        val versions = editions.map { JsonArray(listOf(it.getValue("versionTitle"), it["versionSource"] ?: JsonNull)) }
        return JsonObject(mergedJson + mapOf("text" to text, "versions" to JsonArray(versions)))
    }

    private fun readHeader(
        textPath: Path,
        schemaDir: Path,
        schemaLookup: Map<String, Path>
    ): BookHeader? {
        val mergedJson = json.parseToJsonElement(textPath.readText()).jsonObject
        val preferredPaths = preferredVersions.resolve(
            mergedPath = textPath,
            enTitle = mergedJson["title"]?.stringOrNull(),
            heTitle = mergedJson["heTitle"]?.stringOrNull(),
        )
        val preferredPath = preferredPaths.firstOrNull()
        // The first declared file is the book's text (and its metadata); every
        // later file fills only the addresses the earlier ones leave empty.
        val textJson = preferredPaths
            .map { json.parseToJsonElement(it.readText()).jsonObject }
            .reduceOrNull { primary, fill ->
                val text = mergeVersionTexts(primary["text"], fill["text"])
                if (text == null) primary else JsonObject(primary + ("text" to text))
            }
            ?: approvedText(textPath, mergedJson)
        val fileTitle = textJson["title"]?.stringOrNull()
        val fileHeTitle = textJson["heTitle"]?.stringOrNull()
        val folderName = textPath.parent?.fileName?.name

        val schemaPath = resolveSchemaPath(
            title = fileTitle,
            heTitle = fileHeTitle,
            folderName = folderName,
            schemaDir = schemaDir,
            lookup = schemaLookup
        ) ?: return null

        val schemaJson = json.parseToJsonElement(schemaPath.readText()).jsonObject
        val schemaObj = schemaJson["schema"]?.jsonObject ?: return null
        val englishTitle = schemaObj["title"]?.stringOrNull() ?: fileTitle ?: folderName ?: return null
        val hebrewTitle = schemaObj["heTitle"]?.stringOrNull() ?: fileHeTitle ?: englishTitle

        val textElement = textJson["text"] ?: return null
        val categories = schemaJson["heCategories"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull }
            ?: schemaObj["heCategories"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull }
            ?: textJson["categories"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull }
            ?: emptyList()

        // Unsanitized: the whole-unit ref sets gate on Sefaria's own
        // English category paths ("Talmud/Bavli", "Mishnah", …).
        val categoriesEn = schemaJson["categories"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull }
            ?: schemaObj["categories"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull }
            ?: emptyList()

        // `slug` is the topic id authors.json is keyed by; it is what lets a
        // bare "אברהם יצחק הכהן קוק" become "הרב אברהם יצחק הכהן קוק".
        // Without authors.json this resolves to the schema name unchanged.
        val authorEntries = schemaJson["authors"]?.jsonArray?.mapNotNull { author ->
            resolveSefariaAuthorName(author)?.let { he ->
                he to author.jsonObject["slug"]?.stringOrNull()
            }
        }.orEmpty()
        // Keep one body line per source author, even when canonical names
        // coincide. Removing a line shifts every later manual-link coordinate.
        // A removed name (null) leaves an empty line, so no coordinate moves.
        val mappedAuthors = authorEntries.map { (he, slug) ->
            val displayName = authorTitles.displayName(slug, he)
            val canonical = try {
                canonicalAuthorName(displayName)
            } catch (e: Exception) {
                throw SefariaAuthorMappingException(e)
            }
            displayName to canonical
        }
        val authorLines = mappedAuthors.map { (_, canonical) -> canonical.orEmpty() }
        val authors = mappedAuthors.mapNotNull { it.second }.distinct()
        val declaredBaseTextTitles = baseTextCorrections.apply(
            englishTitle,
            schemaJson["base_text_titles"]?.jsonArray ?: schemaObj["base_text_titles"]?.jsonArray,
            logger,
        )
        val sameTractateHeTitle = sameTractateHeTitle(
            baseTextCorrections.referenceBaseTitle(englishTitle, declaredBaseTextTitles), schemaDir, schemaLookup,
        )
        // merged.json "versions" is a list of [title, url] pairs. A single
        // entry means the merged text IS that version verbatim — the
        // precondition for exact charLevelData offsets.
        val singleVersionTitle = (textJson["versions"] as? JsonArray)
            ?.takeIf { it.size == 1 }
            ?.let { (it.first() as? JsonArray)?.firstOrNull()?.stringOrNull() }
            ?.trim()?.takeIf { it.isNotEmpty() }
        val versionsMeta = (textJson["versions"] as? JsonArray)?.mapNotNull { el ->
            val pair = el as? JsonArray ?: return@mapNotNull null
            val title = pair.getOrNull(0)?.stringOrNull()?.trim()?.takeIf { it.isNotEmpty() }
                ?: return@mapNotNull null
            VersionMeta(title = title, source = pair.getOrNull(1)?.stringOrNull())
        } ?: emptyList()
        val description = extractDescription(schemaJson, schemaObj)
        val heShortDesc = extractShortDescription(schemaJson, schemaObj)
        val pubDates = extractPubDates(schemaJson, schemaObj)
        val altStructures = SefariaAltNodeNameFixes.apply(englishTitle, parseAltStructures(schemaJson), logger)
        val rawDependence = extractRawDependence(schemaJson, schemaObj)
        val dependence = rawDependence?.let(::mapDependence)
        val declaredBaseTextTitleKeys = extractBaseTextTitleKeys(declaredBaseTextTitles)
        // When Sefaria didn't ship `base_text_titles` (≈ 74 books, e.g.
        // Nachalat Avot on Avot, Bartenura on Torah, Ralbag on Torah),
        // try to recover the base from the title's "X on Y" / "X על Y"
        // pattern. Kept separate from declared keys — provenance INFERRED.
        val inferredBaseTextTitleKeys = if (declaredBaseTextTitleKeys.isEmpty() && dependence != null) {
            extractBaseKeysFromTitle(englishTitle, hebrewTitle)
        } else {
            emptyList()
        }
        val collectiveTitleObj = schemaJson["collective_title"] as? JsonObject
        val collectiveTitleEn = collectiveTitleObj?.get("en")?.stringOrNull()?.trim()?.takeIf { it.isNotEmpty() }
        val collectiveTitleHe = collectiveTitleObj?.get("he")?.stringOrNull()?.trim()?.takeIf { it.isNotEmpty() }
        val titleAliasKeys = extractTitleAliasKeys(schemaJson, schemaObj)
        val isReferenceWork = schemaJson["categories"]?.jsonArray
            ?.firstOrNull()?.jsonPrimitive?.contentOrNull == "Reference"

        return BookHeader(
            textPath = textPath,
            preferredPath = preferredPath,
            preferredPaths = preferredPaths,
            textJson = textJson,
            textElement = textElement,
            schemaPath = schemaPath,
            schemaObj = schemaObj,
            heTitle = hebrewTitle,
            enTitle = englishTitle,
            categoriesHe = flattenTalmudCategories(categories.map { sanitizeFolder(it) }),
            categoriesEn = categoriesEn,
            authorLines = authorLines,
            authors = authors,
            sameTractateHeTitle = sameTractateHeTitle,
            singleVersionTitle = singleVersionTitle,
            versionsMeta = versionsMeta,
            description = description,
            heShortDesc = heShortDesc,
            pubDates = pubDates,
            altStructures = altStructures,
            rawDependence = rawDependence,
            dependence = dependence,
            declaredBaseTextTitleKeys = declaredBaseTextTitleKeys,
            baseTextMapping = if (declaredBaseTextTitles?.size == 1) extractBaseTextMapping(schemaJson, schemaObj) else null,
            inferredBaseTextTitleKeys = inferredBaseTextTitleKeys,
            collectiveTitleHe = collectiveTitleHe,
            collectiveTitleEn = collectiveTitleEn,
            titleAliasKeys = titleAliasKeys,
            isReferenceWork = isReferenceWork,
        )
    }

    private fun buildPayload(header: BookHeader): BookPayload {
        val textPath = header.textPath
        val englishTitle = header.enTitle
        val hebrewTitle = header.heTitle
        val guide = SefariaGuideSubheadings.forMain(header, json, logger)
        val topics = sectionTopics.forBook(englishTitle)
        fun build(preservedTitleRefs: Set<String> = emptySet(), recordStats: Boolean = true) =
            buildBookContent(
                schemaObj = header.schemaObj,
                textElement = header.textElement,
                bookHeTitle = hebrewTitle,
                bookEnTitle = englishTitle,
                authors = header.authorLines,
                guide = guide,
                preservedTitleRefs = preservedTitleRefs,
                recordStats = recordStats,
                collectSectionAddresses = topics != null,
            )
        val initial = build()
        // A heading cannot carry an edition's text overlay. Only fold a title
        // when no Hebrew edition has different text at the same address.
        val preservedTitleRefs = findTitleVariantRefs(initial, textPath.parent, header.schemaObj, hebrewTitle, englishTitle)
        val normalized = SefariaSameTractateRefs.apply(
            if (preservedTitleRefs.isEmpty()) initial else build(preservedTitleRefs, recordStats = false),
            header.sameTractateHeTitle,
        )
        val completed = SefariaKetubotSourceCompletion.apply(englishTitle, normalized)
        val enriched = topics?.apply(completed, logger) ?: completed
        val titled = enriched.withBookHeading(
            hebrewTitle,
            sefariaBookHeading(hebrewTitle, header.collectiveTitleEn, bookTitleRenames),
        )
        val (lines, refs, headings, cleanShifts, lineKeyHashOverrides, simanTopicLines, omittedLinesBefore, titleSegmentHeadingLines, _, paragraphLineIndexes, turCmSeifLineIndexes, generatedInsertions) = titled
        val description = header.description.let {
            if (completed === normalized) it else SefariaKetubotSourceCompletion.withAttribution(it)
        }

        return BookPayload(
            heTitle = hebrewTitle,
            enTitle = englishTitle,
            categoriesHe = header.categoriesHe,
            lines = lines,
            refEntries = refs,
            headings = headings,
            authors = header.authors,
            description = description,
            heShortDesc = header.heShortDesc,
            pubDates = header.pubDates,
            altStructures = header.altStructures,
            dependence = header.dependence,
            rawDependence = header.rawDependence,
            declaredBaseTextTitleKeys = header.declaredBaseTextTitleKeys,
            baseTextMapping = header.baseTextMapping,
            inferredBaseTextTitleKeys = header.inferredBaseTextTitleKeys,
            collectiveTitleHe = header.collectiveTitleHe,
            collectiveTitleEn = header.collectiveTitleEn,
            titleAliasKeys = header.titleAliasKeys,
            singleVersionTitle = header.singleVersionTitle,
            sourceVersionTitle = if (header.preferredPath != null) {
                header.textJson["versionTitle"]?.stringOrNull()?.trim()
            } else {
                header.singleVersionTitle
            },
            cleanShiftByLineIndex = cleanShifts,
            lineKeyHashOverrides = lineKeyHashOverrides,
            omittedLinesBefore = omittedLinesBefore,
            titleSegmentHeadingLines = titleSegmentHeadingLines,
            simanTopicLines = simanTopicLines,
            versionsMeta = header.versionsMeta,
            sourceDirPath = textPath.parent?.toString(),
            schemaFilePath = header.schemaPath.toString(),
            preferredVersionFileNames = header.preferredPaths.map { it.fileName.name },
            categoriesEn = header.categoriesEn,
            boldDashDibburim = SefariaTalmudDibburBold.appliesTo(header.categoriesEn, header.dependence, lines),
            isReferenceWork = header.isReferenceWork,
            sameTractateHeTitle = header.sameTractateHeTitle,
            paragraphLineIndexes = paragraphLineIndexes,
            turCmSeifLineIndexes = turCmSeifLineIndexes,
            generatedInsertionByLineIndex = generatedInsertions,
        )
    }

    private fun resolveSchemaPath(
        title: String?,
        heTitle: String?,
        folderName: String?,
        schemaDir: Path,
        lookup: Map<String, Path>
    ): Path? {
        val candidates = listOfNotNull(title, heTitle, folderName?.replace('_', ' '), folderName)
        for (candidate in candidates) {
            val normalized = normalizeTitleKey(candidate)
            if (normalized != null) {
                val fromLookup = lookup[normalized]
                if (fromLookup != null) return fromLookup
            }
            val path = schemaDir.resolve("${candidate.replace(" ", "_")}.json")
            if (path.exists()) return path
        }
        return null
    }

    /**
     * When a book has `dependence != null` but no `base_text_titles`, try to
     * recover the declared base from the title's "X on Y" or "X על Y" pattern.
     * Returns the normalized title key(s) for "Y", which the importer's first
     * pass will resolve against `normalizedTitleToBookId` (including aliases).
     *
     * Drops empty or whitespace-only results — unresolvable keys are silently
     * skipped at resolution time, so we don't filter further here.
     */
    private fun extractBaseKeysFromTitle(enTitle: String?, heTitle: String?): List<String> {
        val out = mutableListOf<String>()
        enTitle?.let {
            val idx = it.lastIndexOf(" on ")
            if (idx > 0) {
                normalizeTitleKey(it.substring(idx + 4).trim())?.let(out::add)
            }
        }
        heTitle?.let {
            val idx = it.lastIndexOf(" על ")
            if (idx > 0) {
                normalizeTitleKey(it.substring(idx + 4).trim())?.let(out::add)
                // Also try without the leading definite article "ה" (e.g. "התורה" → "תורה").
                val raw = it.substring(idx + 4).trim()
                if (raw.startsWith("ה") && raw.length > 1) {
                    normalizeTitleKey(raw.substring(1))?.let(out::add)
                }
            }
        }
        return out.distinct()
    }

    /**
     * Extracts all Sefaria-recognised title aliases for the book. Used by the
     * importer to populate `normalizedTitleToBookId` so that title-pattern
     * base parsing (e.g. "X on Avot" → Pirkei Avot) can resolve abbreviated
     * names that aren't the primary `title`/`heTitle`.
     *
     * Filters out HTML-marked variants (`<i>Pirkei Avot</i>`) to avoid noise.
     */
    private fun extractTitleAliasKeys(schemaJson: JsonObject, schemaObj: JsonObject): List<String> {
        val out = mutableListOf<String>()
        fun ingest(key: String) {
            (schemaJson[key]?.jsonArray ?: schemaObj[key]?.jsonArray)?.forEach { el ->
                val s = el.jsonPrimitive.contentOrNull?.takeIf { it.isNotBlank() } ?: return@forEach
                if (s.contains('<') || s.contains('>')) return@forEach
                normalizeTitleKey(s)?.let(out::add)
            }
        }
        ingest("titleVariants")
        ingest("heTitleVariants")
        return out.distinct()
    }

    // Raw `dependence` after trim + canonical lowercasing; null when absent.
    private fun extractRawDependence(schemaJson: JsonObject, schemaObj: JsonObject): String? =
        (schemaJson["dependence"]?.stringOrNull() ?: schemaObj["dependence"]?.stringOrNull())
            ?.trim()?.lowercase()?.takeIf { it.isNotEmpty() }

    private fun extractBaseTextMapping(schemaJson: JsonObject, schemaObj: JsonObject): String? =
        (schemaJson["base_text_mapping"]?.stringOrNull() ?: schemaObj["base_text_mapping"]?.stringOrNull())
            ?.trim()?.takeIf { it.isNotEmpty() }

    private fun mapDependence(raw: String): Dependence = when (raw) {
        "commentary", "sub-commentary", "supercommentary", "super-commentary",
        "super_commentary" -> Dependence.COMMENTARY
        "targum" -> Dependence.TARGUM
        "midrash" -> Dependence.MIDRASH
        else -> Dependence.OTHER_DEPENDANT
    }

    /** The Hebrew title of the single Bavli tractate this book comments on, or null. */
    private fun sameTractateHeTitle(
        baseTitle: String?,
        schemaDir: Path,
        schemaLookup: Map<String, Path>,
    ): String? {
        if (baseTitle == null) return null
        val basePath = resolveSchemaPath(baseTitle, null, null, schemaDir, schemaLookup) ?: return null
        val baseJson = json.parseToJsonElement(basePath.readText()).jsonObject
        val categories = (baseJson["categories"] as? JsonArray)?.mapNotNull { it.jsonPrimitive.contentOrNull }.orEmpty()
        if (categories.take(2) != listOf("Talmud", "Bavli")) return null
        return (baseJson["heTitle"]?.stringOrNull() ?: baseJson["schema"]?.jsonObject?.get("heTitle")?.stringOrNull())
            ?.takeIf { it.isNotBlank() }
    }

    private fun extractBaseTextTitleKeys(arr: JsonArray?): List<String> {
        if (arr == null) return emptyList()
        val keys = mutableListOf<String>()
        arr.forEach { el ->
            when (el) {
                is JsonObject -> {
                    el["en"]?.stringOrNull()?.let { normalizeTitleKey(it)?.let(keys::add) }
                    el["he"]?.stringOrNull()?.let { normalizeTitleKey(it)?.let(keys::add) }
                }
                is JsonPrimitive -> el.contentOrNull?.let { normalizeTitleKey(it)?.let(keys::add) }
                else -> {}
            }
        }
        return keys.distinct()
    }

    private fun extractDescription(schemaJson: JsonObject, schemaObj: JsonObject): String? {
        return schemaJson["heDesc"]?.stringOrNull()
            ?: schemaObj["heDesc"]?.stringOrNull()
            ?: schemaJson["description"]?.stringOrNull()
            ?: schemaObj["description"]?.stringOrNull()
            ?: schemaJson["heDescription"]?.stringOrNull()
            ?: schemaObj["heDescription"]?.stringOrNull()
    }

    // Real one-line summary → book.heShortDesc (long text goes to heDesc via extractDescription).
    private fun extractShortDescription(schemaJson: JsonObject, schemaObj: JsonObject): String? {
        return schemaJson["heShortDesc"]?.stringOrNull()
            ?: schemaObj["heShortDesc"]?.stringOrNull()
    }

    private fun extractPubDates(schemaJson: JsonObject, schemaObj: JsonObject): List<PubDate> {
        val dates = mutableListOf<String>()
        fun collect(key: String, obj: JsonObject) {
            obj[key]?.let { el ->
                when (el) {
                    is JsonArray -> dates += el.mapNotNull { it.jsonPrimitive.contentOrNull }
                    is JsonPrimitive -> el.contentOrNull?.let { dates += it }
                    else -> {}
                }
            }
        }
        collect("pubDate", schemaJson)
        collect("pubDate", schemaObj)
        return dates.distinct().map { PubDate(date = it) }
    }

    private fun parseAltStructures(schemaJson: JsonObject): List<AltStructurePayload> {
        val altsObj = schemaJson["alts"]?.jsonObject
            ?: schemaJson["alt_structs"]?.jsonObject
            ?: return emptyList()
        return altsObj.mapNotNull { (key, value) ->
            val altObj = value.jsonObject
            val nodesArray = altObj["nodes"]?.jsonArray ?: return@mapNotNull null
            val nodes = nodesArray.mapNotNull { parseAltNode(it.jsonObject) }
            AltStructurePayload(
                key = key,
                title = altObj["title"]?.stringOrNull(),
                heTitle = altObj["heTitle"]?.stringOrNull(),
                nodes = nodes
            )
        }
    }

    private fun parseAltNode(obj: JsonObject): AltNodePayload {
        val title = obj["title"]?.stringOrNull()
        val heTitle = obj["heTitle"]?.stringOrNull()
        val wholeRef = obj["wholeRef"]?.stringOrNull()
        val refs = obj["refs"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull } ?: emptyList()
        val addressTypes = obj["addressTypes"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull } ?: emptyList()
        val addresses = obj["addresses"]?.jsonArray?.mapNotNull { it.jsonPrimitive.intOrNull } ?: emptyList()
        val skippedAddresses = obj["skipped_addresses"]?.jsonArray?.mapNotNull { it.jsonPrimitive.intOrNull } ?: emptyList()
        val startingAddress = obj["startingAddress"]?.stringOrNull()
        val offset = obj["offset"]?.jsonPrimitive?.intOrNullSafe()
        val childLabel = obj["heSectionNames"]?.jsonArray?.firstOrNull()?.jsonPrimitive?.contentOrNull
            ?: obj["sectionNames"]?.jsonArray?.firstOrNull()?.jsonPrimitive?.contentOrNull
        val children = obj["nodes"]?.jsonArray?.mapNotNull { parseAltNode(it.jsonObject) } ?: emptyList()
        // Sefaria's `has_scope_alone_match_template()`; a scope-less template
        // defaults to "combined" and does not make the node citable alone.
        val referenceableAlone = obj["match_templates"]?.jsonArray?.any { template ->
            template.jsonObject["scope"]?.stringOrNull() in ALONE_MATCH_TEMPLATE_SCOPES
        } ?: false
        return AltNodePayload(
            title = title,
            heTitle = heTitle,
            wholeRef = wholeRef,
            refs = refs,
            addressTypes = addressTypes,
            childLabel = childLabel,
            addresses = addresses,
            skippedAddresses = skippedAddresses,
            startingAddress = startingAddress,
            offset = offset,
            children = children,
            referenceableAlone = referenceableAlone,
            numericEquivalent = obj["numeric_equivalent"]?.jsonPrimitive?.intOrNullSafe(),
        )
    }

    internal data class BuiltBookContent(
        val lines: List<String>,
        val refs: List<RefEntry>,
        val headings: List<Heading>,
        val cleanShifts: Map<Int, Int>,
        val lineKeyHashOverrides: Map<Int, ByteArray>,
        val simanTopicLines: Set<Int>,
        val omittedLinesBefore: Map<Int, List<OmittedSefariaLine>> = emptyMap(),
        val titleSegmentHeadingLines: Set<Int> = emptySet(),
        // Section numbers admit a terminal geresh; schema-node names do not.
        val foldedSectionTitleRefs: Set<String> = emptySet(),
        val paragraphLineIndexes: java.util.BitSet = java.util.BitSet(),
        val turCmSeifLineIndexes: java.util.BitSet = java.util.BitSet(),
        val generatedInsertions: Map<Int, GeneratedTextInsertion> = emptyMap(),
    ) {
        /**
         * Shows [heading] as the book's own title, in its first line and its TOC root.
         * Both keep the natural keys of [sourceTitle], so no line or TOC id moves.
         */
        fun withBookHeading(sourceTitle: String, heading: String): BuiltBookContent {
            if (heading == sourceTitle) return this
            val sourceKey = lineKeyHashOverrides[0] ?: IdAllocatorBindings.lineNaturalKeyHash(lines.first())
            return copy(
                lines = listOf("<h1>$heading</h1>") + lines.drop(1),
                headings = headings.map {
                    if (it.level == 0) it.copy(title = heading, keyTitleOverride = it.keyTitleOverride ?: it.title) else it
                },
                lineKeyHashOverrides = lineKeyHashOverrides + (0 to sourceKey),
            )
        }
    }

    /**
     * Walks an alternative version's text with the BOOK's schema — the exact
     * walk merged.json went through, so identical addresses yield identical
     * refs and identical line formatting. Join version→merged lines by ref.
     * Edition overlays use [foldTitleSegments] = false so their title text
     * remains available even when the main text did not fold that address.
     */
    internal fun walkTextWithSchema(
        schemaObj: JsonObject,
        textElement: JsonElement,
        bookHeTitle: String,
        bookEnTitle: String,
        collectLineKeyOverrides: Boolean = true,
        foldTitleSegments: Boolean = true,
        versionTitle: String? = null,
    ): BuiltBookContent = buildBookContent(
        schemaObj = schemaObj,
        textElement = textElement,
        bookHeTitle = bookHeTitle,
        bookEnTitle = bookEnTitle,
        authors = emptyList(),
        collectLineKeyOverrides = collectLineKeyOverrides,
        foldTitleSegments = foldTitleSegments,
        guide = SefariaGuideSubheadings.forEdition(bookEnTitle, versionTitle),
    )

    /** Inspect editions only for books with fold candidates; retain at most one edition walk at a time. */
    private fun findTitleVariantRefs(
        built: BuiltBookContent,
        bookDir: Path,
        schemaObj: JsonObject,
        bookHeTitle: String,
        bookEnTitle: String,
    ): Set<String> {
        if (built.titleSegmentHeadingLines.isEmpty()) return emptySet()
        val titlesByLine = built.headings.associate { it.lineIndex to (it.keyTitleOverride ?: it.title) }
        val candidates = buildMap {
            built.refs.forEach { ref ->
                val index = ref.lineIndex - 1
                if (index in built.titleSegmentHeadingLines) {
                    putIfAbsent(ref.ref, titlesByLine.getValue(index) to (ref.ref in built.foldedSectionTitleRefs))
                }
            }
        }
        val preserved = HashSet<String>()
        for (file in discoverSefariaVersionFiles(bookDir.toString())) {
            val doc = runCatching { json.parseToJsonElement(file.readText()).jsonObject }.getOrNull() ?: continue
            // Match the importer's language and required-field gates. Unapproved
            // Hebrew editions may conservatively prevent folding as well.
            if (doc["actualLanguage"]?.stringOrNull()?.trim() != "he" ||
                doc["versionTitle"]?.stringOrNull().isNullOrBlank()
            ) continue
            val text = doc["text"] ?: continue
            val walk = buildBookContent(
                schemaObj, text, bookHeTitle, bookEnTitle, authors = emptyList(),
                collectLineKeyOverrides = false, foldTitleSegments = false, recordStats = false,
            )
            val seen = HashSet<String>()
            for (ref in walk.refs) {
                val (title, isSection) = candidates[ref.ref] ?: continue
                if (ref.ref in preserved || !seen.add(ref.ref)) continue
                val index = ref.lineIndex - 1
                val segment = rawSegmentForKey(walk.lines[index], walk.cleanShifts[index], walk.generatedInsertions[index])
                val matches = if (isSection) repeatsSectionTitle(segment, title) else repeatsNodeTitle(segment, title)
                if (!matches) preserved += ref.ref
            }
            if (preserved.size == candidates.size) break
        }
        return preserved
    }

    private fun buildBookContent(
        schemaObj: JsonObject,
        textElement: JsonElement,
        bookHeTitle: String,
        bookEnTitle: String,
        authors: List<String>,
        collectLineKeyOverrides: Boolean = true,
        foldTitleSegments: Boolean = true,
        preservedTitleRefs: Set<String> = emptySet(),
        recordStats: Boolean = true,
        guide: SefariaGuideSubheadings? = null,
        collectSectionAddresses: Boolean = false,
    ): BuiltBookContent {
        fun walk(labels: OwnLabelPass) = walkBook(
            schemaObj, textElement, bookHeTitle, bookEnTitle, authors, collectLineKeyOverrides, labels,
            foldTitleSegments, preservedTitleRefs, guide, collectSectionAddresses,
        )
        val first = OwnLabelPass(recordStats = recordStats)
        val built = walk(first)
        // A section that labels most of its own items also writes some numbers its own way:
        // "טוב." for 17 and "חי." for 18 (קשר גודל), "<b>רן </b>" for 250 (the indexes of
        // תרומת הדשן). The book is walked again with those spellings accepted there, and
        // only there: anywhere else "אחד." at the thirteenth place is a dibbur, not a label.
        val variantSections = first.sectionsAdmittingVariants()
        return if (variantSections.isEmpty()) built else walk(OwnLabelPass(variantSections, recordStats = recordStats))
    }

    private fun walkBook(
        schemaObj: JsonObject,
        textElement: JsonElement,
        bookHeTitle: String,
        bookEnTitle: String,
        authors: List<String>,
        collectLineKeyOverrides: Boolean,
        labels: OwnLabelPass,
        foldTitleSegments: Boolean,
        preservedTitleRefs: Set<String>,
        guide: SefariaGuideSubheadings?,
        collectSectionAddresses: Boolean = false,
    ): BuiltBookContent {
        // Pre-allocate with estimated capacity
        val output = ArrayList<String>(1000)
        val refs = ArrayList<RefEntry>(1000)
        val paragraphLineIndexes = java.util.BitSet()
        val turCmSeifLineIndexes = java.util.BitSet()

        fun recordParagraphLines(node: JsonObject, firstRefIndex: Int) {
            val sections = (node["sectionNames"] as? JsonArray)?.mapNotNull { it.jsonPrimitive.contentOrNull }
            val heSections = (node["heSectionNames"] as? JsonArray)?.mapNotNull { it.jsonPrimitive.contentOrNull }
            val depth = node["depth"]?.jsonPrimitive?.intOrNull ?: return
            if (depth < 2) return
            // Paragraph alone can also be an individual comment on a Verse/Chapter.
            // This fallback needs paragraphs INSIDE a numbered comment (Seif/Comment).
            val isCommentParagraph = if (!sections.isNullOrEmpty()) {
                sections.size == depth && sections.last().equals("Paragraph", ignoreCase = true) &&
                    (sections[depth - 2].equals("Seif", ignoreCase = true) ||
                        sections[depth - 2].equals("Seif Katan", ignoreCase = true) ||
                        sections[depth - 2].equals("Comment", ignoreCase = true))
            } else {
                heSections != null && heSections.size == depth && heSections.last() == "פסקה" &&
                    heSections[depth - 2] in setOf("סעיף", "סעיף קטן", "פירוש", "הערה")
            }
            if (isCommentParagraph) {
                for (i in firstRefIndex until refs.size) paragraphLineIndexes.set(refs[i].lineIndex - 1)
            }
            // The live schemas of these five Tur commentaries use a different model
            // in CM: the middle component is the Tur's own seif. Their import links
            // that whole group to the Tur seif, so a printed marker is not an address.
            // See Sefaria-Data/sources/Tur/choshen_mishpat_bach_bi.py:post_text_and_link.
            if (bookEnTitle in TUR_CM_SEIF_COMMENTARIES && node["title"]?.stringOrNull() == "Choshen Mishpat" &&
                depth == 3 && sections == listOf("Siman", "Seif", "Seif Katan")
            ) {
                for (i in firstRefIndex until refs.size) turCmSeifLineIndexes.set(refs[i].lineIndex - 1)
            }
        }
        val headings = ArrayList<Heading>(100)
        // See BookPayload.cleanShiftByLineIndex — sparse raw-offset bookkeeping.
        val cleanShifts = HashMap<Int, Int>()
        val generatedInsertions = HashMap<Int, GeneratedTextInsertion>()
        val lineKeyHashOverrides = if (collectLineKeyOverrides) HashMap<Int, ByteArray>() else null
        val simanTopicLines = HashSet<Int>()
        val omittedLineIndices = HashSet<Int>()
        // Omitted segment line -> the heading line that takes over its ref.
        val titleSegmentHeadings = HashMap<Int, Int>()
        val foldedSectionTitleRefs = HashSet<String>()

        fun headingTagForLevel(level: Int): Pair<String, String> = when (level) {
            0 -> "<h1>" to "</h1>"
            1 -> "<h2>" to "</h2>"
            2 -> "<h3>" to "</h3>"
            3 -> "<h4>" to "</h4>"
            else -> "<h5>" to "</h5>"
        }

        val tag = headingTagForLevel(0)
        output += "${tag.first}$bookHeTitle${tag.second}"
        authors.forEach { output += it }
        headings += Heading(title = bookHeTitle, level = 0, lineIndex = 0)

        val chumashRenames = SefariaChumashNodeTitles.renames(
            schemaObj["nodes"]?.jsonArray.orEmpty().mapNotNull { (it as? JsonObject)?.get("heTitle")?.stringOrNull() },
        )

        fun processNode(
            node: JsonObject,
            text: JsonElement?,
            level: Int,
            refPrefix: String,
            heRefPrefix: String
        ) {
            val empty = text.isTriviallyEmpty()
            val sourceNodeTitle = node["heTitle"]?.stringOrNull()?.takeIf { it.isNotBlank() }?.let {
                if (bookHeTitle == "שני לוחות הברית" && it == "'בית ה") "בית ה'" else it
            }
                ?: node["title"]?.stringOrNull()?.takeIf { it.isNotBlank() }
            val nodeTitle = sourceNodeTitle?.let { if (level == 1) chumashRenames[it.trim()] ?: it else it }
            val hasTitle = nodeTitle != null
            if (hasTitle && level > 0) {
                val tag = headingTagForLevel(level)
                if (empty) omittedLineIndices += output.size
                // A display correction must preserve the heading's line key and the
                // ancestor path used by every TOC entry below it.
                if (nodeTitle != sourceNodeTitle) {
                    lineKeyHashOverrides?.set(
                        output.size,
                        IdAllocatorBindings.lineNaturalKeyHash("${tag.first}$sourceNodeTitle${tag.second}"),
                    )
                }
                output += "${tag.first}$nodeTitle${tag.second}"
                headings += Heading(
                    title = nodeTitle,
                    level = level,
                    lineIndex = output.size - 1,
                    keyTitleOverride = sourceNodeTitle.takeIf { it != nodeTitle },
                )
            }

            // Walk in the original order, including empty descendants. Their
            // headings consume occurrence slots even though they are not stored.
            if (text == null) return

            if (node.containsKey("nodes")) {
                val children = node["nodes"]?.jsonArray ?: JsonArray(emptyList())
                for (child in children) {
                    val childNode = child.jsonObject
                    val childText = selectNodeText(childNode, text)
                    val childTitle = childNode["title"]?.stringOrNull().orEmpty()
                    val childHeTitle = childNode["heTitle"]?.stringOrNull().orEmpty()
                    val key = childNode["key"]?.stringOrNull()
                    val nextRefPrefix = buildString {
                        append(refPrefix)
                        if (!key.equals("default", ignoreCase = true) && childTitle.isNotBlank()) append(childTitle).append(", ")
                    }
                    val nextHeRefPrefix = buildString {
                        append(heRefPrefix)
                        if (!key.equals("default", ignoreCase = true) && childHeTitle.isNotBlank()) append(childHeTitle).append(", ")
                    }
                    processNode(childNode, childText, level + 1, nextRefPrefix, nextHeRefPrefix)
                }
            } else {
                val firstContentLine = output.size
                val firstRefIndex = refs.size
                val sectionNames = readHeSectionNames(node)
                val depth = node["depth"]?.jsonPrimitive?.intOrNullSafe() ?: sectionNames.size
                val addressTypes = node["addressTypes"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull } ?: emptyList()
                val referenceableSections = node["referenceableSections"]?.jsonArray?.mapNotNull { it.jsonPrimitive.booleanOrNull } ?: emptyList()
                val indexOffsets = readIndexOffsets(node, depth)
                val nextLevel = if (hasTitle) level + 1 else level
                recursiveSections(
                    sectionNames = sectionNames,
                    text = text,
                    depth = depth,
                    level = nextLevel,
                    output = output,
                    refEntries = refs,
                    refPrefix = "$refPrefix ",
                    heRefPrefix = "$heRefPrefix ",
                    bookEnTitle = bookEnTitle,
                    bookHeTitle = bookHeTitle,
                    headings = headings,
                    addressTypes = addressTypes,
                    referenceableSections = referenceableSections,
                    refIndexOffset = indexOffsets?.top ?: 0,
                    childRefOffsets = indexOffsets?.children,
                    cleanShifts = cleanShifts,
                    generatedInsertions = generatedInsertions,
                    lineKeyHashOverrides = lineKeyHashOverrides,
                    simanTopicLines = simanTopicLines,
                    guide = guide,
                    numbersIntegerLeaf = numbersIntegerLeaf(node, refPrefix),
                    lettersLoneLeaf = lettersLoneLeaf(refPrefix),
                    labels = labels.section(refPrefix),
                    titleSegmentHeadings = if (foldTitleSegments) titleSegmentHeadings else null,
                    preservedTitleRefs = preservedTitleRefs,
                    foldedSectionTitleRefs = foldedSectionTitleRefs,
                    headingSectionNames = headingSectionNames(node, bookEnTitle, sectionNames),
                    collectSectionAddresses = collectSectionAddresses,
                )
                recordParagraphLines(node, firstRefIndex)
                if (empty) {
                    omittedLineIndices.addAll(firstContentLine until output.size)
                } else if (foldTitleSegments && sourceNodeTitle != null && level > 0 && firstContentLine < output.size &&
                    repeatsNodeTitle(output[firstContentLine], sourceNodeTitle)
                ) {
                    val firstRef = refs.asReversed().firstOrNull { it.lineIndex == firstContentLine + 1 }
                    if (firstRef != null && firstRef.ref !in preservedTitleRefs) {
                        // The heading takes over the ref only when no edition
                        // needs a separate text overlay at this address.
                        titleSegmentHeadings[firstContentLine] = firstContentLine - 1
                    }
                }
            }
        }

        if (schemaObj.containsKey("nodes")) {
            val nodes = schemaObj["nodes"]?.jsonArray ?: JsonArray(emptyList())
            for (nodeElement in nodes) {
                val node = nodeElement.jsonObject
                val nodeText = selectNodeText(node, textElement)
                val nodeTitle = node["title"]?.stringOrNull().orEmpty()
                val nodeHeTitle = node["heTitle"]?.stringOrNull().orEmpty()
                val key = node["key"]?.stringOrNull()
                val refPrefix = buildString {
                    append(bookEnTitle)
                    append(", ")
                    if (!key.equals("default", ignoreCase = true) && nodeTitle.isNotBlank()) append(nodeTitle).append(", ")
                }
                val heRefPrefix = buildString {
                    append(bookHeTitle)
                    append(", ")
                    if (!key.equals("default", ignoreCase = true) && nodeHeTitle.isNotBlank()) append(nodeHeTitle).append(", ")
                }
                processNode(node, nodeText, 1, refPrefix, heRefPrefix)
            }
        } else {
            val firstRefIndex = refs.size
            val sectionNames = readHeSectionNames(schemaObj)
            val depth = schemaObj["depth"]?.jsonPrimitive?.intOrNullSafe() ?: sectionNames.size
            val addressTypes = schemaObj["addressTypes"]?.jsonArray?.mapNotNull { it.jsonPrimitive.contentOrNull } ?: emptyList()
            val referenceableSections = schemaObj["referenceableSections"]?.jsonArray?.mapNotNull { it.jsonPrimitive.booleanOrNull } ?: emptyList()
            val indexOffsets = readIndexOffsets(schemaObj, depth)
            recursiveSections(
                sectionNames = sectionNames,
                headingSectionNames = headingSectionNames(schemaObj, bookEnTitle, sectionNames),
                collectSectionAddresses = collectSectionAddresses,
                text = textElement,
                depth = depth,
                level = 1,
                output = output,
                refEntries = refs,
                refPrefix = "$bookEnTitle ",
                // Comma after the title, like the named-nodes path above: consumers
                // count ", "-separated address levels, and a space-glued title made
                // the first level uncountable (e.g. "רש"י על חולין ו., ה, ב").
                heRefPrefix = "$bookHeTitle, ",
                bookEnTitle = bookEnTitle,
                bookHeTitle = bookHeTitle,
                headings = headings,
                addressTypes = addressTypes,
                referenceableSections = referenceableSections,
                refIndexOffset = indexOffsets?.top ?: 0,
                childRefOffsets = indexOffsets?.children,
                cleanShifts = cleanShifts,
                generatedInsertions = generatedInsertions,
                lineKeyHashOverrides = lineKeyHashOverrides,
                simanTopicLines = simanTopicLines,
                guide = guide,
                numbersIntegerLeaf = numbersIntegerLeaf(schemaObj, "$bookEnTitle, "),
                lettersLoneLeaf = lettersLoneLeaf("$bookEnTitle, "),
                labels = labels.section(bookEnTitle),
                titleSegmentHeadings = if (foldTitleSegments) titleSegmentHeadings else null,
                preservedTitleRefs = preservedTitleRefs,
                foldedSectionTitleRefs = foldedSectionTitleRefs,
            )
            recordParagraphLines(schemaObj, firstRefIndex)
        }

        omittedLineIndices += titleSegmentHeadings.keys
        if (omittedLineIndices.isEmpty()) {
            return BuiltBookContent(
                output, refs, headings, cleanShifts, lineKeyHashOverrides.orEmpty(), simanTopicLines,
                paragraphLineIndexes = paragraphLineIndexes,
                turCmSeifLineIndexes = turCmSeifLineIndexes,
                generatedInsertions = generatedInsertions,
            )
        }

        // Compact affected books once, in place. Keep the old key positions and
        // removed lines' occurrence slots while all display/ref offsets use the
        // compacted positions. Books without empty headings take the fast path.
        val newIndex = IntArray(output.size)
        val omittedRefs = refs.asSequence()
            .filter { it.lineIndex - 1 in omittedLineIndices }
            .associateBy { it.lineIndex - 1 }
        val omittedLinesBefore = LinkedHashMap<Int, MutableList<OmittedSefariaLine>>()
        var nextIndex = 0
        for (oldIndex in output.indices) {
            if (oldIndex in omittedLineIndices) {
                if (collectLineKeyOverrides) {
                    omittedLinesBefore.getOrPut(nextIndex) { ArrayList() }.add(
                        OmittedSefariaLine(output[oldIndex], omittedRefs[oldIndex]?.heRef, lineKeyHashOverrides?.get(oldIndex)),
                    )
                }
            } else {
                newIndex[oldIndex] = nextIndex
                output[nextIndex++] = output[oldIndex]
            }
        }
        output.subList(nextIndex, output.size).clear()
        refs.removeAll { it.lineIndex - 1 in omittedLineIndices && it.lineIndex - 1 !in titleSegmentHeadings }
        refs.replaceAll { ref ->
            val index = newIndex[titleSegmentHeadings[ref.lineIndex - 1] ?: (ref.lineIndex - 1)] + 1
            if (index == ref.lineIndex) ref else ref.copy(lineIndex = index)
        }
        headings.removeAll { it.lineIndex in omittedLineIndices }
        headings.replaceAll { heading -> heading.copy(lineIndex = newIndex[heading.lineIndex]) }
        fun <T> remap(values: Map<Int, T>): Map<Int, T> = buildMap {
            for ((index, value) in values) {
                if (index !in omittedLineIndices) put(newIndex[index], value)
            }
        }
        val titleSegmentHeadingLines = titleSegmentHeadings.values.mapTo(HashSet()) { newIndex[it] }
        // Char offsets into the folded segment do not index the heading's text.
        val shifts = remap(cleanShifts) + titleSegmentHeadingLines.associateWith { CLEAN_MODIFIED }
        val remappedParagraphLines = java.util.BitSet()
        var paragraphLine = paragraphLineIndexes.nextSetBit(0)
        while (paragraphLine >= 0) {
            if (paragraphLine !in omittedLineIndices || paragraphLine in titleSegmentHeadings) {
                remappedParagraphLines.set(newIndex[titleSegmentHeadings[paragraphLine] ?: paragraphLine])
            }
            paragraphLine = paragraphLineIndexes.nextSetBit(paragraphLine + 1)
        }
        val remappedTurCmSeifLines = java.util.BitSet()
        var cmLine = turCmSeifLineIndexes.nextSetBit(0)
        while (cmLine >= 0) {
            // A folded title is a heading, not a content row eligible for the unique-group fallback.
            if (cmLine !in omittedLineIndices) remappedTurCmSeifLines.set(newIndex[cmLine])
            cmLine = turCmSeifLineIndexes.nextSetBit(cmLine + 1)
        }
        return BuiltBookContent(
            output, refs, headings, shifts, remap(lineKeyHashOverrides.orEmpty()),
            simanTopicLines.filterNot { it in omittedLineIndices }.mapTo(HashSet()) { newIndex[it] },
            omittedLinesBefore,
            titleSegmentHeadingLines,
            foldedSectionTitleRefs,
            remappedParagraphLines,
            remappedTurCmSeifLines,
            remap(generatedInsertions),
        )
    }

    private fun recursiveSections(
        sectionNames: List<String?>,
        text: JsonElement?,
        depth: Int,
        level: Int,
        output: MutableList<String>,
        refEntries: MutableList<RefEntry>,
        refPrefix: String,
        heRefPrefix: String,
        bookEnTitle: String,
        bookHeTitle: String,
        headings: MutableList<Heading>,
        linePrefix: String = "",
        prefixAfterResponsum: Boolean = false,
        addressTypes: List<String> = emptyList(),
        referenceableSections: List<Boolean> = emptyList(),
        // Offsets applied to the *English* ref number built at this iteration.
        // Propagated from `index_offsets_by_depth` so Zohar-style books emit
        // the same global paragraph indices that Sefaria links use (e.g.
        // "Zohar, Tetzaveh 14:127" instead of "14:13"). See readIndexOffsets.
        refIndexOffset: Int = 0,
        // Offsets to hand down to the *children* of the iteration at this
        // level (one entry per outer-dim index).
        childRefOffsets: List<Int>? = null,
        // Sparse raw-offset bookkeeping (see BookPayload.cleanShiftByLineIndex).
        cleanShifts: MutableMap<Int, Int>? = null,
        generatedInsertions: MutableMap<Int, GeneratedTextInsertion>? = null,
        lineKeyHashOverrides: MutableMap<Int, ByteArray>? = null,
        simanTopicLines: MutableSet<Int>? = null,
        guide: SefariaGuideSubheadings? = null,
        numbersIntegerLeaf: Boolean = false,
        // A section's only leaf is lettered too (BASE_ANCHOR_LETTERED_SECTIONS).
        lettersLoneLeaf: Boolean = false,
        labels: SectionLabels,
        // Omitted segment line -> the section heading it repeats (see walkBook).
        titleSegmentHeadings: MutableMap<Int, Int>? = null,
        preservedTitleRefs: Set<String> = emptySet(),
        foldedSectionTitleRefs: MutableSet<String>? = null,
        headingSectionNames: List<String?> = sectionNames,
        collectSectionAddresses: Boolean = false,
    ) {
        // Leaf when depth reached zero, OR when the data is shallower than the
        // schema declares (e.g. Keter Malkhut: schema says depth=2 but most
        // chapters are stored as a single string instead of a paragraph array).
        // Falling through to `text !is JsonArray return` would silently drop
        // the chapter's content.
        val leafPrimitive = text as? JsonPrimitive
        if (depth == 0 || (leafPrimitive != null && leafPrimitive.isString)) {
            val content = leafPrimitive?.takeIf { it.isString }?.content
            if (!content.isNullOrEmpty()) {
                val collapseBreaks = collapsesInlineBreaks(bookEnTitle)
                val stripFootnotes = hasTranslatorFootnotes(refPrefix)
                // Otzaria: Mishnah Berurah's "{א}" markers stay as Sefaria prints them. Line ids
                // are content-keyed here, so normalizing them would re-key 1,011 lines and move
                // the Shaar HaTziyun anchors stored in otzaria-library.
                fun clean(collapse: Boolean) =
                    cleanSefariaLine(content, collapseInlineBreaks = collapse, stripFootnotes = stripFootnotes)
                val normalized = clean(collapseBreaks)
                // A second walk of the book repeats the same separations: count them once.
                val cleaned = SefariaDashlessDibburim.separate(bookHeTitle, normalized, recordStats = !labels.repeatedWalk)
                if (cleaned.isNotEmpty()) {
                    val topic = if (output.lastOrNull()?.startsWith("<h") == true) {
                        SefariaSimanTopicLines.split(bookHeTitle, cleaned)
                    } else {
                        null
                    }
                    if (topic != null) {
                        simanTopicLines?.add(output.size)
                        output += topic.line
                    }
                    val marked = guide?.format(leafPrimitive, cleaned)
                    // The edition owns the printed header. Its TOC entry targets the existing
                    // segment so other editions and historical line-index links keep their text.
                    if (marked?.subheading != null) {
                        headings += Heading(title = marked.subheading, level = level - 1, lineIndex = output.size)
                    }
                    val originalStored = topic?.seif ?: marked?.text ?: cleaned
                    // Issur VeHeter HaArokh repeats the footnote label at the start of
                    // each body. Keep using the pre-cleanup segment for its line key
                    // while Sefaria still ships the repeated label.
                    val unmarked = if (bookEnTitle == "Issur VeHeter HaArokh" && "footnote" in originalStored) {
                        dropRepeatedFootnoteMarkers(originalStored)
                    } else {
                        originalStored
                    }
                    // Only the main text: editions are joined to it by ref and keep their own wording.
                    val withSeifMarkers = if (lineKeyHashOverrides != null) {
                        SefariaTurSeifMarkers.apply(
                            bookHeTitle, trimTrailingSeparators(heRefPrefix), unmarked, recordStats = !labels.repeatedWalk,
                        )
                    } else {
                        unmarked
                    }
                    // Clean editions too, so version_line exposes the same clean text as the base.
                    val stored = SefariaStrayPercentMarkers.apply(bookEnTitle, withSeifMarkers)
                    // Reproduce the old pipeline BEFORE the dashless repair: keeping
                    // a break can either enable or suppress that repair. Collapsing
                    // the final rendered line cannot undo an already inserted dash.
                    // Store only changed hashes, so plain lines need no extra scan
                    // during precomputation and we retain no second copy of the text.
                    if (lineKeyHashOverrides != null) {
                        val keyContent = if (!collapseBreaks && "<br>" in normalized) {
                            SefariaDashlessDibburim.separate(
                                bookHeTitle,
                                clean(collapse = true),
                                recordStats = false,
                            )
                        } else {
                            cleaned
                        }
                        if (keyContent != stored) {
                            lineKeyHashOverrides[output.size] = IdAllocatorBindings.lineNaturalKeyHash(keyContent)
                        }
                    }
                    val insertionOffset = if (prefixAfterResponsum && linePrefix.isNotEmpty()) {
                        SefariaRadbazParagraphNumbers.insertionOffset(stored)
                    } else {
                        null
                    }
                    val prefixLength = if (insertionOffset == null) linePrefix.length else 0
                    // Some source numbers touch the first word, e.g. "(רלד)שאלת".
                    // Record the separating space as generated text too, so keys and
                    // raw char offsets still reconstruct the exact original segment.
                    val insertedLabel = if (insertionOffset != null && !stored[insertionOffset - 1].isWhitespace()) {
                        " $linePrefix"
                    } else {
                        linePrefix
                    }
                    output += if (insertionOffset == null) {
                        linePrefix + stored
                    } else {
                        stored.substring(0, insertionOffset) + insertedLabel + stored.substring(insertionOffset)
                    }
                    if (insertionOffset != null) {
                        generatedInsertions?.put(output.size - 1, GeneratedTextInsertion(insertionOffset, insertedLabel.length))
                    }
                    if (cleanShifts != null) {
                        if (stored != content) {
                            // Keep the char-offset gate and the generated-prefix
                            // length in one value: anchors reject every negative
                            // value, while the line-key path can still strip the
                            // prefix from cleaned content.
                            cleanShifts[output.size - 1] = cleanedLineShift(prefixLength)
                        } else if (prefixLength > 0) {
                            cleanShifts[output.size - 1] = prefixLength
                        }
                    }
                    val cleanRef = trimTrailingSeparators(refPrefix)
                    val cleanHeRef = trimTrailingSeparators(heRefPrefix)
                    refEntries.add(
                        RefEntry(
                            ref = cleanRef,
                            heRef = cleanHeRef,
                            path = "",
                            lineIndex = output.size
                        )
                    )
                }
            }
            return
        }
        if (text !is JsonArray) return
        val index = (sectionNames.size - depth).coerceAtLeast(0)
        // null marks an unnamed level (Sefaria "Integer"): its heading is the bare number.
        val sectionName = sectionNames.getOrElse(index) { "" }

        val nonEmptyCount = if (depth == 1) {
            text.count { !it.isTriviallyEmpty() }
        } else {
            0
        }

        val currentAddressType = addressTypes.getOrNull(addressTypes.size - depth)
        val prefixesLeaf = currentAddressType != "Integer" || numbersIntegerLeaf

        fun childRefPrefix(idx: Int) = buildString {
            append(refPrefix)
            val shiftedIdx = idx + 1 + refIndexOffset
            append(if (currentAddressType == "Talmud") toEnglishDaf(shiftedIdx) else shiftedIdx.toString())
            append(":")
        }

        // The letters the base text prints on these notes, when it letters them (BaseTextLetters).
        val baseLetters: List<String?>? = if (depth == 1 && text.isNotEmpty()) {
            baseTextLetters.forBook(bookEnTitle)?.let { letters ->
                text.indices.map { idx -> letters[canonicalCitation(trimTrailingSeparators(childRefPrefix(idx)))] }
            }?.takeIf { found -> found.any { it != null } }
        } else {
            null
        }
        val lettersAllNotes = letteringOf(bookEnTitle)?.partial != true
        baseLetters?.forEachIndexed { idx, label ->
            if (label == null && !text[idx].isTriviallyEmpty() && lettersAllNotes) {
                throw SefariaSchemaException("${trimTrailingSeparators(childRefPrefix(idx))}: no letter in its base text")
            }
        }

        // Their segments open with their own printed marker (upstream 641666f4).
        val selfLabeledBook = hasSelfLabeledSegments(bookEnTitle) || baseLetters != null
        val isReferenceable = referenceableSections.getOrNull(sectionNames.size - depth) ?: true
        val numbered = depth == 1 && isReferenceable && prefixesLeaf &&
            (nonEmptyCount > 1 || lettersLoneLeaf) && !selfLabeledBook && !hasUnletteredParagraphs(bookEnTitle)
        val isNumberedParagraph = depth == 1 && hasNumberedParagraphs(bookEnTitle)

        // Items that drop the generated prefix because they already carry their own
        // label for that same number. Most shapes are enough alone. Two can also be
        // something else: a numeral that is all of a bold dibbur ("<b>י"א. </b>" is
        // "יש אומרים", "<b>  לא  </b> פלוג") and a label after an opening heading
        // ("<br>א." opens a list of topics). Those count only when another item of
        // the array carries its own label too.
        val ownLabelled: BooleanArray? = if (numbered) {
            val found = text.mapIndexed { idx, item ->
                ownLabel(item, idx + 1, labels.variants, namedSeifLabels = bookEnTitle == "Shulchan Arukh HaRav")
            }
            val corroborated = found.count { it != null } >= 2
            BooleanArray(text.size) { idx -> found[idx]?.let { it == LabelKind.PLAIN || corroborated } == true }
        } else {
            null
        }

        // גרסה חלקית מותרת (מערך קצר); פרק בלי הסטה — לא.
        if (childRefOffsets != null && childRefOffsets.size < text.size) {
            throw SefariaSchemaException(
                "index_offsets_by_depth has ${childRefOffsets.size} entries for ${text.size} sections at '$refPrefix'"
            )
        }

        text.forEachIndexed { idx, item ->
            if (item.isTriviallyEmpty()) return@forEachIndexed

            val letter = when (currentAddressType) {
                "Talmud" -> toDaf(idx + 1)
                "Integer" -> toGematria(idx + 1)
                else -> toGematria(idx + 1)
            }

            // An item that already carries its own label for this very number keeps
            // that label alone: "(נח) [נח]" is noise. Any other number keeps the prefix.
            // In Radbaz V the opening number identifies the responsum, not paragraph 1.
            // The first responsum's printed (א) must not accidentally suppress paragraph (א).
            val numberAfterResponsum = numbered && idx == 0 &&
                bookEnTitle == SefariaRadbazParagraphNumbers.BOOK_TITLE &&
                sectionNames == listOf("תשובה", "פסקה") &&
                (item as? JsonPrimitive)?.contentOrNull?.let {
                    SefariaRadbazParagraphNumbers.insertionOffset(cleanSefariaLine(it))
                } != null
            val selfLabelled = !numberAfterResponsum && currentAddressType != "Talmud" && ownLabelled?.get(idx) == true
            if (numbered) labels.count(selfLabelled)
            val nextLinePrefix = when {
                baseLetters != null -> baseLetters[idx]?.let { baseTextLetterPrefix(it, (item as? JsonPrimitive)?.content.orEmpty()) }.orEmpty()
                isNumberedParagraph || (numbered && !selfLabelled) -> "($letter) "
                else -> ""
            }

            // פסקי הרא"ש על יומא ועל נדה: ספריא מסמנת את ההלכה כלא-מצוטטת, אך הספר מחולק בה כמו שאר מסכתות הרא"ש.
            val isHeading = isReferenceable || sectionName == "הלכה"
            var sectionTitle: String? = null
            if (depth > 1 && sectionName?.isBlank() != true && isHeading) {
                val tag = when (level) {
                    1 -> "<h2>" to "</h2>"
                    2 -> "<h3>" to "</h3>"
                    3 -> "<h4>" to "</h4>"
                    else -> "<h5>" to "</h5>"
                }
                val sourceTitle = sectionName?.let { "$it $letter" } ?: letter
                val headingName = headingSectionNames.getOrElse(index) { sectionName }
                val title = headingName?.let { "$it $letter" } ?: letter
                val legacy = if (currentAddressType == "Talmud") null else legacyThousandsGematria(idx + 1)
                if (lineKeyHashOverrides != null && (legacy != null || title != sourceTitle)) {
                    val oldLetter = legacy ?: letter
                    val oldTitle = sectionName?.let { "$it $oldLetter" } ?: oldLetter
                    lineKeyHashOverrides[output.size] =
                        IdAllocatorBindings.lineNaturalKeyHash("${tag.first}$oldTitle${tag.second}")
                }
                output += "${tag.first}$title${tag.second}"
                headings += Heading(
                    title = title,
                    level = level,
                    lineIndex = output.size - 1,
                    keyTitleOverride = sourceTitle.takeIf { it != title },
                    sourceSectionRef = if (collectSectionAddresses) {
                        trimTrailingSeparators(heRefPrefix + letter)
                    } else {
                        null
                    },
                )
                sectionTitle = sourceTitle
            }

            // Paragraph/ref offset from index_offsets_by_depth (Zohar-style):
            // for the current iteration's element i, children should build refs
            // as "(i+1):(offset[i]+childIdx+1)".
            val newRefPrefix = childRefPrefix(idx)
            val newHeRefPrefix = buildString {
                append(heRefPrefix)
                append(letter)
                append(", ")
            }
            val nextRefIndexOffset = childRefOffsets?.get(idx) ?: 0
            val lineCountBefore = output.size
            val refCountBefore = refEntries.size

            recursiveSections(
                sectionNames = sectionNames,
                text = item,
                depth = depth - 1,
                level = level + 1,
                output = output,
                refEntries = refEntries,
                refPrefix = newRefPrefix,
                heRefPrefix = newHeRefPrefix,
                bookEnTitle = bookEnTitle,
                bookHeTitle = bookHeTitle,
                headings = headings,
                linePrefix = nextLinePrefix,
                prefixAfterResponsum = numberAfterResponsum,
                addressTypes = addressTypes,
                referenceableSections = referenceableSections,
                refIndexOffset = nextRefIndexOffset,
                cleanShifts = cleanShifts,
                generatedInsertions = generatedInsertions,
                lineKeyHashOverrides = lineKeyHashOverrides,
                simanTopicLines = simanTopicLines,
                guide = guide,
                numbersIntegerLeaf = numbersIntegerLeaf,
                lettersLoneLeaf = lettersLoneLeaf,
                labels = labels,
                titleSegmentHeadings = titleSegmentHeadings,
                preservedTitleRefs = preservedTitleRefs,
                foldedSectionTitleRefs = foldedSectionTitleRefs,
                headingSectionNames = headingSectionNames,
                collectSectionAddresses = collectSectionAddresses,
            )
            val firstRef = refEntries.getOrNull(refCountBefore)
            if (sectionTitle != null && titleSegmentHeadings != null && lineCountBefore < output.size &&
                firstRef?.lineIndex == lineCountBefore + 1 && firstRef.ref !in preservedTitleRefs &&
                repeatsSectionTitle(output[lineCountBefore], sectionTitle)
            ) {
                titleSegmentHeadings[lineCountBefore] = lineCountBefore - 1
                foldedSectionTitleRefs?.add(firstRef.ref)
            }

            // The paragraph's TOC entry points at the paragraph line itself, so the
            // text gets no extra heading line.
            if (isNumberedParagraph && output.size > lineCountBefore) {
                headings += Heading(title = "אות $letter", level = level, lineIndex = lineCountBefore)
            }
            // A dictionary entry's TOC entry is its headword, on the entry line itself;
            // the following senses of the same headword stay under that one entry.
            if (depth == 1 && output.size > lineCountBefore) {
                entryHeadword(bookEnTitle, refPrefix, output[lineCountBefore])?.let { headword ->
                    val previous = headings.lastOrNull()
                    if (previous?.level != level || previous.title != headword) {
                        headings += Heading(title = headword, level = level, lineIndex = lineCountBefore)
                    }
                }
            }
        }
    }

    // "Integer" is Sefaria's default address type, not "unnumbered": the leaf is
    // numbered unless its own Hebrew name is blank or paragraph/comment/line-like.
    private fun numbersIntegerLeaf(node: JsonObject, refPrefix: String = ""): Boolean {
        if (NUMBERED_PARAGRAPH_SECTIONS.any(refPrefix::startsWith)) return true
        if (lettersLoneLeaf(refPrefix)) return true
        val he = node["heSectionNames"]?.jsonArray ?: return false
        val leafIndex = maxOf(he.size, node["sectionNames"]?.jsonArray?.size ?: 0) - 1
        val leaf = he.getOrNull(leafIndex)?.jsonPrimitive?.contentOrNull?.trim().orEmpty()
        return leaf.isNotEmpty() && leaf !in UNNUMBERED_INTEGER_LEAF_NAMES
    }

    private fun lettersLoneLeaf(refPrefix: String): Boolean = BASE_ANCHOR_LETTERED_SECTIONS.any(refPrefix::startsWith)

    /**
     * Reads `index_offsets_by_depth` from a schema node. Sefaria keys it by the
     * address level (1-based) it shifts:
     * - `"1"`: a single integer — the node's top-level numbering starts after it
     *   (Talmud Eser HaSefirot "List of Questions on Topics" 55…, Sulam Idra Zuta 23…).
     * - `"2"`: one integer per top-level section, shifting its children
     *   (Zohar: "Tetzaveh 14:127" is the 127th paragraph of the parasha).
     * Without them the English refs disagree with every Sefaria link to the node.
     */
    private fun readIndexOffsets(node: JsonObject, schemaDepth: Int): IndexOffsets? {
        val map = node["index_offsets_by_depth"]?.jsonObject ?: return null
        val nodeTitle = node["title"]?.jsonPrimitive?.contentOrNull
        if (!setOf("1", "2").containsAll(map.keys) || (map.containsKey("2") && schemaDepth < 2)) {
            throw SefariaSchemaException("Unsupported index_offsets_by_depth keys ${map.keys} at depth $schemaDepth in '$nodeTitle'")
        }
        val top = map["1"]?.let { schemaInt(it) ?: throw SefariaSchemaException("index_offsets_by_depth[1] is not an integer in '$nodeTitle': $it") }
        val children = map["2"]?.let { el ->
            val arr = el as? JsonArray ?: throw SefariaSchemaException("index_offsets_by_depth[2] is not an array in '$nodeTitle'")
            arr.map { schemaInt(it) ?: throw SefariaSchemaException("index_offsets_by_depth[2] has a non-integer entry in '$nodeTitle': $it") }
        }
        return IndexOffsets(top ?: 0, children)
    }

    private fun schemaInt(element: JsonElement): Int? =
        (element as? JsonPrimitive)?.takeIf { !it.isString }?.intOrNull

    private data class IndexOffsets(val top: Int, val children: List<Int>?)

    /**
     * Returns the Hebrew section names for a schema node, filling in blanks
     * with a best-effort mapping from the English `sectionNames` counterpart.
     *
     * Sefaria schemas frequently ship `heSectionNames=["", "פסקה"]` where the
     * top-level Hebrew label (e.g. "תשובה", "סימן") was never filled in; the
     * English `sectionNames` still has it. Without this fallback the importer
     * skips the matching heading and responsa-style books end up with no TOC.
     * A null entry marks an unnamed level (see [mapSectionNameToHebrew]).
     */
    private fun readHeSectionNames(obj: JsonObject): List<String?> {
        val he = obj["heSectionNames"]?.jsonArray?.map { it.jsonPrimitive.contentOrNull.orEmpty() } ?: emptyList()
        val en = obj["sectionNames"]?.jsonArray?.map { it.jsonPrimitive.contentOrNull.orEmpty() } ?: emptyList()
        val size = maxOf(he.size, en.size)
        if (size == 0) return emptyList()
        return List(size) { idx ->
            val heVal = he.getOrNull(idx)?.trim().orEmpty()
            if (heVal.isNotEmpty()) {
                heVal
            } else {
                val enVal = en.getOrNull(idx)?.trim().orEmpty()
                if (enVal.isEmpty()) "" else mapSectionNameToHebrew(enVal)
            }
        }
    }

    private fun headingSectionNames(node: JsonObject, bookEnTitle: String, sourceNames: List<String?>): List<String?> {
        if (bookEnTitle.startsWith("Yachin on ")) return yachinHeadingSectionNames(node, sourceNames)
        if (bookEnTitle != "Siftei Kohen on Shulchan Arukh, Yoreh De'ah" &&
            bookEnTitle != "Siftei Kohen on Shulchan Arukh, Choshen Mishpat") return sourceNames
        if (node["key"]?.stringOrNull() != "default" || node["depth"]?.jsonPrimitive?.intOrNull != 3) return sourceNames
        val englishNames = node["sectionNames"]?.jsonArray?.map { it.jsonPrimitive.contentOrNull }
        if (englishNames != listOf("Siman", "Seif", "Paragraph") || sourceNames != listOf("סימן", "סעיף", "פסקה")) {
            return sourceNames
        }
        // These are the commentary's own numbers; base se'if groups come from COMMENTARY links.
        return listOf("סימן", "סעיף קטן", "פסקה")
    }

    /**
     * Tiferet Yisrael's Yachin numbers its comments by the printed letter (אות), not by
     * a se'if of the mishna: "סעיף י" would read as a mishna number (Otzaria/otzaria#5791).
     */
    private fun yachinHeadingSectionNames(node: JsonObject, sourceNames: List<String?>): List<String?> {
        if (node["depth"]?.jsonPrimitive?.intOrNull != 3) return sourceNames
        val englishNames = node["sectionNames"]?.jsonArray?.map { it.jsonPrimitive.contentOrNull }
        if (englishNames != listOf("Chapter", "Seif", "Comment") || sourceNames != listOf("פרק", "סעיף", "פירוש")) {
            return sourceNames
        }
        return listOf("פרק", "אות", "פירוש")
    }

    private fun selectNodeText(node: JsonObject, text: JsonElement?): JsonElement? {
        val key = node["key"]?.stringOrNull()
        val title = node["title"]?.stringOrNull().orEmpty()
        val obj = text as? JsonObject ?: return null
        return if (!key.equals("default", ignoreCase = true) && title.isNotBlank()) {
            obj[title]
        } else {
            obj[""] ?: obj[title]
        }
    }
}

// All four sections' schemas were checked against Sefaria's public index API on 2026-11-29.
// OC/YD/EH use Seif Katan/Paragraph; only CM uses the source-aligned seif grouping above.
private val TUR_CM_SEIF_COMMENTARIES = setOf("Bach", "Beit Yosef", "Prisha", "Drisha", "Darkhei Moshe")

// Integer leaves Sefaria names as paragraphs, comments or lines stay unprefixed;
// "מדרש" too, since the Simanim alt-TOC already prints its letters.
private val UNNUMBERED_INTEGER_LEAF_NAMES = setOf("פסקה", "פירוש", "פרשנות", "שורה", "מדרש")

// Seifim Sefaria names "פסקה" although the print numbers them (Hilchot Ribit, Choshen Mishpat).
private val NUMBERED_PARAGRAPH_SECTIONS = listOf(
    "Shulchan Arukh HaRav, Yoreh Deah, ",
    "Shulchan Arukh HaRav, Choshen Mishpat, ",
)

// Notes Sefaria leaves unlabelled while their base text shows each anchor as the letter
// of the note's position in its siman (SefariaInlineAnchors: toGematria(data-order)).
// Each note gets that same letter, a siman's only note included, so the reader can
// match note to anchor (Otzaria/otzaria#4898: data-order is the note's position in
// all 134 simanim with notes, 709 notes).
private val BASE_ANCHOR_LETTERED_SECTIONS = listOf(
    "Haggahot Rabbeinu Peretz on Sefer Mitzvot Katan, ",
)

// Pure emphasis only: any other tag (an <i data-commentator> marker, <sup>, <br>…) keeps the segment.
private val TITLE_EMPHASIS_TAG = Regex("</?(?:b|strong|big|small)>", RegexOption.IGNORE_CASE)
private val TITLE_SPACES = Regex("\\s+")

// Exact text only: with vowels ignored, "אָבִֽינוּ מַלְכֵּֽנוּ" would pass for the title of the prayer it opens.
private fun titleText(content: String): String =
    content.replace(TITLE_EMPHASIS_TAG, "").replace(TITLE_SPACES, " ").trim().trimEnd('.', ':').trimEnd()

private fun repeatsNodeTitle(line: String, nodeTitle: String): Boolean {
    val text = titleText(line)
    return '<' !in text && text.isNotEmpty() && text == titleText(nodeTitle)
}

// [sectionTitle] ends in its generated number, which the segment may print with a geresh: "דרוש ד':".
private fun repeatsSectionTitle(line: String, sectionTitle: String): Boolean {
    val text = titleText(line).let { if (it.endsWith('\'') || it.endsWith('׳')) it.dropLast(1) else it }
    return '<' !in text && text.isNotEmpty() && text == sectionTitle
}

/** `match_templates[].scope` values that make an alt-struct node citable alone. */
private val ALONE_MATCH_TEMPLATE_SCOPES = setOf("any", "alone")

// A label an item may open with, after any opening tags, for the number [LABEL_TOKEN]:
// "(אות)", "( אות )" (נהר מצרים), "{אות}", "[אות]" (אליה רבה) and "[אות X]" (אליה
// רבה קסב:ה), which may be glued to a tag or take a colon, "[ב]:"; "אות)" (ביאור על
// ספר המצוות לרס"ג; also glued, "נה)עינוי"); "אות. " / "אות: " / "אות.</b>"
// (איסור והיתר הארוך, קשר גודל, אורחות חיים להרא"ש); and a bold numeral alone,
// "<b>אות</b>", "<b>אות </b>", "<b>אות.</b>" (סידור ספרד, תרומת הדשן), which
// [BOLD_ONLY_LABEL_REGEX] tells apart. "סעיף א" / "ס"ק א" name another book's seif
// and are not labels. A generated prefix only ever yields to its own item's label,
// for the same number: a source run shifted by an intro ("(ב) א.", כף אחת) keeps
// the generated numbering.
private const val LABEL_TOKEN = """([א-ת"׳״]{1,5})"""
private val OWN_LABEL_REGEX = Regex(
    """^\s*(?:<[^>]+>\s*)*(?:(?:\(\s*(?:אות\s+)?$LABEL_TOKEN\s*\)|\{$LABEL_TOKEN\}|\[\s*(?:אות\s+)?$LABEL_TOKEN\s*\])(?=[\s<:.]|$)|""" +
        """$LABEL_TOKEN\)|$LABEL_TOKEN[.:](?=\s|</)|<b>\s*$LABEL_TOKEN\s*[.:]?\s*</b>)"""
)

// The numeral is all there is inside a bold run: the shape of a short dibbur too.
private val BOLD_ONLY_LABEL_REGEX = Regex("""^\s*(?:<[^>]+>\s*)*<b>\s*$LABEL_TOKEN\s*[.:]?\s*</b>""")

// HaRav's own "[סעיף ג]" marker (otzaria#3508). In commentaries the same
// wording can cite the base text, so it does not suppress their segment labels.
private val OWN_SEIF_LABEL_REGEX = Regex(
    """^\s*(?:<[^>]+>\s*)*\[\s*סעיף\s+$LABEL_TOKEN\s*\](?=[\s<:.]|$)"""
)

// A heading the item opens with: tag-wrapped text alone on its first line, the
// label right after the break ("<big><strong>סימן א. …</strong></big><br>א. מיד",
// קשר גודל). Text outside the tags before the break (a bold dibbur and its
// comment, ביאור הגר"א) means the label belongs to a merged later segment.
private val LEADING_HEADING_REGEX = Regex(
    """^\s*(?:<[a-z][^>]*>\s*)+[^<]*(?:</[a-z]+>\s*)+<br\s*/?>""",
    RegexOption.IGNORE_CASE,
)

private fun labelToken(regex: Regex, content: String): String? =
    regex.find(content)?.groupValues?.drop(1)?.first { it.isNotEmpty() }

private fun markerValue(token: String): Int? = gematriaToInt[token.filter { it !in "\"׳״" }]

// Another spelling of a number, accepted only in a section that labels its own items
// ([SectionLabels]): the letters in any order and final forms at their value ("רן" 250,
// "דשמ" 344, "אך" 21, "טוב" 17), or a letter spelled out ("יוד" 10). At most four
// letters, so a word is not read as a sum.
private fun variantValue(token: String): Int? {
    val letters = token.filter { it !in "\"׳״" }
    SPELLED_OUT_NUMERALS[letters]?.let { return it }
    if (letters.length > 4) return null
    return letters.sumOf { NUMERAL_LETTER_VALUES[it] ?: return null }
}

// "יוד." for 10: seven times in קשר גודל, once in ביאור על ספר המצוות לרס"ג ("יו"ד)").
private val SPELLED_OUT_NUMERALS = mapOf("יוד" to 10)

private val NUMERAL_LETTER_VALUES: Map<Char, Int> = "אבגדהוזחטיכלמנסעפצקרשתךםןףץ".toList().zip(
    listOf(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400, 20, 40, 50, 80, 90),
).toMap()

// A section accepts another spelling of a label ([variantValue]) when at least this
// many of the items it numbers, and this share of them, carry a label of their own.
// In the 2026-09-30 export a section with 20 such labels or more has either at most 21%
// of its items labelled (באר הגולה חו"מ, אורחות חיים להרא"ש) or at least 68% (קול התור;
// 92% and up elsewhere). Every item that another spelling alone would match in a section
// below the gate is a dibbur: "<b>בידי. </b>" at 26, "האחד:" at 18.
private const val MIN_OWN_LABELS = 20
private const val MIN_OWN_LABEL_PERCENT = 60

/**
 * One walk of a book's text, which tallies its labels per section (a node of the
 * schema, keyed by its ref prefix). The first walk accepts only canonical labels; a
 * second one, if any, also accepts another spelling in [variantSections].
 */
private class OwnLabelPass(
    private val variantSections: Set<String> = emptySet(),
    private val recordStats: Boolean = true,
) {
    private val sections = HashMap<String, SectionLabels>()

    fun section(key: String): SectionLabels = sections.getOrPut(key) {
        SectionLabels(variants = key in variantSections, repeatedWalk = !recordStats || variantSections.isNotEmpty())
    }

    fun sectionsAdmittingVariants(): Set<String> = sections.filterValues { it.admitsVariants() }.keys
}

/** Of a section's items that get a generated "(N) ", how many drop it for a label of their own. */
private class SectionLabels(val variants: Boolean, val repeatedWalk: Boolean) {
    private var numbered = 0
    private var selfLabelled = 0

    fun count(selfLabelled: Boolean) {
        numbered++
        if (selfLabelled) this.selfLabelled++
    }

    fun admitsVariants(): Boolean =
        selfLabelled >= MIN_OWN_LABELS && selfLabelled * 100 >= numbered * MIN_OWN_LABEL_PERCENT
}

/** PLAIN counts alone; MAYBE_DIBBUR (a bold-only numeral, a label after a heading) needs company. */
private enum class LabelKind { PLAIN, MAYBE_DIBBUR }

/** How the item carries its own label for [number], or null when it carries none for it. */
private fun ownLabel(item: JsonElement, number: Int, variants: Boolean, namedSeifLabels: Boolean): LabelKind? {
    val content = (item as? JsonPrimitive)?.takeIf { it.isString }?.content ?: return null
    fun at(text: String, regex: Regex) = labelToken(regex, text)?.let { token ->
        markerValue(token) == number || variants && variantValue(token) == number
    } == true
    if (at(content, BOLD_ONLY_LABEL_REGEX)) return LabelKind.MAYBE_DIBBUR
    if (at(content, OWN_LABEL_REGEX)) return LabelKind.PLAIN
    if (namedSeifLabels && at(content, OWN_SEIF_LABEL_REGEX)) return LabelKind.PLAIN
    val afterHeading = LEADING_HEADING_REGEX.find(content)?.let { content.substring(it.range.last + 1) } ?: return null
    return if (at(afterHeading, OWN_LABEL_REGEX) || namedSeifLabels && at(afterHeading, OWN_SEIF_LABEL_REGEX)) {
        LabelKind.MAYBE_DIBBUR
    } else {
        null
    }
}

// Inverse of toGematria, for validating printed markers.
private val gematriaToInt: Map<String, Int> = (1..1199).associateBy { toGematria(it) }

/** מבנה סכמה שהמייבא לא יודע לפרש — נפילה רועשת במקום דילוג שקט על הספר. */
internal class SefariaSchemaException(message: String) : IllegalStateException(message)
