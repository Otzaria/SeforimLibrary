package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.db.QueryResult
import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.ids.DiskBackedLinkIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.linker.LinkerInputView
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.core.models.LinkAnchor
import io.github.kdroidfilter.seforimlibrary.core.models.LinkRange
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.dao.repository.SingleConnectionSqliteDriver
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.io.File
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.security.MessageDigest
import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet
import java.util.HexFormat
import java.util.concurrent.CompletableFuture

/** Indexed, occurrence-aware evidence lookup; shared with the no-statistics query-plan test. */
internal val LINKED_VERSE_EVIDENCE_SQL =
    """
    WITH candidates(linkId, sourceSide, covered, bibleLineId) AS (
        SELECT l.id, 0, 0, l.targetLineId FROM link l
        WHERE l.sourceLineId = ? AND +l.targetBookId = ? AND l.connectionTypeId <> ?
        UNION ALL
        SELECT l.id, 1, 0, l.sourceLineId FROM link l
        WHERE l.targetLineId = ? AND +l.sourceBookId = ? AND l.connectionTypeId <> ?
        UNION ALL
        SELECT l.id, c.side, 1, CASE c.side WHEN 0 THEN l.targetLineId ELSE l.sourceLineId END
        FROM link_coverage c CROSS JOIN link l ON l.id = c.linkId
        WHERE c.lineId = ? AND
            CASE c.side WHEN 0 THEN l.targetBookId ELSE l.sourceBookId END = ? AND l.connectionTypeId <> ?
    )
    SELECT c.bibleLineId, br.endLineId, br.endLineIndex,
           c.covered OR sr.linkId IS NOT NULL,
           EXISTS(SELECT 1 FROM link_anchor a WHERE a.linkId = c.linkId AND a.side = c.sourceSide
                  AND a.charStart = ? AND a.charEnd = ? AND a.label IS NULL)
    FROM candidates c
    LEFT JOIN link_range br ON br.linkId = c.linkId AND br.side = 1 - c.sourceSide
    LEFT JOIN link_range sr ON sr.linkId = c.linkId AND sr.side = c.sourceSide
    """.trimIndent()

/**
 * Phase-2 LINKER importer (stage 5): turns LinkerToOtzaria's ref-based artifacts into
 * clickable, delta-stable in-app links.
 *
 * For each artifact record `(book_key, line_index, start, end, target_ref)`:
 *  • target ← `resolveLinkerTarget(target_ref)` → an exact segment or proven section;
 *    its (path, lineIndex) maps to a lineId via the sidecar → `targetLineId`.
 *    A versioned local-heading ref instead selects one exact content hash in the
 *    source BookKey, with source/context/direction guards and no stored target ID.
 *    Its preview range ends before the next same-or-higher heading or at book end.
 *  • source ← `BookKey(source_name, canonical_he_title)` → `bookId` (built from the DB:
 *    `source.name` + `COALESCE(book.heRef, book.title)`), then `(bookId, line_index)` → lineId.
 *  • write `link(source→target, LINKER)` (stable id via the allocator) + a `link_anchor`
 *    (side=0) whose visible-char range is the whole citation phrase (raw start/end mapped
 *    through `countVisibleChars`). No `<a href>` touches the text — the app renders the
 *    anchor as an internal link.
 *
 * Delta-robustness comes for free: target refs are resolved fresh each build against
 * heRef-keyed line ids, and link ids are allocated stably, so a Sefaria content update
 * costs zero churn. The SOURCE side (whose byte offsets can't be re-resolved) is guarded by
 * `source_hash`: if a source line changed since the snapshot the offsets were computed on,
 * the record is safe-dropped and recovered on the next re-link. LINKER is excluded from the
 * SOURCE virtual view by the repository's allow-list, so no reverse-view wiring is needed.
 *
 * From schema 7 a source line is read with its `line_note` bodies put back at their charPos,
 * the text dumpLines handed the linker. Its visible offsets are the full line's, the
 * `link_anchor` coordinates, so an anchor in a note body is written like any other.
 *
 * Usage:
 *   ./gradlew :sefariasqlite:generateLinkerLinks \
 *     -PseforimDb=/path/seforim.db -PlinkerArtifacts=/unpacked/artifacts -PlinkerSidecar=/sidecar.tsv
 */
fun main(args: Array<String>) = runBlocking {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("GenerateLinkerLinks")

    val dbPath = prop("seforimDb", args.getOrNull(0)) ?: Paths.get("build", "seforim.db").toString()
    val artifactsDir = prop("linkerArtifacts", null)
        ?: error("linkerArtifacts (unpacked artifacts/ dir) is required")
    val sidecarPath = prop("linkerSidecar", null)
        ?: error("linkerSidecar (TSV from the Sefaria import) is required")
    val correctionsReportPath = Path.of(prop("linkerCorrectionsReport", null) ?: (dbPath + ".linker-corrections-report.json"))
    Files.deleteIfExists(correctionsReportPath)
    // An unrecognized flag must fail before opening or writing any build input.
    val linkerStrict = parseStrictFlag("linkerStrict", prop("linkerStrict", null))
    val corrections = ApprovedLinkerTargetCorrections(loadApprovedLinkerCorrections(
        prop("linkerCorrections", null), prop("linkerCorrectionsSha256", null),
    ))
    // Invalid inputs and early preflight failures cannot leave an old successful
    // report behind. A malformed registry has no valid report to write at all.
    corrections.writeReport(correctionsReportPath, importCompleted = false)
    var importCompleted = false
    var importError: Exception? = null
    // Phase-2 REPLACES LINKER by type, so the inputs are validated before any destructive
    // work: a missing/empty artifacts dir must fail loudly, not rebuild the type to zero.
    val artifactsRoot = File(artifactsDir)
    check(artifactsRoot.isDirectory) { "linkerArtifacts is not a directory: $artifactsDir" }
    val artifactFiles = artifactsRoot.walkTopDown().filter { it.isFile && it.extension == "jsonl" }.toList()
    check(artifactFiles.isNotEmpty()) { "linkerArtifacts contains no .jsonl artifact files: $artifactsDir" }

    // Validate note coordinates and split lineage before opening the repository or changing IDs.
    // Populated legacy notes without positions cannot reconstruct safe anchors.
    val (hasLineNotes, periMegadimSplit) = DriverManager.getConnection("jdbc:sqlite:$dbPath").use { connection ->
        connection.createStatement().use { it.execute("PRAGMA query_only = ON") }
        linkerHasPositionedNotes(connection) to loadVerifiedPeriMegadimSplit(connection)
    }

    val driver = SingleConnectionSqliteDriver("jdbc:sqlite:$dbPath")
    val repository = SeforimRepository(dbPath, driver)
    // The repository init downgrades the GLOBAL kermit severity to Assert;
    // restore Info so this CLI's logs stay visible.
    Logger.setMinSeverity(Severity.Info)
    val buildStatePath = Paths.get(prop("buildStatePath", null) ?: "$dbPath.buildstate")
    check(Files.isRegularFile(buildStatePath)) { "Phase-2 requires build_state.db at $buildStatePath" }
    var ctLinker: Long? = null
    driver.executeQuery(
        null,
        "SELECT id FROM connection_type WHERE name = ?",
        { cursor ->
            if (cursor.next().value) ctLinker = cursor.getLong(0)
            QueryResult.Value(Unit)
        },
        1,
    ) { bindString(0, ConnectionType.LINKER.name) }
    val linkerTypeId = checkNotNull(ctLinker) { "Database has no LINKER connection type" }

    // Havrouta links sit at implicit rowids ABOVE the persisted link counter (they are
    // deleted+recreated each build outside the allocator), so allocating fresh LINKER
    // ids straight from the counter would collide with them: the link INSERT OR IGNOREs
    // away and its anchors attach to the Havrouta row. Raise the counter past the DB.
    var maxLinkId = 0L
    driver.executeQuery(null, "SELECT COALESCE(MAX(id), 0) FROM link",
        { c -> if (c.next().value) maxLinkId = c.getLong(0) ?: 0L; QueryResult.Value(Unit) }, 0)
    val allocator = DiskBackedLinkIdAllocator.open(
        path = buildStatePath,
        expectedConnectionTypeName = ConnectionType.LINKER.name,
        expectedConnectionTypeId = linkerTypeId,
        minimumNextId = maxLinkId + 1L,
    )
    var openSourceLines: LinkerSourceLines? = null

    try {
        repository.executeRawQuery("PRAGMA foreign_keys = OFF")
        repository.executeRawQuery("PRAGMA synchronous = OFF")
        repository.executeRawQuery("PRAGMA journal_mode = OFF")

        // ── sidecar → refsByCanonical / refsByBase + exact target identity ──
        logger.i { "Loading sidecar…" }
        val allRefs = ArrayList<RefEntry>()
        // (path, lineIndex) → lineId as one primitive array per book path, indexed by lineIndex (0 = none).
        val lineIdsByPath = HashMap<String, LongArray>()
        // Stable book identity is invariant for every row of one sidecar path. Store it once
        // per path instead of once per line: the full corpus has ≈2.8M ref rows but only
        // thousands of paths.
        val stableBookKeyByPath = HashMap<String, Pair<String, String>>()
        val pathPool = HashMap<String, String>()
        for (entry in readLinkerSidecar(sidecarPath)) {
            val row = periMegadimSplit?.relocateLinkerSidecar(entry) ?: entry
            // One String per path, not per row.
            val path = pathPool.getOrPut(row.path) { row.path }
            var ids = lineIdsByPath[path] ?: LongArray(0)
            if (row.lineIndex >= ids.size) {
                ids = ids.copyOf(maxOf(row.lineIndex + 1, ids.size * 2))
                lineIdsByPath[path] = ids
            }
            val previousLineId = ids[row.lineIndex]
            check(previousLineId == 0L || previousLineId == row.lineId) {
                "Conflicting line IDs in linker sidecar for ${path to row.lineIndex}"
            }
            ids[row.lineIndex] = row.lineId
            val stableBookKey = row.sourceName to row.canonicalHeTitle
            val previousBookKey = stableBookKeyByPath.putIfAbsent(path, stableBookKey)
            check(previousBookKey == null || previousBookKey == stableBookKey) {
                "Conflicting stable book identities in linker sidecar for $path"
            }
            allRefs.add(RefEntry(row.ref, row.heRef, path, row.lineIndex))
        }
        allRefs.trimToSize()
        for (entry in lineIdsByPath.entries) entry.setValue(entry.value.copyOf(entry.value.indexOfLast { it != 0L } + 1))
        fun lineIdOf(path: String, lineIndex: Int): Long? =
            lineIdsByPath[path]?.getOrNull(lineIndex)?.takeIf { it != 0L }
        // A whole daf, chapter or amud of a commentary is not a segment ref (otzaria#2490).
        val sectionIndex = CompletableFuture.supplyAsync { SectionRefIndex.build(allRefs) }
        val refsByCanonical = HashMap<String, MutableList<RefEntry>>()
        for (entry in allRefs) refsByCanonical.getOrPut(canonicalCitation(entry.ref)) { ArrayList(1) }.add(entry)
        logger.i { "Sidecar: ${allRefs.size} refs, ${refsByCanonical.size} canonical keys" }

        // ── DB identity maps: BookKey→bookId and (bookId,lineIndex)→lineId ──
        val bookIdByKey = HashMap<Pair<String, String>, Long>()
        val ambiguousBookKeys = HashSet<Pair<String, String>>()
        driver.executeQuery(null,
            "SELECT b.id, s.name, COALESCE(b.heRef, b.title) FROM book b JOIN source s ON b.sourceId = s.id",
            { c ->
                while (c.next().value) {
                    val key = (c.getString(1) ?: "") to (c.getString(2) ?: "")
                    val id = c.getLong(0)!!
                    val previous = bookIdByKey.put(key, id)
                    if (previous != null && previous != id) ambiguousBookKeys.add(key)
                }
                QueryResult.Value(Unit)
            }, 0)
        // Target identity metadata stays resident because arbitrary target refs are resolved
        // throughout the artifact stream. Source lines, however, are ordered by book/line in the
        // artifacts and are read a window ahead below; a second 5.9M-entry
        // (bookId,lineIndex)→lineId HashMap duplicated the database index and consumed >1 GiB.
        // Only sidecar lines can be targets here (local headings carry their own), so only they are kept.
        val lineMeta = SidecarLineMeta.load(allRefs, ::lineIdOf) { row ->
            driver.executeQuery(null, "SELECT id, bookId, lineIndex, heRef FROM line",
                { c ->
                    while (c.next().value) row.visit(c.getLong(0)!!, c.getLong(1)!!, c.getLong(2)!!.toInt(), c.getString(3))
                    QueryResult.Value(Unit)
                }, 0)
        }
        val sections = sectionIndex.join()
        logger.i { "DB maps: ${bookIdByKey.size} books, ${lineMeta.size} sidecar target lines" }
        val turBookId = bookIdByKey["Sefaria" to "טור"]

        // Inline, not LineContentShape: the recovery path overlays this one file onto an
        // older payload whose generator-common may predate that helper.
        var lineContentSplit = false
        driver.executeQuery(null,
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='line_content') " +
                "AND NOT EXISTS(SELECT 1 FROM pragma_table_info('line') WHERE name='content')",
            { c -> if (c.next().value) lineContentSplit = c.getLong(0) == 1L; QueryResult.Value(Unit) }, 0)
        // Anchors hash the plain text; a compressed DB would mismatch every record.
        var lineContentCompressed = false
        driver.executeQuery(null,
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='zstd_dict')",
            { c -> if (c.next().value) lineContentCompressed = c.getLong(0) == 1L; QueryResult.Value(Unit) }, 0)
        check(!lineContentCompressed) { "Phase-2 needs plain line text; run it before compressLineContent" }
        val sourceLineSql = if (lineContentSplit) {
            """
            SELECT l.id, lc.content,
                   COALESCE(NULLIF(TRIM(l.heRef), ''), COALESCE(b.heRef, b.title)), l.heRef, l.lineIndex
            FROM line l JOIN book b ON l.bookId = b.id JOIN line_content lc ON lc.id = l.id
            WHERE l.bookId = ? AND l.lineIndex = ?
            """.trimIndent()
        } else {
            """
            SELECT l.id, l.content,
                   COALESCE(NULLIF(TRIM(l.heRef), ''), COALESCE(b.heRef, b.title)), l.heRef, l.lineIndex
            FROM line l JOIN book b ON l.bookId = b.id
            WHERE l.bookId = ? AND l.lineIndex = ?
            """.trimIndent()
        }
        val sourceLines = LinkerSourceLines(minOf(8, Runtime.getRuntime().availableProcessors())) {
            LinkerSourceLineReader(dbPath, sourceLineSql, hasLineNotes, turBookId)
        }.also { openSourceLines = it }
        val sourceLineDb = sourceLines.reader.connection
        fun sourceLineFor(bookId: Long, lineIndex: Int): LinkerSourceLine? = sourceLines.line(bookId, lineIndex)

        // Only books actually cited through the local namespace need a heading
        // lookup. Stream one indexed book query and retain its headings only; do
        // not build a second corpus-sized line/content map. Artifact files are
        // per book, so a single-book cache covers consecutive local citations.
        val localHeadingSql = if (lineContentSplit) {
            "SELECT l.id, l.lineIndex, lc.content, l.heRef FROM line l JOIN line_content lc ON lc.id = l.id " +
                "WHERE l.bookId = ? ORDER BY l.lineIndex"
        } else {
            "SELECT l.id, l.lineIndex, l.content, l.heRef FROM line l WHERE l.bookId = ? ORDER BY l.lineIndex"
        }
        // Each end carries its own line identity: heading lines need not be sidecar lines.
        data class LocalHeadingScope(
            val firstLineId: Long,
            val firstMeta: TargetLineMeta,
            val lastLineId: Long,
            val lastMeta: TargetLineMeta,
        )
        data class PendingHeading(val level: Int, val lineId: Long, val meta: TargetLineMeta, val contentHash: String)
        var cachedHeadingBookId = Long.MIN_VALUE
        var cachedHeadingScopes: Map<String, LocalHeadingScope?> = emptyMap()
        fun localHeadingScope(bookId: Long, contentHash: String): LocalHeadingScope? {
            if (bookId != cachedHeadingBookId) {
                val byHash = HashMap<String, LocalHeadingScope?>()
                val openHeadings = ArrayList<PendingHeading>()
                var previousLineId: Long? = null
                var previousMeta: TargetLineMeta? = null
                fun closeHeading(lastLineId: Long, lastMeta: TargetLineMeta) {
                    val heading = openHeadings.removeAt(openHeadings.lastIndex)
                    // A repeated heading hash is ambiguous, even if one
                    // occurrence happens to be in the requested direction.
                    byHash[heading.contentHash] = if (byHash.containsKey(heading.contentHash)) null else
                        LocalHeadingScope(heading.lineId, heading.meta, lastLineId, lastMeta)
                }
                sourceLineDb.prepareStatement(localHeadingSql).use { statement ->
                    statement.setLong(1, bookId)
                    statement.executeQuery().use { result ->
                        while (result.next()) {
                            val id = result.getLong(1)
                            val meta = TargetLineMeta(bookId, result.getInt(2), result.getString(4))
                            val stored = result.getString(3).orEmpty()
                            if (localHeadingLevel(stored) != null) {
                                val content = if (hasLineNotes) {
                                    sourceLineFor(bookId, result.getInt(2))?.takeIf { it.id == id }?.content
                                } else stored
                                val level = content?.let(::localHeadingLevel)
                                if (content != null && level != null) {
                                    while (openHeadings.lastOrNull()?.let { it.level >= level } == true) {
                                        closeHeading(checkNotNull(previousLineId), checkNotNull(previousMeta))
                                    }
                                    openHeadings.add(PendingHeading(level, id, meta, linkerContentHash(content)))
                                }
                            }
                            previousLineId = id
                            previousMeta = meta
                        }
                    }
                }
                previousLineId?.let { last -> while (openHeadings.isNotEmpty()) closeHeading(last, checkNotNull(previousMeta)) }
                cachedHeadingBookId = bookId
                cachedHeadingScopes = byHash
            }
            return cachedHeadingScopes[contentHash]
        }

        // ── walk artifacts → links + anchors ──
        val json = Json { ignoreUnknownKeys = true }
        val linkBatch = ArrayList<Link>()
        val anchorBatch = ArrayList<LinkAnchor>()
        // Do not retain corpus-sized duplicate indexes here. The allocator already maps each
        // (source,target,type) to its stable link id, and SQLite's INSERT OR IGNORE keys make both
        // link and anchor writes idempotent. Keeping duplicate HashMap/HashSet projections of the
        // full 1.86M-record payload was the remaining Phase-2 heap leak.
        // linkId → (endLineId, endLineIndex): target-side scope end for multi-line
        // citations (a whole amud/section or a dashed range). Written as link_range
        // side=1 so the app shows the range in the title and loads the full content
        // in the preview. No link_coverage rows — target-page surfacing stays
        // first-line-only.
        //
        // KNOWN TRADE-OFF — widest end wins: when one source line cites the same
        // target at two scopes ("27:7" AND "27:7-8"), both resolve to one link
        // (stable id = src,tgt,type) and the wider range is kept, so the narrow
        // citation's preview shows a longer passage that still STARTS at its exact
        // target. Splitting them would either churn every stable link id (scope in
        // the key) or need per-anchor scope columns (schema+app change) — not worth
        // it for the ~0.07% of ranges affected.
        val rangeEndByLink = HashMap<Long, Pair<Long, Int>>()
        var links = 0L; var anchors = 0L; var unresolvedTarget = 0; var ambiguousTarget = 0
        var targetIdentityMismatch = 0; var unmappedSource = 0; var staleSource = 0; var staleContext = 0
        var headingSource = 0
        var structuralMarkerSource = 0
        var missingSourceHash = 0
        var recordsParsed = 0L

        // Name the records behind targetIdentityMismatch: the count alone fails
        // -PlinkerStrict without saying which citation or which target line differed.
        fun identityMismatch(
            countFailures: Boolean,
            site: String,
            rec: ArtifactRecord,
            entry: RefEntry?,
            actual: TargetLineMeta?,
            expectedBookId: Long?,
        ) {
            if (!countFailures) return
            targetIdentityMismatch++
            if (targetIdentityMismatch <= MISMATCH_SAMPLE_LIMIT) {
                logger.w {
                    "LINKER target identity mismatch #$targetIdentityMismatch [$site]: " +
                        "source=${rec.book_key.source_name}/${rec.book_key.canonical_he_title}:${rec.line_index} " +
                        "target_ref=${rec.target_ref} direction=${rec.relative_direction} | " +
                        "sidecar=${entry?.let { "${it.path}#${it.lineIndex - 1} heRef=${it.heRef}" }} " +
                        "expectedBookId=$expectedBookId | " +
                        "db=${actual?.let { "book=${it.bookId}#${it.lineIndex} heRef=${it.heRef}" }}"
                }
            }
        }

        data class ResolvedArtifactTarget(
            val lineId: Long,
            val meta: TargetLineMeta,
            val endLineId: Long?,
            val endMeta: TargetLineMeta?,
        )

        fun resolveExactArtifactTarget(rec: ArtifactRecord, countFailures: Boolean): ResolvedArtifactTarget? {
            val sourceKey = rec.book_key.source_name to rec.book_key.canonical_he_title
            val srcBookId = bookIdByKey[sourceKey]
            val isLocalTarget = rec.target_ref.startsWith(LOCAL_HEADING_NAMESPACE)
            val localTarget = if (isLocalTarget) parseLocalHeadingTarget(rec.target_ref) else null
            if (isLocalTarget && (localTarget == null || srcBookId == null || sourceKey in ambiguousBookKeys ||
                    sourceKey != (localTarget.sourceName to localTarget.canonicalHeTitle) ||
                    rec.source_hash == null || rec.context_ref.isNullOrBlank() || rec.relative_direction == null)) {
                if (countFailures) unresolvedTarget++
                return null
            }
            // Never widen an unavailable explicit address to its parent chapter.
            // Unknown local versions must not fall through to this resolver.
            val target = if (isLocalTarget) null else
                resolveLinkerTarget(rec.target_ref, refsByCanonical, sections) { if (countFailures) ambiguousTarget++ }
            val tgtEntry = target?.first
            val localScope = if (localTarget != null) {
                srcBookId?.let { localHeadingScope(it, localTarget.contentHash) }
            } else null
            val tgtLineId = if (localTarget != null) {
                localScope?.firstLineId
            } else tgtEntry?.let { lineIdOf(it.path, it.lineIndex) }
            val tgtMeta = if (localTarget != null) localScope?.firstMeta else tgtLineId?.let { lineMeta[it] }
            if (tgtLineId == null || tgtMeta == null) { if (countFailures) unresolvedTarget++; return null }
            if (localTarget != null) {
                val inDirection = when (rec.relative_direction) {
                    "above" -> tgtMeta.lineIndex < rec.line_index
                    "below" -> tgtMeta.lineIndex > rec.line_index
                    else -> false
                }
                if (tgtMeta.bookId != srcBookId || !inDirection) {
                    identityMismatch(countFailures, "local-start", rec, null, tgtMeta, srcBookId)
                    return null
                }
            } else {
                val expectedTargetKey = tgtEntry?.let { stableBookKeyByPath[it.path] }
                val expectedTargetBookId = expectedTargetKey?.let { bookIdByKey[it] }
                if (tgtEntry == null ||
                    !targetIdentityMatches(tgtEntry, tgtMeta.bookId, tgtMeta.lineIndex, tgtMeta.heRef, expectedTargetBookId)) {
                    identityMismatch(countFailures, "start", rec, tgtEntry, tgtMeta, expectedTargetBookId)
                    return null
                }
            }
            // Validate the complete requested scope BEFORE allocating or writing
            // anything. A stale/missing end must not leave a shortened start link.
            val endEntry = target?.last
            val endLineId = if (localScope != null) {
                localScope.lastLineId.takeIf { it != tgtLineId }
            } else endEntry?.let { lineIdOf(it.path, it.lineIndex) }
            val endMeta = if (localScope != null) localScope.lastMeta.takeIf { endLineId != null }
                else endLineId?.let { lineMeta[it] }
            if (localScope != null && endLineId != null &&
                (endMeta == null || endMeta.bookId != srcBookId || endMeta.lineIndex < tgtMeta.lineIndex)) {
                identityMismatch(countFailures, "local-end", rec, null, endMeta, srcBookId)
                return null
            }
            if (endEntry != null) {
                val expectedEndKey = stableBookKeyByPath[endEntry.path]
                val expectedEndBookId = expectedEndKey?.let { bookIdByKey[it] }
                if (endLineId == null || endMeta == null ||
                    !targetIdentityMatches(endEntry, endMeta.bookId, endMeta.lineIndex, endMeta.heRef, expectedEndBookId)
                ) {
                    identityMismatch(countFailures, "end", rec, endEntry, endMeta, expectedEndBookId)
                    return null
                }
            }
            return ResolvedArtifactTarget(tgtLineId, tgtMeta, endLineId, endMeta)
        }

        fun correctionSourceEligible(
            rec: ArtifactRecord,
            requireVisibleAnchor: Boolean = true,
            requireSourceHash: Boolean = true,
        ): Boolean {
            val key = rec.book_key.source_name to rec.book_key.canonical_he_title
            val bookId = bookIdByKey[key] ?: return false
            if (key in ambiguousBookKeys || (requireSourceHash && rec.source_hash == null) || rec.line_index_base != 0 ||
                rec.start < 0 || rec.end <= rec.start ||
                (rec.context_ref == null) != (rec.relative_direction == null) ||
                (rec.relative_direction != null && rec.relative_direction !in setOf("above", "below"))) return false
            val line = sourceLineFor(bookId, rec.line_index) ?: return false
            if (isHeadingContent(line.content) ||
                (rec.context_ref != null && rec.context_ref != line.contextRef)) return false
            val shift = line.offsetShift(rec) ?: return false
            val start = rec.start.toLong() + shift
            val end = rec.end.toLong() + shift
            if (end > line.content.length || start < 0 ||
                line.structuralMarkers.any { start < it.end && end > it.start }) return false
            return !requireVisibleAnchor ||
                countVisibleChars(line.content, end.toInt()) > countVisibleChars(line.content, start.toInt())
        }

        // Start at the source LINE, never at the low-selectivity Bible book index.
        // Unary + on the book predicate prevents SQLite choosing that index before ANALYZE.
        // Include coverage on either side: an interior paragraph is not a new, unique citation.
        val linkedLinesStatement = sourceLineDb.prepareStatement(LINKED_VERSE_EVIDENCE_SQL)
        // Evidence lines come from the DB, not the sidecar: read any line the sparse map lacks.
        val anyLineStatement = sourceLineDb.prepareStatement("SELECT bookId, lineIndex, heRef FROM line WHERE id = ?")
        fun anyLineMeta(id: Long): TargetLineMeta? = lineMeta[id] ?: run {
            anyLineStatement.setLong(1, id)
            anyLineStatement.executeQuery().use { rs ->
                if (rs.next()) TargetLineMeta(rs.getLong(1), rs.getInt(2), rs.getString(3)) else null
            }
        }
        data class LinkedBibleLine(
            val lineId: Long,
            val endLineId: Long?,
            val endLineIndex: Int?,
            val rangedSource: Boolean,
            val exactCitationAnchor: Boolean,
        )
        fun linkedLines(lineId: Long, bookId: Long, charStart: Int, charEnd: Int): List<LinkedBibleLine> {
            for (offset in listOf(0, 3, 6)) {
                linkedLinesStatement.setLong(offset + 1, lineId)
                linkedLinesStatement.setLong(offset + 2, bookId)
                linkedLinesStatement.setLong(offset + 3, linkerTypeId)
            }
            linkedLinesStatement.setInt(10, charStart)
            linkedLinesStatement.setInt(11, charEnd)
            return linkedLinesStatement.executeQuery().use { rows ->
                buildList {
                    while (rows.next()) add(LinkedBibleLine(
                        rows.getLong(1), rows.getObject(2)?.let { rows.getLong(2) },
                        rows.getObject(3)?.let { rows.getInt(3) }, rows.getBoolean(4), rows.getBoolean(5),
                    ))
                }
            }
        }

        // A paragraph-level relation alone cannot identify a citation occurrence. Require an
        // existing non-LINKER range anchor on precisely the same visible span, as well as a
        // unique verse and no ambiguous ranges. Missing occurrence evidence keeps the chapter.
        val artifactFilesByBook by lazy {
            artifactFiles.groupBy { file ->
                file.bufferedReader(Charsets.UTF_8).useLines { lines ->
                    lines.firstOrNull { it.isNotBlank() }?.let { json.decodeFromString<ArtifactRecord>(it).book_key }
                }
            }
        }
        var cachedCitationBook: ArtifactBookKey? = null
        var cachedChapterCitations: Map<Int, List<Pair<String, IntRange>>> = emptyMap()
        // One Sefaria verse cannot be split between two citations of its chapter on one line.
        fun chapterCitationsOnLine(rec: ArtifactRecord, chapter: Pair<String, Int>): Int {
            if (rec.book_key != cachedCitationBook) {
                val citations = HashMap<Int, MutableList<Pair<String, IntRange>>>()
                for (file in artifactFilesByBook[rec.book_key].orEmpty()) {
                    file.bufferedReader(Charsets.UTF_8).useLines { lines ->
                        for (line in lines) if (line.isNotBlank()) {
                            val other = json.decodeFromString<ArtifactRecord>(line)
                            val cited = citedBibleChapterScope(other.target_ref)
                            if (cited != null && other.book_key == rec.book_key) {
                                citations.getOrPut(other.line_index) { ArrayList() }.add(cited)
                            }
                        }
                    }
                }
                cachedCitationBook = rec.book_key
                cachedChapterCitations = citations
            }
            return cachedChapterCitations[rec.line_index].orEmpty()
                .count { it.first == chapter.first && chapter.second in it.second }
        }

        fun linkedVerseRef(rec: ArtifactRecord): String? {
            val citation = bibleChapterCitation(rec.target_ref) ?: return null
            if (rec.book_key.source_name != "Sefaria" || !correctionSourceEligible(rec)) return null
            val srcBookId = bookIdByKey[rec.book_key.source_name to rec.book_key.canonical_he_title] ?: return null
            val source = sourceLineFor(srcBookId, rec.line_index) ?: return null
            val chapter = resolveLinkerTarget("${citation.bibleTitle} ${citation.chapter}", refsByCanonical, sections)
                ?: return null
            val first = chapter.first
            val last = chapter.last ?: first
            val bibleKey = stableBookKeyByPath[first.path] ?: return null
            if (bibleKey.first != "Sefaria" || bibleKey in ambiguousBookKeys) return null
            val bibleBookId = bookIdByKey[bibleKey] ?: return null
            val shift = source.offsetShift(rec) ?: return null
            val charStart = countVisibleChars(source.content, rec.start + shift)
            val charEnd = countVisibleChars(source.content, rec.end + shift)
            val evidence = linkedLines(source.id, bibleBookId, charStart, charEnd)
            // Most paragraph links have no citation-level proof. Do not reread artifact books
            // or build a verse map for them; preserving their existing chapter is immediate.
            if (evidence.none { it.exactCitationAnchor && !it.rangedSource && it.endLineId == null }) return null
            if (chapterCitationsOnLine(rec, citation.bibleTitle to citation.chapter) != 1) return null
            fun verifiedBibleLine(entry: RefEntry): Long? {
                val lineId = lineIdOf(entry.path, entry.lineIndex) ?: return null
                val meta = lineMeta[lineId] ?: return null
                return lineId.takeIf {
                    targetIdentityMatches(entry, meta.bookId, meta.lineIndex, meta.heRef, bibleBookId)
                }
            }
            // A Targum target is validated independently. Its existence does not prove that
            // the Bible sidecar still identifies the verse on the supporting DB relation.
            if (verifiedBibleLine(first) == null || verifiedBibleLine(last) == null) return null
            val lineIndexes = (first.lineIndex - 1)..(last.lineIndex - 1)
            val verseByLineId = HashMap<Long, Int>()
            for (verse in 1..lineIndexes.count()) {
                val entry = refsByCanonical[canonicalCitation("${citation.bibleTitle} ${citation.chapter}:$verse")]
                    .orEmpty().distinctBy { it.path to it.lineIndex }.singleOrNull() ?: continue
                if (entry.path != first.path) return null
                val lineId = verifiedBibleLine(entry) ?: return null
                val previousVerse = verseByLineId.putIfAbsent(lineId, verse)
                if (previousVerse != null && previousVerse != verse) return null
            }
            var hasExactCitationAnchor = false
            val verses = buildList<Int?> {
                for (linked in evidence) {
                    val start = anyLineMeta(linked.lineId) ?: return null
                    if (start.bookId != bibleBookId) return null
                    val end = linked.endLineId?.let { anyLineMeta(it) ?: return null } ?: start
                    if (end.bookId != bibleBookId || end.lineIndex < start.lineIndex ||
                        (linked.endLineIndex != null && end.lineIndex != linked.endLineIndex)) return null
                    // Compare the full extent: a range starting in the previous chapter can
                    // still make this chapter ambiguous.
                    if (start.lineIndex > lineIndexes.last || end.lineIndex < lineIndexes.first) continue
                    val verse = verseByLineId[linked.lineId]
                    if (linked.rangedSource || linked.endLineId != null || verse == null || verse == 1) {
                        add(null)
                    } else {
                        add(verse)
                        hasExactCitationAnchor = hasExactCitationAnchor || linked.exactCitationAnchor
                    }
                }
            }
            if (!hasExactCitationAnchor) return null
            return linkedVerseTargetRef(citation, verses)
        }
        var narrowedToVerse = 0

        // Correction preflight and ordinary import share every target guard. An approved
        // replacement target is a human decision and is never narrowed.
        fun resolveArtifactTarget(
            rec: ArtifactRecord,
            countFailures: Boolean = true,
            narrow: Boolean = true,
        ): ResolvedArtifactTarget? {
            val resolved = resolveExactArtifactTarget(rec, countFailures) ?: return null
            val verseRef = if (narrow) linkedVerseRef(rec) else null
            val narrowed = verseRef?.let { resolveExactArtifactTarget(rec.copy(target_ref = it), countFailures = false) }
                ?: return resolved
            val sourceBookId = bookIdByKey[rec.book_key.source_name to rec.book_key.canonical_he_title]
            if (sourceBookId != null && sourceLineFor(sourceBookId, rec.line_index)?.id == narrowed.lineId) return resolved
            if (countFailures) narrowedToVerse++
            return narrowed
        }

        val selectorsByBook = corrections.sourceSelectors.groupBy { it.book_key }
        val sourceLookups = HashMap<ApprovedLinkerCorrectionSource, CorrectionSourceLookup>()
        fun correctionSourceLookup(selector: ApprovedLinkerCorrectionSource): CorrectionSourceLookup {
            sourceLookups[selector]?.let { return it }
            val key = selector.book_key.source_name to selector.book_key.canonical_he_title
            val bookId = bookIdByKey[key] ?: return CorrectionSourceLookup(emptyList(), "source_book_missing")
            if (key in ambiguousBookKeys) return CorrectionSourceLookup(emptyList(), ambiguous = true)
            val selectors = selectorsByBook.getValue(selector.book_key)
            // Stream all selectors for this book together. Do not restrict the scan
            // to NER hits or use the diagnostic old line number to break ambiguity.
            val sql = sourceLineSql.replace("WHERE l.bookId = ? AND l.lineIndex = ?", "WHERE l.bookId = ? ORDER BY l.lineIndex")
            val matches = sourceLineDb.prepareStatement(sql).use { statement ->
                statement.setLong(1, bookId)
                statement.executeQuery().use { result ->
                    matchCorrectionSourceLines(selectors, sequence {
                        while (result.next()) {
                            val line = sourceLines.reader.read(result, bookId)
                            yield(CorrectionSourceLine(
                                CorrectionSourceLocation(selector.book_key, result.getInt(5), line.id),
                                line.semanticRef, line.contextRef,
                                linkerSourceHashes(key.first, line.content, key.second, line.contextRef),
                            ))
                        }
                    })
                }
            }
            for ((source, locations) in matches) {
                val lookup = if (locations.size == 1) {
                    val probe = ArtifactRecord(source.book_key, locations.single().lineIndex, source.start, source.end,
                        target_ref = "", source_hash = source.source_hash)
                    if (correctionSourceEligible(probe)) CorrectionSourceLookup(locations)
                    else CorrectionSourceLookup(emptyList(), "source_anchor_guard_rejected")
                } else CorrectionSourceLookup(locations)
                sourceLookups[source] = lookup
            }
            return sourceLookups.getValue(selector)
        }

        fun correctionScope(
            rec: ArtifactRecord,
            requireVisibleAnchor: Boolean = true,
            requireSourceHash: Boolean = true,
            narrow: Boolean = true,
        ): CorrectionTargetScope? {
            if (!correctionSourceEligible(rec, requireVisibleAnchor, requireSourceHash)) return null
            val target = resolveArtifactTarget(rec, countFailures = false, narrow = narrow) ?: return null
            val key = rec.book_key.source_name to rec.book_key.canonical_he_title
            val source = bookIdByKey[key]?.let { sourceLineFor(it, rec.line_index) } ?: return null
            if (source.id == target.lineId) return null
            return CorrectionTargetScope(target.lineId, target.endLineId ?: target.lineId)
        }

        val correctionTurRefsByLine by lazy {
            allRefs.asSequence().filter { stableBookKeyByPath[it.path] == ("Sefaria" to "טור") }
                .groupBy { lineIdOf(it.path, it.lineIndex) }
        }
        fun deterministicTurScopes(location: CorrectionSourceLocation): List<CorrectionTargetScope> {
            if (location.bookKey != ArtifactBookKey("Sefaria", "טור") || turBookId == null) return emptyList()
            val sourceEntries = correctionTurRefsByLine[location.lineId].orEmpty()
                .distinctBy { canonicalCitation(it.ref) }
            val entry = sourceEntries.singleOrNull() ?: return emptyList()
            val sourceMeta = lineMeta[location.lineId] ?: return emptyList()
            if (!targetIdentityMatches(entry, sourceMeta.bookId, sourceMeta.lineIndex, sourceMeta.heRef, turBookId) ||
                refsByCanonical[canonicalCitation(entry.ref)].orEmpty().distinctBy { it.path to it.lineIndex }.size != 1) return emptyList()
            val source = sourceLineFor(turBookId, location.lineIndex) ?: return emptyList()
            if (isHeadingContent(source.content)) return emptyList()
            return turSeifTargets(entry.ref, source.content).mapNotNull { marker ->
                val target = refsByCanonical[canonicalCitation(marker.ref)].orEmpty()
                    .distinctBy { it.path to it.lineIndex }.singleOrNull() ?: return@mapNotNull null
                val id = lineIdOf(target.path, target.lineIndex) ?: return@mapNotNull null
                val meta = lineMeta[id] ?: return@mapNotNull null
                val expectedBook = stableBookKeyByPath[target.path]?.let { bookIdByKey[it] }
                if (id == source.id || !targetIdentityMatches(target, meta.bookId, meta.lineIndex, meta.heRef, expectedBook)) null
                else CorrectionTargetScope(id, id)
            }
        }

        corrections.prepare(
            sourceLookup = ::correctionSourceLookup,
            records = sequence {
                if (!corrections.isEmpty) for (file in artifactFiles) {
                    file.bufferedReader(Charsets.UTF_8).useLines { lines ->
                        for (line in lines) if (line.isNotBlank()) yield(json.decodeFromString<ArtifactRecord>(line))
                    }
                }
            },
            validSource = { correctionSourceEligible(it) },
            targetScope = { correctionScope(it, narrow = false) },
            anchorStart = { rec ->
                if (!correctionSourceEligible(rec, requireSourceHash = false)) null else {
                    val sourceKey = rec.book_key.source_name to rec.book_key.canonical_he_title
                    val line = sourceLineFor(bookIdByKey.getValue(sourceKey), rec.line_index)!!
                    val shift = line.offsetShift(rec)!!
                    countVisibleChars(line.content, rec.start + shift)
                }
            },
            additionalScopes = ::deterministicTurScopes,
            // Legacy records without a hash still produce links in non-strict
            // imports. Include their scopes so a reviewed range cannot silently
            // widen an unreviewed peer. The correction itself always needs a hash.
            automaticScope = { correctionScope(it, requireVisibleAnchor = false, requireSourceHash = false) },
        )

        // LINKER is a generated, type-owned projection. Replace it by type so
        // links that the engine intentionally stopped emitting (especially old
        // heading links) cannot survive forever through upserts.
        var replacedLinks = 0L
        driver.executeQuery(
            null,
            "SELECT COUNT(*) FROM link WHERE connectionTypeId = ?",
            { cursor ->
                if (cursor.next().value) replacedLinks = cursor.getLong(0) ?: 0L
                QueryResult.Value(Unit)
            },
            1,
        ) { bindLong(0, linkerTypeId) }
        if (replacedLinks > 0) {
            val linkerIds = "SELECT id FROM link WHERE connectionTypeId = $linkerTypeId"
            repository.executeRawQuery("DELETE FROM link_anchor WHERE linkId IN ($linkerIds)")
            repository.executeRawQuery("DELETE FROM link_range WHERE linkId IN ($linkerIds)")
            repository.executeRawQuery("DELETE FROM link_coverage WHERE linkId IN ($linkerIds)")
            repository.executeRawQuery("DELETE FROM link WHERE connectionTypeId = $linkerTypeId")
            logger.i { "Removed $replacedLinks existing LINKER links before deterministic rebuild" }
        }

        suspend fun flush() {
            if (linkBatch.isNotEmpty()) { repository.insertLinksBatch(linkBatch); linkBatch.clear() }
            if (anchorBatch.isNotEmpty()) { repository.insertLinkAnchorsBatch(anchorBatch); anchorBatch.clear() }
        }

        logger.i { "Processing ${artifactFiles.size} artifact files…" }
        for (file in artifactFiles) {
            file.bufferedReader(Charsets.UTF_8).useLines { lines ->
                val records = sourceLines.readAhead(boundedArtifactRecords(lines, json)) {
                    bookIdByKey[it.source_name to it.canonical_he_title]
                }
                for ((originalRecord, nextCitationStart) in records) {
                    val rec = corrections.replace(originalRecord)
                    recordsParsed++
                    check((rec.context_ref == null) == (rec.relative_direction == null)) {
                        "Malformed contextual LINKER record in ${file.path}: context_ref and " +
                            "relative_direction must be present together"
                    }
                    check(rec.relative_direction == null || rec.relative_direction in setOf("above", "below")) {
                        "Malformed contextual LINKER record in ${file.path}: invalid relative_direction"
                    }
                    // Anchor offsets are a producer contract (artifact.schema.json): 0 <= start < end.
                    check(rec.start >= 0 && rec.end > rec.start) {
                        "Malformed LINKER record in ${file.path}: offsets [${rec.start}, ${rec.end}) " +
                            "must satisfy 0 <= start < end"
                    }
                    // line_index is 0-based by contract (artifact.schema.json: line_index_base const 0).
                    check(rec.line_index_base == 0) {
                        "Malformed LINKER record in ${file.path}: line_index_base=${rec.line_index_base} " +
                            "is unsupported; the contract requires 0"
                    }
                    // Contract check FIRST, before any skip path (unresolved target,
                    // self-link) can hide a hash-less record from -PlinkerStrict.
                    if (rec.source_hash == null) missingSourceHash++
                    val sourceKey = rec.book_key.source_name to rec.book_key.canonical_he_title
                    val srcBookId = bookIdByKey[sourceKey]
                    val resolvedTarget = resolveArtifactTarget(rec, narrow = rec === originalRecord) ?: continue
                    val tgtLineId = resolvedTarget.lineId
                    val tgtMeta = resolvedTarget.meta
                    val endLineId = resolvedTarget.endLineId
                    val endMeta = resolvedTarget.endMeta
                    // source: BookKey → bookId → (bookId, line_index) → lineId
                    val srcLine = srcBookId?.let { sourceLineFor(it, rec.line_index) }
                    val srcLineId = srcLine?.id
                    if (srcBookId == null || srcLine == null || srcLineId == null) { unmappedSource++; continue }
                    if (srcLineId == tgtLineId) continue

                    // Source-drift guard: the offsets index the snapshot the linker ran on. If this
                    // source line changed since (cross-cycle drift), the offsets are untrustworthy —
                    // safe-drop the whole record (link + anchor); it recovers on the next re-link.
                    // A record with NO hash bypasses the guard — already counted at decode,
                    // fatal under -PlinkerStrict (every engine-produced record carries one).
                    val content = srcLine.content
                    if (isHeadingContent(content)) { headingSource++; continue }
                    // The offsets index the text the linker was handed (LinkerInputView), not
                    // necessarily the stored line; the hash says which of the two it was.
                    val shift = srcLine.offsetShift(rec)
                    if (shift == null) { staleSource++; continue }
                    if (rec.context_ref != null && srcLine.contextRef != rec.context_ref) { staleContext++; continue }
                    val start = rec.start + shift
                    val end = rec.end + shift
                    // Content is now hash-verified, so the offsets must index it exactly.
                    check(end <= content.length) {
                        "Out-of-range LINKER offsets in ${file.path}: [${rec.start}, ${rec.end}) " +
                            "+ $shift exceeds source line length ${content.length} for " +
                            "${rec.book_key.canonical_he_title} line ${rec.line_index}"
                    }
                    // Older artifacts may still contain a resolved structural label with
                    // a valid source hash and a real, but wrong, target (otzaria#6110).
                    // Never import any citation overlapping such a marker. The snapshot
                    // masks generated labels before NER, and deterministic Tur links are
                    // rebuilt independently after the type-owned LINKER replacement.
                    if (srcLine.structuralMarkers.any { start < it.end && end > it.start }) {
                        structuralMarkerSource++
                        continue
                    }

                    // The allocator returns the same stable id for repeated (source,target,type)
                    // citations; INSERT OR IGNORE performs the dedup without an unbounded map.
                    val linkId = allocator.linkId(srcLineId, tgtLineId, linkerTypeId)
                    linkBatch.add(Link(
                        id = linkId, sourceBookId = srcBookId, targetBookId = tgtMeta.bookId,
                        sourceLineId = srcLineId, targetLineId = tgtLineId,
                        targetLineIndex = tgtMeta.lineIndex, connectionType = ConnectionType.LINKER,
                    ))
                    // A separate clickable anchor for EACH citation occurrence (same line may cite
                    // the same ref twice at different offsets → one link, two anchors).
                    val cs = countVisibleChars(content, start)
                    val anchorLimit = maxOf(end, minOf(content.length, nextCitationStart?.let { it + shift } ?: content.length))
                    val ce = countVisibleChars(content, closeDanglingBrackets(content, start, end, anchorLimit))
                    if (ce > cs) {
                        anchorBatch.add(LinkAnchor(linkId = linkId, side = 0, charStart = cs, charEnd = ce))
                        corrections.imported(originalRecord, linkId, cs, ce)
                    }

                    // Multi-line citation scope (whole amud/section or dashed range) →
                    // remember its end for a link_range(side=1) row.
                    if (endLineId != null && endMeta != null && endMeta.lineIndex > tgtMeta.lineIndex) {
                        val prev = rangeEndByLink[linkId]
                        if (prev == null || endMeta.lineIndex > prev.second) {
                            rangeEndByLink[linkId] = endLineId to endMeta.lineIndex
                        }
                    }
                    if (linkBatch.size >= 5000) flush()
                }
            }
        }
        flush()
        driver.executeQuery(
            null,
            "SELECT COUNT(*) FROM link WHERE connectionTypeId = ?",
            { c -> if (c.next().value) links = c.getLong(0) ?: 0L; QueryResult.Value(Unit) },
            1,
        ) { bindLong(0, linkerTypeId) }
        driver.executeQuery(
            null,
            "SELECT COUNT(*) FROM link_anchor WHERE linkId IN (SELECT id FROM link WHERE connectionTypeId = ?)",
            { c -> if (c.next().value) anchors = c.getLong(0) ?: 0L; QueryResult.Value(Unit) },
            1,
        ) { bindLong(0, linkerTypeId) }
        if (rangeEndByLink.isNotEmpty()) {
            val ranges = rangeEndByLink.map { (linkId, end) ->
                LinkRange(linkId = linkId, side = 1, endLineId = end.first, endLineIndex = end.second)
            }
            ranges.chunked(5000).forEach { repository.insertLinkRangesBatch(it) }
        }
        logger.i {
            "LINKER: $links links, $anchors anchors, ${rangeEndByLink.size} target ranges " +
                "(narrowed to a linked verse: $narrowedToVerse, heading source: $headingSource, " +
                "structural marker: $structuralMarkerSource, " +
                "unresolved target: $unresolvedTarget, " +
                "ambiguous target: $ambiguousTarget, target identity mismatch: $targetIdentityMismatch, " +
                "unmapped source: $unmappedSource, stale source: $staleSource, stale context: $staleContext)"
        }

        // Serial-pipeline invariant (-PlinkerStrict): the linker just ran on THIS build's
        // snapshot, so every record's source line must exist, carry a hash, and match it.
        // A violation means the artifacts came from some other snapshot — fail the build.
        // (unresolvedTarget stays advisory: refs to books outside the corpus are expected.)
        if (linkerStrict) {
            check(unmappedSource == 0 && staleSource == 0 && staleContext == 0 &&
                targetIdentityMismatch == 0 && ambiguousTarget == 0 && missingSourceHash == 0
            ) {
                "linkerStrict: unmapped source=$unmappedSource, stale source=$staleSource, " +
                    "stale context=$staleContext, ambiguous target=$ambiguousTarget, " +
                    "target identity mismatch=$targetIdentityMismatch, missing source_hash=$missingSourceHash — " +
                    "artifacts/sidecar do not match this build's exact identity lineage"
            }
            // An empty payload passes every counter above; a strict release must ship LINKER links.
            check(links > 0) {
                "linkerStrict: 0 LINKER links written from $recordsParsed records parsed in " +
                    "${artifactFiles.size} artifact files"
            }
        }

        // Generated Tur division markers are another producer of LINKER anchors (the
        // app opens that type directly in the destination book). Rebuild them on EVERY
        // Phase-2 invocation, independently of whether the NER emitted any Tur records,
        // after the type-owned purge and the strict artifact gate above. Thus they can
        // neither disappear on a relink nor make an empty/stale NER payload pass strict.
        val turBookKey = "Sefaria" to "טור"
        var turAnchors = 0L
        var turUnresolved = 0L
        if (turBookId != null) {
            val turRefsByLine = allRefs.asSequence()
                .filter { stableBookKeyByPath[it.path] == turBookKey }
                .groupBy { lineIdOf(it.path, it.lineIndex) }
            for ((sourceId, sourceRefs) in turRefsByLine) {
                // A source line must have one semantic address. Never pick the first
                // of two conflicting sidecar addresses and silently change its siman.
                val sourceEntry = sourceRefs.distinctBy { canonicalCitation(it.ref) }.singleOrNull()
                val sourceMeta = sourceId?.let { lineMeta[it] }
                if (sourceEntry == null || sourceMeta == null ||
                    !targetIdentityMatches(sourceEntry, sourceMeta.bookId, sourceMeta.lineIndex, sourceMeta.heRef, turBookId) ||
                    refsByCanonical[canonicalCitation(sourceEntry.ref)].orEmpty()
                        .distinctBy { it.path to it.lineIndex }.size != 1
                ) {
                    turUnresolved++
                    continue
                }
                val source = sourceLineFor(turBookId, sourceMeta.lineIndex) ?: continue
                if (source.id != sourceId || isHeadingContent(source.content)) continue
                for (marker in turSeifTargets(sourceEntry.ref, source.content)) {
                    // Require the exact requested se'if. Unlike general citations,
                    // a structural marker cannot widen to a chapter/range fallback.
                    val targetEntry = refsByCanonical[canonicalCitation(marker.ref)].orEmpty()
                        .distinctBy { it.path to it.lineIndex }.singleOrNull()
                    val targetId = targetEntry?.let { lineIdOf(it.path, it.lineIndex) }
                    val targetMeta = targetId?.let { lineMeta[it] }
                    val expectedBook = targetEntry?.let { stableBookKeyByPath[it.path] }?.let { bookIdByKey[it] }
                    if (targetEntry == null || targetId == null || targetMeta == null ||
                        !targetIdentityMatches(targetEntry, targetMeta.bookId, targetMeta.lineIndex, targetMeta.heRef, expectedBook) ||
                        source.id == targetId
                    ) {
                        turUnresolved++
                        continue
                    }
                    val linkId = allocator.linkId(source.id, targetId, linkerTypeId)
                    linkBatch.add(Link(
                        id = linkId, sourceBookId = turBookId, targetBookId = targetMeta.bookId,
                        sourceLineId = source.id, targetLineId = targetId,
                        targetLineIndex = targetMeta.lineIndex, connectionType = ConnectionType.LINKER,
                    ))
                    anchorBatch.add(LinkAnchor(
                        linkId = linkId, side = 0,
                        charStart = countVisibleChars(source.content, marker.start),
                        charEnd = countVisibleChars(source.content, marker.end),
                    ))
                    turAnchors++
                    if (linkBatch.size >= 5000) flush()
                }
            }
            flush()
        }
        sourceLineDb.prepareStatement(
            "SELECT COUNT(*) FROM link l " +
                "JOIN line s ON s.id=l.sourceLineId AND s.bookId=l.sourceBookId " +
                "JOIN line t ON t.id=l.targetLineId AND t.bookId=l.targetBookId AND t.lineIndex=l.targetLineIndex " +
                "LEFT JOIN link_range r ON r.linkId=l.id AND r.side=1 " +
                "JOIN line e ON e.id=COALESCE(r.endLineId,l.targetLineId) AND e.bookId=l.targetBookId " +
                "AND e.lineIndex=COALESCE(r.endLineIndex,l.targetLineIndex) " +
                "JOIN link_anchor a ON a.linkId=l.id AND a.side=0 " +
                "WHERE l.id=? AND l.sourceLineId=? AND l.targetLineId=? AND l.connectionTypeId=? " +
                "AND COALESCE(r.endLineId,l.targetLineId)=? AND a.charStart=? AND a.charEnd=?",
        ).use { statement ->
            corrections.verifyImportedProjection { projection ->
                statement.setLong(1, projection.linkId)
                statement.setLong(2, projection.sourceLineId)
                statement.setLong(3, projection.targetLineId)
                statement.setLong(4, linkerTypeId)
                statement.setLong(5, projection.endLineId)
                statement.setInt(6, projection.charStart)
                statement.setInt(7, projection.charEnd)
                statement.executeQuery().use { rows -> rows.next() && rows.getInt(1) == 1 }
            }
        }
        sourceLines.close()
        logger.i { "Tur se'if links: $turAnchors deterministic anchors, $turUnresolved unproven source/target identities" }

        // LINKER was type-replaced above, so refresh these materialized flags exactly.
        repository.executeRawQuery(
            "INSERT OR IGNORE INTO book_has_links(bookId, hasSourceLinks, hasTargetLinks) SELECT id, 0, 0 FROM book")
        repository.executeRawQuery("UPDATE book_has_links SET hasSourceLinks=0, hasTargetLinks=0")
        repository.executeRawQuery(
            "UPDATE book_has_links SET hasSourceLinks=1 WHERE bookId IN (SELECT DISTINCT sourceBookId FROM link)")
        repository.executeRawQuery(
            "UPDATE book_has_links SET hasTargetLinks=1 WHERE bookId IN (SELECT DISTINCT targetBookId FROM link)")

        repository.executeRawQuery("PRAGMA foreign_keys = ON")
        repository.executeRawQuery("PRAGMA synchronous = NORMAL")
        repository.executeRawQuery("PRAGMA journal_mode = WAL")
        allocator.commit(extraMeta = mapOf("generator" to "linkerlinks"))
        importCompleted = true
        logger.i {
            "Disk-backed stable link IDs: reused=${allocator.reusedCount}, fresh=${allocator.freshCount}"
        }
        Unit
    } catch (e: Exception) {
        importError = e
        logger.e(e) { "Error generating LINKER links" }
        throw e
    } finally {
        openSourceLines?.let { runCatching { it.close() } }
        var cleanupError: Exception? = null
        for (close in listOf<() -> Unit>({ allocator.close() }, { repository.close() })) {
            try { close() } catch (error: Exception) {
                importCompleted = false
                if (importError != null) importError.addSuppressed(error)
                else if (cleanupError != null) cleanupError.addSuppressed(error)
                else cleanupError = error
            }
        }
        try {
            val report = corrections.writeReport(correctionsReportPath, importCompleted)
            logger.i { "Approved LINKER corrections: " + report.counts + "; registry=" + report.registry_sha256 }
            if (report.needs_review > 0) {
                logger.w { "Approved LINKER corrections need review: " + report.needs_review + "; report=" + correctionsReportPath }
            }
        } catch (reportError: Exception) {
            if (importError != null) importError.addSuppressed(reportError)
            else if (cleanupError != null) cleanupError.addSuppressed(reportError)
            else throw reportError
        }
        if (cleanupError != null) throw cleanupError
    }
}

/** A cited line, with [content] as the linker read it. */
internal class LinkerSourceLine(
    val id: Long,
    val content: String,
    val contextRef: String,
    val semanticRef: String?,
    val structuralMarkers: List<LinkerInputView.TurSeifMarker>,
) {
    // Citations on one line mostly share a source hash: hash its views once per hash.
    private val shifts = HashMap<Pair<ArtifactBookKey, String?>, Int?>(2)

    fun offsetShift(rec: ArtifactRecord): Int? {
        val key = rec.book_key to rec.source_hash
        if (shifts.containsKey(key)) return shifts[key]
        return linkerOffsetShift(
            rec.book_key.source_name, content, rec.source_hash, rec.book_key.canonical_he_title, contextRef,
        ).also { shifts[key] = it }
    }
}

/** Reads source lines on a connection of its own. */
internal class LinkerSourceLineReader(
    dbPath: String,
    lineSql: String,
    hasLineNotes: Boolean,
    private val turBookId: Long?,
) : AutoCloseable {
    val connection: Connection = DriverManager.getConnection("jdbc:sqlite:$dbPath")
    private val lineStatement = connection.prepareStatement(lineSql)
    private val noteStatement = if (hasLineNotes) {
        connection.prepareStatement("SELECT charPos, body, hasMarker FROM line_note WHERE lineId = ? ORDER BY noteIndex")
    } else null

    init { connection.createStatement().use { it.execute("PRAGMA query_only = ON") } }

    fun read(bookId: Long, lineIndex: Int): LinkerSourceLine? {
        lineStatement.setLong(1, bookId)
        lineStatement.setLong(2, lineIndex.toLong())
        return lineStatement.executeQuery().use { rs -> if (rs.next()) read(rs, bookId) else null }
    }

    fun read(rs: ResultSet, bookId: Long): LinkerSourceLine {
        val id = rs.getLong(1)
        var content = rs.getString(2).orEmpty()
        if (noteStatement != null) {
            noteStatement.setLong(1, id)
            val anchoredNotes = HashSet<Int>()
            val notes = noteStatement.executeQuery().use { notes -> buildList {
                while (notes.next()) {
                    if (linkerNoteHasMarker(notes.getObject(3))) anchoredNotes += size
                    add(notes.getInt(1) to notes.getString(2).orEmpty())
                }
            } }
            if (notes.isNotEmpty()) content = rehydrateLinkerLine(content, notes, anchoredNotes)
        }
        return LinkerSourceLine(
            id, content, rs.getString(3).orEmpty(), rs.getString(4)?.takeIf { it.isNotBlank() },
            LinkerInputView.turSeifMarkers(content, includeLegacy = bookId == turBookId),
        )
    }

    override fun close() = connection.close()
}

/**
 * The cited lines. [readAhead] has every reader read those of the coming records while the
 * importer waits for them: it writes nothing meanwhile, so no read meets a write lock.
 */
internal class LinkerSourceLines(readers: Int, open: () -> LinkerSourceLineReader) : AutoCloseable {
    private val readers = ArrayList<LinkerSourceLineReader>().apply {
        require(readers > 0) { "At least one source reader is required" }
        try {
            repeat(readers) { add(open()) }
        } catch (failure: Throwable) {
            forEach { reader -> runCatching { reader.close() }.exceptionOrNull()?.let(failure::addSuppressed) }
            throw failure
        }
    }
    private var ahead: Map<Pair<Long, Int>, LinkerSourceLine?> = emptyMap()
    private var last: Pair<Pair<Long, Int>, LinkerSourceLine?>? = null
    val reader: LinkerSourceLineReader get() = readers.first()

    /** A line outside the records read ahead is read here; only the latest of those is kept. */
    fun line(bookId: Long, lineIndex: Int): LinkerSourceLine? {
        val at = bookId to lineIndex
        if (at in ahead) return ahead[at]
        last?.let { (lastAt, line) -> if (lastAt == at) return line }
        return reader.read(bookId, lineIndex).also { last = at to it }
    }

    fun readAhead(
        records: Sequence<Pair<ArtifactRecord, Int?>>,
        bookIdOf: (ArtifactBookKey) -> Long?,
    ): Sequence<Pair<ArtifactRecord, Int?>> = records.chunked(RECORDS_AHEAD).flatMap { window ->
        val cited = LinkedHashMap<Pair<Long, Int>, MutableList<ArtifactRecord>>()
        for ((rec, _) in window) {
            val bookId = bookIdOf(rec.book_key) ?: continue
            cited.getOrPut(bookId to rec.line_index) { ArrayList(1) }.add(rec)
        }
        val share = maxOf(MIN_SHARE, (cited.size + readers.size - 1) / readers.size)
        val pending = cited.entries.chunked(share).mapIndexed { i, lines ->
            CompletableFuture.supplyAsync {
                lines.map { (at, recs) ->
                    at to readers[i].read(at.first, at.second)?.also { line -> recs.forEach(line::offsetShift) }
                }
            }
        }
        // allOf settles every worker before propagating a failure. Otherwise use/close can
        // close a JDBC connection while another worker is still reading from it.
        CompletableFuture.allOf(*pending.toTypedArray()).join()
        ahead = pending.flatMap { it.join() }.toMap()
        window
    }

    override fun close() {
        var failure: Throwable? = null
        for (reader in readers) {
            try { reader.close() } catch (error: Throwable) {
                if (failure == null) failure = error else failure.addSuppressed(error)
            }
        }
        failure?.let { throw it }
    }

    private companion object {
        const val RECORDS_AHEAD = 20_000
        const val MIN_SHARE = 32
    }
}

/**
 * How far a record's offsets sit from the stored line [content], or null when its
 * [sourceHash] matches neither the line nor a view of it (the line changed since
 * the snapshot).
 *
 * The linker digests and indexes [LinkerInputView.linkerContent], which may leave
 * a line's opening "(א) " (or "<b>(א)</b> ") out; the hash proves which text it
 * was, so the book's view needs no second decision here. A record made before any
 * view (a whole-line hash) still indexes the stored line and is taken as is. A
 * record with no hash cannot be checked: it is read as a Sefaria line's plain view
 * and as the whole line elsewhere; -PlinkerStrict counts it. The completed
 * Ketubot segment requires a hash to distinguish original from current offsets.
 */
internal fun linkerOffsetShift(
    sourceName: String,
    content: String,
    sourceHash: String?,
    bookTitle: String? = null,
    contextRef: String? = null,
): Int? {
    val completedPrefix = ketubotCompletionPrefixLength(sourceName, bookTitle, contextRef, content)
    if (sourceHash == null) {
        if (completedPrefix != null) return null
        val mode = if (sourceName == "Sefaria") LinkerInputView.Mode.PLAIN else LinkerInputView.Mode.NONE
        return LinkerInputView.strippedPrefixLength(mode, content)
    }
    LinkerInputView.offsetShift(content) { linkerContentHash(it) == sourceHash }?.let { return it }
    if (completedPrefix == null) return null
    // Historical records still hash the intact suffix; new records hash the completed line above.
    val suffix = content.substring(completedPrefix)
    return LinkerInputView.offsetShift(suffix) { linkerContentHash(it) == sourceHash }?.plus(completedPrefix)
}

/** Hash all accepted input views once for a streamed source-identity lookup. */
internal fun linkerSourceHashes(
    sourceName: String,
    content: String,
    bookTitle: String?,
    contextRef: String?,
): Set<String> = buildSet {
    fun collect(text: String) {
        LinkerInputView.offsetShift(text) { add(linkerContentHash(it)); false }
    }
    collect(content)
    ketubotCompletionPrefixLength(sourceName, bookTitle, contextRef, content)?.let { collect(content.substring(it)) }
}

/**
 * The historical 9a:1 suffix is usable only inside these exact completed bytes.
 * The SHA covers the supplement, moved tail and original suffix together; the
 * source/roundtrip fixtures reproduce the full hash and UTF-16 prefix length.
 * Keep this verifier in the recovery-overlaid Phase-2 file: an older pinned
 * payload need not contain the new completion reader or its resources.
 */
private fun ketubotCompletionPrefixLength(
    sourceName: String,
    bookTitle: String?,
    contextRef: String?,
    content: String,
): Int? {
    if (sourceName != "Sefaria" || bookTitle != "שיטה מקובצת על כתובות" ||
        contextRef != "שיטה מקובצת על כתובות, ט., א" || content.length != 20_819
    ) return null
    val hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content.toByteArray(Charsets.UTF_8)))
    if (hash != "705b70e782eb7afb29bd6f051156ffc1da76376e9a7874931ff8d443741b0986") return null
    return 20_318
}

/**
 * Extend a raw UTF-16 citation range over immediately following closing brackets.
 * Only brackets opened inside the citation may be closed, in nesting order. Whitespace,
 * whitespace entities and inline formatting are transparent; notes, links and other HTML
 * elements are barriers. The source text and the original start are never changed;
 * ambiguous or non-matching suffixes are left outside the anchor.
 *
 * [limit] is an exclusive boundary, e.g. the next citation's start or a rehydrated note's
 * start. Keep this step BEFORE the mapping through countVisibleChars.
 * The walk is linear in the citation and its adjacent suffix, with O(bracket depth) memory.
 */
internal fun closeDanglingBrackets(content: String, start: Int, end: Int, limit: Int = content.length): Int {
    require(start in 0..end && end <= limit && limit <= content.length)
    var pending: StringBuilder? = null
    var i = start
    while (i < end) {
        val c: Char
        val next: Int
        when (content[i]) {
            '<' -> {
                i = bracketFormattingTagEnd(content, i, end) ?: return end
                continue
            }
            '&' -> {
                val entity = bracketEntity(content, i, end)
                if (entity == null) { i++; continue }
                c = entity.first
                next = entity.second
            }
            else -> { c = content[i]; next = i + 1 }
        }
        when (c) {
            '(', '[' -> {
                val stack = pending ?: StringBuilder().also { pending = it }
                stack.append(if (c == '(') ')' else ']')
            }
            ')', ']' -> {
                val stack = pending
                if (stack != null && stack.isNotEmpty()) {
                    if (stack.last() != c) return end // crossed/malformed brackets: do not guess
                    stack.setLength(stack.length - 1)
                }
                // An unmatched closer at the start is outside our scope; never move start.
            }
        }
        i = next
    }
    val stack = pending ?: return end
    var extendedEnd = end
    while (stack.isNotEmpty() && i < limit) {
        val c: Char
        val next: Int
        when (content[i]) {
            '<' -> {
                i = bracketFormattingTagEnd(content, i, limit) ?: break
                continue
            }
            '&' -> {
                val entity = bracketEntity(content, i, limit) ?: break
                c = entity.first
                next = entity.second
            }
            else -> { c = content[i]; next = i + 1 }
        }
        when {
            c.isWhitespace() -> Unit
            c == stack.last() -> {
                stack.setLength(stack.length - 1)
                extendedEnd = next
            }
            else -> break
        }
        i = next
    }
    return extendedEnd
}

private val bracketFormattingTags = setOf("b", "strong", "i", "em", "span", "u", "s", "strike", "small", "big", "font", "sub")

// Inspect attributes rather than searching the tag text: a title containing class="footnote"
// is not a note, whereas a multi-valued, single-quoted or unquoted class may be one.
private fun bracketFormattingTagEnd(content: String, start: Int, limit: Int): Int? {
    var close = start + 1
    while (close < limit && content[close] != '>') close++
    if (close == limit) return null
    var i = start + 1
    if (content[i] == '/') i++
    val nameStart = i
    while (i < close && content[i].isLetterOrDigit()) i++
    if (content.substring(nameStart, i).lowercase() !in bracketFormattingTags) return null
    if (i < close && !content[i].isWhitespace() && content[i] != '/') return null
    while (i < close) {
        while (i < close && (content[i].isWhitespace() || content[i] == '/')) i++
        if (i == close) break
        val attrStart = i
        while (i < close && !content[i].isWhitespace() && content[i] != '=') i++
        val name = content.substring(attrStart, i)
        if (name.equals("data-commentator", ignoreCase = true)) return null
        while (i < close && content[i].isWhitespace()) i++
        if (i == close || content[i] != '=') continue
        i++
        while (i < close && content[i].isWhitespace()) i++
        if (i == close) return null
        val quote = content[i].takeIf { it == '\'' || it == '"' }
        if (quote != null) i++
        val valueStart = i
        while (i < close && if (quote != null) content[i] != quote else !content[i].isWhitespace()) i++
        if (quote != null && i == close) return null
        if (name.equals("class", ignoreCase = true)) {
            val classes = content.substring(valueStart, i).splitToSequence(' ', '\t', '\n', '\r', '\u000c')
            if (classes.any { it.equals("footnote", true) || it.equals("footnote-marker", true) }) return null
        }
        if (quote != null) i++
    }
    return close + 1
}

// Only decode characters relevant to balancing and whitespace. Match the existing visible-char
// counter's entity length bound so that raw and stored anchor coordinates stay consistent.
private fun bracketEntity(content: String, start: Int, limit: Int): Pair<Char, Int>? {
    val bound = minOf(limit, start + 10)
    var end = start + 1
    while (end < bound && content[end] != ';') end++
    if (end == bound) return null
    val entity = content.substring(start + 1, end)
    val decoded = when (entity) {
        "nbsp" -> '\u00a0'
        "ensp" -> '\u2002'
        "emsp" -> '\u2003'
        "thinsp" -> '\u2009'
        "lpar" -> '('
        "rpar" -> ')'
        "lbrack", "lsqb" -> '['
        "rbrack", "rsqb" -> ']'
        else -> {
            val hex = entity.startsWith("#x", true)
            val digits = when {
                hex -> entity.substring(2)
                entity.startsWith('#') -> entity.substring(1)
                else -> return null
            }
            val number = digits.takeIf { it.isNotEmpty() && it[0] != '+' && it[0] != '-' }
                ?.toIntOrNull(if (hex) 16 else 10)
            number?.takeIf { it in 0..0xffff }?.toChar()
        }
    } ?: return null
    return decoded to end + 1
}

/**
 * Whether notes can be reconstructed on a recovery payload. An absent or empty historical
 * table needs no reconstruction. Refuse populated older shapes before any LINKER deletion:
 * neither a marker string nor note order provides the missing visible-char coordinates.
 */
internal fun linkerHasPositionedNotes(connection: Connection): Boolean {
    val columns = connection.createStatement().use { statement ->
        statement.executeQuery("PRAGMA table_info('line_note')").use { rows ->
            buildSet { while (rows.next()) add(rows.getString("name")) }
        }
    }
    if (columns.isEmpty()) return false
    val missing = setOf("lineId", "noteIndex", "charPos", "body", "hasMarker") - columns
    if (missing.isEmpty()) return true
    val populated = connection.createStatement().use { statement ->
        statement.executeQuery("SELECT EXISTS(SELECT 1 FROM line_note)").use { rows ->
            rows.next()
            rows.getInt(1) == 1
        }
    }
    check(!populated) {
        "Phase-2 cannot reconstruct populated legacy line_note: missing ${missing.sorted().joinToString()}; " +
            "rebuild from a source_commit with positioned notes instead of recovering"
    }
    return false
}

/** Same strict stored INTEGER contract as LineNoteRehydration, without a recovery-only dependency. */
internal fun linkerNoteHasMarker(stored: Any?): Boolean = when {
    (stored is Int || stored is Long) && (stored as Number).toLong() == 0L -> false
    (stored is Int || stored is Long) && (stored as Number).toLong() == 1L -> true
    else -> error("line_note.hasMarker is ${stored?.let { "${it::class.simpleName} $it" }}, not INTEGER 0 or 1")
}

/**
 * Copy of LineNoteRehydration.rehydrate (kept in step by a test): the recovery overlay compiles
 * this file against an older generator-common. [notes]: (charPos, body) in noteIndex order.
 */
internal fun rehydrateLinkerLine(
    stored: String,
    notes: List<Pair<Int, String>>,
    anchoredNotes: Set<Int> = emptySet(),
): String {
    val out = StringBuilder()
    val sups = LINKER_SUP.findAll(stored).map { it.range }.toList()
    val markers = if (anchoredNotes.isEmpty()) emptyList() else LINKER_MARKER.findAll(stored).map { it.range }.toList()
    var anchoredSeen = 0
    var cursor = 0
    for ((noteIndex, note) in notes.withIndex()) {
        val (charPos, body) = note
        var at = 0
        if (charPos > 0) {
            var count = 0
            var inTag = false
            while (at < stored.length && count < charPos) {
                val c = stored[at]
                when {
                    inTag -> if (c == '>') inTag = false
                    c == '<' -> inTag = true
                    c == '&' -> {
                        val end = minOf(stored.length, at + 10)
                        var j = at + 1
                        while (j < end && stored[j] != ';') j++
                        count++
                        if (j < end) at = j
                    }
                    else -> count++
                }
                at++
            }
        }
        val enclosingSup = sups.firstOrNull { at > it.first && at <= it.last }
        if (enclosingSup != null) at = enclosingSup.last + 1
        while (at < stored.length) {
            val close = LINKER_INLINE_CLOSE.matchAt(stored, at) ?: break
            at = close.range.last + 1
        }
        if (noteIndex in anchoredNotes) {
            val marker = markers.getOrNull(anchoredSeen++)
            if (marker != null && at <= marker.first && linkerOnlyTagsBetween(stored, at, marker.first)) {
                at = marker.last + 1
            }
        }
        while (at < stored.length) {
            val close = LINKER_INLINE_CLOSE.matchAt(stored, at) ?: break
            at = close.range.last + 1
        }
        at = maxOf(at, cursor)
        out.append(stored, cursor, at)
        out.append("<i class=\"footnote\">").append(body).append("</i>")
        cursor = at
    }
    return out.append(stored, cursor, stored.length).toString()
}

private val LINKER_SUP = Regex("""<sup\b[^>]*>.*?</sup>""", setOf(RegexOption.IGNORE_CASE, RegexOption.DOT_MATCHES_ALL))
private val LINKER_MARKER = Regex(
    """<sup\b[^>]*\bclass\s*=\s*"footnote-marker"[^>]*>.*?</sup>""",
    setOf(RegexOption.IGNORE_CASE, RegexOption.DOT_MATCHES_ALL),
)

private val LINKER_INLINE_CLOSE = Regex(
    """</(?:b|i|em|strong|u|s|strike|span|sup|sub|small|big|font|del|ins|a|abbr|acronym|cite|code|dfn|kbd|q|samp|tt|var|mark|bdi|bdo|ruby|rt|rp)\s*>""",
    RegexOption.IGNORE_CASE,
)

private fun linkerOnlyTagsBetween(html: String, from: Int, end: Int): Boolean {
    var at = from
    while (at < end) {
        if (html[at] != '<') return false
        val close = html.indexOf('>', at + 1)
        if (close < 0 || close >= end) return false
        at = close + 1
    }
    return at == end
}

/** SHA-1(UTF-8(content)) truncated to 16 hex chars. MUST equal linker_artifact.content_hash. */
internal fun linkerContentHash(content: String): String {
    val digest = java.security.MessageDigest.getInstance("SHA-1").digest(content.toByteArray(Charsets.UTF_8))
    val sb = StringBuilder(digest.size * 2)
    for (b in digest) { val v = b.toInt() and 0xff; sb.append("0123456789abcdef"[v ushr 4]); sb.append("0123456789abcdef"[v and 0xf]) }
    return sb.substring(0, 16)
}

private val headingContentRegex = Regex(
    pattern = "^[\\s\\uFEFF]*<h[1-6](?:\\s|>)",
    option = RegexOption.IGNORE_CASE,
)

internal fun isHeadingContent(content: String): Boolean =
    headingContentRegex.containsMatchIn(content)

private const val MISMATCH_SAMPLE_LIMIT = 50

internal data class TargetLineMeta(val bookId: Long, val lineIndex: Int, val heRef: String?)

/** The DB identity of exactly the sidecar's lines, in primitive arrays sorted by line id. */
internal class SidecarLineMeta private constructor(
    private val ids: LongArray,
    private val bookIds: LongArray,
    private val lineIndexes: IntArray,
    private val heRefs: Array<String?>,
    private val present: BooleanArray,
) {
    val size: Int = present.count { it }

    operator fun get(id: Long): TargetLineMeta? {
        val slot = ids.binarySearch(id)
        return if (slot >= 0 && present[slot]) TargetLineMeta(bookIds[slot], lineIndexes[slot], heRefs[slot]) else null
    }

    fun interface LineRow {
        fun visit(id: Long, bookId: Long, lineIndex: Int, heRef: String?)
    }

    companion object {
        /** [scan] streams every DB line; rows outside the sidecar are dropped. */
        fun load(refs: List<RefEntry>, lineIdOf: (String, Int) -> Long?, scan: (LineRow) -> Unit): SidecarLineMeta {
            val all = LongArray(refs.size)
            var n = 0
            for (ref in refs) lineIdOf(ref.path, ref.lineIndex)?.let { all[n++] = it }
            all.sort(0, n)
            var unique = 0
            for (i in 0 until n) if (unique == 0 || all[i] != all[unique - 1]) all[unique++] = all[i]
            val ids = all.copyOf(unique)
            // The DB heRef usually equals the sidecar's: keep that one String instead of a copy.
            val sidecarHeRefs = arrayOfNulls<String>(unique)
            for (ref in refs) {
                val slot = ids.binarySearch(lineIdOf(ref.path, ref.lineIndex) ?: continue)
                if (sidecarHeRefs[slot] == null) sidecarHeRefs[slot] = ref.heRef
            }
            val bookIds = LongArray(unique)
            val lineIndexes = IntArray(unique)
            val heRefs = arrayOfNulls<String>(unique)
            val present = BooleanArray(unique)
            scan { id, bookId, lineIndex, heRef ->
                val slot = ids.binarySearch(id)
                if (slot >= 0) {
                    bookIds[slot] = bookId
                    lineIndexes[slot] = lineIndex
                    heRefs[slot] = if (heRef != null && heRef == sidecarHeRefs[slot]) sidecarHeRefs[slot] else heRef
                    present[slot] = true
                }
            }
            return SidecarLineMeta(ids, bookIds, lineIndexes, heRefs, present)
        }
    }
}

internal fun targetIdentityMatches(
    entry: RefEntry,
    actualBookId: Long,
    actualLineIndex: Int,
    actualHeRef: String?,
    expectedBookId: Long?,
): Boolean = expectedBookId != null &&
    actualBookId == expectedBookId &&
    actualLineIndex == entry.lineIndex - 1 &&
    actualHeRef == entry.heRef

/**
 * The producer groups each book's records by source line. Buffer only that line so a
 * closing bracket cannot be taken from the next citation, even with duplicate targets or
 * unsorted spans within the line. Preserve record order (and hence stable ID allocation).
 */
private fun boundedArtifactRecords(lines: Sequence<String>, json: Json): Sequence<Pair<ArtifactRecord, Int?>> = sequence {
    val group = ArrayList<ArtifactRecord>()
    suspend fun SequenceScope<Pair<ArtifactRecord, Int?>>.emitGroup() {
        if (group.size == 1) {
            yield(group.single() to null)
        } else {
            val starts = group.map { it.start }.distinct().sorted()
            for (record in group) {
                yield(record to starts.getOrNull(starts.binarySearch(record.start) + 1))
            }
        }
        group.clear()
    }
    for (line in lines) {
        if (line.isBlank()) continue
        val record = json.decodeFromString<ArtifactRecord>(line)
        val previous = group.lastOrNull()
        if (previous != null && (previous.book_key != record.book_key || previous.line_index != record.line_index)) {
            emitGroup()
        }
        group.add(record)
    }
    if (group.isNotEmpty()) emitGroup()
}

@Serializable
internal data class ArtifactBookKey(val source_name: String, val canonical_he_title: String)

@Serializable
internal data class ArtifactRecord(
    val book_key: ArtifactBookKey,
    val line_index: Int,
    val start: Int,
    val end: Int,
    val target_ref: String,
    val line_index_base: Int = 0,
    val source_path: String? = null,
    val source_hash: String? = null,
    val context_ref: String? = null,
    val relative_direction: String? = null,
)

private fun prop(name: String, fallback: String?): String? =
    System.getProperty(name) ?: System.getenv(name.uppercase()) ?: fallback

// Build-gate boolean: only "true"/"false" (any case, surrounding blanks ignored) mean anything.
// "1", "yes", a typo or a bare -Pflag (empty string) fail loudly instead of disabling the gate.
internal fun parseStrictFlag(name: String, raw: String?): Boolean = when (raw?.trim()?.lowercase()) {
    null -> false
    "true" -> true
    "false" -> false
    else -> error(
        "$name: unrecognized value \"$raw\" — accepted values are \"true\" or \"false\" " +
            "(case-insensitive); pass -P$name=true / -P$name=false, or set ${name.uppercase()} in the environment"
    )
}
