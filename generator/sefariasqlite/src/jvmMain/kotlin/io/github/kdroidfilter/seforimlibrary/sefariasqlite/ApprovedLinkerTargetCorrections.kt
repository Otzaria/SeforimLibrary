package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.StreamReadFeature
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.util.HexFormat

internal const val APPROVED_LINKER_CORRECTIONS_RESOURCE = "/linker/approved-target-corrections.v1.json"
private val correctionReportJson = Json { prettyPrint = true; encodeDefaults = true }

/** Reviewed input, deliberately separate from the replaceable automatic JSONL payload. */
@Serializable
internal data class ApprovedLinkerCorrectionRegistry(
    val schema_version: Int,
    val corrections: List<ApprovedLinkerCorrection>,
)

@Serializable
internal data class ApprovedLinkerCorrection(
    val id: String,
    val source: ApprovedLinkerCorrectionSource,
    val expected_target_ref: String,
    val replacement_target_ref: String,
    val provenance: ApprovedLinkerCorrectionProvenance,
)

@Serializable
internal data class ApprovedLinkerCorrectionSource(
    val book_key: ArtifactBookKey,
    /** Diagnostic hint only. A line number is never proof of identity, even if it still exists. */
    val line_index: Int,
    val source_hash: String,
    val start: Int,
    val end: Int,
    val offset_basis: String,
    /** Exact stored line.heRef, when one was available to the reviewer. */
    val source_ref: String? = null,
    /** Exact snapshot context; distinct from the optional artifact's relative context. */
    val context_ref: String? = null,
)

@Serializable
internal data class ApprovedLinkerCorrectionProvenance(
    val report_url: String,
    val approved_by: String,
    val reason: String,
)

internal data class LoadedLinkerCorrections(
    val registry: ApprovedLinkerCorrectionRegistry,
    val sha256: String,
)

/**
 * Reject malformed/unknown/duplicate data before opening the DB. External fixtures or
 * tools must pin their bytes explicitly; normal builds read the resource pinned by the
 * generator commit. Reports repeat its digest, and ship as hashed release assets.
 */
internal fun loadApprovedLinkerCorrections(
    overridePath: String? = null,
    expectedSha256: String? = null,
): LoadedLinkerCorrections {
    require(overridePath == null || expectedSha256 != null) {
        "linkerCorrections override requires linkerCorrectionsSha256"
    }
    val bytes = if (overridePath == null) {
        checkNotNull(ApprovedLinkerCorrectionRegistry::class.java.getResourceAsStream(APPROVED_LINKER_CORRECTIONS_RESOURCE)) {
            "Missing approved LINKER corrections resource"
        }.use { it.readBytes() }
    } else Files.readAllBytes(Path.of(overridePath))
    val digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
    if (expectedSha256 != null) {
        require(Regex("[0-9a-f]{64}").matches(expectedSha256) && expectedSha256 == digest) {
            "Approved LINKER corrections digest differs from linkerCorrectionsSha256"
        }
    }
    val text = Charsets.UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(ByteBuffer.wrap(bytes)).toString()
    // kotlinx.serialization rejects unknown fields and wrong types, but JSON object
    // duplicate names need an independent streaming check before its object decoder.
    JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build()
        .createParser(text).use { parser -> while (parser.nextToken() != null) Unit }
    val registry = Json.decodeFromString<ApprovedLinkerCorrectionRegistry>(text)
    require(registry.schema_version == 1) { "Unsupported approved LINKER corrections schema_version" }
    val ids = HashSet<String>()
    for (rule in registry.corrections) {
        require(Regex("[A-Za-z0-9][A-Za-z0-9._-]{0,99}").matches(rule.id) && ids.add(rule.id)) {
            "Invalid or duplicate approved LINKER correction id: " + rule.id
        }
        fun textField(value: String, label: String) {
            require(value.isNotBlank() && value == value.trim() && value.none { it.code < 32 }) {
                rule.id + ": invalid " + label
            }
        }
        textField(rule.source.book_key.source_name, "source_name")
        textField(rule.source.book_key.canonical_he_title, "canonical_he_title")
        require(rule.source.line_index >= 0 && rule.source.start >= 0 && rule.source.end > rule.source.start) {
            rule.id + ": source indices must be nonnegative and start < end"
        }
        require(rule.source.offset_basis == "linker_raw_utf16") {
            rule.id + ": offsets must use linker_raw_utf16, not visible UI coordinates"
        }
        require(Regex("[0-9a-f]{16}").matches(rule.source.source_hash)) { rule.id + ": invalid source_hash" }
        rule.source.source_ref?.let { textField(it, "source_ref") }
        rule.source.context_ref?.let { textField(it, "context_ref") }
        textField(rule.expected_target_ref, "expected_target_ref")
        textField(rule.replacement_target_ref, "replacement_target_ref")
        require(rule.expected_target_ref != rule.replacement_target_ref) { rule.id + ": replacement equals expected target" }
        val url = URI(rule.provenance.report_url)
        require(url.scheme == "https" && !url.host.isNullOrBlank() && url.userInfo == null) {
            rule.id + ": report_url must be an absolute HTTPS URL without credentials"
        }
        require(Regex("[A-Za-z0-9][A-Za-z0-9-]{0,38}").matches(rule.provenance.approved_by)) {
            rule.id + ": approved_by must identify the reviewing GitHub account"
        }
        require(rule.provenance.reason.isNotBlank() && rule.provenance.reason.length <= 4000) {
            rule.id + ": a review reason is required"
        }
    }
    return LoadedLinkerCorrections(registry, digest)
}

/** The match is proven against ALL current DB lines in the named book, not just NER hits. */
internal data class CorrectionSourceLocation(val bookKey: ArtifactBookKey, val lineIndex: Int, val lineId: Long)
internal data class CorrectionSourceLookup(
    val locations: List<CorrectionSourceLocation>,
    val failure: String = "source_changed_or_missing",
    val ambiguous: Boolean = false,
)

/** One streamed, rehydrated source line; hashes cover the existing accepted input views. */
internal data class CorrectionSourceLine(
    val location: CorrectionSourceLocation,
    val semanticRef: String?,
    val contextRef: String,
    val hashes: Set<String>,
)

/** Match every selector for one book in one pass, retaining at most two identities each. */
internal fun matchCorrectionSourceLines(
    selectors: List<ApprovedLinkerCorrectionSource>,
    lines: Sequence<CorrectionSourceLine>,
): Map<ApprovedLinkerCorrectionSource, List<CorrectionSourceLocation>> {
    val matches = selectors.distinct().associateWith { ArrayList<CorrectionSourceLocation>(2) }
    val byHash = matches.keys.groupBy { it.source_hash }
    for (line in lines) {
        for (hash in line.hashes) for (selector in byHash[hash].orEmpty()) {
            val found = matches.getValue(selector)
            if (found.size < 2 && (selector.source_ref == null || selector.source_ref == line.semanticRef) &&
                (selector.context_ref == null || selector.context_ref == line.contextRef)) found.add(line.location)
        }
    }
    return matches
}

/** Scope identity is the actual validated DB start AND end; a point ends at itself. */
internal data class CorrectionTargetScope(val firstLineId: Long, val lastLineId: Long)

internal data class CorrectionImportedProjection(
    val linkId: Long,
    val sourceLineId: Long,
    val targetLineId: Long,
    val endLineId: Long,
    val charStart: Int,
    val charEnd: Int,
)

@Serializable
internal data class LinkerCorrectionResult(
    val id: String,
    val status: String,
    val reason: String,
    val expected_target_ref: String,
    val replacement_target_ref: String,
    val report_url: String,
    val matched_line_index: Int? = null,
    val relocated: Boolean = false,
)

@Serializable
internal data class LinkerCorrectionsReport(
    val schema_version: Int = 1,
    val registry_sha256: String,
    val import_completed: Boolean,
    val counts: Map<String, Int>,
    val needs_review: Int,
    val results: List<LinkerCorrectionResult>,
)

/**
 * Plans reviewed replacements before any link allocation. Only corrected books are
 * scanned for source identity; only artifact rows on their matched source lines are
 * retained. With an empty registry there is no corpus scan or projection change.
 *
 * A missing automatic record is a review item, never an instruction to add a link.
 * Every refusal leaves the automatic record intact. Conflict detection reaches a fixed
 * point because reverting one correction can expose a collision for another one.
 */
internal class ApprovedLinkerTargetCorrections(private val loaded: LoadedLinkerCorrections) {
    private data class State(
        val rule: ApprovedLinkerCorrection,
        var location: CorrectionSourceLocation? = null,
        var record: ArtifactRecord? = null,
        var scope: CorrectionTargetScope? = null,
        var status: String = "missing",
        var reason: String = "automatic_record_missing",
        var imported: Boolean = false,
        var projection: CorrectionImportedProjection? = null,
    )

    private val states = loaded.registry.corrections.map(::State)
    private val byRecord = HashMap<ArtifactRecord, State>()
    val isEmpty: Boolean get() = states.isEmpty()
    val sourceSelectors: List<ApprovedLinkerCorrectionSource> get() = states.map { it.rule.source }

    fun prepare(
        sourceLookup: (ApprovedLinkerCorrectionSource) -> CorrectionSourceLookup,
        records: Sequence<ArtifactRecord>,
        validSource: (ArtifactRecord) -> Boolean,
        targetScope: (ArtifactRecord) -> CorrectionTargetScope?,
        anchorStart: (ArtifactRecord) -> Int? = { null },
        additionalScopes: (CorrectionSourceLocation) -> List<CorrectionTargetScope> = { emptyList() },
        // An automatic record may contribute a range even if it has no visible
        // anchor. Keep its projected scope distinct from correction eligibility.
        automaticScope: (ArtifactRecord) -> CorrectionTargetScope? = {
            if (validSource(it)) targetScope(it) else null
        },
    ) {
        if (isEmpty) return
        for (state in states) {
            val lookup = sourceLookup(state.rule.source)
            if (lookup.ambiguous || lookup.locations.size > 1) {
                state.status = "ambiguous"
                state.reason = "source_identity_is_not_unique"
            } else if (lookup.locations.isEmpty()) {
                state.status = if (lookup.failure == "source_book_missing") "missing" else "stale"
                state.reason = lookup.failure
            } else state.location = lookup.locations.single()
        }
        val eligible = states.filter { it.location != null }
        val wantedLines = eligible.map { it.location!!.bookKey to it.location!!.lineIndex }.toSet()
        val rows = HashMap<Pair<ArtifactBookKey, Int>, MutableList<ArtifactRecord>>()
        if (wantedLines.isNotEmpty()) for (record in records) {
            val key = record.book_key to record.line_index
            if (key in wantedLines) rows.getOrPut(key) { ArrayList() }.add(record)
        }
        for (state in eligible) {
            val source = state.rule.source
            val location = checkNotNull(state.location)
            val candidates = rows[location.bookKey to location.lineIndex].orEmpty().filter {
                it.source_hash == source.source_hash && it.start == source.start && it.end == source.end
            }
            if (candidates.size > 1) {
                state.status = "ambiguous"
                state.reason = "duplicate_automatic_occurrence"
                continue
            }
            val record = candidates.singleOrNull() ?: continue
            state.record = record
            if (!validSource(record)) {
                state.status = "stale"
                state.reason = "automatic_source_guard_rejected"
                continue
            }
            if (record.target_ref != state.rule.expected_target_ref && record.target_ref != state.rule.replacement_target_ref) {
                state.status = "stale"
                state.reason = "automatic_target_changed"
                continue
            }
            val replacement = record.copy(target_ref = state.rule.replacement_target_ref)
            val scope = targetScope(replacement)
            if (scope == null) {
                state.status = "unresolved_target"
                state.reason = "replacement_target_or_scope_not_proven"
                continue
            }
            state.scope = scope
            state.status = "pending"
            state.reason = if (record.target_ref == state.rule.replacement_target_ref) "already_satisfied" else "replacement"
        }
        // Even a stale rule cannot share its selector with another rule. Otherwise a
        // changed expected target could silently decide which human decision wins.
        for (group in eligible.groupBy {
            Triple(it.location, it.rule.source.start, it.rule.source.end)
        }.values.filter { it.size > 1 }) {
            for (state in group) {
                state.status = "conflict"
                state.reason = "multiple_rules_for_one_occurrence"
            }
        }
        for (state in states.filter { it.status == "pending" }) byRecord[checkNotNull(state.record)] = state
        if (byRecord.isEmpty()) return
        // Resolve immutable automatic projections once, rather than again on every
        // conflict-cascade pass. Each source line also computes deterministic scopes once.
        val automaticScopes = rows.values.asSequence().flatten().associateWith(automaticScope)
        val anchorStarts = rows.values.asSequence().flatten().associateWith(anchorStart)
        val extraScopes = byRecord.values.mapNotNull { it.location }.distinct().associateWith(additionalScopes)
        var changed: Boolean
        do {
            changed = false
            val rejected = LinkedHashMap<State, String>()
            for (state in byRecord.values) {
                val location = checkNotNull(state.location)
                val scope = checkNotNull(state.scope)
                val original = checkNotNull(state.record)
                for (peer in rows[location.bookKey to location.lineIndex].orEmpty()) {
                    if (peer == original) continue
                    val peerScope = byRecord[peer]?.scope ?: automaticScopes[peer] ?: continue
                    if (peerScope.firstLineId != scope.firstLineId) continue
                    if (peerScope.lastLineId != scope.lastLineId) {
                        rejected[state] = "shared_link_start_has_another_scope"
                        break
                    }
                    // SQLite shares an anchor by visible start, without charEnd in
                    // its PK. Distinct raw spans must not silently absorb each other.
                    val start = anchorStarts[original]
                    if (start != null && start == anchorStarts[peer] &&
                        (original.start != peer.start || original.end != peer.end)) {
                        rejected[state] = "shared_anchor_start_has_another_span"
                        break
                    }
                }
                if (extraScopes[location].orEmpty().any {
                    it.firstLineId == scope.firstLineId && it.lastLineId != scope.lastLineId
                }) rejected[state] = "shared_link_start_has_another_scope"
            }
            for ((state, reason) in rejected) {
                state.status = "scope_conflict"
                state.reason = reason
                byRecord.remove(state.record)
                changed = true
            }
        } while (changed)
    }

    fun replace(record: ArtifactRecord): ArtifactRecord =
        byRecord[record]?.let { record.copy(target_ref = it.rule.replacement_target_ref) } ?: record

    /** Called only after all normal importer guards and a visible source anchor passed. */
    fun imported(original: ArtifactRecord) {
        byRecord[original]?.imported = true
    }

    fun imported(original: ArtifactRecord, linkId: Long, charStart: Int, charEnd: Int) {
        val state = byRecord[original] ?: return
        state.imported = true
        val scope = checkNotNull(state.scope)
        state.projection = CorrectionImportedProjection(
            linkId, checkNotNull(state.location).lineId, scope.firstLineId, scope.lastLineId, charStart, charEnd,
        )
    }

    /** Verify the actual final SQLite projection, not just successful batch enqueue. */
    fun verifyImportedProjection(matches: (CorrectionImportedProjection) -> Boolean) {
        for (state in states.filter { it.status == "pending" && it.imported }) {
            check(matches(checkNotNull(state.projection))) {
                "Approved LINKER correction " + state.rule.id + ": final link, anchor or target scope differs from the reviewed projection"
            }
        }
    }

    fun report(importCompleted: Boolean): LinkerCorrectionsReport {
        val results = states.map { state ->
            val committed = importCompleted && state.imported && state.status == "pending"
            LinkerCorrectionResult(
                id = state.rule.id,
                status = if (committed) {
                    if (state.reason == "already_satisfied") "already_satisfied" else "applied"
                } else if (state.status == "pending") "stale" else state.status,
                reason = if (state.status == "pending" && !committed) {
                    if (!importCompleted) "import_did_not_complete" else "final_import_guard_rejected"
                } else state.reason,
                expected_target_ref = state.rule.expected_target_ref,
                replacement_target_ref = state.rule.replacement_target_ref,
                report_url = state.rule.provenance.report_url,
                matched_line_index = state.location?.lineIndex,
                relocated = state.location?.let { it.lineIndex != state.rule.source.line_index } ?: false,
            )
        }
        val counts = listOf("applied", "already_satisfied", "stale", "missing", "ambiguous",
            "conflict", "unresolved_target", "scope_conflict").associateWith { status -> results.count { it.status == status } }
        return LinkerCorrectionsReport(
            registry_sha256 = loaded.sha256,
            import_completed = importCompleted,
            counts = counts,
            needs_review = results.count { it.status !in setOf("applied", "already_satisfied") },
            results = results,
        )
    }

    fun writeReport(path: Path, importCompleted: Boolean): LinkerCorrectionsReport {
        val report = report(importCompleted)
        val destination = path.toAbsolutePath()
        Files.createDirectories(destination.parent)
        val temporary = Files.createTempFile(destination.parent, destination.fileName.toString(), ".tmp")
        try {
            Files.writeString(temporary, correctionReportJson.encodeToString(report) + "\n")
            Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        } finally {
            Files.deleteIfExists(temporary)
        }
        return report
    }
}
