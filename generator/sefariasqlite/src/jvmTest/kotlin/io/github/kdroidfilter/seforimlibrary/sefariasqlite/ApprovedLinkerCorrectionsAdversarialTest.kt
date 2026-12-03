package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ApprovedLinkerCorrectionsAdversarialTest {
    private val book = ArtifactBookKey("Sefaria", "ספר מקור")
    private val sourceHash = linkerContentHash("see Genesis 1:1 and Genesis 1:1")
    private val location = CorrectionSourceLocation(book, 8, 200L)

    private fun record(start: Int = 4, target: String = "Genesis 1:1") = ArtifactRecord(
        book_key = book,
        line_index = location.lineIndex,
        start = start,
        end = start + 11,
        target_ref = target,
        source_hash = sourceHash,
    )

    private fun rule(
        id: String = "case-1",
        start: Int = 4,
        expected: String = "Genesis 1:1",
        replacement: String = "Genesis 1:2",
    ) = ApprovedLinkerCorrection(
        id = id,
        source = ApprovedLinkerCorrectionSource(
            book_key = book,
            line_index = 2,
            source_hash = sourceHash,
            start = start,
            end = start + 11,
            offset_basis = "linker_raw_utf16",
        ),
        expected_target_ref = expected,
        replacement_target_ref = replacement,
        provenance = ApprovedLinkerCorrectionProvenance(
            report_url = "https://github.com/Otzaria/otzaria/issues/4614",
            approved_by = "reviewer",
            reason = "Reviewed the source occurrence and exact destination",
        ),
    )

    private fun planner(vararg rules: ApprovedLinkerCorrection) = ApprovedLinkerTargetCorrections(
        LoadedLinkerCorrections(ApprovedLinkerCorrectionRegistry(1, rules.toList()), "a".repeat(64)),
    )

    private val pointScopes = mapOf(
        "Genesis 1:1" to CorrectionTargetScope(10L, 10L),
        "Genesis 1:2" to CorrectionTargetScope(11L, 11L),
        "Genesis 1:3" to CorrectionTargetScope(12L, 12L),
        "Genesis 1:1-2" to CorrectionTargetScope(10L, 11L),
        "Genesis 1:1-3" to CorrectionTargetScope(10L, 12L),
    )

    private fun prepare(
        planner: ApprovedLinkerTargetCorrections,
        records: List<ArtifactRecord>,
        source: CorrectionSourceLookup = CorrectionSourceLookup(listOf(location)),
        validSource: (ArtifactRecord) -> Boolean = { true },
        scopes: Map<String, CorrectionTargetScope> = pointScopes,
        additionalScopes: List<CorrectionTargetScope> = emptyList(),
    ) {
        planner.prepare(
            sourceLookup = { source },
            records = records.asSequence(),
            validSource = validSource,
            targetScope = { scopes[it.target_ref] },
            additionalScopes = { additionalScopes },
        )
    }

    @Test
    fun aPreparedReplacementIsNotReportedAppliedBeforeTheRealImportCommits() {
        val original = record()
        val planner = planner(rule())
        prepare(planner, listOf(original))
        assertEquals("Genesis 1:2", planner.replace(original).target_ref)
        assertEquals("stale", planner.report(true).results.single().status)
        assertEquals("final_import_guard_rejected", planner.report(true).results.single().reason)
        planner.imported(original)
        assertEquals("stale", planner.report(false).results.single().status)
        assertEquals("import_did_not_complete", planner.report(false).results.single().reason)
        val report = planner.report(true)
        assertEquals("applied", report.results.single().status)
        assertEquals(8, report.results.single().matched_line_index)
        assertTrue(report.results.single().relocated)
        assertEquals(0, report.needs_review)
        assertEquals("a".repeat(64), report.registry_sha256)
    }

    @Test
    fun anAlreadyCorrectAutomaticTargetStillRequiresSourceAndFinalImportProof() {
        val original = record(target = "Genesis 1:2")
        val rejected = planner(rule())
        prepare(rejected, listOf(original), validSource = { false })
        rejected.imported(original)
        assertEquals(original, rejected.replace(original))
        assertEquals("stale", rejected.report(true).results.single().status)
        assertEquals("automatic_source_guard_rejected", rejected.report(true).results.single().reason)

        val accepted = planner(rule())
        prepare(accepted, listOf(original))
        assertEquals("stale", accepted.report(true).results.single().status)
        accepted.imported(original)
        assertEquals("already_satisfied", accepted.report(true).results.single().status)
    }

    @Test
    fun matchingOnlyTheOriginalRangeStartIsInsufficient() {
        for (changedTarget in listOf("Genesis 1:1", "Genesis 1:1-3", "Genesis 1:3")) {
            val original = record(target = changedTarget)
            val planner = planner(rule(expected = "Genesis 1:1-2"))
            prepare(planner, listOf(original))
            assertEquals(original, planner.replace(original), changedTarget)
            planner.imported(original)
            val result = planner.report(true).results.single()
            assertEquals("stale", result.status, changedTarget)
            assertEquals("automatic_target_changed", result.reason, changedTarget)
        }
    }

    @Test
    fun aMissingAutomaticAnchorNeverBecomesAnInstructionToAddOne() {
        val planner = planner(rule())
        val differentOccurrence = record(start = 21)
        prepare(planner, listOf(differentOccurrence))
        assertEquals(differentOccurrence, planner.replace(differentOccurrence))
        assertEquals(record(), planner.replace(record()))
        planner.imported(record())
        assertEquals("missing", planner.report(true).results.single().status)
        assertEquals("automatic_record_missing", planner.report(true).results.single().reason)
    }

    @Test
    fun unresolvedReplacementPreservesTheAutomaticDestinationWithoutClaimingSuccess() {
        for (target in listOf("Missing 1:1", "Genesis 1:2-99")) {
            val original = record()
            val planner = planner(rule(replacement = target))
            prepare(planner, listOf(original))
            assertEquals(original, planner.replace(original))
            planner.imported(original)
            assertEquals("unresolved_target", planner.report(true).results.single().status)
        }
    }

    @Test
    fun duplicateSourceIdentityCannotBeResolvedByTheOldLineNumberOrByMatchingOnlyOneArtifact() {
        val original = record()
        val sameHint = location.copy(lineIndex = 2, lineId = 201L)
        val planner = planner(rule())
        prepare(planner, listOf(original), source = CorrectionSourceLookup(listOf(sameHint, location)))
        assertEquals(original, planner.replace(original))
        planner.imported(original)
        assertEquals("ambiguous", planner.report(true).results.single().status)
        assertEquals(null, planner.report(true).results.single().matched_line_index)
    }

    @Test
    fun duplicateAutomaticOccurrencesAndCompetingRulesNeverPickAnArbitraryWinner() {
        val original = record()
        val duplicate = planner(rule())
        prepare(duplicate, listOf(original, original.copy(target_ref = "Genesis 1:3")))
        assertEquals(original, duplicate.replace(original))
        assertEquals("ambiguous", duplicate.report(true).results.single().status)

        val conflicting = planner(rule(), rule(id = "case-2", expected = "Genesis 1:3"))
        prepare(conflicting, listOf(original))
        assertEquals(original, conflicting.replace(original))
        assertEquals(listOf("conflict", "conflict"), conflicting.report(true).results.map { it.status })
    }

    @Test
    fun narrowingOneOfTwoAnchorsThatShareTheTargetStartCannotBeLostInRangeDeduplication() {
        val original = record(target = "Genesis 1:1-2")
        val peer = record(start = 21, target = "Genesis 1:1-2")
        val planner = planner(rule(expected = original.target_ref, replacement = "Genesis 1:1"))
        prepare(planner, listOf(original, peer))
        assertEquals(original, planner.replace(original))
        assertEquals(peer, planner.replace(peer))
        assertEquals("scope_conflict", planner.report(true).results.single().status)
    }

    @Test
    fun revertingOneConflictingCorrectionMustExposeAndRejectDependentScopeCollisions() {
        val first = record(target = "Genesis 1:1-2")
        val second = record(start = 21, target = "Genesis 1:3")
        val third = record(start = 40, target = "Genesis 1:2-3")
        val planner = planner(
            rule("first", first.start, first.target_ref, "Genesis 1:2"),
            rule("second", second.start, second.target_ref, "Genesis 1:1"),
        )
        val scopes = pointScopes + ("Genesis 1:2-3" to CorrectionTargetScope(11L, 12L))
        // The first rejection restores a wider peer, so a second pass is necessary.
        prepare(planner, listOf(first, second, third), scopes = scopes)
        assertEquals(first, planner.replace(first))
        assertEquals(second, planner.replace(second))
        assertTrue(planner.report(true).results.all { it.status == "scope_conflict" })
    }

    @Test
    fun aDeterministicNonArtifactLinkParticipatesInTheSameScopeGuard() {
        val original = record(target = "Genesis 1:3")
        val planner = planner(rule(expected = original.target_ref, replacement = "Genesis 1:1-2"))
        prepare(planner, listOf(original), additionalScopes = listOf(CorrectionTargetScope(10L, 10L)))
        assertEquals(original, planner.replace(original))
        assertEquals("scope_conflict", planner.report(true).results.single().status)
    }

    @Test
    fun distinctAnchorsWithTheSameCompleteDestinationRemainRepresentable() {
        val first = record()
        val second = record(start = 21)
        val planner = planner(rule("first"), rule("second", start = 21))
        prepare(planner, listOf(first, second))
        for (original in listOf(first, second)) {
            assertEquals("Genesis 1:2", planner.replace(original).target_ref)
            planner.imported(original)
        }
        assertEquals(listOf("applied", "applied"), planner.report(true).results.map { it.status })
        assertEquals(0, planner.report(true).needs_review)
    }

    @Test
    fun anEmptyRegistryDoesNotEvaluateAnyCorpusCallback() {
        val planner = planner()
        planner.prepare(
            sourceLookup = { error("must not scan source") },
            records = sequence { error("must not scan artifacts") },
            validSource = { error("must not validate source") },
            targetScope = { error("must not resolve target") },
            additionalScopes = { error("must not inspect deterministic links") },
        )
        assertTrue(planner.isEmpty)
        assertFalse(planner.report(false).import_completed)
        assertEquals(emptyList(), planner.report(true).results)
        assertEquals(0, planner.report(true).needs_review)
    }
    @Test
    fun sourceSelectorsShareOneStreamAndRetainAllLinesForAmbiguity() {
        val first = rule().source
        val other = first.copy(source_hash = "b".repeat(16), source_ref = "ref", context_ref = "context")
        val constrained = first.copy(source_ref = "unique")
        var visits = 0
        val lines = sequence {
            for (index in 0..999) {
                visits++
                yield(CorrectionSourceLine(location.copy(lineIndex = index, lineId = index.toLong()),
                    if (index == 999) "unique" else "ref", "context",
                    if (index == 999) setOf(sourceHash) else setOf(sourceHash, other.source_hash)))
            }
        }
        val found = matchCorrectionSourceLines(listOf(first, other, constrained, first), lines)
        assertEquals(1000, visits, "all selectors must share one enumeration, including lines without NER hits")
        assertEquals(2, found.getValue(first).size, "only two identities need retention to prove ambiguity")
        assertEquals(2, found.getValue(other).size)
        assertEquals(listOf(999), found.getValue(constrained).map { it.lineIndex })
    }

    @Test
    fun oneSourceLineComputesAdditionalScopesOnceAcrossRulesAndConflictPasses() {
        val first = record()
        val second = record(start = 21)
        val planner = planner(rule(), rule(id = "second", start = 21))
        var lookups = 0
        planner.prepare(sourceLookup = { CorrectionSourceLookup(listOf(location)) },
            records = sequenceOf(first, second), validSource = { true },
            targetScope = { pointScopes[it.target_ref] },
            additionalScopes = { lookups++; listOf(CorrectionTargetScope(11L, 12L)) })
        assertEquals(1, lookups)
        assertTrue(planner.report(true).results.all { it.status == "scope_conflict" })
    }

    @Test
    fun noMatchingSourceAvoidsReadingTheAutomaticCorpus() {
        val planner = planner(rule())
        planner.prepare(sourceLookup = { CorrectionSourceLookup(emptyList()) },
            records = sequence { error("unmatched selectors must not decode artifacts") },
            validSource = { error("no records") }, targetScope = { error("no records") })
        assertEquals("stale", planner.report(true).results.single().status)
    }

    @Test
    fun bulkSourceHashesUseExactlyTheExistingInputViewPolicy() {
        val texts = listOf("עיין ברכות ב.", "(א) 😀 ברכות ב.", "<b>(א)</b> ברכות ב.",
            "(א) <b " + io.github.kdroidfilter.seforimlibrary.common.linker.LinkerInputView.TUR_SEIF_ATTRIBUTE + ">[סעיף א]</b> ברכות ב.")
        for (text in texts) {
            val hashes = linkerSourceHashes("Sefaria", text, "טור", "טור א")
            for (hash in hashes) assertTrue(linkerOffsetShift("Sefaria", text, hash, "טור", "טור א") != null)
            assertTrue(linkerContentHash(text) in hashes)
            assertTrue(linkerOffsetShift("Sefaria", text, "0".repeat(16), "טור", "טור א") == null)
        }
    }

}
