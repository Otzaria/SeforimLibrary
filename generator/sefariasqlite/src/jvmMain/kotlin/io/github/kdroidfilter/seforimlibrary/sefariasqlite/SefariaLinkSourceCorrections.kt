package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType

/** A verified source-row correction, before reference and range resolution. */
internal data class CorrectedSefariaLinkCitations(
    val citation1: String,
    val citation2: String,
    val discardCharLevelData1: Boolean = false,
    val discardCharLevelData2: Boolean = false,
    val connectionType: ConnectionType? = null,
)

/**
 * Correct exact, text-verified source associations before any fallback to a section anchor.
 *
 * The v41 input (SefariaExport 2026-11-26_17-15-45846886986-1,
 * links/links4.csv:82157) attaches Ramban's "מאי איריא אבן" to "מאי איריא רפוי".
 * Its actual passage spans the end of 141b and the beginning of 142a:
 * https://github.com/Otzaria/otzaria/issues/4023#issuecomment-7245849064
 *
 * Preserve CSV direction and all other rows, including an already-corrected
 * upstream row. Offsets from the replaced citation belong to the wrong text
 * and must not be reused. The importer retains exported visibility verdicts
 * and sends the corrected citation through its normal range/coverage path.
 */
internal fun correctKnownSefariaLinkCitations(
    type: ConnectionType,
    citation1: String,
    citation2: String,
    blankType: Boolean = false,
): CorrectedSefariaLinkCitations? {
    if (blankType) {
        // links10.csv:42969 (2026-12-03). Bikkurim 2 has only 11 mishnayot.
        // Kehati quotes Rambam's "הביכורים אין להם שיעור מן התורה" and cites הל' ביכורים ב, יז.
        val kehati = "Kehati on Mishnah Bikkurim 2:3:1"
        val wrong = "Mishnah Bikkurim 2:17"
        val rambam = "Mishneh Torah, First Fruits and other Gifts to Priests Outside the Sanctuary 2:17"
        return when {
            citation1 == kehati && citation2 == wrong -> CorrectedSefariaLinkCitations(
                citation1, rambam, discardCharLevelData2 = true, connectionType = ConnectionType.REFERENCE,
            )
            citation1 == wrong && citation2 == kehati -> CorrectedSefariaLinkCitations(
                rambam, citation2, discardCharLevelData1 = true, connectionType = ConnectionType.REFERENCE,
            )
            else -> null
        }
    }
    if (type != ConnectionType.COMMENTARY) return null
    val commentary = "Chiddushei Ramban on Shabbat 141b:2"
    val incorrectBase = "Shabbat 141b:16"
    val correctedBase = "Shabbat 141b:28-142a:1"
    return when {
        citation1 == commentary && citation2 == incorrectBase ->
            CorrectedSefariaLinkCitations(
                citation1, correctedBase, discardCharLevelData2 = true,
            )
        citation1 == incorrectBase && citation2 == commentary ->
            CorrectedSefariaLinkCitations(
                correctedBase, citation2, discardCharLevelData1 = true,
            )
        else -> null
    }
}

/**
 * A curated replacement requires every referenced segment in the same input.
 * Generic section fallback must not attach a partial export to the amud's
 * first line when the verified start or end segment is missing or ambiguous.
 */
internal fun CorrectedSefariaLinkCitations.hasExactEndpoints(
    refsByCanonical: Map<String, List<RefEntry>>,
): Boolean {
    fun exact(citation: String): RefEntry? =
        refsByCanonical[canonicalCitation(citation)]?.singleOrNull()
    val replacedCitation = if (discardCharLevelData1) citation1 else citation2
    val commentaryCitation = if (discardCharLevelData1) citation2 else citation1
    val commentary = exact(commentaryCitation) ?: return false
    val range = parseCitationRange(canonicalCitation(replacedCitation))
        ?: return exact(replacedCitation)?.let { it.path != commentary.path } == true
    val start = exact(range.startCanonical) ?: return false
    val end = exact(range.endCanonical) ?: return false
    return start.path == end.path && start.lineIndex < end.lineIndex &&
        commentary.path != start.path
}
