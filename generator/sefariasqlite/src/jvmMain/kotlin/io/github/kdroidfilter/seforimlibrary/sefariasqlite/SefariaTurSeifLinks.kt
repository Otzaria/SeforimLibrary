package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.linker.LinkerInputView

/** One generated Tur division marker's exact target and raw UTF-16 source span. */
internal data class TurSeifTarget(val ref: String, val start: Int, val end: Int)

/**
 * Resolves only generator-owned Tur markers to their corresponding Shulchan Arukh se'if.
 *
 * [sourceRef] must be a verified, unambiguous Sefaria Tur segment reference. The caller
 * still has to prove the exact target exists in this build; there is deliberately no
 * fallback to another siman or to a section's first line. For a combined marker each
 * number gets its own anchor, so "[סעיפים א, ב]" never sends both numbers to se'if one.
 * Untagged historical markers stay unlinked until Phase-1 regenerates the Tur text.
 */
internal fun turSeifTargets(sourceRef: String, content: String): List<TurSeifTarget> {
    if (LinkerInputView.TUR_SEIF_ATTRIBUTE !in content) return emptyList()
    val source = TUR_SEGMENT.matchEntire(canonicalCitation(sourceRef)) ?: return emptyList()
    val section = SHULCHAN_ARUKH_SECTIONS[source.groupValues[1]] ?: return emptyList()
    val siman = source.groupValues[2].toIntOrNull()?.takeIf { it > 0 } ?: return emptyList()
    return buildList {
        for (marker in LinkerInputView.turSeifMarkers(content)) {
            for (label in marker.labels) {
                val seif = turSeifNumber(label.text) ?: continue
                // A single marker is clickable as a phrase. In a combined marker the
                // numerals are independent targets and their ranges must not overlap.
                val start = if (marker.labels.size == 1) marker.textStart + 1 else label.start
                val end = if (marker.labels.size == 1) marker.textEnd - 1 else label.end
                add(TurSeifTarget("Shulchan Arukh, $section $siman:$seif", start, end))
            }
        }
    }
}

private val SHULCHAN_ARUKH_SECTIONS = mapOf(
    "orach chayim" to "Orach Chayim",
    "yoreh de'ah" to "Yoreh De'ah",
    "even haezer" to "Even HaEzer",
    "choshen mishpat" to "Choshen Mishpat",
)

private val TUR_SEGMENT = Regex(
    """^tur (orach chayim|yoreh de'ah|even haezer|choshen mishpat) ([1-9][0-9]*):[1-9][0-9]*$""",
)

private val TUR_NUMERALS = "אבגדהוזחטיכלמנסעפצקרשת".toList().zip(
    listOf(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400),
).toMap()

private fun turSeifNumber(text: String): Int? {
    val letters = text.filterNot { it in "'\"׳״" }
    if (letters.length !in 1..3 || letters == "שם") return null
    val values = letters.map { TUR_NUMERALS[it] ?: return null }
    if (letters !in setOf("טו", "טז") && values.zipWithNext().any { (a, b) -> a < b }) return null
    return values.sum().takeIf { it > 0 }
}
