package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import java.net.URLDecoder
import java.net.URLEncoder

internal data class LinkerTarget(val first: RefEntry, val last: RefEntry?)

internal const val LOCAL_HEADING_NAMESPACE = "otzaria-heading:"
private const val LOCAL_HEADING_PREFIX = "${LOCAL_HEADING_NAMESPACE}v1/"
private val localHeadingHashRegex = Regex("[0-9a-f]{16}")
// Python's Unicode \s also includes the four information separators U+001C–U+001F.
private val localHeadingContentRegex = Regex(
    """(?U)[\s\u001C-\u001F]*<h([1-6])[^>]*>(.*?)</h\1>[\s\u001C-\u001F]*""",
    RegexOption.DOT_MATCHES_ALL,
)

internal data class LocalHeadingTarget(
    val sourceName: String,
    val canonicalHeTitle: String,
    val contentHash: String,
)

/** Decode only the producer's canonical UTF-8 namespace, never a guessed Sefaria ref. */
internal fun parseLocalHeadingTarget(citation: String): LocalHeadingTarget? {
    if (!citation.startsWith(LOCAL_HEADING_PREFIX)) return null
    val parts = citation.removePrefix(LOCAL_HEADING_PREFIX).split('/')
    if (parts.size != 3 || !localHeadingHashRegex.matches(parts[2])) return null
    fun component(encoded: String): String? {
        val decoded = try {
            URLDecoder.decode(encoded, Charsets.UTF_8)
        } catch (_: IllegalArgumentException) {
            return null
        }
        if (decoded.isEmpty()) return null
        val canonical = URLEncoder.encode(decoded, Charsets.UTF_8)
            .replace("+", "%20").replace("%7E", "~").replace("*", "%2A")
        return decoded.takeIf { canonical == encoded }
    }
    return LocalHeadingTarget(component(parts[0]) ?: return null, component(parts[1]) ?: return null, parts[2])
}

/** Read a whole stored heading using the producer's exact heading grammar. */
internal fun localHeadingLevel(content: String): Int? =
    localHeadingContentRegex.matchEntire(content)?.groupValues?.get(1)?.toInt()

/**
 * Resolve only the address the producer requested. An exact proper section prefix
 * may select its descendants; a missing segment must never select its parent.
 * Resolve both range endpoints before accepting either one. The legacy Sefaria
 * CSV resolver deliberately has different fallback rules and is left unchanged.
 */
internal fun resolveLinkerTarget(
    citation: String,
    refsByCanonical: Map<String, List<RefEntry>>,
    sections: SectionRefIndex,
    onAmbiguous: () -> Unit = {},
): LinkerTarget? {
    fun unit(canonical: String): LinkerTarget? {
        val exact = refsByCanonical[canonical].orEmpty().distinctBy { it.path to it.lineIndex }
        if (exact.size > 1) onAmbiguous()
        if (exact.isNotEmpty()) return exact.singleOrNull()?.let { LinkerTarget(it, null) }
        val section = sectionTarget(canonical, sections) ?: return null
        return LinkerTarget(section.first, section.second)
    }
    val canonical = canonicalCitation(citation)
    val range = parseCitationRange(canonical)
    if (range == null) return unit(canonical)
    val start = unit(range.startCanonical) ?: return null
    val end = unit(range.endCanonical) ?: return null
    val last = end.last ?: end.first
    if (start.first.path != last.path || last.lineIndex < start.first.lineIndex) return null
    return LinkerTarget(start.first, last.takeIf { it.lineIndex > start.first.lineIndex })
}
