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

private val TORAH_TITLES = setOf("Genesis", "Exodus", "Leviticus", "Numbers", "Deuteronomy")
private val TANAKH_TITLES = TORAH_TITLES + setOf(
    "Joshua", "Judges", "I Samuel", "II Samuel", "I Kings", "II Kings", "Isaiah", "Jeremiah", "Ezekiel",
    "Hosea", "Joel", "Amos", "Obadiah", "Jonah", "Micah", "Nahum", "Habakkuk", "Zephaniah", "Haggai",
    "Zechariah", "Malachi", "Psalms", "Proverbs", "Job", "Song of Songs", "Ruth", "Lamentations",
    "Ecclesiastes", "Esther", "Daniel", "Ezra", "Nehemiah", "I Chronicles", "II Chronicles",
)
private val chapterOnlyCitationRegex = Regex("""(.+) ([1-9][0-9]*)""")
private val anyChapterCitationRegex = Regex("""(.+) ([1-9][0-9]*)(?::[0-9]+)?(?:-.*)?""")

/** A chapter-only citation of a Tanakh book, or of a Targum numbered exactly like it. */
internal data class BibleChapterCitation(val title: String, val bibleTitle: String, val chapter: Int)

private fun bibleTitleOf(title: String): String? = when {
    title in TANAKH_TITLES -> title
    title.startsWith("Onkelos ") -> title.removePrefix("Onkelos ").takeIf { it in TORAH_TITLES }
    title.startsWith("Targum Jonathan on ") -> title.removePrefix("Targum Jonathan on ").takeIf { it in TANAKH_TITLES }
    else -> null
}

internal fun bibleChapterCitation(targetRef: String): BibleChapterCitation? {
    val match = chapterOnlyCitationRegex.matchEntire(normalizeCitation(targetRef)) ?: return null
    val title = match.groupValues[1]
    val bible = bibleTitleOf(title) ?: return null
    val chapter = match.groupValues[2].toIntOrNull() ?: return null
    return BibleChapterCitation(title, bible, chapter)
}

/** The Bible chapter a citation starts in, at chapter, verse or range level. */
internal fun citedBibleChapter(targetRef: String): Pair<String, Int>? {
    val match = anyChapterCitationRegex.matchEntire(normalizeCitation(targetRef)) ?: return null
    val chapter = match.groupValues[2].toIntOrNull() ?: return null
    return (bibleTitleOf(match.groupValues[1]) ?: return null) to chapter
}

/** All possibly cited chapters, including a range starting before the chapter being narrowed. */
internal fun citedBibleChapterScope(targetRef: String): Pair<String, IntRange>? {
    val normalized = normalizeCitation(targetRef)
    val start = citedBibleChapter(normalized) ?: return null
    if ('-' !in normalized) return start.first to (start.second..start.second)
    val range = parseCitationRange(normalized)
    val end = range?.let { citedBibleChapter(it.endCanonical) }
    // An uninterpretable range cannot establish that this is the only occurrence.
    if (end == null || end.first != start.first) return start.first to (1..Int.MAX_VALUE)
    return start.first to (minOf(start.second, end.second)..maxOf(start.second, end.second))
}

/**
 * The verse ref when the source paragraph's other links name exactly one verse of the
 * chapter. [linkedVerses] has one entry per link; null marks a range or a non-verse line.
 */
internal fun linkedVerseTargetRef(citation: BibleChapterCitation, linkedVerses: List<Int?>): String? {
    if (linkedVerses.isEmpty() || null in linkedVerses) return null
    val verse = linkedVerses.distinct().singleOrNull() ?: return null
    return "${citation.title} ${citation.chapter}:$verse"
}
