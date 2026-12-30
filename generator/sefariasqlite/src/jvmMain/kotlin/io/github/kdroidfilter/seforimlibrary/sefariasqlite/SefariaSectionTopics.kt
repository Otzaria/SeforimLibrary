package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings

internal const val SECTION_TOPICS_RESOURCE = "section_topics.tsv"

/**
 * Reviewed topics for headings that Sefaria ships as a bare number: "שער א" becomes
 * "שער א — שער הגאוה", in the text and in the table of contents.
 *
 * Keyed by the section's Hebrew reference, since the same number repeats in every part of a
 * book. Only the shown heading changes: lines, references and natural keys stay as they were.
 */
internal class SefariaSectionTopics private constructor(
    private val byBook: Map<String, Map<String, String>>,
) {
    val size: Int get() = byBook.values.sumOf { it.size }

    fun apply(
        bookHeTitle: String,
        built: SefariaBookPayloadReader.BuiltBookContent,
        logger: Logger,
    ): SefariaBookPayloadReader.BuiltBookContent {
        val topics = byBook[normalizeRef(bookHeTitle)] ?: return built
        val unused = topics.keys.toMutableSet()
        val lines = built.lines.toMutableList()
        val keys = built.lineKeyHashOverrides.toMutableMap()
        val refs = built.refs.sortedBy { it.lineIndex }
        var nextRef = 0
        val headings = built.headings.mapIndexed { index, heading ->
            // RefEntry counts lines from 1. A ref past the next heading belongs to that heading.
            while (nextRef < refs.size && refs[nextRef].lineIndex - 1 < heading.lineIndex) nextRef++
            val end = built.headings.getOrNull(index + 1)?.lineIndex ?: lines.size
            val section = refs.getOrNull(nextRef)?.takeIf { it.lineIndex - 1 < end }
                ?.let { normalizeRef(it.heRef).substringBeforeLast(", ") }
            val shown = topics[section]
            val line = lines[heading.lineIndex]
            // Sefaria may renumber a book or name its sections; such a heading is left alone.
            if (section == null || shown == null || !shown.startsWith(heading.title + SEPARATOR) ||
                !line.contains(">${heading.title}</h")
            ) {
                heading
            } else {
                unused -= section
                keys.getOrPut(heading.lineIndex) { IdAllocatorBindings.lineNaturalKeyHash(line) }
                lines[heading.lineIndex] = line.replace(">${heading.title}</h", ">$shown</h")
                heading.copy(title = shown, keyTitleOverride = heading.keyTitleOverride ?: heading.title)
            }
        }
        if (unused.isNotEmpty()) {
            logger.w { "$SECTION_TOPICS_RESOURCE: no matching heading for ${unused.joinToString(" | ")}" }
        }
        return built.copy(lines = lines, headings = headings, lineKeyHashOverrides = keys)
    }

    companion object {
        private const val SEPARATOR = " — "
        private val WHITESPACE = Regex("\\s+")

        val Empty = SefariaSectionTopics(emptyMap())

        /** Sefaria references of named nodes carry a double space after the comma. */
        private fun normalizeRef(ref: String): String = ref.replace(WHITESPACE, " ").trim()

        fun load(classLoader: ClassLoader?): SefariaSectionTopics {
            val stream = requireNotNull(classLoader?.getResourceAsStream(SECTION_TOPICS_RESOURCE)) {
                "$SECTION_TOPICS_RESOURCE is missing from the importer resources"
            }
            return stream.bufferedReader(Charsets.UTF_8).useLines { parse(it.toList()) }
        }

        /** Strict: the file is reviewed data, so a malformed or repeated row fails the import. */
        fun parse(lines: List<String>): SefariaSectionTopics {
            val byBook = LinkedHashMap<String, LinkedHashMap<String, String>>()
            lines.forEachIndexed { index, line ->
                if (line.isBlank() || line.startsWith("#")) return@forEachIndexed
                val where = "$SECTION_TOPICS_RESOURCE:${index + 1}"
                val columns = line.split('\t')
                require(columns.size == 2 && columns.all { it.isNotBlank() && it == normalizeRef(it) }) {
                    "$where: expected two trimmed tab-separated columns"
                }
                val (ref, heading) = columns
                require(", " in ref) { "$where: '$ref' names no section" }
                require(SEPARATOR in heading && heading.none { it == '<' || it == '>' }) {
                    "$where: expected 'heading${SEPARATOR}topic' without markup"
                }
                require(byBook.getOrPut(ref.substringBefore(", ")) { LinkedHashMap() }.put(ref, heading) == null) {
                    "$where: duplicate section '$ref'"
                }
            }
            return SefariaSectionTopics(byBook)
        }
    }
}
