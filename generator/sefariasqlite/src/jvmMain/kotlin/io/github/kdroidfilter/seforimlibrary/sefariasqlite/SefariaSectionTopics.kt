package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings

internal const val SECTION_TOPICS_RESOURCE = "section_topics.tsv"

/** Reviewed topics for schema-generated numbered headings. */
internal class SefariaSectionTopics private constructor(private val books: Map<String, Book>) {
    fun forBook(englishTitle: String): Book? = books[englishTitle]

    internal class Book(
        private val englishTitle: String,
        private val topics: Map<String, Topic>,
    ) {
        fun apply(
            built: SefariaBookPayloadReader.BuiltBookContent,
            logger: Logger,
        ): SefariaBookPayloadReader.BuiltBookContent {
            val headingsByRef = built.headings.withIndex().asSequence()
                .mapNotNull { heading ->
                    val ref = heading.value.sourceSectionRef?.let(::normalize)
                    ref?.takeIf { it in topics }?.let { it to heading }
                }
                .groupBy({ it.first }, { it.second })

            val headings by lazy(LazyThreadSafetyMode.NONE) { built.headings.toMutableList() }
            val lines by lazy(LazyThreadSafetyMode.NONE) { built.lines.toMutableList() }
            val hashes by lazy(LazyThreadSafetyMode.NONE) { built.lineKeyHashOverrides.toMutableMap() }
            val skipped = mutableListOf<String>()

            for ((ref, topic) in topics) {
                val indexed = headingsByRef[ref]?.singleOrNull()
                val heading = indexed?.value
                if (heading == null || heading.title != topic.expectedHeading) {
                    skipped += ref
                    continue
                }
                val tag = "h${(heading.level + 1).coerceAtMost(5)}"
                val original = built.lines[heading.lineIndex]
                if (original != "<$tag>${heading.title}</$tag>") {
                    skipped += ref
                    continue
                }

                // Keep both the heading's own ID and the keys of its descendants.
                hashes.getOrPut(heading.lineIndex) { IdAllocatorBindings.lineNaturalKeyHash(original) }
                val title = "${heading.title} — ${topic.text}"
                lines[heading.lineIndex] = "<$tag>${title.replace("&", "&amp;")}</$tag>"
                headings[indexed.index] = heading.copy(
                    title = title,
                    keyTitleOverride = heading.keyTitleOverride ?: heading.title,
                )
            }
            if (skipped.isNotEmpty()) {
                logger.w { "$SECTION_TOPICS_RESOURCE: $englishTitle: missing, changed or ambiguous heading: ${skipped.joinToString(" | ")}" }
            }
            return if (skipped.size == topics.size) {
                built
            } else {
                built.copy(lines = lines, headings = headings, lineKeyHashOverrides = hashes)
            }
        }
    }

    internal data class Topic(val expectedHeading: String, val text: String)

    companion object {
        private val whitespace = Regex("\\s+")
        // These are also the numbered aliases recognized by the app.
        private val numberedHeading = Regex("(?:פרק|שער|מאמר) [א-ת]{1,4}")

        val Empty = SefariaSectionTopics(emptyMap())

        private fun normalize(value: String): String = value.trim().replace(whitespace, " ")

        fun load(classLoader: ClassLoader): SefariaSectionTopics {
            val stream = requireNotNull(classLoader.getResourceAsStream(SECTION_TOPICS_RESOURCE)) {
                "$SECTION_TOPICS_RESOURCE is missing from the importer resources"
            }
            return stream.bufferedReader(Charsets.UTF_8).useLines(::parse)
        }

        fun parse(lines: Sequence<String>): SefariaSectionTopics {
            val books = LinkedHashMap<String, MutableMap<String, Topic>>()
            lines.forEachIndexed { index, line ->
                if (line.isBlank() || line.startsWith("#")) return@forEachIndexed
                val location = "$SECTION_TOPICS_RESOURCE:${index + 1}"
                val columns = line.split('\t')
                require(columns.size == 4 && columns.all { it.isNotBlank() && it == normalize(it) }) {
                    "$location: expected four nonempty tab-separated columns without extra whitespace"
                }
                val (book, ref, heading, topic) = columns
                require(", " in ref && numberedHeading.matches(heading) && topic.none { it == '<' || it == '>' }) {
                    "$location: expected a section reference, a numbered heading and a plain-text topic"
                }
                val topics = books.getOrPut(book) { LinkedHashMap() }
                require(topics.put(ref, Topic(heading, topic)) == null) {
                    "$location: duplicate section '$ref' in '$book'"
                }
            }
            return SefariaSectionTopics(books.mapValues { (title, topics) -> Book(title, topics) })
        }
    }
}
