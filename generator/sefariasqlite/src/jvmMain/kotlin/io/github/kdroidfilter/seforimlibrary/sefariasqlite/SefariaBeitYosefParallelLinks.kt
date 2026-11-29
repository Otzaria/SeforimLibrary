package io.github.kdroidfilter.seforimlibrary.sefariasqlite

private val PARALLEL_CODE_SIMAN_SEGMENT =
    Regex("""(orach chayim|yoreh de'ah|even haezer|choshen mishpat) ([1-9][0-9]*)(?::[1-9][0-9]*)+""")

private data class ParallelCodeSiman(val part: String, val number: Int)

/**
 * Parallel simanim, not a claim that Beit Yosef comments on individual seifim
 * of Shulchan Arukh. Both spans come from the books' own structural leaf refs;
 * no Tur character offsets or inferred seif correspondence are reused.
 */
internal fun beitYosefShulchanArukhSimanLinks(
    refsByPath: Map<String, List<RefEntry>>,
): List<ParallelSectionLink> {
    val sources = parallelCodeSimanSpans("beit yosef", refsByPath)
    val targets = parallelCodeSimanSpans("shulchan arukh", refsByPath)
    return sources.mapNotNull { (key, source) ->
        targets[key]?.let { target -> ParallelSectionLink(source, target) }
    }
}

private fun parallelCodeSimanSpans(
    title: String,
    refsByPath: Map<String, List<RefEntry>>,
): Map<ParallelCodeSiman, SectionSpan> {
    val prefix = "$title "
    val spans = LinkedHashMap<ParallelCodeSiman, SectionSpan>()
    val ambiguous = HashSet<ParallelCodeSiman>()
    for ((path, refs) in refsByPath) {
        // Each path is one imported book. Inspect only the relevant books,
        // including Beit Yosef when its first leaf belongs to the introduction.
        if (refs.firstOrNull()?.let { canonicalCitation(it.ref).startsWith(prefix) } != true) continue
        var currentKey: ParallelCodeSiman? = null
        var currentSpan: SectionSpan? = null

        fun finishSpan() {
            val key = currentKey ?: return
            val span = currentSpan ?: return
            // Neither duplicate books nor disjoint runs may be joined into a
            // range spanning another book, part, siman or unrecognized node.
            if (spans.putIfAbsent(key, span) != null) ambiguous += key
        }

        for (entry in refs.sortedBy { it.lineIndex }) {
            val canonical = canonicalCitation(entry.ref)
            val match = if (entry.path == path && entry.lineIndex > 0 && canonical.startsWith(prefix)) {
                PARALLEL_CODE_SIMAN_SEGMENT.matchEntire(canonical.removePrefix(prefix))
            } else null
            val key = match?.let {
                it.groupValues[2].toIntOrNull()?.let { number ->
                    ParallelCodeSiman(it.groupValues[1], number)
                }
            }
            if (key != currentKey) {
                finishSpan()
                currentKey = key
                currentSpan = key?.let { SectionSpan(entry, entry) }
            } else if (key != null) {
                currentSpan = currentSpan?.copy(last = entry)
            }
        }
        finishSpan()
    }
    return spans.filterKeys { it !in ambiguous }
}
