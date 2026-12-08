package io.github.kdroidfilter.seforimlibrary.common.anchors

/**
 * Distinguish occurrences of the same dibbur using the base text next to the printed star.
 * Keep these tied to the Sefaria address and the actual quotation. The neighbouring words
 * must still match at a candidate start; no absolute offset is carried across editions.
 */
internal class PrintedBiurHalachaStart private constructor(
    private val baseRef: String,
    private val dibbur: String,
    before: String,
    fromMarker: String,
    private val beforeOpening: Boolean,
) {
    private val precedingWords = DibburMatcher.words(before).size
    private val context = DibburMatcher.words("$before $fromMarker").map { it.letters }

    fun matches(words: List<DibburMatcher.Word>, start: Int): Boolean {
        val first = start - precedingWords
        return first >= 0 && first + context.size <= words.size &&
            context.indices.all { words[first + it].letters == context[it] }
    }

    /** The star precedes the opening delimiter only where the scan confirms that punctuation. */
    fun markerOffset(word: DibburMatcher.Word): Int =
        if (beforeOpening && word.followsOpening) word.visStart - 1 else word.visStart

    fun locate(sourceRef: String?, words: List<DibburMatcher.Word>): DibburMatcher.Match? {
        if (sourceRef != baseRef) return null
        val start = words.indices.singleOrNull { matches(words, it) } ?: return null
        return DibburMatcher.Match(start, start, words[start].visEnd, DibburMatcher.Quality.PRINTED)
    }

    companion object {
        private const val RESOURCE = "/biur_halacha_printed_starts.tsv"

        private val verified = checkNotNull(PrintedBiurHalachaStart::class.java.getResourceAsStream(RESOURCE)) {
            "Missing $RESOURCE"
        }.bufferedReader(Charsets.UTF_8).use { reader ->
            check(reader.readLine() == "heRef\tbaseRef\tdibbur\tbefore\tfromMarker\tmarker\tscan")
            buildMap {
                for (row in reader.lineSequence()) {
                    val fields = row.split('\t')
                    require(fields.size == 7 &&
                        fields.withIndex().all { (i, value) -> i == 3 || value.isNotBlank() } &&
                        fields[5] in setOf("word", "opening")) { "Invalid printed evidence: $row" }
                    val (ref, baseRef, dibbur, before, fromMarker) = fields
                    check(put(ref, PrintedBiurHalachaStart(baseRef, dibbur, before, fromMarker, fields[5] == "opening")) == null) {
                        "Duplicate printed evidence for $ref"
                    }
                }
            }
        }

        fun get(heRef: String, dibbur: String?): PrintedBiurHalachaStart? =
            verified[heRef]?.takeIf { it.dibbur == dibbur }
    }
}
