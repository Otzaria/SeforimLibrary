package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/**
 * One generated label inside a segment, in addition to its optional generated prefix.
 * [sourceOffset] is a UTF-16 boundary in the unprefixed source; [length] counts the
 * inserted UTF-16 code units. Cleaning is still recorded separately and still prevents
 * importing raw char-level offsets when the source was changed in any other way.
 */
internal data class GeneratedTextInsertion(val sourceOffset: Int, val length: Int) {
    init {
        require(sourceOffset >= 0)
        require(length > 0)
    }

    /** Removes only the generated text from an already unprefixed stored segment. */
    fun removeFrom(content: String): String {
        require(sourceOffset <= content.length && length <= content.length - sourceOffset)
        return content.removeRange(sourceOffset, sourceOffset + length)
    }

    /**
     * Projects a nonempty, end-exclusive source interval to stored UTF-16 intervals.
     * An end at the insertion stays before it; a start at it moves past it. An interval
     * crossing it becomes two anchors, so the generated label is never quoted as source.
     */
    fun mapRange(start: Int, end: Int, prefixLength: Int = 0): List<Pair<Int, Int>> {
        require(start >= 0 && end > start && prefixLength >= 0)
        return when {
            end <= sourceOffset -> listOf(prefixLength + start to prefixLength + end)
            start >= sourceOffset -> listOf(prefixLength + start + length to prefixLength + end + length)
            else -> listOf(
                prefixLength + start to prefixLength + sourceOffset,
                prefixLength + sourceOffset + length to prefixLength + end + length,
            )
        }
    }
}
