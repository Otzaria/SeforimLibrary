package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/**
 * The Guide's Makbili edition: a subheading opening a segment gets its own heading line (#6293).
 * One inside a segment stays there in bold: a line without a ref shows the main text in every edition.
 */
internal object SefariaGuideSubheadings {
    const val BOOK_TITLE = "Guide for the Perplexed"

    private val CHAPTER_TITLE = Regex("""^<b>((?:(?!</b>).)+)</b>\s*<br>\s*""")
    private val LEADING_SUBHEADING = Regex("""^<span class="mediumGrey">((?:(?!</span>).)+)</span>\s*<br>\s*""")
    private val SUBHEADING = Regex("""<span class="mediumGrey">((?:(?!</span>).)+)</span>""")
    private val PARAGRAPH_NUMBER = Regex("""<sup>(\d+)</sup>\s?""")

    data class Split(val chapterTitle: String?, val subheading: String?, val text: String)

    /** Null when [line] has none of the edition's marks; [opensSection] makes a leading bold run a chapter title. */
    fun split(bookEnTitle: String, line: String, opensSection: Boolean): Split? {
        if (bookEnTitle != BOOK_TITLE) return null
        var rest = line
        // Part 1 chapter 1 opens with a verse, so its title and subheading start the second segment.
        val title = CHAPTER_TITLE.find(rest)?.takeIf {
            opensSection || LEADING_SUBHEADING.containsMatchIn(rest.substring(it.range.last + 1))
        }
        if (title != null) rest = rest.substring(title.range.last + 1)
        val subheading = LEADING_SUBHEADING.find(rest)
        if (subheading != null) rest = rest.substring(subheading.range.last + 1)
        // A segment that would be left without text keeps its marks inline.
        val leading = (title != null || subheading != null) && rest.isNotBlank()
        if (!leading) rest = line
        val text = labelParagraphNumbers(SUBHEADING.replace(rest, "<b>$1</b>"))
        if (!leading && text == line) return null
        return Split(
            chapterTitle = title?.takeIf { leading }?.let { "<b>${it.groupValues[1].trim()}</b>" },
            subheading = subheading?.takeIf { leading }?.groupValues?.get(1)?.trim(),
            text = text,
        )
    }

    // "(54) " is spaced from the text around it, not from a tag: `".<sup>3</sup> ` and `נמצאת<sup>15</sup><br>`.
    private fun labelParagraphNumbers(text: String): String = PARAGRAPH_NUMBER.replace(text) { number ->
        val previous = text.getOrNull(number.range.first - 1)
        val next = text.getOrNull(number.range.last + 1)
        val before = if (previous == null || previous.isWhitespace() || previous == '>') "" else " "
        val after = if (next == '<' && !number.value.last().isWhitespace()) "" else " "
        "$before(${number.groupValues[1]})$after"
    }
}
