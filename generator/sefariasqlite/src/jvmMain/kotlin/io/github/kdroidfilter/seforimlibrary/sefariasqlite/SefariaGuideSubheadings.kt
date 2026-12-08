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
        val title = if (opensSection) CHAPTER_TITLE.find(rest) else null
        if (title != null) rest = rest.substring(title.range.last + 1)
        val subheading = LEADING_SUBHEADING.find(rest)
        if (subheading != null) rest = rest.substring(subheading.range.last + 1)
        // A segment that would be left without text keeps its marks inline.
        val leading = (title != null || subheading != null) && rest.isNotBlank()
        if (!leading) rest = line
        val text = PARAGRAPH_NUMBER.replace(SUBHEADING.replace(rest, "<b>$1</b>"), "($1) ")
        if (!leading && text == line) return null
        return Split(
            chapterTitle = title?.takeIf { leading }?.let { "<b>${it.groupValues[1].trim()}</b>" },
            subheading = subheading?.takeIf { leading }?.groupValues?.get(1)?.trim(),
            text = text,
        )
    }
}
