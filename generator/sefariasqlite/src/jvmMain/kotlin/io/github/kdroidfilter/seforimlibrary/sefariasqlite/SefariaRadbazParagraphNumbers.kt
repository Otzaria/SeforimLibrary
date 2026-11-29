package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/** The Warsaw Radbaz V text prints the local responsum number inside its first paragraph. */
internal object SefariaRadbazParagraphNumbers {
    const val BOOK_TITLE = "Teshuvot HaRadbaz Volume 5"

    // Keep the source's tags and spacing. Both "<b>(ב) עוד </b>" and "<b>(ב)</b> עוד"
    // put the generated paragraph label AFTER the printed responsum number.
    // A source label can also touch the first word: "<b>(רלד)שאלת </b>".
    private val printedNumber = Regex("""^(?:<b>)?\(([א-ת][א-ת"'״׳]*)\)(?:</b>)?\s*""")

    fun insertionOffset(content: String): Int? {
        val match = printedNumber.find(content) ?: return null
        val label = match.groupValues[1]
        val number = gematriaValue(label) ?: return null
        if (toGematria(number) != label.filter { it in 'א'..'ת' }) return null
        return match.range.last + 1
    }
}
