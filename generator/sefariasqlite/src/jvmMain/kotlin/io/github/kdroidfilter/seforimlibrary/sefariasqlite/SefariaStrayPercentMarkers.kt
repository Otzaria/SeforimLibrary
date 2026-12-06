package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/**
 * Sefaria's Beit Yosef (the Vilna 1923 digitization of Choshen Mishpat and Even HaEzer) types a
 * stray '%' right after the opening bracket of a printed marker: "[%א]", "(%כא וכן כתב רי"ו)",
 * and once "[(%מד"ה נמצא עד תיבת פסול ...]". It is a digitizer's flag, not part of the text, and
 * the reader showed it as is (Otzaria/otzaria#6805). Only the '%' goes; brackets and letters stay.
 *
 * Applied to the stored line after its key is taken, like [SefariaTurSeifMarkers], so the line
 * ids stay where they were.
 */
internal object SefariaStrayPercentMarkers {

    private val BOOKS = setOf("Beit Yosef")

    private val STRAY_PERCENT = Regex("""(?<=[\[(])%(?=[א-ת])""")

    /** Returns [line] of [bookEnTitle] without its stray marker '%', or [line] unchanged. */
    fun apply(bookEnTitle: String, line: String): String {
        if (bookEnTitle !in BOOKS || '%' !in line) return line
        return STRAY_PERCENT.replace(line, "")
    }
}
