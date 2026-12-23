package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/**
 * Layout of שיר השירים in סידור נוסח עדות המזרח (Otzaria/otzaria-library#1559).
 *
 * Sefaria stores the song as a few long paragraphs: the verses run on, separated only
 * by a sof pasuq and a space, and the three ketiv/qere places read "(K) Q" with nothing
 * that sets the qere apart. The same verses in שיר השירים of the library (one verse per
 * line, `mam-kq` spans) are easy to read in prayer.
 *
 * Without changing one letter, mark or line:
 * - after every sof pasuq that another verse follows on the same line, a `<br>` is added
 *   (the space stays, so copied and indexed text is unchanged);
 * - the three reviewed ketiv/qere places get the markup of the library's Tanakh:
 *   `(K)` in `mam-kq-k`, the qere in square brackets in `mam-kq-q`.
 *
 * Only paragraphs of this node are touched. The lines, their keys and their links stay
 * as they are (call it where [SefariaMekhiltaTextCorrection] is called).
 */
internal object SefariaSiddurSongOfSongsLayout {
    private const val BOOK = "Siddur Edot HaMizrach"
    private val NODE_PREFIX = canonicalCitation("$BOOK, Song of Songs") + " "

    private const val SOF_PASUQ = '\u05C3'
    private const val VERSE_BREAK = "<br>"

    /** Ketiv/qere places of the song, as Sefaria writes them in this siddur. */
    private val KETIV_QERE = listOf(
        "רחיטנו" to "רַהִיטֵ֖נוּ", // א, יז
        "לכי" to "לָ֛ךְ", // ב, יג
        "באחד" to "בְּאַחַ֣ת", // ד, ט
    )

    fun apply(content: String, bookTitle: String, ref: String?): String {
        if (bookTitle != BOOK || ref == null) return content
        if (!canonicalCitation(ref).startsWith(NODE_PREFIX)) return content
        val marked = markKetivQere(content)
        val broken = breakVerses(marked)
        return if (broken == content) content else broken
    }

    private fun markKetivQere(content: String): String {
        var result = content
        for ((ketiv, qere) in KETIV_QERE) {
            val plain = "($ketiv) $qere"
            val start = result.indexOf(plain)
            if (start < 0 || start != result.lastIndexOf(plain)) continue
            val marked = "<span class=\"mam-kq\"><span class=\"mam-kq-k\">($ketiv)</span> " +
                "<span class=\"mam-kq-q\">[$qere]</span></span>"
            result = result.replaceRange(start, start + plain.length, marked)
        }
        return result
    }

    /** "׃ " followed by more text on the line, and not already by a line break. */
    private fun breakVerses(content: String): String {
        val sb = StringBuilder(content.length + 64)
        var i = 0
        while (i < content.length) {
            val c = content[i]
            sb.append(c)
            if (c == SOF_PASUQ && i + 1 < content.length && content[i + 1] == ' ') {
                val next = i + 2
                val rest = content.substring(next)
                if (rest.isNotBlank() && !rest.startsWith(VERSE_BREAK) && !rest.startsWith("</")) {
                    sb.append(' ').append(VERSE_BREAK)
                    i = next
                    continue
                }
            }
            i++
        }
        return sb.toString()
    }
}
