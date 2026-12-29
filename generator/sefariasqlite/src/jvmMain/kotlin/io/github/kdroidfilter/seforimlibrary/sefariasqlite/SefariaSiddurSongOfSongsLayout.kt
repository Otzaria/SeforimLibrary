package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/**
 * Layout of שיר השירים in סידור נוסח עדות המזרח (Otzaria/otzaria-library#1559).
 *
 * Sefaria stores the song as nine paragraphs, broken where the Tanakh has a parashah.
 * Where a chapter ends inside a paragraph nothing shows it, and the three ketiv/qere
 * places read "(K) Q" with nothing that sets the qere apart.
 *
 * Without changing one letter, mark or line:
 * - the five chapters that begin inside a paragraph get the paragraph break Sefaria uses
 *   in this text. Verses run on, and the sof pasuq marks their end;
 * - the three reviewed ketiv/qere places get the markup of the library's Tanakh:
 *   `(K)` in `mam-kq-k`, the qere in square brackets in `mam-kq-q`.
 *
 * Only paragraphs of this node are touched. The lines, their keys and their links stay
 * as they are (call it where [SefariaMekhiltaTextCorrection] is called).
 */
internal object SefariaSiddurSongOfSongsLayout {
    const val BOOK = "Siddur Edot HaMizrach"
    private val NODE_PREFIX = canonicalCitation("$BOOK, Song of Songs") + " "

    private const val SOF_PASUQ = '\u05C3'
    private const val PARAGRAPH_BREAK = "<br><br>"

    /**
     * Opening letters of the chapters that begin inside a paragraph: ב, ה, ו, ז, ח
     * (ג and ד begin a paragraph of their own).
     */
    private val CHAPTER_OPENINGS = listOf(
        "אניחבצלתהשרון",
        "באתילגניאחתי",
        "אנההלךדודך",
        "שובישוביהשולמית",
        "מייתנךכאחלי",
    )

    /** Ketiv/qere places of the song, as Sefaria writes them in this siddur. */
    private val KETIV_QERE = listOf(
        "רחיטנו" to "רַהִיטֵ֖נוּ", // א, יז
        "לכי" to "לָ֛ךְ", // ב, יג
        "באחד" to "בְּאַחַ֣ת", // ד, ט
    )

    fun apply(content: String, bookTitle: String, ref: String?): String {
        if (bookTitle != BOOK || ref == null) return content
        val address = canonicalCitation(ref)
        if (!address.startsWith(NODE_PREFIX) || address.substring(NODE_PREFIX.length).toIntOrNull() == null) return content
        return breakChapters(markKetivQere(content))
    }

    private fun markKetivQere(content: String): String {
        var result = content
        for ((ketiv, qere) in KETIV_QERE) {
            val plain = "($ketiv) $qere"
            val start = result.indexOf(plain)
            if (start < 0 || start != result.lastIndexOf(plain)) continue
            val end = start + plain.length
            if (end < result.length && !result[end].isWhitespace()) continue
            val marked = "<span class=\"mam-kq\"><span class=\"mam-kq-k\">($ketiv)</span> " +
                "<span class=\"mam-kq-q\">[$qere]</span></span>"
            result = result.replaceRange(start, end, marked)
        }
        return result
    }

    /** The break goes after the space that follows the sof pasuq, as Sefaria writes it. */
    private fun breakChapters(content: String): String {
        var out: StringBuilder? = null
        var from = 0
        for (i in 0 until content.lastIndex) {
            if (content[i] != SOF_PASUQ || content[i + 1] != ' ') continue
            val start = i + 2
            if (CHAPTER_OPENINGS.none { matchesOpening(content, start, it) }) continue
            if (out == null) out = StringBuilder(content.length + PARAGRAPH_BREAK.length)
            out.append(content, from, start).append(PARAGRAPH_BREAK)
            from = start
        }
        return out?.append(content, from, content.length)?.toString() ?: content
    }

    /** Match only the opening letters, ignoring vowel and cantillation marks within this verse. */
    private fun matchesOpening(content: String, start: Int, opening: String): Boolean {
        var letter = 0
        for (i in start until content.length) {
            val c = content[i]
            if (c == '<' || c == SOF_PASUQ) return false
            if (c !in 'א'..'ת') continue
            if (c != opening[letter]) return false
            if (++letter == opening.length) return true
        }
        return false
    }
}
