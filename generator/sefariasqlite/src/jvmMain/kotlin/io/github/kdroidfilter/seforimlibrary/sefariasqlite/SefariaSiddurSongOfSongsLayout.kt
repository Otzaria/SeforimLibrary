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
    private const val BOOK = "Siddur Edot HaMizrach"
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
        if (!canonicalCitation(ref).startsWith(NODE_PREFIX)) return content
        val marked = markKetivQere(content)
        val broken = breakChapters(marked)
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

    /** The break goes after the space that follows the sof pasuq, as Sefaria writes it. */
    private fun breakChapters(content: String): String {
        val sb = StringBuilder(content)
        for (i in content.length - 2 downTo 0) {
            if (content[i] != SOF_PASUQ || content[i + 1] != ' ') continue
            val verse = lettersFrom(content, i + 2)
            if (CHAPTER_OPENINGS.any(verse::startsWith)) sb.insert(i + 2, PARAGRAPH_BREAK)
        }
        return sb.toString()
    }

    /** Letters of the verse that starts right at [start]; empty where markup starts there. */
    private fun lettersFrom(content: String, start: Int): String =
        content.substring(start).takeWhile { it != '<' && it != SOF_PASUQ }.filter { it in 'א'..'ת' }
}
