package io.github.kdroidfilter.seforimlibrary.otzariasqlite

/**
 * Line heRefs `"<title>, <siman>, <seif katan>"` for Otzaria books whose seif katan is
 * written only as the `(X)` that opens each line under an `<h2>סימן X</h2>` heading.
 *
 * Every other Otzaria line gets `"<title> <line number>"`, a number nobody types, so
 * `line_ref` could not resolve a seif katan: "שער הציון שטז יח" found nothing while
 * "משנה ברורה שטז יח" (Sefaria heRefs) did (otzaria#8644). This gives such a book the
 * Mishnah Berurah form, so `line_ref` resolves it with no change in the app.
 *
 * Only books listed in [BOOKS] are touched: the other line-numbered books with `(X)`
 * markers have other structures (several heading levels, markers that restart inside
 * a siman), and a wrong address is worse than none.
 *
 * No number is invented. A line keeps the default heRef when it
 *  - has no `(X)` mark (the author line, the closing line), or a starred one (`(מח*)`,
 *    an addition after `(מח)`);
 *  - stands before the first `סימן` heading or after a heading that is not `סימן X`;
 *  - repeats a letter already used in the same siman (siman לו restarts its letters
 *    for each section): neither occurrence is addressed, so a query never lands on the
 *    wrong one of them.
 */
internal object SimanSeifKatanRefs {

    /** Canonical titles of the books that follow this layout (verified against the source text). */
    val BOOKS: Set<String> = setOf("שער הציון")

    private val SIMAN_HEADING = Regex("""^<h2(?:\s[^>]*)?>\s*סימן\s+([א-ת]{1,4})\s*</h2>\s*$""")
    private val TAG = Regex("<[^>]*>")
    private val SEIF_KATAN_MARK = Regex("""^\(([א-ת]{1,4})\)(?=\s|$)""")

    /**
     * lineIndex → heRef for the addressable lines of [lines], or null when [bookTitle]
     * is not one of [BOOKS]. [lines] are the book's lines in order, as the generator reads them.
     */
    fun plan(bookTitle: String, lines: Sequence<String>): Map<Int, String>? {
        val title = bookTitle.trim()
        if (title !in BOOKS) return null
        val candidates = LinkedHashMap<Int, Pair<String, String>>()
        val linesByKey = HashMap<Pair<String, String>, Int>()
        var siman: String? = null
        for ((index, line) in lines.withIndex()) {
            if (line.startsWith("<h", ignoreCase = true) && line.length > 2 && line[2] in '1'..'6') {
                siman = SIMAN_HEADING.find(line)?.groupValues?.get(1)
                continue
            }
            val currentSiman = siman ?: continue
            val letter = SEIF_KATAN_MARK.find(line.replace(TAG, "").trimStart())?.groupValues?.get(1) ?: continue
            val key = currentSiman to letter
            candidates[index] = key
            linesByKey.merge(key, 1, Int::plus)
        }
        val refs = LinkedHashMap<Int, String>(candidates.size)
        for ((index, key) in candidates) {
            if (linesByKey.getValue(key) == 1) refs[index] = "$title, ${key.first}, ${key.second}"
        }
        return refs
    }
}
