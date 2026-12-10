package io.github.kdroidfilter.seforimlibrary.otzariasqlite

/**
 * Links an Acharon's comments on Tosafot and Rashi to the comment they discuss, by the
 * dibbur hamatchil the Acharon prints (Otzaria link reports v42, A.9/B.5).
 *
 * Books such as קרן אורה, שפת אמת, אבן העוזר, צאן קדשים or איזהו מקומן open a paragraph with
 * the comment they discuss: `תוס' בד"ה ואכתי איצטריך כו'`, `רש"י ד"ה …`, and then, for the
 * following comments on the same commentary, only `בד"ה X` (the commentary is the one named
 * last) or `בא"ד` (the same dibbur as the paragraph before). The Dicta link files link most
 * `תוס' בד"ה` paragraphs, but a `בד"ה` paragraph often only to the Gemara and the Pninim and
 * MoreBooks editions not at all (קרן אורה על יבמות 19, `בד"ה ואכתי איצטריך`, had no link to
 * תוספות ה., ז).
 *
 * The match is deliberately narrow:
 * - The paragraph must open with an explicit marker. A `בד"ה`/`בא"ד` paragraph takes its
 *   commentary from the last `תוס'`/`רש"י` marker; after a Gemara marker (`גמ'`, `מתני'`) or
 *   before any marker it is left alone, since `בד"ה` then may name the Gemara or Rashi.
 * - The amud comes from the book's own `דף X.` heading, and only comments of that amud are
 *   candidates.
 * - The dibbur's first three words (two when it has fewer, or when no comment shares three)
 *   must open exactly one comment of that amud. One word is enough only when it has four
 *   letters or more and is unique in the amud.
 * - `בא"ד` follows the paragraph right before it, and only when that paragraph was matched.
 * - A `בד"ה` paragraph whose dibbur opens a comment of the other commentary on the amud too is
 *   dropped when the words it quotes after the dibbur fit that other comment better.
 * A paragraph that already has any link to that commentary is never touched.
 */
internal object DibburHamatchilLinks {
    enum class Commentary { TOSAFOT, RASHI }

    /** A comment line of the Sefaria commentary; [heRef] like `תוספות על יבמות, ה., ז, א`. */
    data class CommentaryLine(val lineIndex: Int, val heRef: String?, val content: String)

    /** A paragraph of the Acharon (its stored HTML content). */
    data class BookLine(val lineIndex: Int, val content: String)

    data class Match(val bookLineIndex: Int, val commentary: Commentary, val commentaryLineIndex: Int)

    private val TAG = Regex("<[^>]*>")
    private val POINTS = Regex("[\u0591-\u05C7]")
    private val NON_WORD = Regex("[^\u05D0-\u05EA\"' ]")
    private val SPACED_DASH = Regex("\\s[-\u2013\u2014]\\s")
    private val DAF_HEADING = Regex(
        "^\\(?\\s*דף\\s+([\u05D0-\u05EA\"']+?)\\s*(?:([.:])|ע\"([אב])|עמוד\\s+([אב]))\\s*\\)?\\s*[.:]?\\s*$",
    )
    /** A short `דף …` / `(דף …)` line, parsed or not: it starts a new amud. */
    private val DAF_LIKE = Regex("^\\(?\\s*דף\\s")
    private const val MAX_DAF_HEADING_LENGTH = 25
    private val HEADING_TAG = Regex("<h[1-6](?:\\s|>)", RegexOption.IGNORE_CASE)
    private val TOSAFOT_HEADING = Regex("^(?:תוס'|תוספות)\\s*[:.]?$")
    private val RASHI_HEADING = Regex("^(?:רש\"י|פרש\"י|פירש\"י)\\s*[:.]?$")
    /** Headings of a book's own parts ("חדושים", "הגהות", "פרק …"): they name no other work. */
    private val NEUTRAL_HEADING = Regex("^(?:(?:חדושים|חידושים|הגהות|השמטות|הוספות|מילואים)\\s*[:.]?|(?:פרק|מסכת)\\s.*)$")
    /**
     * A further dibbur the paragraph goes on to: `… הס"ד ואח"כ ד"ה Y`. A bare `ד"ה` inside a
     * paragraph is usually a reference elsewhere ("עיין תוס' דנזיר ד"ה …") and does not count.
     */
    private val FURTHER_DIBBUR = Regex("(?:הס\"ד|ו?אח\"כ)[\\s:.,()]*(?:ו?אח\"כ[\\s:.,]*)?ב?ד\"ה\\s*")
    private val COMMENT_DAF = Regex("^.*?, ([\u05D0-\u05EA\"']+[.:]), ")
    private val TOSAFOT = Regex("^(?:ו?ב?תוס(?:'|פות)(?:\\s+ב?ד\"ה)?|ב?תוד\"ה|ב?תד\"ה)\\s*")
    private val RASHI = Regex("^(?:ו?ב?פ?רש\"י(?:\\s+ב?ד\"ה)?|ב?פירש\"י(?:\\s+ב?ד\"ה)?)\\s*")
    private val DIBBUR = Regex("^(?:ו?שם\\s+)?ב?ד\"ה\\s*")
    private val SAME_DIBBUR = Regex("^ב?א\"ד(?![\u05D0-\u05EA])")
    private val GEMARA = Regex("^(?:ב?גמ(?:'|רא)|מתני'|במתני'|במשנה|משנה)")
    private val DIBBUR_END = Regex("כו'|וכו'|\\.")
    private const val MAX_DIBBUR_WORDS = 6
    private const val QUOTE_WORDS = 25

    private fun plain(content: String): String =
        content.replace(TAG, "").replace(POINTS, "").replace('״', '"').replace('׳', '\'').trim()

    private fun words(text: String): List<String> =
        text.replace(NON_WORD, " ").split(' ').filter { it.isNotEmpty() }
            .map { it.replace("\"", "").replace("'", "") }
            .filter { it.isNotEmpty() }

    /** `ה.` / `ה:` keys of a commentary heRef or a `דף ה.` heading, quote marks dropped. */
    private fun dafKey(letters: String, side: Char): String =
        letters.replace("\"", "").replace("'", "") + side

    /** Comments of each amud, with the words of their dibbur. */
    private fun commentsByDaf(lines: List<CommentaryLine>): Map<String, List<Pair<Int, List<String>>>> {
        val out = LinkedHashMap<String, MutableList<Pair<Int, List<String>>>>()
        for (line in lines) {
            val ref = line.heRef ?: continue
            val daf = COMMENT_DAF.find(ref) ?: continue
            val token = daf.groupValues[1]
            val text = plain(line.content)
            val dash = SPACED_DASH.find(text)
            val dibbur = if (dash != null && dash.range.first < 200) {
                text.substring(0, dash.range.first)
            } else {
                text.split(Regex("\\s+")).take(MAX_DIBBUR_WORDS).joinToString(" ")
            }
            out.getOrPut(dafKey(token.dropLast(1), token.last())) { mutableListOf() } +=
                line.lineIndex to words(dibbur)
        }
        return out
    }

    private fun unique(dibbur: List<String>, comments: List<Pair<Int, List<String>>>, size: Int): Int? =
        comments.filter { (_, w) -> w.size >= size && w.subList(0, size) == dibbur.subList(0, size) }
            .singleOrNull()?.first

    internal fun matchDibbur(dibbur: List<String>, comments: List<Pair<Int, List<String>>>): Int? {
        if (dibbur.isEmpty()) return null
        val size = minOf(dibbur.size, 3)
        if (size < 2 && dibbur[0].length < 4) return null
        val exact = comments.count { (_, w) -> w.size >= size && w.subList(0, size) == dibbur.subList(0, size) }
        if (exact == 1) return unique(dibbur, comments, size)
        if (exact == 0 && size == 3) return unique(dibbur, comments, 2)
        return null
    }

    fun align(
        book: List<BookLine>,
        tosafot: List<CommentaryLine>,
        rashi: List<CommentaryLine>,
    ): List<Match> {
        val byCommentary = mapOf(
            Commentary.TOSAFOT to commentsByDaf(tosafot),
            Commentary.RASHI to commentsByDaf(rashi),
        )
        val wordsOf = mapOf(
            Commentary.TOSAFOT to tosafot.associate { it.lineIndex to it.content },
            Commentary.RASHI to rashi.associate { it.lineIndex to it.content },
        )
        val wordSets = HashMap<Pair<Commentary, Int>, Set<String>>()
        fun commentWords(kind: Commentary, index: Int): Set<String> = wordSets.getOrPut(kind to index) {
            words(plain(wordsOf.getValue(kind)[index].orEmpty())).toHashSet()
        }

        /**
         * A `בד"ה` paragraph names its commentary only through the last marker. When the
         * other commentary has the same dibbur on that amud too (Rashi and Tosafot often
         * open alike), the words the Acharon quotes after the dibbur must not fit the other
         * comment better; otherwise the paragraph is left unlinked rather than guessed.
         */
        fun quotesTheOtherBetter(rest: String, dibbur: List<String>, kind: Commentary, found: Int, amud: String): Boolean {
            val other = if (kind == Commentary.TOSAFOT) Commentary.RASHI else Commentary.TOSAFOT
            val rival = matchDibbur(dibbur, byCommentary.getValue(other)[amud].orEmpty()) ?: return false
            val quote = words(rest).drop(dibbur.size).take(QUOTE_WORDS).filter { it.length > 2 }
            val mine = quote.count { it in commentWords(kind, found) }
            val theirs = quote.count { it in commentWords(other, rival) }
            return theirs > mine
        }
        val matches = mutableListOf<Match>()
        var daf: String? = null
        var context: Commentary? = null
        var previous: Match? = null
        for (line in book.sortedBy { it.lineIndex }) {
            val text = plain(line.content)
            if (text.length <= MAX_DAF_HEADING_LENGTH && DAF_LIKE.containsMatchIn(text)) {
                // An amud we cannot read must not leave the previous one in force.
                daf = DAF_HEADING.matchEntire(text)?.let { amudOf(it) }
                previous = null
                continue
            }
            if (HEADING_TAG.containsMatchIn(line.content)) {
                // A section heading starts another work's comments ("תוספות רי\"ד", "שיטה
                // מקובצת", "דקדוקי סופרים"); only a bare "תוספות" / "רש\"י" heading names one.
                context = when {
                    TOSAFOT_HEADING.matches(text) -> Commentary.TOSAFOT
                    RASHI_HEADING.matches(text) -> Commentary.RASHI
                    NEUTRAL_HEADING.matches(text) -> context
                    else -> null
                }
                previous = null
                continue
            }

            var rest: String? = null
            var sameDibbur = false
            var inherited = false
            when {
                TOSAFOT.containsMatchIn(text) -> {
                    context = Commentary.TOSAFOT
                    rest = text.replaceFirst(TOSAFOT, "")
                }
                RASHI.containsMatchIn(text) -> {
                    context = Commentary.RASHI
                    rest = text.replaceFirst(RASHI, "")
                }
                DIBBUR.containsMatchIn(text) -> {
                    rest = text.replaceFirst(DIBBUR, "")
                    inherited = true
                }
                SAME_DIBBUR.containsMatchIn(text) -> sameDibbur = true
                GEMARA.containsMatchIn(text) -> {
                    context = null
                    previous = null
                    continue
                }
                else -> {
                    previous = null
                    continue
                }
            }
            val commentary = context
            val amud = daf
            if (commentary == null || amud == null) {
                previous = null
                continue
            }
            val match = if (sameDibbur) {
                previous?.takeIf { it.commentary == commentary }?.copy(bookLineIndex = line.lineIndex)
            } else {
                val dibbur = words(DIBBUR_END.split(rest.orEmpty(), 2)[0])
                    .take(MAX_DIBBUR_WORDS)
                    .filter { it != "דה" }
                matchDibbur(dibbur, byCommentary.getValue(commentary)[amud].orEmpty())
                    ?.takeUnless { found ->
                        inherited && quotesTheOtherBetter(rest.orEmpty(), dibbur, commentary, found, amud)
                    }
                    ?.let { Match(line.lineIndex, commentary, it) }
            }
            if (match != null) matches += match
            // A paragraph may go on to a further dibbur ("ד"ה X … הס"ד ואח"כ ד"ה Y"); a
            // following בא"ד belongs to the last one, so the chain follows it or stops.
            val further = FURTHER_DIBBUR.findAll(if (sameDibbur) text else rest.orEmpty()).lastOrNull()
            previous = if (further == null) {
                match
            } else {
                val after = (if (sameDibbur) text else rest.orEmpty()).substring(further.range.last + 1)
                val dibbur = words(DIBBUR_END.split(after, 2)[0]).take(MAX_DIBBUR_WORDS).filter { it != "דה" }
                matchDibbur(dibbur, byCommentary.getValue(commentary)[amud].orEmpty())
                    ?.let { Match(line.lineIndex, commentary, it) }
            }
        }
        return matches
    }

    private fun amudOf(m: MatchResult): String? {
        val side = when {
            m.groupValues[2].isNotEmpty() -> m.groupValues[2].single()
            m.groupValues[3] == "א" || m.groupValues[4] == "א" -> '.'
            m.groupValues[3] == "ב" || m.groupValues[4] == "ב" -> ':'
            else -> return null
        }
        return dafKey(m.groupValues[1], side)
    }

    /** Whether any of [lines] carries a Talmud amud in its heRef (Tosafot/Rashi on a tractate). */
    fun hasAmudRefs(lines: List<CommentaryLine>): Boolean =
        lines.any { line -> line.heRef?.let { COMMENT_DAF.containsMatchIn(it) } == true }

    private val TRACTATE_COMMENTARY_TITLE = Regex("^.+ על (.+)$")

    /** The tractate an Otzaria `X על <tractate>` title comments on, or null. */
    fun tractateOf(title: String): String? = TRACTATE_COMMENTARY_TITLE.matchEntire(title)?.groupValues?.get(1)

    fun commentaryTitle(commentary: Commentary, tractate: String): String = when (commentary) {
        Commentary.TOSAFOT -> "תוספות על $tractate"
        Commentary.RASHI -> "רש\"י על $tractate"
    }
}
