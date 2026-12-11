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
 *   letters or more and is unique in the amud. A leading `מתני'`/`גמ'`/`ה"ג` label is read
 *   past on either side when the words as written do not match (אור הישר על בבא קמא 813,
 *   `רש"י ד"ה אין מגדלין בהמה דקה`, is Rashi's `מתני' אין מגדלין בהמה דקה`, not the
 *   two-word `אין מגדלין תרנגולין`). Two words are not enough when the three quoted words
 *   stand inside another comment's dibbur. A line that is only a label and a few words
 *   (`מתני' שילוח הקן:`) heads the comments after it and is never a target.
 * - `בא"ד` follows the paragraph right before it, and only when that paragraph was matched.
 * - A `בד"ה` paragraph whose dibbur opens a comment of the other commentary on the amud too is
 *   dropped when the words it quotes fit that other comment better: the words after the
 *   dibbur, and, for a dibbur closed by `כו'`, its own words against each comment's opening
 *   (אבן העוזר על עירובין 15, `בד"ה תאמר במבוי וא"ת היא גופא כו'` after a Rashi paragraph,
 *   quotes Tosafot's question, not Rashi's two-word `תאמר במבוי`).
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
    /** A label before the words of a dibbur: `מתני'` (also without the geresh), `גמ'`, `ה"ג`, `(מתני')`. */
    private val LEADING_LABEL = Regex("^\\(?(?:מתני'?|גמ'|ה\"ג|הכי גרסינן)\\)?[.:]?\\s+")
    /** A `מתני'`/`גמ'` label opening a comment line. */
    private val SECTION_LABEL = Regex("^\\(?(?:מתני'?|גמ')\\)?[.:]?\\s")
    /** A version note (`גרסינן`, `ה"ג`) is a comment even when it is short and has no body. */
    private val VERSION_NOTE = Regex("גרס|ה\"ג")
    /** Words after the label of a heading line such as `מתני' שילוח הקן:`. */
    private const val MAX_HEADING_WORDS = 4
    /** Words of a comment's opening compared with the words of a quoted dibbur. */
    private const val OPENING_WORDS = 12
    private const val MAX_DIBBUR_WORDS = 6
    private const val QUOTE_WORDS = 25

    private fun plain(content: String): String =
        content.replace(TAG, "").replace(POINTS, "").replace('״', '"').replace('׳', '\'').trim()

    private fun words(text: String): List<String> =
        text.replace(NON_WORD, " ").split(' ').filter { it.isNotEmpty() }
            .map { it.replace("\"", "").replace("'", "") }
            .filter { it.isNotEmpty() }

    /** [text] without the labels it opens with. */
    private fun unlabelled(text: String): String {
        var t = text.trim()
        repeat(3) { t = t.replaceFirst(LEADING_LABEL, "") }
        return t
    }

    /** A word without ו and י, so that plene and defective spellings meet. */
    private fun defective(word: String): String = word.replace("ו", "").replace("י", "")

    /** The words of a dibbur as written and with its leading labels read past. */
    internal class Dibbur(val words: List<String>, val bare: List<String>) {
        val labelled get() = words != bare
    }

    private fun dibburOf(text: String): Dibbur {
        fun read(t: String) = words(t).take(MAX_DIBBUR_WORDS).filter { it != "דה" }
        val written = read(text)
        return Dibbur(written, read(unlabelled(text)).ifEmpty { written })
    }

    /** A comment of the amud: its line and the words of its dibbur, as written and bare. */
    internal class Comment(val index: Int, val words: List<String>, val bare: List<String>)

    /** Which comment a dibbur opens, and whether its words were read past a label. */
    internal data class Found(val index: Int, val bare: Boolean)

    /** `ה.` / `ה:` keys of a commentary heRef or a `דף ה.` heading, quote marks dropped. */
    private fun dafKey(letters: String, side: Char): String =
        letters.replace("\"", "").replace("'", "") + side

    /** Comments of each amud, with the words of their dibbur. */
    private fun commentsByDaf(lines: List<CommentaryLine>): Map<String, List<Comment>> {
        val out = LinkedHashMap<String, MutableList<Comment>>()
        for (line in lines) {
            val ref = line.heRef ?: continue
            val daf = COMMENT_DAF.find(ref) ?: continue
            val token = daf.groupValues[1]
            val text = plain(line.content)
            val dash = SPACED_DASH.find(text)
            if (dash == null && isHeading(text)) continue
            val dibbur = if (dash != null && dash.range.first < 200) {
                text.substring(0, dash.range.first)
            } else {
                text.split(Regex("\\s+")).take(MAX_DIBBUR_WORDS).joinToString(" ")
            }
            val written = words(dibbur)
            out.getOrPut(dafKey(token.dropLast(1), token.last())) { mutableListOf() } +=
                Comment(line.lineIndex, written, words(unlabelled(dibbur)).ifEmpty { written })
        }
        return out
    }

    /**
     * A line that only names the Mishnah or Gemara it opens (`מתני' שילוח הקן:`, `מתני' כסוי
     * הדם:`): a label, a few words and no comment. The Acharon's dibbur names the comment
     * after it (איזהו מקומן על חולין 22837, `ד"ה שילוח הקן - וה"ה לבד ממתנות`, is Tosafot's
     * `לבד מראשית הגז`), so it is never a target. Called for lines without a ` - ` body.
     */
    private fun isHeading(text: String): Boolean =
        SECTION_LABEL.containsMatchIn(text) && !VERSION_NOTE.containsMatchIn(text) &&
            words(unlabelled(text)).size <= MAX_HEADING_WORDS

    private fun opens(comment: List<String>, dibbur: List<String>, size: Int): Boolean =
        comment.size >= size && comment.subList(0, size) == dibbur.subList(0, size)

    /**
     * The one comment whose dibbur opens with the first three words of [dibbur] (two when it
     * has fewer; one of four letters or more): first as written, then both sides with their
     * labels read past. Failing that, the one opening with its first two words, unless the
     * three words stand inside another comment's dibbur: that comment is then the one quoted,
     * behind an opening word not read past. [asWritten] keeps the dibbur's own label.
     */
    internal fun matchDibbur(dibbur: Dibbur, comments: List<Comment>, asWritten: Boolean = false): Found? {
        val other = if (asWritten) dibbur.words else dibbur.bare
        val readings = listOf(Triple(dibbur.words, false, Comment::words), Triple(other, true, Comment::bare))
        for ((d, bare, side) in readings) {
            if (d.isEmpty()) continue
            val size = minOf(d.size, 3)
            if (size < 2 && d[0].length < 4) continue
            val found = comments.filter { opens(side(it), d, size) }
            if (found.size == 1) return Found(found[0].index, bare)
            if (found.size > 1) return null
        }
        for ((d, bare, side) in readings) {
            if (d.size < 3) continue
            val found = comments.filter { opens(side(it), d, 2) }
            if (found.size > 1) return null
            val only = found.singleOrNull() ?: continue
            val inside = comments.any { c ->
                c.index != only.index && (1..c.words.size - 3).any { j -> c.words.subList(j, j + 3) == d.subList(0, 3) }
            }
            return if (inside) null else Found(only.index, bare)
        }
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
        val openingSets = HashMap<Pair<Commentary, Int>, Set<String>>()
        fun openingWords(kind: Commentary, index: Int): Set<String> = openingSets.getOrPut(kind to index) {
            words(plain(wordsOf.getValue(kind)[index].orEmpty())).take(OPENING_WORDS).map(::defective).toHashSet()
        }

        /**
         * A `בד"ה` paragraph names its commentary only through the last marker. When the
         * other commentary has the same dibbur on that amud too (Rashi and Tosafot often
         * open alike), the words the Acharon quotes must not fit the other comment better;
         * otherwise the paragraph is left unlinked rather than guessed. The quote is the
         * words after the dibbur and, when `כו'` closes the dibbur, its own words: they are
         * then a quote, compared with the opening words of each comment.
         */
        fun quotesTheOtherBetter(
            rest: String,
            dibbur: Dibbur,
            quoted: Boolean,
            kind: Commentary,
            found: Found,
            amud: String,
        ): Boolean {
            val other = if (kind == Commentary.TOSAFOT) Commentary.RASHI else Commentary.TOSAFOT
            // A dibbur matched with the label it is written with has no rival without it.
            val asWritten = !found.bare && dibbur.labelled
            val rival = matchDibbur(dibbur, byCommentary.getValue(other)[amud].orEmpty(), asWritten)?.index
                ?: return false
            val quote = words(rest).drop(dibbur.words.size).take(QUOTE_WORDS).filter { it.length > 2 }
            var mine = quote.count { it in commentWords(kind, found.index) }
            var theirs = quote.count { it in commentWords(other, rival) }
            if (quoted) {
                val own = dibbur.words.filter { it.length > 2 }.map(::defective)
                mine += own.count { it in openingWords(kind, found.index) }
                theirs += own.count { it in openingWords(other, rival) }
            }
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
                val segment = DIBBUR_END.split(rest.orEmpty(), 2)[0]
                val dibbur = dibburOf(segment)
                // Closed by כו' within MAX_DIBBUR_WORDS words: every word of it is quoted.
                val quoted = DIBBUR_END.find(rest.orEmpty())?.value.let { it != null && it != "." } &&
                    words(segment).size <= MAX_DIBBUR_WORDS
                matchDibbur(dibbur, byCommentary.getValue(commentary)[amud].orEmpty())
                    ?.takeUnless { found ->
                        inherited && quotesTheOtherBetter(rest.orEmpty(), dibbur, quoted, commentary, found, amud)
                    }
                    ?.let { Match(line.lineIndex, commentary, it.index) }
            }
            if (match != null) matches += match
            // A paragraph may go on to a further dibbur ("ד"ה X … הס"ד ואח"כ ד"ה Y"); a
            // following בא"ד belongs to the last one, so the chain follows it or stops.
            val further = FURTHER_DIBBUR.findAll(if (sameDibbur) text else rest.orEmpty()).lastOrNull()
            previous = if (further == null) {
                match
            } else {
                val after = (if (sameDibbur) text else rest.orEmpty()).substring(further.range.last + 1)
                matchDibbur(dibburOf(DIBBUR_END.split(after, 2)[0]), byCommentary.getValue(commentary)[amud].orEmpty())
                    ?.let { Match(line.lineIndex, commentary, it.index) }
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
