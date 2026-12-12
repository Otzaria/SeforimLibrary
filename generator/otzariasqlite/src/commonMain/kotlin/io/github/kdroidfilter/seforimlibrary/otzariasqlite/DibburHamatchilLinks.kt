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
 *   must open a comment of that amud: its dibbur, or a shorter dibbur and the first words of
 *   its body (ראש יוסף על ביצה 353, `ד"ה לוקה משום לא תעשה כל מלאכה`, is Rashi's `לוקה - משום
 *   (לא תעשה כל מלאכה)`, not `לוקה משום מבשל גיד`). One word is enough only when it has four
 *   letters or more. The comments opening so are gathered read as written and read past a
 *   leading `מתני'`/`גמ'`/`ה"ג` label on both sides, together: a comment opening alike without
 *   the label is no reason to pass over one with it (אור הישר על עבודה זרה 6, `תוד"ה לפני
 *   אידיהן. תני נמי להא מסכת …`, is Tosafot's `מתני' לפני אידיהן`, not `לפני אידיהן ג' ימים`).
 *   Only a label the Acharon writes himself, opening one comment, decides alone. Two words are
 *   not enough when the three quoted words stand inside another comment's dibbur, or open a
 *   comment of the amud before or after (שפת אמת על פסחים 108, `ד"ה ולד טומאה דרבנן` under
 *   `דף טו.`, is Tosafot's יד: `ולד טומאה דרבנן`, not טו.'s `ולד טומאה דאורייתא`).
 * - Of several comments opening alike, one is taken only on positive evidence, all of it
 *   pointing to it: it opens with all the words of the dibbur where the others open with
 *   fewer; for a quote closed by `הס"ד`, it ends with its last words (a last word cut short,
 *   `בשעת תרומ'`, ends a word it begins); it alone holds pairs of words the Acharon quotes in a
 *   row, two pairs, or one when he closes the quote himself (`הס"ד`, `הד"א`, `כצ"ל`, `עכ"ל`,
 *   `כו'.`), and the others none, or two pairs fewer. Each comment is read on with the lines
 *   its dibbur goes on into, up to the next comment opening alike: lines continuing it (no
 *   ` - ` of their own) and, when the Acharon reads it with the next dibbur (`הד"א`), that one
 *   (ברכת הזבח על זבחים 605, `ד"ה אין מחשבה כו' אלא מפתח האולם כו' יכול לבטלה … (הד"א)`, is
 *   Rashi's `אין מחשבה מועלת בחטאות הפנימיות` read with `אלא מפתח האולם ולפנים`, not the
 *   later `אין מחשבה מועלת - לר' שמעון … אלא מפתח היכל`). Words quoted after the dibbur that
 *   only another comment holds overrule an opening or an ending (but not in a correction,
 *   `כצ"ל`). Without such evidence the paragraph is left unlinked.
 * - A comment the Acharon's dibbur names is contested by comments that open with it once an
 *   abbreviation on either side is read out (`למ"ד`, `למאן דאמר`: איזהו מקומן על מנחות 10956,
 *   `ד"ה אלא למ"ד כספינה רוקדת`, is Rashi's `אלא למאן דאמר כספינה רוקדת`, not `אלא למ"ד כמין
 *   תיבה פרוצה`), or spelled but for ו and י alike or a letter apart (אור הישר על נדה 215,
 *   `תוד"ה למעוטי רוב דאיכא חזקה`, is Tosafot's `למעוטי רובא דאיכא חזקה בהדיה`, not the two
 *   words of `למעוטי רוב דרבי יהודה`). They never make a match. One of them is taken on the
 *   evidence above, the opening aside and the quote weighed up to twelve words and up to his own
 *   words (`. פי' …`, `, ע' …`); a word a letter apart needs two pairs or the closing words,
 *   and none is taken from a comment whose words the quote opens with. Without evidence the
 *   match stays, unless a contester holds quoted pairs and it none.
 * - The dibbur names the comment, but the quote proves it. Another comment of the amud (or the
 *   last of the amud before, the first of the amud after) holding the quote, up to his own words
 *   or his first sentence, clearly better refutes it, whatever few words it shares: a pair no
 *   other comment of the commentary has, the quote's first words, half of it and twice what the
 *   comment named holds (אור הישר על גיטין 514, `תוד"ה המפקיר עבדו. התם כיון דאין היורשין
 *   רשאין …`, is Tosafot's `כל המשחרר עבדו`). The paragraph moves there when that comment holds
 *   where the quote begins and no other comes close, or, others coming close, when it alone of
 *   them holds the quote's first words in a row (ברכת הזבח על זבחים 1348, `ד"ה והרי שחיטה כו' בה
 *   וחד דיבורא הוא`, is Rashi's `… יש בה וחד דיבורא הוא`, not the next `… וחד דיבורא הוא`);
 *   otherwise it is not linked, and being next to the comment named decides nothing. Comments of the
 *   amuds up to two before or after that open with the words of the dibbur matched are weighed with
 *   them: an Acharon goes back to an earlier amud (חמדת שלמה על יבמות 35, `ד"ה טעמא דכתב רחמנא ולתנא
 *   דבר"י נמי איצטריך כו' ועוד ס"ד דלא לידחי …` under `דף ו:`, is Tosafot's ה: `טעמא דכתב רחמנא את
 *   שבתותי תשמורו`, not ו:'s `… לא תבערו`); where the quote begins, an abbreviation he writes is read out
 *   as the comment spells it (`דבר"י`, `דבי רבי ישמעאל`). A quote opening
 *   in the comment named and going on in the next, a label he writes (`ה"ג`), a correction
 *   (`כצ"ל`) of words the comment holds, `הד"א` and a `הס"ד` on its last word keep it.
 *   Otherwise, when the comment holds neither two of the words quoted after the dibbur in a row
 *   nor two of them at all, and the comment next to it holds four in a row, the paragraph links
 *   to that one (איזהו מקומן על יומא 2759, `ד"ה תמיד קרב - והא כראב"י היא …`, quotes Rashi's
 *   `עצמו` after `מתני' תמיד קרב`). A dibbur read into its comment's body, or with the next one
 *   (`הד"א`), stays. The other commentary (below)
 *   is weighed against both lines together (איזהו מקומן על חולין 22340, `ד"ה סלקא דעתך - השתא
 *   דאתית להכי לא גרסינן`, is Rashi's line `השתא דאתית להכי לא גרסינן` after `סלקא דעתך`).
 * - A note in brackets after the first words is no part of the dibbur or the quote when a word of
 *   his own marks it (`כתבו`, `משמע`, `עי'`, `ע"ש` …): איזהו מקומן על נדה 4725, `ד"ה משום הכי -
 *   [הפתחי נדה והר"ש מדעסוי כתבו שהוא דיבור חדש, וכן משמע במהרש"א]. והתורה לא טהרתו לב"ה אלא ביומי
 *   וטבילה`, is the `ומשום הכי` inside Rashi's `קס"ד דפסקה`, not `משום הכי בעיא`. Other brackets may
 *   hold words he quotes or corrects, and are read.
 * - A line that is only a label and a few words (`מתני' שילוח הקן:`) heads the comments after
 *   it and is never a target.
 * - `בא"ד` follows the paragraph right before it, and only when that paragraph was matched.
 *   Its quote ends at its first `כו'.` (צאן קדשים על זבחים 416, `בא"ד מאהל מועד כו'. פי' אלא
 *   מסיני`: what follows is his own). It moves to a comment holding more of its quoted words in
 *   a row: one the chain went through, or the comment after it when that one continues it (no
 *   dibbur of its own, the same opening, or read with it: `הד"א`, or quoted in the paragraph
 *   that opened the chain; then also the one after that), or holds all its quoted words while
 *   this one holds none. Its comment must hold its quoted words: two of them, or two in a row,
 *   or one of one or two. When it holds none, and the comment after it (or one the chain went
 *   through) holds half of them, two at least, the paragraph links there: Sefaria parts a
 *   dibbur the Acharon reads as one (צאן קדשים על זבחים 3148, `בא"ד ויש בו ק"ק לחלק גבוה שני
 *   דברים` after `ד"ה מפני שהוא מין`, is Rashi's next line `ויש בו קדשי קדשים - לחלק גבוה ב'
 *   דברים`). Otherwise it quotes a text Sefaria does not have and is left unlinked (צאן קדשים על
 *   מנחות 1004-1005, `בא"ד ככר שאינה באה כו' הד"א`, after Rashi's `היינו - דאיצטריך …`).
 * - A `בד"ה` paragraph whose dibbur opens a comment of the other commentary on the amud too is
 *   dropped when the words it quotes fit that other comment better: the words after the
 *   dibbur, and, for a dibbur closed by `כו'`, its own words against each comment's opening
 *   (אבן העוזר על עירובין 15, `בד"ה תאמר במבוי וא"ת היא גופא כו'` after a Rashi paragraph,
 *   quotes Tosafot's question, not Rashi's two-word `תאמר במבוי`).
 * - Two shared quoted words are no proof for a `בא"ד` while another comment of the amud holds
 *   its quote (up to his own words): four words and half the quote in pairs, two more than the
 *   chain's comment and beginning where the quote begins (אור הישר על גיטין 161, `בא"ד וי"ל דלא
 *   תקינו מעמד שלשתן בכתובה …`, is Tosafot's `תנהו לפלוני במעמד ג' קנה`, not `גופא אמר רב
 *   הונא`, which only says `מעמד שלשתן`). It moves there when no third comes within two, the
 *   chain with it; otherwise it is not linked and the chain stops. A quote opening with more of
 *   the chain's comment, or closed by `הס"ד` on its last word, stays.
 * - A `בא"ד` is weighed on the amud where the chain's comment stands, not the Acharon's heading,
 *   and, when that comment is the last of its amud, against the next amud too: Sefaria prints a
 *   comment going on over the page as comments of the next amud (חק נתן על זבחים 952-957 quote
 *   Tosafot's `הא דרביה` and `הג"ה`, עט., after `ד"ה דלי שהוא מלא רוקין`, the end of עח:). A
 *   comment there with a dibbur of its own is taken on the proof above and a quoted pair no other
 *   comment of the commentary holds, never for want of a rival or as the next comment (two holding
 *   the quote alike leave it unlinked); a line continuing the chain's comment, or read with it, is
 *   followed as on the amud. Once the chain is on it, the next `בא"ד` is weighed on its amud.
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
    /** Pairs of quoted words that tell comments opening alike apart. */
    private const val MIN_PAIRS = 2
    private const val PAIR_MARGIN = 2
    private const val PAIR_WORD_LETTERS = 4
    /** Words that may close a dibbur after `כו'` on a line of their own (`ד"ה שבועת כו' אשם`). */
    private const val MAX_CLOSING_WORDS = 3
    /** Where the words an Acharon quotes end: `הס"ד`, `הד"א`, `עכ"ל`, `כצ"ל`, `ואח"כ ד"ה …`, `כו'.`. */
    private val QUOTE_END = Regex("ו?הס\"ד|ו?הד\"א|עכ\"ל|ו?כצ\"ל|ו?אח\"כ|ו?ב?ד\"ה|ו?כו'[.:]")
    /**
     * Where an Acharon's own words begin after what he quotes: his references (`…, ע' …`, `. עיין
     * …`) or his explanation (`. פי' …`, `. ר"ל …`, `. צ"ע …`).
     */
    private val OWN_WORDS = Regex("[.,:;]\\s*\\(?\\s*(?:ו?עיין|ו?עי'|ו?ע'|ו?ע\"ע|ו?עמש\"כ|ו?עיי\"ש|פי'|פירוש|ר\"ל|נ\"ב|ו?צ\"ע)(?![\u05D0-\u05EA])")
    /** `הד"א`: the Acharon reads the words he quotes as one dibbur with the one he names. */
    private const val ONE_DIBBUR = "הד\"א"
    private const val CORRECTION = "כצ\"ל"
    /** Ends that close what an Acharon quotes, so that one pair of quoted words is evidence. */
    private val BOUNDING_ENDS = setOf("הס\"ד", ONE_DIBBUR, "כצ\"ל", "עכ\"ל", "כו'.", "כו':")
    /** "and so on" marks between quoted words: they are no quoted words. */
    private val ETC = setOf("כו", "וכו", "וגו", "וגומר")
    /** Words after the dibbur searched for a quote of a neighbouring comment. */
    private const val NEIGHBOUR_QUOTE_WORDS = 12
    /** Quoted words in a row that place a quote in a neighbouring comment. */
    private const val NEIGHBOUR_RUN = 4
    /** Amuds before and after the heading searched for a comment opening alike that holds the quote. */
    private const val WIDER_AMUDS = 2

    /**
     * A note in brackets after the first words of a paragraph: the editor's or the Acharon's own words,
     * a reference or a report of what others write, not words he quotes (איזהו מקומן על נדה 4725, `ד"ה
     * משום הכי - [הפתחי נדה והר"ש מדעסוי כתבו שהוא דיבור חדש, וכן משמע במהרש"א]. והתורה לא טהרתו
     * לב"ה …`). It is known by a word of his own ([NOTE_WORD]: `כתבו`, `משמע`, `עי'`, `ע"ש`, …); a
     * bracket without one may hold a correction or words he adds to the quote, and is read.
     */
    private val BRACKET = Regex("\\[[^\\[\\]]*\\]")
    private val NOTE_WORD = Regex(
        "(?<![\u05D0-\u05EA])ו?(?:כתב|כתבו|משמע|נראה|עי'|עיין|עיי\"ש|ע\"ש|ע\"ע|הגיה|הגיהו|הביא|הביאו|הבאנו|נמחק|ב?דברינו)(?![\u05D0-\u05EA\"'])",
    )

    /** [rest], what follows a paragraph's marker, without the notes in brackets after its first word. */
    private fun withoutNotes(rest: String): String =
        if ('[' !in rest) rest
        else BRACKET.replace(rest) { m ->
            if (NOTE_WORD.containsMatchIn(m.value) && words(rest.substring(0, m.range.first)).isNotEmpty()) " " else m.value
        }

    private fun plain(content: String): String =
        content.replace(TAG, "").replace(POINTS, "").replace('״', '"').replace('׳', '\'').trim()

    /**
     * The Hebrew words of [text]: letters only, quote marks inside a word dropped (`ד"ה` is
     * `דה`), anything else a break between words.
     */
    private fun words(text: String): List<String> {
        val out = ArrayList<String>()
        val word = StringBuilder()
        for (ch in text) {
            when {
                ch in '\u05D0'..'\u05EA' -> word.append(ch)
                ch == '"' || ch == '\'' -> {}
                word.isNotEmpty() -> { out += word.toString(); word.setLength(0) }
            }
        }
        if (word.isNotEmpty()) out += word.toString()
        return out
    }

    /**
     * The words of [text] written as abbreviations, a `"` between their letters (`למ"ד`,
     * `וה"ה`), as [words] gives them (`למד`).
     */
    private fun abbreviations(text: String): Set<String> {
        var out: MutableSet<String>? = null
        val word = StringBuilder()
        var marked = false
        fun end() {
            if (marked && word.length >= 2) (out ?: HashSet<String>().also { out = it }) += word.toString()
            word.setLength(0)
            marked = false
        }
        for (ch in text) {
            when {
                ch in '\u05D0'..'\u05EA' -> word.append(ch)
                ch == '"' -> if (word.isNotEmpty()) marked = true
                ch == '\'' -> {}
                else -> end()
            }
        }
        end()
        return out ?: emptySet()
    }

    /**
     * How many words from [at] of [words] the abbreviation [abbr] stands for: a prefix of the
     * first (one or two letters: `למ"ד` is `למאן דאמר`) and the first letter of each of the
     * others (`וה"ה`, `והוא הדין`); 0 when it does not.
     */
    private fun shortens(abbr: String, words: List<String>, at: Int): Int {
        for (k in 2..abbr.length) {
            val lead = abbr.length - (k - 1)
            if (lead > 2 || at + k > words.size) continue
            if (!words[at].startsWith(abbr.substring(0, lead))) continue
            if ((1 until k).all { t -> words[at + t].first() == abbr[lead + t - 1] }) return k
        }
        return 0
    }

    /**
     * How many words of [d] [o] opens with, the words compared by [same]; an abbreviation on
     * either side ([dAbbr], [oAbbr]) stands for the words it shortens on the other (איזהו מקומן
     * על מנחות 10956, `ד"ה אלא למ"ד כספינה רוקדת`, is Rashi's `אלא למאן דאמר כספינה רוקדת`).
     * [exhausted]: whether all of [o] was read.
     */
    private class Reach(val words: Int, val exhausted: Boolean)

    private fun reach(
        d: List<String>,
        dAbbr: Set<String>,
        o: List<String>,
        oAbbr: Set<String>,
        same: (String, String) -> Boolean = { a, b -> a == b },
    ): Reach {
        var i = 0
        var j = 0
        while (i < d.size && j < o.size) {
            if (same(d[i], o[j])) { i++; j++; continue }
            val k = if (d[i] in dAbbr) shortens(d[i], o, j) else 0
            if (k > 0) { i++; j += k; continue }
            val m = if (o[j] in oAbbr) shortens(o[j], d, i) else 0
            if (m > 0) { i += m; j++; continue }
            break
        }
        return Reach(i, j == o.size)
    }

    /** Whether two words (in [form]) differ by one letter added, dropped or changed (`רוב`, `רובא`). */
    private fun nearly(a: String, b: String): Boolean {
        if (a == b || kotlin.math.abs(a.length - b.length) > 1) return false
        if (a.length == b.length) return a.indices.count { a[it] != b[it] } == 1
        val (short, long) = if (a.length < b.length) a to b else b to a
        val at = short.indices.firstOrNull { short[it] != long[it] } ?: return true
        return short.substring(at) == long.substring(at + 1)
    }

    /** [text] without the labels it opens with. */
    private fun unlabelled(text: String): String {
        var t = text.trim()
        repeat(3) { t = t.replaceFirst(LEADING_LABEL, "") }
        return t
    }

    /** A word without ו and י, so that plene and defective spellings meet. */
    private fun defective(word: String): String =
        if (word.indexOf('ו') < 0 && word.indexOf('י') < 0) word else word.filter { it != 'ו' && it != 'י' }

    /** [defective], with a closing ן read as ם (`מקדשין`, `מקדשים`) and ת as ה (`עולת`, `עולה`). */
    private fun form(word: String): String = defective(word).let {
        when {
            it.endsWith("ן") -> it.dropLast(1) + "ם"
            it.endsWith("ת") && it.length > 2 -> it.dropLast(1) + "ה"
            else -> it
        }
    }

    /** The words of a dibbur as written and with its leading labels read past. */
    internal class Dibbur(val words: List<String>, val bare: List<String>, val abbr: Set<String> = emptySet()) {
        val labelled get() = words != bare
    }

    private fun dibburOf(text: String): Dibbur {
        fun read(t: String) = words(t).take(MAX_DIBBUR_WORDS).filter { it != "דה" }
        val written = read(text)
        return Dibbur(written, read(unlabelled(text)).ifEmpty { written }, abbreviations(text))
    }

    /**
     * A comment of the amud: its line, the words of its dibbur as written and bare, the opening
     * words of the whole comment (dibbur and body) as written and bare, all its words past its
     * label in [form], and whether it continues the line before (no ` - ` after its first words).
     */
    internal class Comment(
        val index: Int,
        val words: List<String>,
        val bare: List<String>,
        val opening: List<String> = words,
        val openingBare: List<String> = bare,
        val text: List<String> = emptyList(),
        val continuation: Boolean = false,
        val abbr: Set<String> = emptySet(),
        /** [text] as written, a word for each of its words: what an abbreviation quoted is read out against. */
        val raw: List<String> = emptyList(),
    ) {
        val textSet: Set<String> by lazy { text.toHashSet() }
        /** The pairs of words standing in a row in [text]. */
        val pairs: Set<String> by lazy { text.zipWithNext { a, b -> "$a $b" }.toHashSet() }
    }

    /**
     * What an Acharon's paragraph quotes: its [words] in order, the dibbur's ([dibbur] of them)
     * first; whether they close the dibbur (up to `הס"ד`, or alone after a dibbur closed by
     * `כו'`: `ד"ה שבועת כו' אשם`); whether he closes the quote himself ([bounded]: `הס"ד`,
     * `הד"א`, `כצ"ל`, `עכ"ל`, `כו'.`); and whether it is a correction (`כצ"ל`).
     */
    internal class Quote(
        val words: List<String> = emptyList(),
        val closing: Boolean = false,
        val dibbur: Int = 0,
        val bounded: Boolean = false,
        val corrected: Boolean = false,
        val joined: Boolean = false,
        val clipped: Boolean = false,
        /** How many of [words] stand before his own words (`. פי' …`, `, ע' …`). */
        val own: Int = Int.MAX_VALUE,
    ) {
        /** The same quote, as though he had not closed it himself. */
        fun unbounded() = Quote(words, closing, dibbur, false, corrected, joined, clipped, own)
    }

    /**
     * Which comment a dibbur opens, whether its words were read past a label, and how many of
     * the dibbur's words (label included when read as written) the match consumed.
     */
    internal data class Found(val index: Int, val bare: Boolean, val size: Int = 0)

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
            val all = words(text)
            val body = words(unlabelled(text))
            out.getOrPut(dafKey(token.dropLast(1), token.last())) { mutableListOf() } += Comment(
                line.lineIndex,
                written,
                words(unlabelled(dibbur)).ifEmpty { written },
                all.take(OPENING_WORDS),
                body.take(OPENING_WORDS).ifEmpty { all.take(OPENING_WORDS) },
                body.map(::form),
                dash == null,
                abbreviations(text),
                body,
            )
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

    private fun opens(comment: List<String>, dibbur: List<String>, size: Int, cAbbr: Set<String> = emptySet(), dAbbr: Set<String> = emptySet()): Boolean =
        reach(dibbur, dAbbr, comment, cAbbr).words >= size

    /**
     * Whether [c] opens with the first [size] words of [d]: its dibbur, or, when its dibbur is
     * shorter, its dibbur and the words of its body after it (ראש יוסף על ביצה 353, `ד"ה לוקה
     * משום לא תעשה כל מלאכה`, is Rashi's `לוקה - משום (לא תעשה כל מלאכה)`).
     */
    private fun opens(c: Comment, d: List<String>, dAbbr: Set<String>, size: Int, bare: Boolean, abbr: Boolean = true): Boolean {
        val dibbur = if (bare) c.bare else c.words
        val cAbbr = if (abbr) c.abbr else emptySet()
        val opening = if (bare) c.openingBare else c.opening
        if (dibbur.size < size) return opens(opening, d, size, cAbbr, dAbbr)
        val r = reach(d, dAbbr, dibbur, cAbbr)
        // An abbreviation may take the dibbur's words past the comment's own: its body goes on.
        return r.words >= size || r.exhausted && (cAbbr.isNotEmpty() || dAbbr.isNotEmpty()) && opens(opening, d, size, cAbbr, dAbbr)
    }

    /**
     * Whether [c] opens with the first [n] words of [d] spelled otherwise ([apart]): אור הישר על
     * נדה 215, `תוד"ה למעוטי רוב דאיכא חזקה`, is Tosafot's `למעוטי רובא דאיכא חזקה בהדיה`.
     */
    private fun opensNearly(c: Comment, d: List<String>, bare: Boolean, n: Int = 3): Boolean = apart(c, d, bare, n) >= 0

    /**
     * How many of the first [n] words of [d] [c] opens with spelled otherwise: none but for ו and
     * י (`כשירין`, `כשרין`), or one a letter apart; -1 when it opens otherwise.
     */
    private fun apart(c: Comment, d: List<String>, bare: Boolean, n: Int = 3): Int {
        if (n < 2 || d.size < n) return -1
        val own = (if (bare) c.bare else c.words).let { if (it.size >= n) it else if (bare) c.openingBare else c.opening }
        if (own.size < n) return -1
        val differ = (0 until n).filter { form(own[it]) != form(d[it]) }
        return when {
            differ.isEmpty() -> 0
            differ.size == 1 && own[differ[0]].length >= 3 && d[differ[0]].length >= 3 && nearly(form(own[differ[0]]), form(d[differ[0]])) -> 1
            else -> -1
        }
    }

    /**
     * Where what [rest] quotes ends; a `כו'.` closing the dibbur itself (`ד"ה X וכו'. Y וכו'.`)
     * is no end of the quote. A `בא"ד` paragraph names no dibbur ([dibbur] false): its first
     * `כו'.` ends the quote (צאן קדשים על זבחים 416, `בא"ד מאהל מועד כו'. פי' אלא מסיני …`).
     */
    private fun quoteEnd(rest: String, dibbur: Boolean = true): MatchResult? {
        val segment = DIBBUR_END.find(rest)?.takeIf { dibbur }
        // A segment longer than a dibbur goes on with quoted words: its `כו'.` ends them.
        val dibburEnd = segment?.range?.first?.takeIf { words(rest.substring(0, it)).size <= MAX_DIBBUR_WORDS } ?: -1
        return QUOTE_END.findAll(rest).firstOrNull { m -> !(m.value.endsWith(".") || m.value.endsWith(":")) || m.range.first > dibburEnd }
    }

    /** [rest] up to the end of what it quotes. */
    private fun quoteOf(rest: String, dibbur: Boolean = true): String {
        val quote = quoteEnd(rest, dibbur)?.let { rest.substring(0, it.range.first) } ?: rest
        // `ד"ה X - quoted words - his own words`: the second dash closes the quote.
        val second = SPACED_DASH.findAll(quote).drop(1).firstOrNull() ?: return quote
        return quote.substring(0, second.range.first)
    }

    /** For each comment (read on with its span), the pairs of words quoted in a row that it alone of them holds. */
    private fun quotedPairCounts(byIndex: List<Pair<Found, Comment>>, quote: Quote, from: Int): List<Int> {
        // Two short words in a row (`אין בו`) are no evidence.
        val pairs = quote.words.drop(from).zipWithNext()
            .filter { (a, b) -> a !in ETC && b !in ETC && maxOf(a.length, b.length) >= PAIR_WORD_LETTERS }.distinct()
        return byIndex.map { (_, c) ->
            pairs.count { p -> holdsPair(c, p) && byIndex.none { (_, o) -> o !== c && holdsPair(o, p) } }
        }
    }

    /**
     * [c] read on with the lines the dibbur goes on into: the lines after it that continue it
     * (no ` - ` of their own), and, when the Acharon reads the dibbur with the next one (`הד"א`),
     * that one too (ברכת הזבח על זבחים 605, `ד"ה אין מחשבה כו' אלא מפתח האולם כו' יכול לבטלה …
     * (הד"א)`, quotes Rashi's `אלא מפתח האולם` after `אין מחשבה מועלת בחטאות הפנימיות`). It
     * stops before another comment opening alike ([rivals]): that one is a dibbur of its own.
     */
    private fun spanOf(c: Comment, comments: List<Comment>, joined: Boolean, rivals: Set<Int>): List<Comment> {
        val at = comments.indexOfFirst { it.index == c.index }
        if (at < 0) return listOf(c)
        val span = mutableListOf(c)
        var next = at + 1
        var join = joined
        while (next < comments.size) {
            val n = comments[next]
            if (n.index in rivals || !n.continuation && !join) break
            if (!n.continuation) join = false
            span += n
            next++
        }
        return span
    }

    /** [span] as one comment: the first one's dibbur and opening, the text of all of them. */
    private fun joinedComment(span: List<Comment>): Comment = span.first().let { c ->
        if (span.size == 1) c else Comment(c.index, c.words, c.bare, c.opening, c.openingBare, span.flatMap { it.text }, c.continuation, c.abbr, span.flatMap { it.raw })
    }

    /** Whether [c] holds the two quoted words of [pair] in a row. */
    private fun holdsPair(c: Comment, pair: Pair<String, String>): Boolean {
        val (a, b) = form(pair.first) to form(pair.second)
        return (0 until c.text.size - 1).any { j -> c.text[j] == a && c.text[j + 1] == b }
    }

    /** The longest run of consecutive [quote] words standing consecutively in [text]. */
    private fun longestRun(quote: List<String>, text: List<String>): Int {
        if (quote.isEmpty() || text.isEmpty()) return 0
        var best = 0
        var prev = IntArray(text.size + 1)
        var cur = IntArray(text.size + 1)
        for (q in quote) {
            for (j in text.indices) {
                cur[j + 1] = if (text[j] == q) prev[j] + 1 else 0
                if (cur[j + 1] > best) best = cur[j + 1]
            }
            val t = prev; prev = cur; cur = t
        }
        return best
    }

    /**
     * The one of several comments opening alike that the Acharon means, or null: the one all
     * the evidence points to, of [longestOpening] (קובץ שיטות קמאי על תמורה 61, `לא שאדם רשאי
     * דיעבד` is `גמ' לא שאדם רשאי דיעבד`, not `לא שאדם רשאי להמיר`), [closingWords] and
     * [quotedPairs] (אור הישר על עבודה זרה 6, `תוד"ה לפני אידיהן. תני נמי להא מסכת …`, is
     * Tosafot's `מתני' לפני אידיהן`, not `לפני אידיהן ג' ימים`). Without evidence, none.
     */
    private fun decide(
        found: List<Found>,
        comments: List<Comment>,
        readings: List<Pair<List<String>, Boolean>>,
        quote: Quote,
        dAbbr: Set<String> = emptySet(),
        byOpening: Boolean = true,
    ): Found? {
        if (found.size == 1) return found.single()
        val rivals = found.map { it.index }.toSet()
        val spans = found.map { f -> spanOf(comments.first { it.index == f.index }, comments, quote.joined, rivals) }
        val byIndex = found.mapIndexed { n, f -> f to joinedComment(spans[n]) }
        val opening = if (byOpening) longestOpening(byIndex, readings, dAbbr) else null
        val ending = closingWords(byIndex, quote, spans)
        // Words quoted in a row after the dibbur that only another comment holds, the opening or
        // ending one holding none: the paragraph is not decided (קובץ שיטות קמאי על בכורות 652).
        val held = quotedPairCounts(byIndex, quote, quote.dibbur)
        fun opposed(f: Found) = held[byIndex.indexOfFirst { it.first === f }] == 0 &&
            byIndex.indices.any { byIndex[it].first !== f && held[it] > 0 }
        // A correction (`כצ"ל`) quotes words its comment lacks: they oppose nothing.
        if (!quote.corrected && listOfNotNull(opening, ending).any(::opposed)) return null
        val winners = listOfNotNull(opening, ending, quotedPairs(byIndex, quote)).distinctBy { it.index }
        return winners.singleOrNull()
    }

    /**
     * [found] told apart by [decide], contested by [rivals] that open with the dibbur only once an
     * abbreviation is read out or a word is spelled a letter apart: a rival is taken on the
     * evidence [decide] weighs; without it, what [found] alone gives stays, unless a rival holds
     * pairs of words quoted in a row and it none (not in a correction, `כצ"ל`), or a rival a letter
     * apart that the quote favours holds more of its start: then none.
     */
    private fun contest(
        found: List<Found>,
        rivals: List<Found>,
        comments: List<Comment>,
        readings: List<Pair<List<String>, Boolean>>,
        quote: Quote,
        dAbbr: Set<String>,
        loose: Set<Int> = emptySet(),
    ): Found? {
        if (rivals.isEmpty()) return decide(found, comments, readings, quote, dAbbr)
        // Weighed by the words right after the dibbur: further on he speaks for himself (תפארת יעקב
        // על גיטין 2329, `בד"ה אין נפרעין מנכסי יתומים … צ"ע דהא בדיבור שלפני זה …`).
        val near = Quote(
            quote.words.take(minOf(quote.dibbur + NEIGHBOUR_QUOTE_WORDS, maxOf(quote.own, quote.dibbur))), quote.closing, quote.dibbur,
            quote.bounded, quote.corrected, quote.joined, quote.clipped,
        )
        // How many of the words after the dibbur [f] holds in a row from the first.
        val after = near.words.drop(near.dibbur).dropWhile { it in ETC }.map { if (it in ETC) "" else form(it) }
        fun leading(f: Found): Int {
            val text = comments.first { it.index == f.index }.text
            var n = 0
            while (n < after.size && after[n].isNotEmpty() && longestRun(after.subList(0, n + 1), text) == n + 1) n++
            return if (n >= 2) n else 0
        }
        val anchored = found.maxOf { leading(it) }
        // They open alike but for the spelling or an abbreviation: the opening tells them not apart.
        decide(found + rivals, comments, readings, near, dAbbr, byOpening = false)
            // A rival a letter apart is taken on two pairs of quoted words, or on the closing words.
            ?.let { w ->
                if (w.index !in loose) w
                else decide(found + rivals, comments, readings, near.unbounded(), dAbbr, byOpening = false)
                    // Short of that, a rival holding more of the quote's start than the comment named
                    // leaves the paragraph unlinked: the named one is not restored, not even by a
                    // correction (צאן קדשים על זבחים 1152, `רש"י ד"ה יחזור הכשר כו' ובפרק ראשון שנינו כו'
                    // כצ"ל`, quotes Rashi's `יחזיר לכשר - … ובפרק [ראשון] … שנינן`, not `יחזור הכשר ויקבל`).
                    ?: if (leading(w) > anchored) return null else null
            }
            // Not when the quote opens with more words of the comment the dibbur names (צאן קדשים על
            // מנחות 3418, `ד"ה ופטר חמור כו' טומאת נבילת ל"א …`, ends Rashi's `ופטר חמור` and moves
            // the next line's `ל"א` into it).
            ?.takeUnless { w -> found.none { it.index == w.index } && leading(w) < anchored }
            ?.let { return it }
        val kept = decide(found, comments, readings, quote, dAbbr) ?: return null
        if (quote.corrected) return kept
        val byIndex = (listOf(kept) + rivals).map { f -> f to comments.first { it.index == f.index } }
        val held = quotedPairCounts(byIndex, near, minOf(kept.size, rivals.minOf { it.size }))
        val least = if (quote.bounded) 1 else MIN_PAIRS
        return kept.takeUnless { held[0] == 0 && held.indices.drop(1).any { held[it] >= if (byIndex[it].first.index in loose) MIN_PAIRS else least } }
    }

    /**
     * The one comment opening with all the dibbur's words, its own dibbur and body, when the
     * others open with fewer (אור הישר על חולין 3853, `אם יש בה בנ"ט באותה חתיכה`, is not
     * `… באותה קדרה`, which only goes on one word further).
     */
    private fun longestOpening(byIndex: List<Pair<Found, Comment>>, readings: List<Pair<List<String>, Boolean>>, dAbbr: Set<String>): Found? {
        fun longest(shortened: Boolean): Found? {
            val reach = byIndex.map { (_, c) ->
                readings.maxOf { (d, bare) ->
                    val o = if (bare) c.openingBare else c.opening
                    val n = if (shortened) reach(d, dAbbr, o, c.abbr) { a, b -> form(a) == form(b) }.words else reach(d, emptySet(), o, emptySet()) { a, b -> form(a) == form(b) }.words
                    if (n == d.size) n else 0
                }
            }
            val longest = reach.max()
            return if (longest > 0 && reach.count { it == longest } == 1) byIndex[reach.indexOf(longest)].first else null
        }
        // An opening that only an abbreviation read out makes the longest is no evidence (יד דוד על
        // שבת 2175, `תוס' ד"ה והא אמר ר' יוחנן`, between `והא א"ר יוחנן …` and `והא אמר רבי יוחנן …`).
        val literal = longest(shortened = false)
        return literal.takeIf { dAbbr.isEmpty() && byIndex.all { it.second.abbr.isEmpty() } || it?.index == longest(shortened = true)?.index }
    }

    /**
     * For a quote closing the dibbur (`… כו' W הס"ד`), the one comment that ends with the words
     * after its last `כו'` (two at most), itself or a line of its [spans] (ברכת הזבח על מנחות
     * 4105, `ד"ה מתנדבין כו' ולא שמן הס"ד והד"א`, is Rashi's `מתנדבין שמן` read with `מה מצינו
     * כו' - … ולא שמן`).
     */
    private fun closingWords(byIndex: List<Pair<Found, Comment>>, quote: Quote, spans: List<List<Comment>>): Found? {
        if (!quote.closing) return null
        val tail = quote.words.takeLastWhile { it !in ETC }.takeLast(2).map(::form)
        if (tail.isEmpty()) return null
        // A last word he cuts short (`בשעת תרומ'`) ends a word of the comment that it begins.
        fun ends(text: List<String>) = text.size >= tail.size && text.takeLast(tail.size).let { end ->
            end.dropLast(1) == tail.dropLast(1) &&
                if (quote.clipped && tail.last().length >= 3) end.last().startsWith(tail.last()) else end.last() == tail.last()
        }
        return byIndex.indices.filter { n -> spans[n].any { c -> ends(c.text) } }
            .singleOrNull()?.let { byIndex[it].first }
    }

    /**
     * The one comment holding [MIN_PAIRS] or more pairs of words the Acharon quotes in a row that
     * no other of them holds (one when he closes the quote himself), the others holding none or
     * [PAIR_MARGIN] fewer.
     */
    private fun quotedPairs(byIndex: List<Pair<Found, Comment>>, quote: Quote): Found? {
        // From the words after those all of them open with.
        val evidence = quotedPairCounts(byIndex, quote, byIndex.minOf { it.first.size })
        val holders = evidence.indices.filter { evidence[it] > 0 }
        val least = if (quote.bounded) 1 else MIN_PAIRS
        val most = evidence.max()
        val winner = evidence.indexOf(most)
        // Others holding pairs too: the winner must hold [PAIR_MARGIN] more than each of them.
        return winner.takeIf { most >= least && holders.all { it == winner || evidence[it] + PAIR_MARGIN <= most } }
            ?.let { byIndex[it].first }
    }

    /**
     * The comment that [dibbur] opens with its first three words (two when it has fewer; one of
     * four letters or more), as written and with the labels of both sides read past together;
     * failing that, with its first two words, unless the three words stand inside another
     * comment's dibbur: that comment is then the one quoted, behind an opening word not read
     * past. Several comments are told apart by [decide] with the [quote], or, unless [decided],
     * not at all. [asWritten] keeps the dibbur's own label.
     */
    internal fun matchDibbur(
        dibbur: Dibbur,
        comments: List<Comment>,
        asWritten: Boolean = false,
        quote: Quote = Quote(),
        decided: Boolean = true,
        beyond: () -> List<Comment> = { emptyList() },
    ): Found? {
        val other = if (asWritten) dibbur.words else dibbur.bare
        val readings = listOf(dibbur.words to false, other to true)
        fun opening(abbr: Boolean) = readings.map { (d, bare) ->
            val size = minOf(d.size, 3)
            if (d.isEmpty() || size < 2 && d[0].length < 4) emptyList()
            else comments.filter { opens(it, d, if (abbr) dibbur.abbr else emptySet(), size, bare, abbr) }.map { Found(it.index, bare, size) }
        }
        val exact = opening(abbr = false)
        // Comments opening with the dibbur once an abbreviation on either side stands for the
        // words it shortens (`למ"ד`, `למאן דאמר`): they contest a match, never make one.
        val shortened by lazy {
            (opening(abbr = true).flatten() + readings.flatMap { (d, bare) -> comments.filter { opensNearly(it, d, bare, minOf(d.size, 3)) }.map { Found(it.index, bare, minOf(d.size, 3)) } })
                .distinctBy { it.index }.filter { s -> (exact[0] + exact[1]).none { it.index == s.index } }
        }
        // A label the Acharon writes and the comment opens with names that comment.
        if (dibbur.labelled && !asWritten && exact[0].size == 1) return exact[0].single()
        val all = (exact[0] + exact[1]).distinctBy { it.index }
        // Rivals a letter apart, and not by an abbreviation: another word perhaps (`בימי`, `ביום`).
        fun loose(rivals: List<Found>): Set<Int> = rivals.filter { r ->
            val c = comments.first { it.index == r.index }
            readings.any { (d, bare) -> apart(c, d, bare, minOf(d.size, 3)) == 1 || apart(c, d, bare) == 1 } &&
                readings.none { (d, bare) -> apart(c, d, bare, minOf(d.size, 3)) == 0 || opens(c, d, dibbur.abbr, minOf(d.size, 3), bare) }
        }.map { it.index }.toSet()
        if (all.isNotEmpty()) return if (decided) contest(all, shortened, comments, readings, quote, dibbur.abbr, loose(shortened)) else all.singleOrNull()
        val two = readings.map { (d, bare) ->
            if (d.size < 3) emptyList()
            else comments.filter { opens(if (bare) it.bare else it.words, d, 2) }.map { Found(it.index, bare, 2) }
        }
        val fallback = (two[0] + two[1]).distinctBy { it.index }
        if (fallback.isEmpty()) return null
        val d = (if (two[0].isNotEmpty()) readings[0] else readings[1]).first
        val inside = comments.any { c ->
            fallback.none { it.index == c.index } &&
                (1..c.words.size - 3).any { j -> c.words.subList(j, j + 3) == d.subList(0, 3) }
        }
        if (inside) return null
        // Nor while a comment of the amud before or after ([beyond]) opens with the three: that one
        // is the comment named (שפת אמת על פסחים 108, `בתוס' ד"ה ולד טומאה דרבנן פי' הקונט' …` under
        // `דף טו.`, is Tosafot's `ולד טומאה דרבנן`, יד:, not טו.'s `ולד טומאה דאורייתא`).
        if (beyond().any { c -> readings.any { (r, bare) -> r.size >= 3 && opens(c, r, emptySet(), 3, bare, abbr = false) } }) return null
        if (!decided) return fallback.singleOrNull()
        // Two words are no proof while another comment opens with three of the dibbur's words, one
        // spelled a letter apart: the quote decides between them, or nothing does.
        val nearly = readings.flatMap { (d, bare) -> comments.filter { opensNearly(it, d, bare) }.map { Found(it.index, bare, 3) } }
        val twoShortened = readings.flatMap { (d, bare) ->
            if (d.size < 3) emptyList() else comments.filter { opens(if (bare) it.bare else it.words, d, 2, it.abbr, dibbur.abbr) }.map { Found(it.index, bare, 2) }
        }
        val rivals = (nearly + shortened + twoShortened).distinctBy { it.index }.filter { n -> fallback.none { it.index == n.index } }
        return contest(fallback, rivals, comments, readings, quote, dibbur.abbr, loose(rivals))
    }

    /**
     * What a paragraph quotes after its dibbur, for [placeOfQuote]: its words ([after]), how many
     * of them stand before his own words or the end of his first sentence ([bound]: `, ע' …`,
     * `. פי' …`, `כו'. ור"ל …`), whether `הס"ד` closes it ([closed]), whether it is a correction
     * ([corrected], `כצ"ל`), whether he reads the dibbur with the next ([joined], `הד"א`) and the
     * words he writes as abbreviations ([abbr], `דבר"י`).
     */
    private class Said(
        val after: List<String>,
        val bound: Int = Int.MAX_VALUE,
        val closed: Boolean = false,
        val corrected: Boolean = false,
        val joined: Boolean = false,
        val abbr: Set<String> = emptySet(),
    )

    /**
     * [found], another comment of the amud holding what the Acharon quotes after the dibbur
     * ([said]), or null when one does and none can be told to be the comment he means.
     *
     * First the quote is weighed against the whole amud ([refuted]), with the last comment of the
     * amud before and the first of the amud after ([around]): two quoted words, or two generic
     * ones (`התם`, `משום`), do not keep [found] while another comment holds the quote clearly
     * better (אור הישר על גיטין 514, `תוד"ה המפקיר עבדו. התם כיון דאין היורשין רשאין להשתעבד בה
     * משום מצוה …`, is Tosafot's `כל המשחרר עבדו`, not `המפקיר עבדו`, which has `התם` and `משום`;
     * בית אהרן על גיטין 425, `ד"ה לשום עבד ישתעבד לרבו ראשון דשני לא קנה דמידע ידע`, is Rashi's
     * `ישתעבד לרבו ראשון`, two lines past `לשום עבד אמאי ישתעבד`). A label the Acharon writes and
     * the comment opens with ([named], `ה"ג כלי שרת`) names it: what follows is the version.
     *
     * Then, as before, the comment next to it that holds the words when [found] does not:
     * איזהו מקומן על יומא 2759, `ד"ה תמיד קרב - והא כראב"י היא דלית ליה חד להעלות מכבש למזבח`,
     * quotes Rashi's `עצמו`, the comment after `מתני' תמיד קרב`. The neighbour must hold
     * [NEIGHBOUR_RUN] quoted words in a row, and [found] not [holdsQuote]. With no such
     * neighbour, the one comment of the amud, or of the amud before or after ([adjacent]), whose
     * opening holds the dibbur's words and that holds them so: a comment quoting the dibbur in its
     * body (צאן קדשים על מנחות 1772, `ד"ה סימנא בעלמא כו' דביום חינוך הוו בה ששה מבוקרים`, is
     * Rashi's `ה"ג תנא בעלמא קאי - סימנא בעלמא נקט …`, not `סימנא בעלמא - שלא תטעה בגירסא`), or
     * Tosafot's comment printed on the amud before the Acharon's heading (ברכת הזבח על זבחים 3650,
     * `תוס' ד"ה חטאת העוף כו' הא לא משמע מבנין אב` under `דף צ:`, is Tosafot's צ. `חטאת העוף
     * לעולת בהמה`, not צ: `חטאת העוף ועולת בהמה`). A comment the amud refutes is not kept for
     * want of another.
     */
    private fun placeOfQuote(
        found: Found,
        said: Said,
        comments: List<Comment>,
        dibbur: Dibbur,
        adjacent: List<Comment>,
        around: List<Comment>,
        named: Boolean,
        wider: () -> List<Comment> = { emptyList() },
        holders: (String) -> Int,
    ): Found? {
        val after = said.after
        val at = comments.indexOfFirst { it.index == found.index }
        val quote = after.take(NEIGHBOUR_QUOTE_WORDS).map { if (it in ETC) "" else form(it) }
        if (at < 0 || quote.count { it.isNotEmpty() } < NEIGHBOUR_RUN) return found
        // Weighed with the comments of the amuds about it that open with the same words ([wider]).
        val refuted = if (named) null else refuted(around.indexOfFirst { it.index == found.index }, said, around + wider(), holders, around.size)
        refuted?.index?.let { return Found(it, found.bare, found.size) }
        // Others hold the quote as well as one another: being next to the comment named tells
        // none of them apart.
        if (refuted?.ambiguous == true) return null
        // Refuted, it is not kept for want of a comment to move to.
        val kept = found.takeIf { refuted == null }
        if (kept != null && holdsQuote(comments[at], after, quote)) return found
        val near = listOfNotNull(comments.getOrNull(at - 1), comments.getOrNull(at + 1))
            .filter { longestRun(quote, it.text) >= NEIGHBOUR_RUN }
        if (near.isNotEmpty()) return near.singleOrNull()?.let { Found(it.index, found.bare, found.size) } ?: kept
        val written = (if (found.bare) dibbur.bare else dibbur.words).take(found.size)
        val d = written.map(::form)
        // Its dibbur's words stand in its opening: a comment that quotes them (`ה"ג תנא בעלמא קאי -
        // סימנא בעלמא נקט`), or Tosafot's comment on the amud before.
        fun names(c: Comment): Boolean {
            val opening = (if (found.bare) c.openingBare else c.opening).map(::form)
            return if (d.size >= 2) longestRun(d, opening) == d.size else d.size == 1 && written[0].length >= 4 && opening.firstOrNull() == d[0]
        }
        val there = (comments.filterIndexed { n, _ -> n !in at - 1..at + 1 } + adjacent)
            .filter { names(it) && longestRun(quote, it.text) >= NEIGHBOUR_RUN }
        return there.singleOrNull()?.let { Found(it.index, found.bare, found.size) } ?: kept
    }

    /**
     * Whether another comment of [comments] holds what a paragraph naming the comment at [at]
     * quotes ([said], up to his own words) so much better that the paragraph cannot mean it:
     * null when it does not; the comment holding it when it is plain which one; otherwise
     * [Followed.contradicted], and the paragraph is not linked.
     *
     * The comment named is read with the lines continuing it (no ` - ` of their own), and with
     * the next dibbur when he reads the two as one (`הד"א`). Another comment refutes it when it
     * holds, in pairs of words quoted in a row, [NEIGHBOUR_RUN] words at least, half the quote
     * (or opens with [NEIGHBOUR_RUN] of its words), [PAIR_MARGIN] more than the comment named and
     * twice as many; holds the first words of the quote, or of a part of it after a `כו'`; and
     * holds a quoted pair no other comment of the commentary holds (אור הישר על סנהדרין 734, `ד"ה
     * בני קטורה אותם ששה לבדם ולא זרעם`, is Rashi's `לרבות בני קטורה`, not `בני קטורה - אותן ששה
     * …`; איזהו מקומן על שבת 9923, `דרוק לאו בר אכילה הוא אלא בליעה`, is `ואביי`, not `דסבור
     * שומן`, which has `לא` and `הא` once `לאו` and `הוא` are written defectively). Words common
     * in the commentary prove nothing (קובץ שיטות קמאי על מנחות 5889, `תוד"ה אימא עון יוצא. תימה
     * אמאי לא פריך מעון זר …`, stays with `אימא עון יוצא` against `וא"ת ואמאי לא פריך מעון טריפה`).
     *
     * The comment named stays when the quote opens with more of its words than of the other's, or
     * opens in it and goes on in the other (אור הישר על יבמות 928, `ד"ה והא רבה הוא דאמר בפ'
     * בתרא כל בדאורייתא …`, reads Rashi's `והא רבה הוא דאמר - בפרק בתרא` on into the next line);
     * when `הס"ד` closes the quote on its last word; and, in a correction (`כצ"ל`), when it holds
     * the quoted words [holdsQuote] asks for: he corrects it (קרן אורה על נזיר 287).
     *
     * The paragraph moves to the other comment when that one holds the first words of the quote
     * and no third comment comes within [PAIR_MARGIN] of it (ברכת הזבח על זבחים 2070, `ד"ה לכפר
     * כו' לדבר אחר כקדשים אלא כחולין כו' כצ"ל`, is Rashi's `למעוטי מנותר`, which says it; ברכת
     * הזבח על מעילה 253, `ד"ה אלא מעתה כו' וא"כ דקרא יתירא הוא …`, Tosafot's `והא תניא מסלתה`,
     * the first comment on the next amud). Otherwise it is not linked (ברכת הזבח על מנחות 2032,
     * `ד"ה מתיב ר' זירא כו' ל"א פי' הקונטרס כו' ומיהו קשיא הכא …`, quotes Tosafot's `ת"ל וערך
     * עליה העולה` after its first words).
     */
    private fun refuted(at: Int, said: Said, comments: List<Comment>, holders: (String) -> Int, edge: Int = comments.size): Followed? {
        val words = said.after.take(minOf(said.bound, NEIGHBOUR_QUOTE_WORDS))
        val quote = words.map { if (it in ETC) "" else form(it) }
        if (at < 0 || quote.count { it.isNotEmpty() } < NEIGHBOUR_RUN) return null
        // The comment named goes on in the lines after it up to [edge]: those after are other amuds'.
        var end = at + 1
        while (end < edge && comments[end].continuation) end++
        if (said.joined && end < edge) {
            end++
            while (end < edge && comments[end].continuation) end++
        }
        val here = joinedComment(comments.subList(at, end))
        if (said.corrected && holdsQuote(here, words, quote)) return null
        val last = words.lastOrNull { it !in ETC }?.let(::form)
        if (said.closed && last != null && here.text.lastOrNull() == last) return null
        val mine = coverage(quote, here)
        val scored = comments.indices.filter { it !in at until end }.map { it to coverage(quote, comments[it]) }
            .sortedByDescending { it.second }
        val (best, most) = scored.firstOrNull() ?: return null
        val rival = comments[best]
        fun opensQuote(c: Comment): Int {
            val q = quote.dropWhile { it.isEmpty() }
            var n = 0
            while (n < q.size && q[n].isNotEmpty() && longestRun(q.subList(0, n + 1), c.text) == n + 1) n++
            return if (n >= 2) n else 0
        }
        // A short quote is too weak to move the link, but three opening words held only
        // by a same-head rival are enough to abstain when the named comment holds no pair.
        if (most == 3 && mine == 0 && opensQuote(rival) >= 3 &&
            here.bare.size >= 2 && rival.bare.size >= 2 &&
            here.bare.take(2).map(::form) == rival.bare.take(2).map(::form) &&
            scored.drop(1).none { it.second >= 3 }
        ) return Followed(null, contradicted = true)
        if (most < NEIGHBOUR_RUN || most < maxOf(mine + PAIR_MARGIN, 2 * mine)) return null
        if (2 * most < quote.count { it.isNotEmpty() } && opensQuote(rival) < NEIGHBOUR_RUN) return null
        if (opensQuote(here) > opensQuote(rival)) return null
        val pairs = quote.indices.filter { it + 1 < quote.size && quote[it].isNotEmpty() && quote[it + 1].isNotEmpty() }
        fun pair(i: Int) = "${quote[i]} ${quote[i + 1]}"
        // Where the quote begins, an abbreviation he writes read out as the comment spells it.
        fun holds(c: Comment, i: Int) = holdsQuotedPair(c, words, quote, i, said.abbr)
        // The first two pairs of the quote, or of a part of it after `כו'`.
        val opening = quote.indices.filter { it == 0 || quote[it - 1].isEmpty() }.flatMap { s -> pairs.filter { it in s until s + 2 } }
        if (opening.none { holds(rival, it) }) return null
        val start = pairs.take(2).any { holds(rival, it) }
        if (!start && pairs.take(2).any { holds(here, it) }) return null
        if (pairs.none { pair(it) in rival.pairs && pair(it) !in here.pairs && holders(pair(it)) <= 1 }) return null
        val second = scored.getOrNull(1)?.second ?: 0
        if (most >= second + PAIR_MARGIN) return if (start) Followed(rival.index) else Followed(null, contradicted = true)
        // Others hold it nearly as well: the one the quote opens in, its first [NEIGHBOUR_RUN] words
        // in a row, when none of them holds even its first two (ברכת הזבח על זבחים 1348, `ד"ה והרי
        // שחיטה כו' בה וחד דיבורא הוא כו'`, is Rashi's `שהרי כמה זיתים יש בה וחד דיבורא הוא`, not
        // the next `… בסוף שחיטה וחד דיבורא הוא`). Otherwise nothing tells them apart.
        val close = scored.drop(1).takeWhile { it.second + PAIR_MARGIN > most }
        val leads = start && opensQuote(rival) >= NEIGHBOUR_RUN && opensQuote(here) == 0
        return if (leads && close.all { opensQuote(comments[it.first]) == 0 }) Followed(rival.index)
        else Followed(null, contradicted = true, ambiguous = true)
    }

    private val SENTENCE_END = Regex("[.:]")

    /**
     * How many words (`ד"ה` aside) of [rest] stand before the end of the first sentence that
     * goes on past the [dropped] words of the dibbur with a word of its own (`כו'.` alone ends no
     * sentence): what a quote after the dibbur is weighed by.
     */
    private fun sentenceEnd(rest: String, dropped: Int): Int =
        SENTENCE_END.findAll(rest).map { m -> words(rest.substring(0, m.range.first)).filter { it != "דה" } }
            .firstOrNull { said -> said.drop(dropped).any { it !in ETC } }?.size ?: Int.MAX_VALUE

    /** How many of the [quote]d words stand in [c] with the word before or after them in the quote. */
    private fun coverage(quote: List<String>, c: Comment): Int {
        val covered = BooleanArray(quote.size)
        for (i in 0 until quote.size - 1) {
            if (quote[i].isNotEmpty() && quote[i + 1].isNotEmpty() && "${quote[i]} ${quote[i + 1]}" in c.pairs) {
                covered[i] = true
                covered[i + 1] = true
            }
        }
        return covered.count { it }
    }

    /**
     * Whether [c] holds the [quote]d words at [i] and [i] + 1 in a row, either of them written as an
     * abbreviation ([abbr], as [said] gives it) and spelled out in [c]: חמדת שלמה על יבמות 35, `ד"ה
     * טעמא דכתב רחמנא ולתנא דבר"י נמי איצטריך`, quotes Tosafot's `ולתנא דבי רבי ישמעאל נמי איצטריך`.
     */
    private fun holdsQuotedPair(c: Comment, said: List<String>, quote: List<String>, i: Int, abbr: Set<String>): Boolean {
        if ("${quote[i]} ${quote[i + 1]}" in c.pairs) return true
        if (abbr.isEmpty() || c.raw.size != c.text.size) return false
        val a = said[i].takeIf { it in abbr }
        val b = said[i + 1].takeIf { it in abbr }
        if (a == null && b == null) return false
        return c.raw.indices.any { j ->
            a != null && shortens(a, c.raw, j).let { k -> k > 0 && j + k < c.text.size && c.text[j + k] == quote[i + 1] } ||
                b != null && j > 0 && c.text[j - 1] == quote[i] && shortens(b, c.raw, j) > 0
        }
    }

    /** Whether [c] holds two of the [quote]d words in a row, or two of them of three letters or more. */
    private fun holdsQuote(c: Comment, said: List<String>, quote: List<String>): Boolean =
        longestRun(quote, c.text) >= 2 ||
            quote.indices.filter { said[it].length > 2 && quote[it].isNotEmpty() && quote[it] in c.textSet }
                .map { quote[it] }.distinct().size >= 2

    /**
     * Whether a paragraph quoting from [rest] goes on into the dibbur of the comment after
     * [index] (צאן קדשים על מנחות 419, `לאו משום … כגון שחסרו שיריים …`, reads Rashi's `לאו` with
     * `כגון שחסרו שירים`): its `בא"ד` paragraphs may then quote that comment.
     */
    private fun quotesNextDibbur(rest: String, index: Int, comments: List<Comment>): Boolean {
        val next = comments.getOrNull(comments.indexOfFirst { it.index == index } + 1) ?: return false
        if (next.bare.size < 2) return false
        val opening = next.bare.take(3).map(::form)
        return longestRun(words(quoteOf(rest)).map(::form), opening) == opening.size
    }

    /**
     * The comment a `בא"ד` paragraph quotes ([after]): a comment the dibbur may go on into that
     * holds more of its words in a row than [index], the comment of the paragraph before (צאן
     * קדשים על תמורה 728-730 quote Rashi's `תערובת דחולין`, read with `ובשר בחלב`: `הד"א`); else [index],
     * unless it is short and holds none of them. Fewer than two quoted words keep [index].
     * [joined]: the chain reads its dibbur with the next one; [chain]: the comments it went through.
     * [comments] are those of the amud [index] stands on, the first [home] of them, and when it is
     * the last of its amud those of the next amud after them (see [rivalOf]); [holders] counts the
     * comments of the commentary holding a pair of words.
     */
    private fun followQuote(
        index: Int,
        after: List<String>,
        comments: List<Comment>,
        joined: Boolean,
        chain: List<Int>,
        quoted: List<String> = after,
        closed: Boolean = false,
        home: Int = comments.size,
        holders: (String) -> Int = { 0 },
    ): Followed {
        val said = after.take(NEIGHBOUR_QUOTE_WORDS)
        val quote = said.map { if (it in ETC) "" else form(it) }
        val at = comments.indexOfFirst { it.index == index }
        // A comment that cannot be weighed is not followed unchecked.
        if (at < 0) return Followed(null)
        val content = quote.indices.filter { said[it].length > 2 && quote[it].isNotEmpty() }
        // Nothing quoted to weigh (`בא"ד כו' כצ"ל`): the paragraph goes on with the dibbur.
        if (content.isEmpty()) return Followed(index)
        val here = comments[at]
        val mine = longestRun(quote, here.text)
        val all = quote.count { it.isNotEmpty() }
        val need = maxOf(mine + 1, minOf(3, all))
        // Where the dibbur may go on: a comment of the chain before, the comment after it when it
        // continues it (no dibbur of its own, the same opening, or read with it by `הד"א`, then
        // also the one after that), or the comment after it holding all the words quoted while
        // this one holds none of them (צאן קדשים על זבחים 2495, `בא"ד טפי ופריק`).
        val silent = content.none { quote[it] in here.textSet }
        // Over the page only a line continuing it, or one read with it (`הד"א`): a comment of the next
        // amud with a dibbur of its own is weighed by [rivalOf], its proof and its ties.
        val next = (1..(if (joined) 2 else 1)).mapNotNull { comments.getOrNull(at + it) }
            .filterIndexed { n, c ->
                (at + n + 1 < home || c.continuation || joined) &&
                    (n == 0 && (c.continuation || c.bare.take(2) == here.bare.take(2) || silent && longestRun(quote, c.text) == all) || joined)
            }
        val runs = (chain.filter { it != index }.mapNotNull { i -> comments.firstOrNull { it.index == i } } + next)
            .distinctBy { it.index }.map { it to longestRun(quote, it.text) }
        val best = runs.maxOfOrNull { it.second } ?: 0
        // Of following comments holding as much, the nearest: the dibbur goes on in order.
        val near = runs.filter { it.second == best && best >= need }.map { it.first }
            .let { top -> top.singleOrNull() ?: top.takeIf { t -> t.isNotEmpty() && t.all { it in next } }?.first() }?.index
        if (near != null) return Followed(near)
        rivalOf(at, quoted, comments, closed, home, holders)?.let { return it }
        // One word to weigh (`בא"ד לר"י הס"ד`), not found where the dibbur goes on: it stays.
        if (content.size < 2) return Followed(index)
        if (holdsQuote(here, said, quote)) return Followed(index)
        // The comment holds none of the quoted words, the comment after it (or one the chain went
        // through) half of them, two at least: Sefaria parts there a dibbur the Acharon reads as
        // one (צאן קדשים על זבחים 3148, `בא"ד ויש בו ק"ק לחלק גבוה שני דברים` after `ד"ה מפני
        // שהוא מין`, quotes Rashi's `ויש בו קדשי קדשים - לחלק גבוה ב' דברים`).
        val distinct = content.map { quote[it] }.distinct()
        val held = distinct.count { it in here.textSet }
        if (held == 0) {
            // The next amud's first comment only as the dibbur goes on into it ([next]).
            val reach = (chain.filter { it != index }.mapNotNull { i -> comments.firstOrNull { it.index == i } } +
                listOfNotNull(comments.getOrNull(at + 1)?.takeIf { at + 1 < home }) + next).distinctBy { it.index }
            val holders = reach.map { c -> c to distinct.count { it in c.textSet } }
                .filter { (_, n) -> n >= 2 && 2 * n >= distinct.size }
            val most = holders.maxOfOrNull { it.second }
            holders.filter { it.second == most }.singleOrNull()?.let { return Followed(it.first.index) }
        }
        // One word of one or two, spelled alike, and the other perhaps not (`ותימא`, `ותימה`).
        if (held >= 1 && 2 * held >= distinct.size) return Followed(index)
        // Words quoted after `בא"ד` that neither its comment nor the comments its dibbur goes on
        // into hold: the paragraph quotes a text we do not have, and is not linked (צאן קדשים על
        // מנחות 1004, `בא"ד ככר שאינה באה כו' הד"א`, after Rashi's `היינו - דאיצטריך …`).
        return Followed(null)
    }

    /**
     * Where a `בא"ד` paragraph goes: [index], or none; [contradicted] when another comment of the
     * amud holds its quote, so that the chain does not go on with [index].
     */
    private class Followed(val index: Int?, val contradicted: Boolean = false, val ambiguous: Boolean = false)

    /**
     * Another comment of the amud holding the quote of a `בא"ד` paragraph ([quoted], up to his
     * own references: `ע' …`) that the comment of the chain (at [at]) does not: the words in
     * pairs of the quote, [NEIGHBOUR_RUN] and half the quote at least, two more than the chain's
     * comment. The paragraph moves there when no third comment comes within two of it (אור הישר
     * על גיטין 161, `בא"ד וי"ל דלא תקינו מעמד שלשתן בכתובה דאפשר …`, after `תוד"ה גופא`, is
     * Tosafot's `תנהו לפלוני במעמד ג' קנה`, which holds it, not `גופא אמר רב הונא`, which holds
     * `מעמד שלשתן`); otherwise it is not linked, and the chain stops. Lines continuing the
     * chain's comment are its own.
     *
     * When the chain's comment is the last of its amud, the comments of the next amud (from
     * [home] on) are weighed too: Sefaria prints a comment going on over the page as comments of
     * the next amud (חק נתן על זבחים 952, `בא"ד ועוד בלאו סוגיא דלעיל תיקשי ליה רישא לסיפא`, after
     * Tosafot's `דלי שהוא מלא רוקין` at the end of עח:, is its `הא דרביה` at the head of עט.). One
     * of them is taken only when it holds, besides, a quoted pair no other comment of the
     * commentary holds and the chain's comment lacks.
     */
    private fun rivalOf(
        at: Int,
        quoted: List<String>,
        comments: List<Comment>,
        closed: Boolean,
        home: Int = comments.size,
        holders: (String) -> Int = { 0 },
    ): Followed? {
        val quote = quoted.take(NEIGHBOUR_QUOTE_WORDS).map { if (it in ETC) "" else form(it) }
        val size = quote.count { it.isNotEmpty() }
        val mine = coverage(quote, comments[at])
        if (size < NEIGHBOUR_RUN || mine >= NEIGHBOUR_RUN) return null
        // A quote closed by `הס"ד` on the last word of the chain's comment is its end, as he reads
        // it (צאן קדשים על זבחים 611, `בא"ד למילף שתויי יין ממחוסר בגדים הס"ד וכצ"ל`, ends Rashi's
        // `הני מילי`, not the later `והכי קאמר`, which says `למילף שתויי יין ממחוסר בגדים` inside).
        val last = quoted.lastOrNull { it !in ETC }?.let(::form)
        if (closed && last != null && comments[at].text.lastOrNull() == last) return null
        // How many of the quote's first words [c] holds in a row.
        fun opensQuote(c: Comment): Int {
            var n = 0
            while (n < quote.size && quote[n].isNotEmpty() && longestRun(quote.subList(0, n + 1), c.text) == n + 1) n++
            return if (n >= 2) n else 0
        }
        var end = at + 1
        while (end < comments.size && comments[end].continuation) end++
        val scored = comments.indices.filter { it !in at until end }.map { it to coverage(quote, comments[it]) }
            .sortedByDescending { it.second }
        val (best, most) = scored.firstOrNull() ?: return null
        if (most < NEIGHBOUR_RUN || most < mine + 2 || 2 * most < size) return null
        // The other comment holds where the quote begins: its first words, or the second and third.
        val start = comments[best].let { c -> (0..1).any { i -> quote.size > i + 1 && quote[i].isNotEmpty() && quote[i + 1].isNotEmpty() && "${quote[i]} ${quote[i + 1]}" in c.pairs } }
        if (!start) return null
        // A quote opening with more words of the chain's comment than of the other goes on from
        // there, though what follows be his own reading (צאן קדשים על מעילה 678, `בא"ד משתכר עתה
        // ותימא לימא גבי קטנית נמי …`, ends Tosafot's `כגון דאייתי` and reads it on as he corrects it).
        if (opensQuote(comments[at]) > opensQuote(comments[best])) return null
        // On the next amud, a pair only it holds: words common in the commentary prove nothing.
        if (best >= home && (0 until quote.size - 1).none { i ->
                quote[i].isNotEmpty() && quote[i + 1].isNotEmpty() && "${quote[i]} ${quote[i + 1]}".let { p ->
                    p in comments[best].pairs && p !in comments[at].pairs && holders(p) <= 1
                }
            }
        ) return null
        val second = scored.getOrNull(1)?.second ?: 0
        return if (most >= second + 2) Followed(comments[best].index) else Followed(null, contradicted = true)
    }

    /**
     * A tractate's Tosafot and Rashi read once for all the books on it: their comments by amud
     * and the words of each line, as [align] weighs them. Not shared between threads.
     */
    class Commentaries(tosafot: List<CommentaryLine>, rashi: List<CommentaryLine>) {
        internal val byCommentary = mapOf(
            Commentary.TOSAFOT to commentsByDaf(tosafot),
            Commentary.RASHI to commentsByDaf(rashi),
        )
        /** The amuds of each commentary in its order. */
        internal val amuds = byCommentary.mapValues { (_, byDaf) -> byDaf.keys.toList() }
        /** The amud each comment of each commentary stands on. */
        internal val amudOf: Map<Commentary, Map<Int, String>> = byCommentary.mapValues { (_, byDaf) ->
            HashMap<Int, String>().also { out -> byDaf.forEach { (amud, comments) -> comments.forEach { out[it.index] = amud } } }
        }
        private val contentOf = mapOf(
            Commentary.TOSAFOT to tosafot.associate { it.lineIndex to it.content },
            Commentary.RASHI to rashi.associate { it.lineIndex to it.content },
        )
        private val wordSets = HashMap<Pair<Commentary, Int>, Set<String>>()
        private val openingSets = HashMap<Pair<Commentary, Int>, Set<String>>()

        private val pairHolders = HashMap<Pair<Commentary, String>, Int>()

        /** How many comments of [kind] hold the two words of [pair] (`a b`, in [form]) in a row. */
        internal fun holders(kind: Commentary, pair: String): Int = pairHolders.getOrPut(kind to pair) {
            val (a, b) = pair.split(' ')
            byCommentary.getValue(kind).values.sumOf { comments ->
                comments.count { c -> (0 until c.text.size - 1).any { j -> c.text[j] == a && c.text[j + 1] == b } }
            }
        }

        internal fun commentWords(kind: Commentary, index: Int): Set<String> = wordSets.getOrPut(kind to index) {
            words(plain(contentOf.getValue(kind)[index].orEmpty())).toHashSet()
        }

        internal fun openingWords(kind: Commentary, index: Int): Set<String> = openingSets.getOrPut(kind to index) {
            words(plain(contentOf.getValue(kind)[index].orEmpty())).take(OPENING_WORDS).map(::defective).toHashSet()
        }
    }

    fun align(
        book: List<BookLine>,
        tosafot: List<CommentaryLine>,
        rashi: List<CommentaryLine>,
    ): List<Match> = align(book, Commentaries(tosafot, rashi))

    fun align(book: List<BookLine>, commentaries: Commentaries): List<Match> {
        val byCommentary = commentaries.byCommentary
        /** The comments of the amuds before and after [amud]. */
        fun adjacent(kind: Commentary, amud: String): List<Comment> {
            val order = commentaries.amuds.getValue(kind)
            val at = order.indexOf(amud)
            if (at < 0) return emptyList()
            return listOfNotNull(order.getOrNull(at - 1), order.getOrNull(at + 1)).flatMap { byCommentary.getValue(kind)[it].orEmpty() }
        }
        /**
         * The comments of [amud] with the last comment of the amud before and the first of the amud
         * after (and the lines continuing the amud's last comment before it): a comment printed
         * across the amud's edge.
         */
        fun around(kind: Commentary, amud: String): List<Comment> {
            val order = commentaries.amuds.getValue(kind)
            val byDaf = byCommentary.getValue(kind)
            val at = order.indexOf(amud)
            if (at < 0) return byDaf[amud].orEmpty()
            val before = order.getOrNull(at - 1)?.let { byDaf[it] }?.lastOrNull()
            val next = order.getOrNull(at + 1)?.let { byDaf[it] }.orEmpty()
            val lead = next.indexOfFirst { !it.continuation }
            return listOfNotNull(before) + byDaf[amud].orEmpty() + (if (lead < 0) next else next.subList(0, lead + 1))
        }
        /**
         * The comments of the amuds up to [WIDER_AMUDS] before and after [amud], [around] aside, that
         * open with the words of the dibbur matched ([head], two at least): an Acharon goes back to a
         * comment of an amud before his heading (חמדת שלמה על יבמות 35, under `דף ו:`, quotes Tosafot's
         * ה: `טעמא דכתב רחמנא את שבתותי תשמורו`, not ו:'s `טעמא דכתב רחמנא לא תבערו`).
         */
        fun wider(kind: Commentary, amud: String, head: List<String>, bare: Boolean): List<Comment> {
            if (head.size < 2) return emptyList()
            val order = commentaries.amuds.getValue(kind)
            val at = order.indexOf(amud)
            if (at < 0) return emptyList()
            val near = around(kind, amud).mapTo(HashSet()) { it.index }
            return (-WIDER_AMUDS..WIDER_AMUDS).filter { it != 0 }.mapNotNull { order.getOrNull(at + it) }
                .flatMap { byCommentary.getValue(kind)[it].orEmpty() }
                .filter { c -> c.index !in near && opens(c, head, emptySet(), head.size, bare, abbr = false) }
        }
        /**
         * The comments a `בא"ד` paragraph following the comment [index] is weighed against, and how
         * many of them stand on its amud: those of the amud it stands on, which need not be the
         * Acharon's heading (the head or the chain may have moved), and, when it is the last comment
         * of its amud (lines continuing it aside), those of the next amud after them (חק נתן על זבחים
         * 952-957 quote Tosafot's `הא דרביה` and `הג"ה`, עט., going on from `דלי שהוא מלא רוקין`, עח:).
         */
        fun chainComments(kind: Commentary, index: Int): Pair<List<Comment>, Int> {
            val home = commentaries.amudOf.getValue(kind)[index] ?: return emptyList<Comment>() to 0
            val own = byCommentary.getValue(kind)[home].orEmpty()
            val at = own.indexOfFirst { it.index == index }
            if (at < 0 || (at + 1 until own.size).any { !own[it].continuation }) return own to own.size
            val order = commentaries.amuds.getValue(kind)
            val next = order.getOrNull(order.indexOf(home) + 1)?.let { byCommentary.getValue(kind)[it] }.orEmpty()
            return own + next to own.size
        }
        fun commentWords(kind: Commentary, index: Int) = commentaries.commentWords(kind, index)
        fun openingWords(kind: Commentary, index: Int) = commentaries.openingWords(kind, index)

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
            placed: Int,
            amud: String,
        ): Boolean {
            val other = if (kind == Commentary.TOSAFOT) Commentary.RASHI else Commentary.TOSAFOT
            // A dibbur matched with the label it is written with has no rival without it.
            val asWritten = !found.bare && dibbur.labelled
            val rival = matchDibbur(dibbur, byCommentary.getValue(other)[amud].orEmpty(), asWritten, decided = false)?.index
                ?: return false
            val quote = words(rest).drop(dibbur.words.size).take(QUOTE_WORDS).filter { it.length > 2 }
            var mine = quote.count { it in commentWords(kind, found.index) || it in commentWords(kind, placed) }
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
        // The paragraphs of the chain so far read their dibbur with the next one (`הד"א`).
        var joined = false
        // The comments the chain has gone through.
        val chain = mutableListOf<Int>()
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
                    rest = withoutNotes(text.replaceFirst(TOSAFOT, ""))
                }
                RASHI.containsMatchIn(text) -> {
                    context = Commentary.RASHI
                    rest = withoutNotes(text.replaceFirst(RASHI, ""))
                }
                DIBBUR.containsMatchIn(text) -> {
                    rest = withoutNotes(text.replaceFirst(DIBBUR, ""))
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
            var contradicted = false
            val match = if (sameDibbur) {
                previous?.takeIf { it.commentary == commentary }?.let { head ->
                    val body = withoutNotes(text.replaceFirst(SAME_DIBBUR, ""))
                    val quote = quoteOf(body, dibbur = false)
                    val after = words(quote).filter { it != "דה" }
                    val own = words(OWN_WORDS.find(quote)?.let { quote.substring(0, it.range.first) } ?: quote).filter { it != "דה" }
                    val closed = quoteEnd(body, dibbur = false)?.value?.removePrefix("ו") == "הס\"ד"
                    val (weighed, home) = chainComments(commentary, head.commentaryLineIndex)
                    val followed = followQuote(head.commentaryLineIndex, after, weighed, joined, chain, own, closed, home) { pair ->
                        commentaries.holders(commentary, pair)
                    }
                    contradicted = followed.contradicted
                    followed.index?.let { Match(line.lineIndex, commentary, it) }
                }
            } else {
                val segment = DIBBUR_END.split(rest.orEmpty(), 2)[0]
                val dibbur = dibburOf(segment)
                // Closed by כו' within MAX_DIBBUR_WORDS words: every word of it is quoted.
                val quoted = DIBBUR_END.find(rest.orEmpty())?.value.let { it != null && it != "." } &&
                    words(segment).size <= MAX_DIBBUR_WORDS
                val said = words(quoteOf(rest.orEmpty())).filter { it != "דה" }
                val after = said.drop(dibbur.words.size).take(QUOTE_WORDS)
                val end = quoteEnd(rest.orEmpty())
                val closing = end?.value?.removePrefix("ו") == "הס\"ד" ||
                    quoted && end == null && quoteOf(rest.orEmpty()) == rest.orEmpty() && after.size in 1..MAX_CLOSING_WORDS
                val bounded = end?.value?.removePrefix("ו") in BOUNDING_ENDS
                val quote = Quote(
                    said.take(QUOTE_WORDS + dibbur.words.size), closing, dibbur.words.size, bounded,
                    CORRECTION in rest.orEmpty(), ONE_DIBBUR in rest.orEmpty(),
                    quoteOf(rest.orEmpty()).trim().split(Regex("\\s+")).last().let { it.endsWith("'") && words(it).singleOrNull() !in ETC },
                    OWN_WORDS.find(rest.orEmpty())?.let { m -> words(rest.orEmpty().substring(0, m.range.first)).count { it != "דה" } } ?: Int.MAX_VALUE,
                )
                val comments = byCommentary.getValue(commentary)[amud].orEmpty()
                val label = words(segment).filter { it != "דה" }.size - words(unlabelled(segment)).filter { it != "דה" }.size
                matchDibbur(dibbur, comments, quote = quote) { adjacent(commentary, amud) }
                    ?.let { found ->
                        val own = comments.first { it.index == found.index }.let { if (found.bare) it.bare else it.words }
                        // A dibbur read on into the comment's body, or read with the next (`הד"א`), stays.
                        val stays = own.size < found.size || quoteEnd(rest.orEmpty())?.value?.removePrefix("ו") == ONE_DIBBUR
                        val dropped = found.size + if (found.bare) label else 0
                        val bound = minOf(quote.own, sentenceEnd(rest.orEmpty(), dropped)).let { if (it == Int.MAX_VALUE) it else maxOf(it - dropped, 0) }
                        val placed = if (stays) found else placeOfQuote(
                            found,
                            Said(said.drop(dropped), bound, end?.value?.removePrefix("ו") == "הס\"ד", quote.corrected, quote.joined, abbreviations(rest.orEmpty())),
                            comments, dibbur, adjacent(commentary, amud), around(commentary, amud),
                            named = !found.bare && dibbur.labelled,
                            wider = { wider(commentary, amud, (if (found.bare) dibbur.bare else dibbur.words).take(found.size), found.bare) },
                        ) { pair -> commentaries.holders(commentary, pair) }
                        placed?.let { found to it }
                    }
                    // The other commentary is weighed against the comment the dibbur names and the
                    // line its quote moves on to, together (איזהו מקומן על חולין 22340).
                    ?.takeUnless { (found, placed) ->
                        inherited && quotesTheOtherBetter(rest.orEmpty(), dibbur, quoted, commentary, found, placed.index, amud)
                    }
                    ?.let { Match(line.lineIndex, commentary, it.second.index) }
            }
            if (match != null) matches += match
            joined = (sameDibbur && joined) || ONE_DIBBUR in text ||
                !sameDibbur && match != null && quotesNextDibbur(rest.orEmpty(), match.commentaryLineIndex, byCommentary.getValue(commentary)[amud].orEmpty())
            if (!sameDibbur) chain.clear()
            if (match != null) chain += match.commentaryLineIndex
            // A paragraph may go on to a further dibbur ("ד"ה X … הס"ד ואח"כ ד"ה Y"); a
            // following בא"ד belongs to the last one, so the chain follows it or stops.
            val further = FURTHER_DIBBUR.findAll(if (sameDibbur) text else rest.orEmpty()).lastOrNull()
            previous = if (further == null) {
                // A בא"ד quoting another comment leaves the chain on the paragraph it follows, unless
                // another comment of the amud holds what it quotes: the chain's comment is wrong.
                if (sameDibbur && match == null) previous.takeUnless { contradicted } else match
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
