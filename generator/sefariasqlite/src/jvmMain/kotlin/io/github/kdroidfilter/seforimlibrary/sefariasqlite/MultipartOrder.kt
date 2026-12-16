package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/** Orders a shelf of one work split per part (Tanach book, tractate, Shulchan Aruch part) in canonical order. */
internal const val MULTIPART_ORDER_BASE = 800

/** Values only shelves with nothing set yet carry: 999 (Otzaria default) and 10000 (Sefaria without a place). */
private val UNORDERED = setOf(999, 10000)

/** At least 3/5 of the shelf's books name a part, and at least half the shelf shares one series name. */
private fun isSeries(books: Int, parted: Int, topStem: Int) = parted * 5 >= books * 3 && topStem * 2 >= books

internal enum class PartSequence { TANACH, SHAS, SEDER, SHULCHAN_ARUCH }

/** One spelling ([text], already [cleanPartTitle]-clean) of the part [canonical]. */
internal class PartName(val text: String, val canonical: String)

/** Canonical part sequences; a `|` separates spellings of one part, the first being canonical. */
internal object MultipartParts {
    /** Sefaria's numbering 1..39, as the DB's תנ״ך shelves carry it. */
    private val TANACH = listOf(
        "בראשית", "שמות", "ויקרא", "במדבר", "דברים", "יהושע", "שופטים", "שמואל א", "שמואל ב", "מלכים א",
        "מלכים ב", "ישעיהו|ישעיה", "ירמיהו|ירמיה", "יחזקאל", "הושע", "יואל", "עמוס", "עובדיה", "יונה", "מיכה",
        "נחום", "חבקוק", "צפניה", "חגי", "זכריה", "מלאכי", "תהלים|תהילים", "משלי", "איוב", "שיר השירים", "רות",
        "איכה", "קהלת|קוהלת", "אסתר|מגילת אסתר", "דניאל", "עזרא", "נחמיה", "דברי הימים א", "דברי הימים ב",
    )

    /** A whole-collection title takes its first member's slot. */
    private val TANACH_AGGREGATES = listOf(
        "שמואל" to "שמואל א", "מלכים" to "מלכים א", "תרי עשר" to "הושע", "חמש מגילות|מגילות" to "שיר השירים",
        "עזרא ונחמיה" to "עזרא", "דברי הימים" to "דברי הימים א",
    )

    /** Mishna order (Sefaria's Mishna numbering 1..63). */
    private val MISHNA = listOf(
        "ברכות", "פאה", "דמאי", "כלאים|כלאיים", "שביעית", "תרומות", "מעשרות", "מעשר שני", "חלה", "ערלה",
        "ביכורים|בכורים",
        "שבת", "עירובין|ערובין", "פסחים", "שקלים", "יומא", "סוכה", "ביצה", "ראש השנה", "תענית", "מגילה",
        "מועד קטן", "חגיגה",
        "יבמות", "כתובות", "נדרים", "נזיר", "סוטה", "גיטין", "קידושין|קדושין",
        "בבא קמא", "בבא מציעא", "בבא בתרא", "סנהדרין", "מכות", "שבועות", "עדיות|עדויות", "עבודה זרה",
        "אבות|פרקי אבות", "הוריות",
        "זבחים", "מנחות", "חולין", "בכורות", "ערכין", "תמורה", "כריתות|כרתות", "מעילה", "תמיד", "מדות|מידות",
        "קנים|קינים",
        "כלים", "אהלות|אוהלות", "נגעים", "פרה", "טהרות", "מקואות|מקוואות", "נדה|נידה", "מכשירין|מכשירים", "זבים",
        "טבול יום", "ידים|ידיים", "עוקצים|עוקצין",
    )

    /** Sefaria's Bavli order: ראש השנה right after פסחים (שקלים, Yerushalmi only there, stays before it). */
    private val BAVLI_MOVES = listOf("ראש השנה" to "שקלים")

    /** Sefaria's Yerushalmi order, as the DB's תלמוד ירושלמי shelves carry it. */
    private val YERUSHALMI_MOVES = listOf(
        "שקלים" to "יומא", "ראש השנה" to "סוכה", "חגיגה" to "מגילה", "סוטה" to "יבמות", "מכות" to "עבודה זרה",
    )

    private val SEDARIM = listOf("זרעים", "מועד", "נשים", "נזיקין", "קדשים|קודשים", "טהרות")

    private val SHULCHAN_ARUCH =
        listOf("אורח חיים|אוח", "יורה דעה|יוד|יו ד", "אבן העזר|אבן עזר|אהע", "חושן משפט|חשן משפט|חומ|חו מ")

    const val BAVLI_ROOT = "תלמוד בבלי"
    const val YERUSHALMI_ROOT = "תלמוד ירושלמי"

    private fun spellings(entry: String) = entry.split('|')

    private fun canonical(entry: String) = spellings(entry).first()

    private fun positions(entries: List<String>) = entries.withIndex().associate { canonical(it.value) to it.index + 1 }

    private fun moved(base: List<String>, moves: List<Pair<String, String>>): List<String> {
        val out = base.map(::canonical).toMutableList()
        for ((name, after) in moves) {
            check(out.remove(name)) { "Unknown tractate $name" }
            out.add(out.indexOf(after) + 1, name)
        }
        return out
    }

    private val tanachPositions: Map<String, Int> = positions(TANACH).let { members ->
        members + TANACH_AGGREGATES.associate { (entry, first) -> canonical(entry) to members.getValue(first) }
    }
    private val mishnaPositions = positions(MISHNA)
    private val bavliPositions = positions(moved(MISHNA, BAVLI_MOVES))
    private val yerushalmiPositions = positions(moved(MISHNA, YERUSHALMI_MOVES))
    private val shulchanAruchPositions = positions(SHULCHAN_ARUCH)

    /** Every spelling of every part, longest first. */
    val names: Map<PartSequence, List<PartName>> = mapOf(
        PartSequence.TANACH to TANACH + TANACH_AGGREGATES.map { it.first },
        PartSequence.SHAS to MISHNA,
        PartSequence.SEDER to SEDARIM.map { entry ->
            spellings(entry).flatMap { listOf(it, "סדר $it") }.joinToString("|")
        },
        PartSequence.SHULCHAN_ARUCH to SHULCHAN_ARUCH,
    ).mapValues { (_, entries) ->
        entries.flatMap { entry -> spellings(entry).map { PartName(it, canonical(entry)) } }
            .sortedByDescending { it.text.length }
    }

    /** 1-based place of [canonical] on a shelf under [root]; tractates follow that Talmud's own order. */
    fun position(sequence: PartSequence, canonical: String, root: String): Int = when (sequence) {
        PartSequence.TANACH -> tanachPositions.getValue(canonical)
        PartSequence.SHAS -> when (root) {
            BAVLI_ROOT -> bavliPositions
            YERUSHALMI_ROOT -> yerushalmiPositions
            else -> mishnaPositions
        }.getValue(canonical)
        PartSequence.SHULCHAN_ARUCH -> shulchanAruchPositions.getValue(canonical)
        PartSequence.SEDER -> error("Sedarim are not ordered automatically")
    }
}

private val NIQQUD = Regex("[֑-ׇ]")
private val SPACES = Regex("\\s+")

/** Title without niqqud, quotes and punctuation, padded with one space on each side for whole-word search. */
internal fun cleanPartTitle(title: String): String {
    val text = NIQQUD.replace(title, "").filterNot { it in "״\"׳'" }.map { if (it in "-–,.:()[]") ' ' else it }
    return " " + SPACES.replace(text.joinToString(""), " ").trim() + " "
}

private val PART_PREFIXES = listOf("", "מסכת ", "ספר ", "מגילת ")

/** "הלכות נדה/כלים/פרה" is a topic (Mishneh Torah, Shulchan Aruch) and "סדר טהרות" a seder, not a tractate. */
private fun isTopicOrSeder(segment: String, at: Int) =
    listOf(" הלכות", " סדר").any { segment.startsWith(it, at - it.length) }

/** The part a title names after its last " על " (else anywhere), longest spelling first, then the latest. */
internal fun findPart(title: String, sequence: PartSequence): PartName? {
    val clean = cleanPartTitle(title)
    val afterOn = if (" על " in clean) " " + clean.substringAfterLast(" על ").trim() + " " else null
    val segments = listOfNotNull(afterOn, clean)
    for (segment in segments) {
        var best: PartName? = null
        var bestEnd = -1
        for (name in MultipartParts.names.getValue(sequence)) {
            for (prefix in PART_PREFIXES) {
                val at = segment.indexOf(" $prefix${name.text} ")
                if (at < 0 || sequence == PartSequence.SHAS && isTopicOrSeder(segment, at)) continue
                val end = at + prefix.length + name.text.length + 1
                val current = best
                if (current == null || name.text.length > current.text.length ||
                    name.text.length == current.text.length && end > bestEnd
                ) {
                    best = name
                    bestEnd = end
                }
            }
        }
        if (best != null) return best
    }
    return null
}

private val STEM_STOP_WORDS =
    setOf("על", "מסכת", "ספר", "משנה", "ירושלמי", "מגילת", "מגלת", "הערות", "שולחן", "שלחן", "ערוך", "שע")

/** First two words of the title without its part, a leading "הערות על" and connective words: the series name. */
private fun seriesStem(title: String, part: PartName): String {
    var text = cleanPartTitle(title).replaceFirst(" ${part.text} ", " ").trim()
    text = text.removePrefix("הערות על ")
    return text.split(' ').filter { it.isNotEmpty() && it !in STEM_STOP_WORDS }.take(2).joinToString(" ")
}

internal data class OrderedBook(val id: Long, val categoryId: Long, val title: String, val orderIndex: Int)

internal data class MultipartShelf(
    val categoryPath: String,
    val sequence: PartSequence,
    val updates: List<Pair<OrderedBook, Int>>,
)

/**
 * Shelves whose books all lack an order and are one work per part get `800 + 2 * position` (+1 for "הערות על",
 * after its base; 800 for an introduction). Others, and part-less books, keep their value.
 */
internal fun planMultipartOrder(books: List<OrderedBook>, categoryPaths: Map<Long, String>): List<MultipartShelf> =
    books.groupBy { it.categoryId }.mapNotNull { (categoryId, shelf) ->
        val path = categoryPaths[categoryId] ?: return@mapNotNull null
        if (shelf.size < 2 || shelf.any { it.orderIndex !in UNORDERED }) return@mapNotNull null
        // The work's own name is not a part: "אמרי שמואל א" is volume I of אמרי שמואל,
        // while "מדרש שמואל על שמואל" still names the biblical book after the work's title.
        val workPrefix = cleanPartTitle(path.substringAfterLast('/'))
        fun partTitle(book: OrderedBook) = cleanPartTitle(book.title).removePrefix(workPrefix)
        // Sedarim compete only to leave a shelf mixing them with Shulchan Aruch parts (חזון איש) alone.
        val (sequence, hits) = PartSequence.entries
            .map { seq -> seq to shelf.mapNotNull { book -> findPart(partTitle(book), seq)?.let { book to it } }.toMap() }
            .filter { (_, hits) -> hits.values.mapTo(HashSet()) { it.canonical }.size >= 2 }
            .maxByOrNull { (_, hits) -> hits.size } ?: return@mapNotNull null
        if (sequence == PartSequence.SEDER) return@mapNotNull null
        val topStem = hits.entries.groupingBy { (book, part) -> seriesStem(book.title, part) }.eachCount().values.max()
        if (!isSeries(shelf.size, hits.size, topStem)) return@mapNotNull null
        val root = path.substringBefore('/')
        val updates = shelf.mapNotNull { book ->
            val part = hits[book]
            val value = when {
                part != null -> MULTIPART_ORDER_BASE + 2 * MultipartParts.position(sequence, part.canonical, root) +
                    if (book.title.startsWith("הערות על ")) 1 else 0
                "הקדמה" in book.title -> MULTIPART_ORDER_BASE
                else -> null
            }
            value?.takeIf { it != book.orderIndex }?.let { book to it }
        }
        MultipartShelf(path, sequence, updates).takeIf { updates.isNotEmpty() }
    }.sortedBy { it.categoryPath }
