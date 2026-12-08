package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger

/**
 * Pilpula Charifta segments linked to the Rosh paragraph that their dibbur hamatchil quotes
 * (Otzaria/otzaria#6170). Sefaria links them by number: in Bava Metzia by an older addressing
 * that no longer matches the text (96 of 128 rows name missing segments, the rest wrong ones),
 * in the other tractates by a siman count that drifts from the Rosh's halakhot.
 *
 * [RESOURCE] lists each segment whose target was verified by its dibbur hamatchil. Sefaria's
 * Pilpula Charifta–Rosh rows for a listed segment, and all of them in [WHOLE_TRACTATES], are
 * dropped; the listed links are written only while both texts still carry the dibbur.
 */
internal object SefariaPilpulaChariftaRoshLinks {

    const val RESOURCE = "pilpula_charifta_rosh_links.tsv"

    /** Tractates whose Sefaria rows all use the older addressing. */
    private val WHOLE_TRACTATES = setOf("bava metzia")

    private const val COMMENTARY_PREFIX = "pilpula charifta on "
    private const val BASE_PREFIX = "rosh on "

    internal data class Entry(val commentaryRef: String, val baseRef: String, val dibbur: String)

    internal data class Resolved(
        val entry: Entry,
        val commentaryBookId: Long,
        val commentaryLineId: Long,
        val commentaryLineIndex: Int,
        val baseBookId: Long,
        val baseLineId: Long,
    )

    private val TAG = Regex("<[^>]+>")
    private val HEBREW_MARKS = Regex("[֑-ׇ]")
    private val BRACKETED = Regex("""\([^)]*\)|\[[^\]]*]""")
    private val QUOTES = Regex("[\"'׳״]")
    private val NON_WORD = Regex("[^א-ת0-9 ]")
    private val SPACES = Regex(" +")

    // Editorial words printed before a dibbur: ה"ג, בא"ד, גמ', שם.
    private val LEADING_WORDS = setOf("הג", "באד", "גמ", "שם")

    private val entries: List<Entry> by lazy { load(SefariaPilpulaChariftaRoshLinks::class.java.classLoader) }
    private val listedSegments: Set<String> by lazy { entries.mapTo(HashSet()) { canonicalCitation(it.commentaryRef) } }

    fun load(classLoader: ClassLoader?): List<Entry> {
        val stream = classLoader?.getResourceAsStream(RESOURCE)
            ?: throw IllegalStateException("$RESOURCE missing from the sefariasqlite resources")
        return stream.bufferedReader(Charsets.UTF_8).useLines(::parse)
    }

    internal fun parse(lines: Sequence<String>): List<Entry> {
        val entries = lines.filter { it.isNotBlank() && !it.startsWith("#") }.map { row ->
            val cols = row.split('\t')
            require(cols.size == 3 && cols.none { it.isBlank() }) { "$RESOURCE: expected 3 columns in '$row'" }
            val commentary = canonicalCitation(cols[0])
            val base = canonicalCitation(cols[1])
            require(commentary.startsWith(COMMENTARY_PREFIX) && base.startsWith(BASE_PREFIX)) {
                "$RESOURCE: expected a Pilpula Charifta segment and a Rosh segment in '$row'"
            }
            require(tractate(commentary, COMMENTARY_PREFIX) == tractate(base, BASE_PREFIX)) {
                "$RESOURCE: different tractates in '$row'"
            }
            require(normalize(cols[2]) == cols[2]) { "$RESOURCE: dibbur must be normalized in '$row'" }
            Entry(cols[0], cols[1], cols[2])
        }.toList()
        require(entries.map { canonicalCitation(it.commentaryRef) }.distinct().size == entries.size) {
            "$RESOURCE: duplicate segment"
        }
        return entries
    }

    private val ADDRESS = Regex(""" [0-9][0-9:ab-]*$""")

    private fun tractate(canonical: String, prefix: String): String =
        ADDRESS.replace(canonical.removePrefix(prefix), "")

    /** True for a Sefaria CSV row this correction replaces, in either column order. */
    fun replacesSefariaRow(citation1: String, citation2: String): Boolean {
        if (!citation1.startsWith(COMMENTARY_PREFIX, ignoreCase = true) &&
            !citation2.startsWith(COMMENTARY_PREFIX, ignoreCase = true)
        ) return false
        val c1 = canonicalCitation(citation1)
        val c2 = canonicalCitation(citation2)
        val (commentary, base) = when {
            c1.startsWith(COMMENTARY_PREFIX) && c2.startsWith(BASE_PREFIX) -> c1 to c2
            c2.startsWith(COMMENTARY_PREFIX) && c1.startsWith(BASE_PREFIX) -> c2 to c1
            else -> return false
        }
        val tractate = tractate(commentary, COMMENTARY_PREFIX)
        if (tractate != tractate(base, BASE_PREFIX)) return false
        return tractate in WHOLE_TRACTATES || commentary in listedSegments
    }

    /** Text without markup, vocalization, bracketed glosses, abbreviation quotes or punctuation. */
    internal fun normalize(content: String): String {
        var s = TAG.replace(content, " ")
        s = HEBREW_MARKS.replace(s, "")
        s = BRACKETED.replace(s, " ")
        s = QUOTES.replace(s, "")
        s = NON_WORD.replace(s, " ")
        return SPACES.replace(s, " ").trim()
    }

    /** The segment opens with [dibbur], after any editorial lead word. */
    internal fun commentaryOpensWith(content: String, dibbur: String): Boolean {
        val words = normalize(content).split(' ').dropWhile { it in LEADING_WORDS }
        val expected = dibbur.split(' ')
        return words.take(expected.size) == expected
    }

    /** The Rosh paragraph quotes [dibbur] as whole words. */
    internal fun baseQuotes(content: String, dibbur: String): Boolean =
        " ${normalize(content)} ".contains(" $dibbur ")

    /** Resolves each entry's lines; entries whose refs do not name exactly one line are logged and dropped. */
    fun resolve(
        entries: List<Entry> = this.entries,
        refsByCanonical: Map<String, List<RefEntry>>,
        lineKeyToId: Map<Pair<String, Int>, Long>,
        lineIdToBookId: Map<Long, Long>,
        logger: Logger,
    ): List<Resolved> {
        fun line(ref: String): Triple<Long, Long, Int>? {
            val entry = refsByCanonical[canonicalCitation(ref)]?.singleOrNull() ?: return null
            val lineId = lineKeyToId[entry.path to entry.lineIndex - 1] ?: return null
            val bookId = lineIdToBookId[lineId] ?: return null
            return Triple(bookId, lineId, entry.lineIndex - 1)
        }
        return entries.mapNotNull { entry ->
            val commentary = line(entry.commentaryRef)
            val base = line(entry.baseRef)
            if (commentary == null || base == null) {
                logger.w { "Pilpula Charifta link skipped, ref not found once: ${entry.commentaryRef} -> ${entry.baseRef}" }
                return@mapNotNull null
            }
            Resolved(entry, commentary.first, commentary.second, commentary.third, base.first, base.second)
        }
    }

    /** The links to write: entries whose dibbur still opens the segment and appears in the Rosh paragraph. */
    suspend fun linksToWrite(
        resolved: List<Resolved>,
        contentOf: suspend (Long) -> String?,
        logger: Logger,
    ): List<DerivedCommentaryLink> = resolved.mapNotNull { r ->
        if (!commentaryOpensWith(contentOf(r.commentaryLineId).orEmpty(), r.entry.dibbur)) {
            logger.w { "Pilpula Charifta link skipped, segment text changed: ${r.entry.commentaryRef}" }
            return@mapNotNull null
        }
        if (!baseQuotes(contentOf(r.baseLineId).orEmpty(), r.entry.dibbur)) {
            logger.w { "Pilpula Charifta link skipped, Rosh text changed: ${r.entry.baseRef}" }
            return@mapNotNull null
        }
        DerivedCommentaryLink(
            stage = DerivedLinkStage.CURATED,
            baseBookId = r.baseBookId,
            commentaryBookId = r.commentaryBookId,
            baseLineId = r.baseLineId,
            commentaryLineId = r.commentaryLineId,
            commentaryLineIndex = r.commentaryLineIndex,
        )
    }
}
