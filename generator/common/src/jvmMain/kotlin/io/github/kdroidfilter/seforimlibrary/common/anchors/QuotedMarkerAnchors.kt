package io.github.kdroidfilter.seforimlibrary.common.anchors

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.db.LineContentShape
import io.github.kdroidfilter.seforimlibrary.common.visibleUnits
import java.sql.Connection

/**
 * A commentary that quotes its base text with the printed marker set inside the quotation. A letter
 * entry is a `אות ג` heading, the quotation holding `[ג]`, then the gloss opening with `[ג]`; an
 * addition's gloss opens with `•{` or `*{` right after the quotation holding that sign.
 */
internal data class QuotedMarkerRule(val commentaryTitleGlob: String, val baseTitleGlob: String)

internal val QUOTED_MARKER_RULES = listOf(
    // Sefaria's Mishneh Torah has no markers for Hagahot Maimoniyot.
    QuotedMarkerRule(commentaryTitleGlob = "הגהות מיימוניות על *", baseTitleGlob = "משנה תורה, *"),
)

/** A shorter run of quoted words than this is never searched on its own. */
internal const val MIN_PARTIAL_TOKENS = 3

data class QuotedMarkerReport(
    /** Glosses whose quotation sets their marker. */
    val entries: Int = 0,
    /** The whole quotation found once in the linked base line. */
    val full: Int = 0,
    /** The longest run of at least [MIN_PARTIAL_TOKENS] quoted words at the marker found once. */
    val partial: Int = 0,
    val notFound: Int = 0,
    val ambiguous: Int = 0,
    /** A quotation without exactly one marker, a letter without its gloss, or an addition without a quotation. */
    val malformed: Int = 0,
    /** Glosses without a COMMENTARY link from the base book. */
    val unlinked: Int = 0,
    val alreadyAnchored: Int = 0,
) {
    val written: Int get() = full + partial

    operator fun plus(o: QuotedMarkerReport) = QuotedMarkerReport(
        entries + o.entries, full + o.full, partial + o.partial, notFound + o.notFound, ambiguous + o.ambiguous,
        malformed + o.malformed, unlinked + o.unlinked, alreadyAnchored + o.alreadyAnchored,
    )
}

/**
 * Base-side point anchors, labelled with the letter or sign, on the link from the base line to
 * each gloss (`:generator-common:buildDibburAnchors`). The quotation is located in that base line:
 * whole, else its longest run of at least [MIN_PARTIAL_TOKENS] words that reaches the marker. A
 * placement must be the only one at that length, a letter-for-letter alignment beating spelling
 * variants; anything else is counted and logged, never guessed. Anchored links are left alone.
 */
fun buildQuotedMarkerAnchors(conn: Connection, logger: Logger): QuotedMarkerReport =
    buildQuotedMarkerAnchors(conn, logger, QUOTED_MARKER_RULES)

internal fun buildQuotedMarkerAnchors(
    conn: Connection,
    logger: Logger,
    rules: List<QuotedMarkerRule>,
): QuotedMarkerReport {
    check(!LineContentShape.isSplit(conn)) { "buildQuotedMarkerAnchors reads line.content: run it before splitLineContent" }
    var report = QuotedMarkerReport()
    for (rule in rules) {
        val r = anchorRule(conn, logger, rule)
        logger.i { "Quoted marker anchors '${rule.commentaryTitleGlob}': $r" }
        report += r
    }
    return report
}

internal data class BookLine(val id: Long, val index: Int, val content: String)

/** A gloss and the quotation that sets its [marker]; [label] is what the reader prints. */
internal data class QuotedGloss(val line: BookLine, val quote: BookLine, val marker: String, val label: String)

internal data class MalformedEntry(val lineIndex: Int, val reason: String)

internal data class GlossEntries(val glosses: List<QuotedGloss>, val malformed: List<MalformedEntry>)

private val HEADING = Regex("""^\s*<h[1-6]\b""", RegexOption.IGNORE_CASE)
private val LETTER_HEADING = Regex("""^אות ([א-ת]{1,4})$""")
private val LETTER_MARKER = Regex("""\[[א-ת]{1,4}]""")
private val SIGNS = listOf("•", "*")

private fun visibleText(html: String) = visibleUnits(html).joinToString("").trim()

private fun isHeading(line: BookLine) = HEADING.containsMatchIn(line.content)

/** The sign of an addition's gloss (`•{…}`), or null. */
private fun additionSign(line: BookLine): String? {
    if (isHeading(line)) return null
    val text = visibleText(line.content)
    return SIGNS.firstOrNull { text.startsWith("$it{") }
}

private fun letterHeading(line: BookLine): String? =
    if (isHeading(line)) LETTER_HEADING.matchEntire(visibleText(line.content))?.groupValues?.get(1) else null

private fun occurrences(text: String, marker: String): Int = text.windowed(marker.length).count { it == marker }

/** The glosses of one commentary book, in line order, and the entries that break the format. */
internal fun glossEntries(lines: List<BookLine>): GlossEntries {
    val glosses = ArrayList<QuotedGloss>()
    val malformed = ArrayList<MalformedEntry>()
    for ((i, line) in lines.withIndex()) {
        val letter = letterHeading(line)
        if (letter == null && isHeading(line) && visibleText(line.content).startsWith("אות ")) {
            malformed += MalformedEntry(line.index, "letter heading")
            continue
        }
        if (letter != null) {
            val marker = "[$letter]"
            val quote = lines.getOrNull(i + 1)?.takeUnless(::isHeading)
            if (quote == null || occurrences(visibleText(quote.content), marker) != 1) {
                malformed += MalformedEntry(line.index, "quotation without one $marker")
                continue
            }
            // Additions on the same quotation come first: their markers precede the letter's.
            var g = i + 2
            while (g < lines.size && additionSign(lines[g]) != null) g++
            val gloss = lines.getOrNull(g)?.takeIf { !isHeading(it) && visibleText(it.content).startsWith(marker) }
            if (gloss == null) malformed += MalformedEntry(quote.index, "no gloss opening with $marker")
            else glosses += QuotedGloss(gloss, quote, marker, letter)
            continue
        }
        val sign = additionSign(line) ?: continue
        var q = i - 1
        while (q >= 0 && additionSign(lines[q]) != null) q--
        val quote = lines.getOrNull(q)?.takeIf { candidate ->
            !isHeading(candidate) &&
                ((q > 0 && letterHeading(lines[q - 1]) != null) || !visibleText(candidate.content).startsWith("["))
        }
        if (quote == null || occurrences(visibleText(quote.content), sign) != 1 ||
            (q + 1 until i).any { additionSign(lines[it]) == sign }
        ) {
            malformed += MalformedEntry(line.index, "addition without a quotation holding one $sign")
            continue
        }
        glosses += QuotedGloss(line, quote, sign, sign)
    }
    return GlossEntries(glosses, malformed)
}

/** The quoted words before and after [QuotedGloss.marker]; other entries' letters are not words. */
internal fun quotationTokens(gloss: QuotedGloss): Pair<List<DibburMatcher.Token>, List<DibburMatcher.Token>> {
    val text = visibleText(gloss.quote.content)
    val at = text.indexOf(gloss.marker)
    val before = LETTER_MARKER.replace(text.substring(0, at), " ")
    val after = LETTER_MARKER.replace(text.substring(at + gloss.marker.length), " ")
    return DibburMatcher.tokensAfterContinuation(before) to DibburMatcher.tokens(after)
}

/** For the first word inside each pair of parentheses (Sefaria's verse references), the word after them; else -1. */
internal fun parentheticalSkips(html: String, words: List<DibburMatcher.Word>): IntArray {
    val skip = IntArray(words.size) { -1 }
    var open = -1
    for ((i, unit) in visibleUnits(html).withIndex()) {
        if (unit == "(") open = i
        if (unit != ")" || open < 0) continue
        val first = words.indexOfFirst { it.visStart in open + 1 until i }
        if (first >= 0) {
            var next = first
            while (next < words.size && words[next].visStart < i) next++
            skip[first] = next
        }
        open = -1
    }
    return skip
}

internal class BaseLine(val id: Long, content: String) {
    val words = DibburMatcher.words(content)
    val skipTo = parentheticalSkips(content, words)
}

internal sealed interface QuotedPlacement {
    data class Located(val baseLineId: Long, val point: Int, val full: Boolean) : QuotedPlacement
    data object Ambiguous : QuotedPlacement
    data object NotFound : QuotedPlacement
}

/** Longest runs first; each run reaches the marker, from either side or across it. */
internal fun locateQuotation(
    before: List<DibburMatcher.Token>,
    after: List<DibburMatcher.Token>,
    bases: List<BaseLine>,
): QuotedPlacement {
    val tokens = before + after
    val m = before.size
    for (length in tokens.size downTo 1) {
        if (length < tokens.size && length < MIN_PARTIAL_TOKENS) break
        val all = HashSet<Pair<Long, Int>>()
        val literal = HashSet<Pair<Long, Int>>()
        for (a in maxOf(0, m - length)..minOf(m, tokens.size - length)) {
            val left = tokens.subList(a, m)
            val right = tokens.subList(m, a + length)
            for (base in bases) {
                for (alignment in DibburMatcher.markerAlignments(left, right, base.words, base.skipTo)) {
                    val point = if (left.isNotEmpty()) base.words[alignment.boundary - 1].visEnd
                    else base.words[alignment.boundary].visStart
                    all += base.id to point
                    if (alignment.literal) literal += base.id to point
                }
            }
        }
        val chosen = all.singleOrNull() ?: literal.singleOrNull()
        if (chosen != null) return QuotedPlacement.Located(chosen.first, chosen.second, length == tokens.size)
        if (all.isNotEmpty()) return QuotedPlacement.Ambiguous
    }
    return QuotedPlacement.NotFound
}

private data class GlossLink(val linkId: Long, val baseLineId: Long, val baseContent: String, val anchored: Boolean)

private fun anchorRule(conn: Connection, logger: Logger, rule: QuotedMarkerRule): QuotedMarkerReport {
    var report = QuotedMarkerReport()
    val inserts = ArrayList<Triple<Long, Int, String>>()
    val bases = HashMap<Long, BaseLine>()
    val books = conn.prepareStatement("SELECT id, title FROM book WHERE title GLOB ? ORDER BY id").use { ps ->
        ps.setString(1, rule.commentaryTitleGlob)
        ps.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.getLong(1) to rs.getString(2)) } }
    }
    val linesQuery = conn.prepareStatement("SELECT id, lineIndex, content FROM line WHERE bookId = ? ORDER BY lineIndex")
    val linksQuery = conn.prepareStatement(
        """
        SELECT l.id, l.sourceLineId, bl.content,
               EXISTS (SELECT 1 FROM link_anchor x WHERE x.linkId = l.id AND x.side = 0)
        FROM link l
        JOIN connection_type ct ON ct.id = l.connectionTypeId
        JOIN book bb ON bb.id = l.sourceBookId
        JOIN line bl ON bl.id = l.sourceLineId
        WHERE l.targetLineId = ? AND ct.name = 'COMMENTARY' AND bb.title GLOB ?
        ORDER BY l.id
        """.trimIndent(),
    )
    linesQuery.use {
        linksQuery.use {
            for ((bookId, title) in books) {
                linesQuery.setLong(1, bookId)
                val lines = linesQuery.executeQuery().use { rs ->
                    buildList { while (rs.next()) add(BookLine(rs.getLong(1), rs.getInt(2), rs.getString(3).orEmpty())) }
                }
                val parsed = glossEntries(lines)
                parsed.malformed.forEach { logger.w { "Quoted marker '$title' line ${it.lineIndex + 1}: ${it.reason}" } }
                report += QuotedMarkerReport(entries = parsed.glosses.size, malformed = parsed.malformed.size)
                for (gloss in parsed.glosses) {
                    linksQuery.setLong(1, gloss.line.id)
                    linksQuery.setString(2, rule.baseTitleGlob)
                    val links = linksQuery.executeQuery().use { rs ->
                        buildList { while (rs.next()) add(GlossLink(rs.getLong(1), rs.getLong(2), rs.getString(3).orEmpty(), rs.getInt(4) != 0)) }
                    }
                    fun problem(reason: String) = logger.w { "Quoted marker '$title' line ${gloss.line.index + 1} ${gloss.marker}: $reason" }
                    when {
                        links.isEmpty() -> { report += QuotedMarkerReport(unlinked = 1); problem("no base link") }
                        links.any { it.anchored } -> report += QuotedMarkerReport(alreadyAnchored = 1)
                        else -> {
                            val (before, after) = quotationTokens(gloss)
                            val candidates = links.distinctBy { it.baseLineId }
                                .map { l -> bases.getOrPut(l.baseLineId) { BaseLine(l.baseLineId, l.baseContent) } }
                            when (val placement = locateQuotation(before, after, candidates)) {
                                is QuotedPlacement.Located -> {
                                    report += if (placement.full) QuotedMarkerReport(full = 1) else QuotedMarkerReport(partial = 1)
                                    links.filter { it.baseLineId == placement.baseLineId }
                                        .forEach { inserts += Triple(it.linkId, placement.point, gloss.label) }
                                }
                                QuotedPlacement.Ambiguous -> { report += QuotedMarkerReport(ambiguous = 1); problem("ambiguous") }
                                QuotedPlacement.NotFound -> { report += QuotedMarkerReport(notFound = 1); problem("not found") }
                            }
                        }
                    }
                }
            }
        }
    }

    val autoCommit = conn.autoCommit
    conn.autoCommit = false
    try {
        conn.prepareStatement(
            "INSERT OR IGNORE INTO link_anchor(linkId, side, charStart, charEnd, label) VALUES (?, 0, ?, NULL, ?)",
        ).use { ps ->
            for ((linkId, point, label) in inserts) {
                ps.setLong(1, linkId)
                ps.setInt(2, point)
                ps.setString(3, label)
                ps.addBatch()
            }
            ps.executeBatch()
        }
        conn.commit()
    } catch (failure: Throwable) {
        runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        conn.autoCommit = autoCommit
    }
    return report
}
