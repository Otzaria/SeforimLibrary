package io.github.kdroidfilter.seforimlibrary.common.anchors

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.core.models.SuppressionReason
import io.github.kdroidfilter.seforimlibrary.common.db.LineContentShape
import io.github.kdroidfilter.seforimlibrary.common.dh.DhExtractor
import java.sql.Connection
import java.util.TreeMap

/**
 * A commentary whose print sets a letter in the base text after each comment's dibbur, and
 * whose Sefaria refs number the comments through the chapter (`יכין ברכות, א, יב, א`: the
 * twelfth comment of chapter 1, its first segment) the way the letters run.
 *
 * With [sign], the print sets that sign instead of a letter. With [beforeDibbur], the marker stands
 * before the dibbur, and a quotation whose place the order leaves open is not anchored.
 * With [commentsPerSeif], the refs number the comments within each seif (`ביאור הלכה, א, א, ב`:
 * siman 1, seif 1, second comment).
 * With [graSeifHeadings], match the Gra only within the seif named in its ref, and omit the
 * Gra's opening seif heading from the quotation.
 * With [searchChapter], locate the quotation among the paragraphs of the numbered mitzvah
 * ([matchChapters]). A source link may name only the mitzvah, represented by its first paragraph.
 */
internal data class DibburAnchorRule(
    val commentaryTitleGlob: String,
    val baseTitleGlob: String,
    val sign: String? = null,
    val beforeDibbur: Boolean = false,
    val commentsPerSeif: Boolean = false,
    val sourceName: String? = null,
    val searchChapter: Boolean = false,
    val graSeifHeadings: Boolean = false,
) {
    init {
        require(!searchChapter || !beforeDibbur) { "searchChapter places anchors after the dibbur only" }
        require(!graSeifHeadings || commentsPerSeif && !searchChapter) {
            "Gra seif headings require links within the named seif"
        }
    }
}

internal val DIBBUR_ANCHOR_RULES = listOf(
    // Otzaria/otzaria#5953: Sefaria ships no positions for Tiferet Yisrael's letters.
    DibburAnchorRule(commentaryTitleGlob = "יכין *", baseTitleGlob = "משנה *"),
    // Sefaria's Shulchan Arukh has no marker for Biur Halacha's asterisks.
    DibburAnchorRule(
        commentaryTitleGlob = "ביאור הלכה",
        baseTitleGlob = "שולחן ערוך, אורח חיים",
        sign = "*",
        beforeDibbur = true,
        commentsPerSeif = true,
        sourceName = "Sefaria",
    ),
    // Otzaria/otzaria#8399: Sefaria's Orach Chayim has no marker for Beur HaGra (the other three parts
    // do, before the dibbur). Its text prints no letters, so they follow Sefaria's numbers in the seif.
    DibburAnchorRule(
        commentaryTitleGlob = "ביאור הגר\"א על שולחן ערוך אורח חיים",
        baseTitleGlob = "שולחן ערוך, אורח חיים",
        beforeDibbur = true,
        commentsPerSeif = true,
        sourceName = "Sefaria",
        graSeifHeadings = true,
    ),
    // Sefaria's Sefer HaChinuch has no marker for Minchat Chinuch, and often links a comment to
    // the mitzvah's first paragraph rather than the one it quotes.
    DibburAnchorRule(
        commentaryTitleGlob = "מנחת חינוך",
        baseTitleGlob = "ספר החינוך",
        sourceName = "Sefaria",
        searchChapter = true,
    ),
)

data class DibburAnchorReport(
    val candidates: Int = 0,
    val exact: Int = 0,
    val fuzzy: Int = 0,
    /** Comment lines that are not the first segment of their comment. */
    val laterSegments: Int = 0,
    val noDibbur: Int = 0,
    val noLabel: Int = 0,
    /** Links whose base line does not hold the dibbur or does not match the rule's required seif. */
    val notFound: Int = 0,
    /** Links with multiple possible positions or base lines that order could not tell apart. */
    val ambiguous: Int = 0,
    /** Links already anchored, or in a chapter that already has anchors (a rerun leaves those chapters alone). */
    val alreadyAnchored: Int = 0,
    /** Of the written anchors: comments matched in several base lines, placed by their number. */
    val resolvedByOrder: Int = 0,
    /** Exact context independently checked against a printed marker. */
    val printed: Int = 0,
    /** Of the written anchors: found in another line of the base chapter, their link moved there. */
    val relinked: Int = 0,
    /** Of the written anchors (searchChapter only): a unique opening of a dibbur whose continuation differs. */
    val partial: Int = 0,
) {
    val written: Int get() = exact + fuzzy + printed + partial
}

/**
 * Base-side point anchors, labelled with a commentary letter or sign, for the commentaries in
 * [rules] (`:generator-common:buildDibburAnchors`). Each COMMENTARY link's dibbur is located in
 * its base line by [DibburMatcher], the comments of a line in commentary order; the anchor
 * stands right after the quoted words, or right before them for a rule with [DibburAnchorRule.beforeDibbur].
 *
 * A comment linked to several base lines is searched in each only between its neighbours by
 * number, and kept only where exactly one line fits ([resolveByOrder]). Nothing is guessed: a
 * comment without a dibbur or a numbered ref, not found, or left ambiguous is counted and
 * skipped. Links that already carry a base-side anchor are left alone, so a rerun is a no-op.
 *
 * A rule with [DibburAnchorRule.searchChapter] also moves `link.sourceLineId` to the line it anchors in.
 *
 * Offsets count the full line (footnote bodies included), so this runs before
 * `buildLineNoteIndex`, and before `buildCommentarySideAnchors` reads base-side labels.
 */
fun buildDibburMatchedAnchors(conn: Connection, logger: Logger): DibburAnchorReport =
    buildDibburMatchedAnchors(conn, logger, DIBBUR_ANCHOR_RULES)

internal fun buildDibburMatchedAnchors(
    conn: Connection,
    logger: Logger,
    rules: List<DibburAnchorRule>,
    batchSize: Int = 5_000,
): DibburAnchorReport {
    check(!LineContentShape.isSplit(conn)) { "buildDibburAnchors reads line.content: run it before splitLineContent" }
    var report = DibburAnchorReport()
    for (rule in rules) {
        val r = anchorRule(conn, rule, batchSize)
        logger.i { "Dibbur anchors '${rule.commentaryTitleGlob}': $r" }
        report = report.plus(r)
    }
    return report
}

private fun DibburAnchorReport.plus(o: DibburAnchorReport) = DibburAnchorReport(
    candidates + o.candidates, exact + o.exact, fuzzy + o.fuzzy, laterSegments + o.laterSegments,
    noDibbur + o.noDibbur, noLabel + o.noLabel, notFound + o.notFound, ambiguous + o.ambiguous,
    alreadyAnchored + o.alreadyAnchored, resolvedByOrder + o.resolvedByOrder, printed + o.printed,
    relinked + o.relinked, partial + o.partial,
)

private data class Candidate(
    val linkId: Long,
    val baseLineId: Long,
    val commentaryLineId: Long,
    val commentaryBookId: Long,
    val label: CommentLabel.Letter,
    val tokens: List<DibburMatcher.Token>,
    val printedStart: PrintedBiurHalachaStart?,
    val baseBookId: Long,
    val fixedLine: Boolean,
    val sectionOnly: Boolean,
) {
    val number = hebrewNumber(label.value)

    fun possibleStarts(words: List<DibburMatcher.Word>, baseRef: String?): List<DibburMatcher.Match> {
        if (printedStart == null) return DibburMatcher.possibleStarts(tokens, words)
        return listOfNotNull(printedStart.locate(baseRef, words))
    }

    fun markerOffset(word: DibburMatcher.Word): Int = printedStart?.markerOffset(word) ?: word.visStart

    fun sameChapter(o: Candidate) = commentaryBookId == o.commentaryBookId && label.chapter == o.label.chapter
}

private data class Found(
    val candidate: Candidate,
    val baseLineIndex: Int,
    val match: DibburMatcher.Match,
    /** The printed sign's visible offset, before or after the quotation according to its rule. */
    val point: Int,
    /** The base line the link named before chapter matching. */
    val originalBaseLineId: Long = candidate.baseLineId,
) {
    /** Text order within a base chapter. */
    val position get() = baseLineIndex.toLong() shl 32 or point.toLong()
}

private fun hebrewNumber(letters: String): Int = letters.sumOf { HEBREW_VALUES[it] ?: 0 }

private val HEBREW_VALUES: Map<Char, Int> = "אבגדהוזחטיכלמנסעפצקרשת".toList().zip(
    listOf(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400),
).toMap()

private val HEBREW_NUMBER = Regex("^[א-ת]{1,4}$")

/** The printed letter of a comment line: the comment number of a 4-part ref, on its first segment only. */
internal sealed interface CommentLabel {
    data class Letter(val value: String, val chapter: String) : CommentLabel
    data object LaterSegment : CommentLabel
    data object None : CommentLabel
}

internal fun commentLabel(heRef: String?, perSeif: Boolean = false): CommentLabel {
    val parts = heRef?.split(',')?.map(String::trim) ?: return CommentLabel.None
    if (parts.size != 4) return CommentLabel.None
    if (!HEBREW_NUMBER.matches(parts[2]) || !HEBREW_NUMBER.matches(parts[3])) return CommentLabel.None
    // Per-seif comments are single segments: the last level numbers them within the seif.
    if (perSeif) return CommentLabel.Letter(parts[3], "${parts[1]}, ${parts[2]}")
    return if (parts[3] == "א") CommentLabel.Letter(parts[2], parts[1]) else CommentLabel.LaterSegment
}

// Explicit labels can occur in later comments too; `סי' תו` cites a siman, so a quote must have letters after it.
private val GRA_SEIF_LABEL =
    Regex("""^\s*ס(?:עי(?:ף|['׳])?\s*([א-ת]{1,3})['׳]?|([א-ת]{0,2}["״'׳][א-ת]{1,2}))[\s.]+""")
private val GRA_BARE_SEIF = Regex("""^\s*([א-ת]["״]?[א-ת]?)[\s.]+""")

/** Numerals that also open a quotation: `י"א` is "some say", the others are common words. */
private val NUMERAL_WORDS = setOf("י\"א", "י״א", "לא", "לו", "מה")

/** Omits a Beur HaGra heading when it names the seif of the comment; a bare number only at the seif's opening. */
internal fun withoutGraSeifHeading(dibbur: String, seif: String, firstComment: Boolean): String {
    val label = GRA_SEIF_LABEL.find(dibbur)
    if (label != null) {
        val number = label.groupValues[1].ifEmpty { label.groupValues[2] }.filter { it in 'א'..'ת' }
        val named = number.all { it in HEBREW_VALUES } && hebrewNumber(number) == hebrewNumber(seif)
        return if (named) dibbur.substring(label.range.last + 1) else dibbur
    }
    val bare = GRA_BARE_SEIF.find(dibbur)?.takeIf { firstComment } ?: return dibbur
    val number = bare.groupValues[1]
    if (number in NUMERAL_WORDS || number.filter { it in 'א'..'ת' } != seif) return dibbur
    return dibbur.substring(bare.range.last + 1)
}

private fun graBaseSeif(baseRef: String?, baseTitle: String): String? {
    val prefix = "$baseTitle,"
    if (baseRef == null || !baseRef.startsWith(prefix)) return null
    val parts = baseRef.substring(prefix.length).split(',')
    if (parts.size != 2) return null
    val siman = parts[0].trim()
    val seif = parts[1].trim()
    if (!HEBREW_NUMBER.matches(siman) || !HEBREW_NUMBER.matches(seif)) return null
    return "$siman, $seif"
}

private fun anchorRule(conn: Connection, rule: DibburAnchorRule, batchSize: Int): DibburAnchorReport {
    val perSeif = rule.commentsPerSeif
    var candidates = 0
    var later = 0
    var noDibbur = 0
    var noLabel = 0
    var already = 0
    var wrongSeif = 0
    val commentsLinkedOutsideSeif = HashSet<Long>()
    val byBaseLine = LinkedHashMap<Long, MutableList<Candidate>>()
    // Neighbours a previous run anchored are not reloaded, so their chapters are not matched again.
    val anchoredChapters = HashSet<Pair<Long, String>>()
    // A second link between the same two lines takes the first one's anchor.
    val duplicates = HashMap<Pair<Long, Long>, MutableList<Candidate>>()

    // Other anchor rules never move links and need no range/coverage lookups.
    val fixedLine = if (rule.searchChapter) """
        EXISTS (SELECT 1 FROM link_range r WHERE r.linkId = l.id AND r.side = 0)
        OR EXISTS (SELECT 1 FROM link_coverage v WHERE v.linkId = l.id AND v.side = 0)
    """.trimIndent() else "0"

    val sectionOnly = if (rule.searchChapter) """
        EXISTS (SELECT 1 FROM link_suppressed_side s WHERE s.linkId = l.id AND s.side = 0
                AND (s.reasonMask & ${SuppressionReason.ANCHOR_NOT_SEGMENT}) != 0)
    """.trimIndent() else "0"

    val baseRef = if (rule.graSeifHeadings) "(SELECT heRef FROM line WHERE id = l.sourceLineId)" else "NULL"

    // Start with the matching books, then visit their indexed links, even before ANALYZE.
    conn.prepareStatement(
        """
        SELECT l.id, l.sourceLineId, l.targetLineId, cl.heRef, cl.content, l.targetBookId,
               EXISTS (SELECT 1 FROM link_anchor x WHERE x.linkId = l.id AND x.side = 0),
               l.sourceBookId, $fixedLine, $sectionOnly, $baseRef
        FROM book cb
        CROSS JOIN link l INDEXED BY idx_link_target_book ON l.targetBookId = cb.id
        JOIN book bb ON bb.id = l.sourceBookId
        JOIN connection_type ct ON ct.id = l.connectionTypeId
        JOIN line cl ON cl.id = l.targetLineId
        WHERE ct.name = 'COMMENTARY'
          AND cb.title GLOB ? AND bb.title GLOB ?
          AND (? IS NULL OR (bb.sourceId = cb.sourceId AND cb.sourceId = (SELECT id FROM source WHERE name = ?)))
        ORDER BY l.sourceLineId, cb.id, cl.lineIndex, l.id
        """.trimIndent(),
    ).use { ps ->
        ps.setString(1, rule.commentaryTitleGlob)
        ps.setString(2, rule.baseTitleGlob)
        ps.setString(3, rule.sourceName)
        ps.setString(4, rule.sourceName)
        ps.executeQuery().use { rs ->
            while (rs.next()) {
                candidates++
                val commentaryRef = rs.getString(4)
                val parsedLabel = commentLabel(commentaryRef, perSeif)
                // A repeated dibbur can match the wrong seif. Exclude mismatched links before
                // they influence the order of the other quotations on either line.
                if (rule.graSeifHeadings && parsedLabel is CommentLabel.Letter &&
                    graBaseSeif(rs.getString(11), rule.baseTitleGlob) != parsedLabel.chapter
                ) {
                    wrongSeif++
                    commentsLinkedOutsideSeif += rs.getLong(3)
                    continue
                }
                if (rs.getInt(7) != 0) {
                    already++
                    if (parsedLabel is CommentLabel.Letter) {
                        anchoredChapters += rs.getLong(6) to parsedLabel.chapter
                    }
                    continue
                }
                val label = when (parsedLabel) {
                    is CommentLabel.Letter -> parsedLabel
                    CommentLabel.LaterSegment -> { later++; continue }
                    CommentLabel.None -> { noLabel++; continue }
                }
                val dh = DhExtractor.extract(rs.getString(5) ?: "", DhExtractor.Format.BOLD)
                val quoted = dh?.display?.let {
                    if (rule.graSeifHeadings) {
                        withoutGraSeifHeading(it, label.chapter.substringAfter(", "), firstComment = label.value == "א")
                    } else it
                }
                val tokens = quoted?.let { DibburMatcher.tokens(it) }.orEmpty()
                if (tokens.isEmpty()) {
                    noDibbur++
                    continue
                }
                val printed = if (perSeif && rule.sign != null) PrintedBiurHalachaStart.get(commentaryRef, dh?.display) else null
                val c = Candidate(
                    rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(6), label, tokens, printed,
                    rs.getLong(8), rs.getInt(9) != 0, rs.getInt(10) != 0,
                )
                val line = byBaseLine.getOrPut(c.baseLineId) { ArrayList() }
                if (line.any { it.commentaryLineId == c.commentaryLineId }) {
                    duplicates.getOrPut(c.commentaryLineId to c.baseLineId) { ArrayList() } += c
                } else {
                    line += c
                }
            }
        }
    }
    if (anchoredChapters.isNotEmpty()) {
        for (list in byBaseLine.values) {
            already += list.count { (it.commentaryBookId to it.label.chapter) in anchoredChapters }
            list.removeAll { (it.commentaryBookId to it.label.chapter) in anchoredChapters }
        }
        for (list in duplicates.values) {
            already += list.count { (it.commentaryBookId to it.label.chapter) in anchoredChapters }
            list.removeAll { (it.commentaryBookId to it.label.chapter) in anchoredChapters }
        }
    }

    val matches = if (rule.searchChapter) {
        matchChapters(conn, byBaseLine.values.flatten(), duplicates)
    } else {
        matchLinkedLines(conn, byBaseLine, rule.beforeDibbur, commentsLinkedOutsideSeif)
    }
    val accepted = matches.found.toMutableList()
    var notFound = matches.notFound + wrongSeif
    val placed = accepted.associateBy { it.candidate.commentaryLineId to it.originalBaseLineId }
    for ((key, extra) in duplicates) {
        val f = placed[key]
        if (f == null) {
            notFound += extra.size
        } else {
            extra.forEach { accepted += f.copy(candidate = it.copy(baseLineId = f.candidate.baseLineId), originalBaseLineId = it.baseLineId) }
        }
    }
    val moved = accepted.filter { it.candidate.baseLineId != it.originalBaseLineId }

    val autoCommit = conn.autoCommit
    conn.autoCommit = false
    try {
        if (moved.isNotEmpty()) conn.prepareStatement("UPDATE link SET sourceLineId = ? WHERE id = ?").use { ps ->
            for (f in moved) {
                ps.setLong(1, f.candidate.baseLineId)
                ps.setLong(2, f.candidate.linkId)
                ps.addBatch()
            }
            ps.executeBatch()
        }
        conn.prepareStatement(
            "INSERT OR IGNORE INTO link_anchor(linkId, side, charStart, charEnd, label) VALUES (?, 0, ?, NULL, ?)",
        ).use { ps ->
            var pending = 0
            for (f in accepted) {
                ps.setLong(1, f.candidate.linkId)
                ps.setInt(2, f.point)
                ps.setString(3, rule.sign ?: f.candidate.label.value)
                ps.addBatch()
                if (++pending >= batchSize) {
                    ps.executeBatch()
                    pending = 0
                }
            }
            if (pending > 0) ps.executeBatch()
        }
        if (rule.searchChapter) exposeMatchedBasePoints(conn, accepted.map { it.candidate.linkId })
        conn.commit()
    } catch (failure: Throwable) {
        runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        conn.autoCommit = autoCommit
    }

    return DibburAnchorReport(
        candidates = candidates,
        exact = accepted.count { it.match.quality == DibburMatcher.Quality.EXACT },
        fuzzy = accepted.count { it.match.quality == DibburMatcher.Quality.FUZZY },
        partial = accepted.count { it.match.quality == DibburMatcher.Quality.PARTIAL },
        printed = accepted.count { it.match.quality == DibburMatcher.Quality.PRINTED },
        laterSegments = later,
        noDibbur = noDibbur,
        noLabel = noLabel,
        notFound = notFound,
        ambiguous = matches.ambiguous,
        alreadyAnchored = already,
        resolvedByOrder = matches.resolvedByOrder,
        relinked = moved.size,
    )
}

private data class Placements(
    val found: List<Found>, val notFound: Int, val ambiguous: Int, val resolvedByOrder: Int = 0,
)

private fun matchLinkedLines(
    conn: Connection,
    byBaseLine: Map<Long, List<Candidate>>,
    beforeDibbur: Boolean,
    commentsLinkedOutsideSeif: Set<Long>,
): Placements {
    data class BaseLine(val words: List<DibburMatcher.Word>, val index: Int, val heRef: String?)
    val baseLines = HashMap<Long, BaseLine>()
    conn.prepareStatement("SELECT content, lineIndex, heRef FROM line WHERE id = ?").use { ps ->
        for (baseLineId in byBaseLine.keys) {
            ps.setLong(1, baseLineId)
            baseLines[baseLineId] = ps.executeQuery().use { rs ->
                if (rs.next()) BaseLine(DibburMatcher.words(rs.getString(1) ?: ""), rs.getInt(2), rs.getString(3))
                else BaseLine(emptyList(), 0, null)
            }
        }
    }

    // A comment linked to several base lines (a range) is matched after the others, so a match in
    // the wrong line cannot push the in-order search past that line's own comments.
    val linesPerComment = byBaseLine.values.flatten().groupBy { it.commentaryLineId }
        .mapValues { (_, v) -> v.mapTo(HashSet()) { it.baseLineId }.size }
    // Even after rejecting its other links, a Gra comment with conflicting source links
    // must fit between the seif's own anchored neighbours.
    fun hasOneLinkedLine(c: Candidate): Boolean =
        c.commentaryLineId !in commentsLinkedOutsideSeif && linesPerComment.getValue(c.commentaryLineId) == 1
    fun found(c: Candidate, lineIndex: Int, words: List<DibburMatcher.Word>, match: DibburMatcher.Match): Found {
        val point = if (beforeDibbur) c.markerOffset(words[match.firstWord]) else match.visEnd
        return Found(c, lineIndex, match, point)
    }
    val accepted = ArrayList<Found>()
    var notFound = 0
    var ambiguousStarts = 0
    for ((baseLineId, list) in byBaseLine) {
        val (words, lineIndex, baseRef) = baseLines.getValue(baseLineId)
        val single = list.filter(::hasOneLinkedLine)
        val matches = if (beforeDibbur) {
            val result = DibburMatcher.orderedStarts(single.map { it.possibleStarts(words, baseRef) })
            ambiguousStarts += result.ambiguousCount
            notFound += result.matches.count { it == null } - result.ambiguousCount
            result.matches
        } else {
            DibburMatcher.matchInOrder(words, single.map { it.tokens }).also { matches -> notFound += matches.count { it == null } }
        }
        single.zip(matches).forEach { (c, m) ->
            if (m != null) accepted += found(c, lineIndex, words, m)
        }
    }

    // Each line's anchored comments bound where a multi-line comment may stand in it, by number.
    val acceptedByLine = accepted.groupBy { it.candidate.baseLineId }
    val options = ArrayList<Found>()
    for ((baseLineId, list) in byBaseLine) {
        val (words, lineIndex, baseRef) = baseLines.getValue(baseLineId)
        val neighbours = acceptedByLine[baseLineId].orEmpty()
        val placed = ArrayList<Found>()
        // In number order, so consecutive multi-line comments keep their order too.
        for (c in list.filterNot(::hasOneLinkedLine).sortedBy { it.number }) {
            // Multiple possible starting points of a preceding range cannot bound another one.
            val bounds = (if (beforeDibbur) neighbours else neighbours + placed).filter { it.candidate.sameChapter(c) }
            val after = bounds.filter { it.candidate.number < c.number }.maxOfOrNull { it.point } ?: -1
            val before = bounds.filter { it.candidate.number > c.number }.minOfOrNull { it.point } ?: Int.MAX_VALUE
            if (beforeDibbur) {
                val starts = c.possibleStarts(words, baseRef).filter {
                    val start = c.markerOffset(words[it.firstWord])
                    start > after && start < before
                }
                if (starts.isEmpty()) notFound++
                starts.forEach { placed += found(c, lineIndex, words, it) }
            } else {
                val fromWord = words.indexOfFirst { it.visEnd > after }.let { if (it < 0) words.size else it }
                val m = DibburMatcher.find(c.tokens, words, fromWord)
                if (m != null && m.visEnd < before) placed += found(c, lineIndex, words, m) else notFound++
            }
        }
        options += placed
    }
    val ambiguous = ArrayList<List<Found>>()
    for (group in options.groupBy { it.candidate.commentaryLineId }.values) {
        if (group.size == 1) accepted += group else ambiguous += group
    }
    val resolved = resolveByOrder(ambiguous, accepted)
    accepted += resolved
    return Placements(
        accepted, notFound, ambiguousStarts + ambiguous.sumOf { group -> group.distinctBy { it.candidate.linkId }.size } - resolved.size,
        resolved.size,
    )
}

/**
 * Places a comment found in several base lines by its number, which runs through the chapter:
 * a line fits when the chapter's anchored comments in the other candidate lines are lower
 * before it and higher after it, and those in the line itself stand before or after it in
 * number order. Only a single fitting line, backed by at least one anchored neighbour, is used.
 */
private fun resolveByOrder(ambiguous: List<List<Found>>, accepted: List<Found>): List<Found> {
    val byLine = accepted.groupBy { it.candidate.baseLineId }
    val resolved = ArrayList<Found>()
    for (options in ambiguous) {
        val c = options.first().candidate
        val fitting = options.filter { option ->
            var evidence = false
            val consistent = options.all { other ->
                byLine[other.candidate.baseLineId].orEmpty().filter { it.candidate.sameChapter(c) }.all { n ->
                    evidence = true
                    when {
                        other.baseLineIndex < option.baseLineIndex -> n.candidate.number < c.number
                        other.baseLineIndex > option.baseLineIndex -> n.candidate.number > c.number
                        n.candidate.number < c.number -> n.point <= option.point
                        else -> n.point >= option.point
                    }
                }
            }
            consistent && evidence
        }
        fitting.singleOrNull()?.let { resolved += it }
    }
    return resolved
}

private class ChapterLine(val id: Long, val index: Int, content: String) {
    val words by lazy(LazyThreadSafetyMode.NONE) { DibburMatcher.words(content) }
}

private data class Choices(val number: Int, val hits: List<Found>)

/**
 * A first-paragraph link can represent a whole mitzvah. Use the commentary's number and verify it
 * against the linked base ref before searching. Even a hit on the linked line must be unambiguous
 * in its chapter. Range/coverage links and comments linked to several paragraphs may be anchored
 * in an existing linked paragraph only. If any duplicate has a range, their group stays together.
 */
private fun matchChapters(
    conn: Connection, candidates: List<Candidate>, duplicates: Map<Pair<Long, Long>, List<Candidate>>,
): Placements {
    if (candidates.isEmpty()) return Placements(emptyList(), 0, 0)
    val primary = candidates.map { c ->
        val copies = duplicates[c.commentaryLineId to c.baseLineId].orEmpty()
        if (copies.isEmpty()) c else c.copy(
            fixedLine = c.fixedLine || copies.any { it.fixedLine },
            sectionOnly = c.sectionOnly && copies.all { it.sectionOnly },
        )
    }
    val multi = primary.groupingBy { it.commentaryLineId }.eachCount()
    val result = ArrayList<Found>()
    var ambiguous = 0
    conn.prepareStatement("SELECT id, lineIndex, heRef, content FROM line WHERE bookId = ? ORDER BY lineIndex").use { ps ->
        for ((bookId, book) in primary.groupBy { it.baseBookId }) {
            val chapters = HashMap<String, MutableList<ChapterLine>>()
            val chapterByLine = HashMap<Long, String>()
            val needed = book.mapTo(HashSet()) { it.label.chapter }
            ps.setLong(1, bookId)
            ps.executeQuery().use { rs ->
                while (rs.next()) {
                    val parts = rs.getString(3)?.split(',') ?: continue
                    if (parts.size != 3) continue
                    val chapter = parts[1].trim()
                    if (chapter !in needed || !HEBREW_NUMBER.matches(chapter) || !HEBREW_NUMBER.matches(parts[2].trim())) continue
                    val line = ChapterLine(rs.getLong(1), rs.getInt(2), rs.getString(4).orEmpty())
                    chapters.getOrPut(chapter) { ArrayList() } += line
                    chapterByLine[line.id] = chapter
                }
            }
            val valid = book.filter { chapterByLine[it.baseLineId] == it.label.chapter }
            for ((chapter, related) in valid.groupBy { it.label.chapter }) {
                // Release the tokenized paragraphs as soon as this mitzvah is complete.
                val lines = chapters.remove(chapter) ?: continue
                for (comments in related.groupBy { it.commentaryBookId }.values) {
                    val placed = matchChapter(lines, comments, multi)
                    ambiguous += placed.ambiguous
                    result += placed.found
                }
            }
        }
    }
    return Placements(result, candidates.size - result.size - ambiguous, ambiguous)
}

private fun matchChapter(
    lines: List<ChapterLine>, comments: List<Candidate>, linksPerComment: Map<Long, Int>,
): Placements {
    var ambiguous = 0
    val local = ArrayList<Choices>()
    val declared = ArrayList<Pair<Choices, Choices>>()
    val exact = ArrayList<Choices>()
    val fuzzy = ArrayList<Choices>()
    val openings = ArrayList<Choices>()
    for ((number, group) in comments.groupBy { it.number }) {
        val c = group.first()
        // Distinct target lines claiming the same section cannot disambiguate each other.
        if (group.any { it.commentaryLineId != c.commentaryLineId }) {
            ambiguous += group.size
            continue
        }
        val byLine = group.associateBy { it.baseLineId }
        val mayMove = linksPerComment.getValue(c.commentaryLineId) == 1 && !c.fixedLine
        val evidence = quotationEvidence(c, byLine, lines)
        fun allowed(hits: List<Found>) = if (mayMove) hits else hits.filter { it.candidate.baseLineId in byLine }
        when {
            evidence.full.isNotEmpty() -> {
                val hits = allowed(evidence.full)
                // An explicitly cited paragraph is independent evidence; the first paragraph
                // standing in for a whole mitzvah is not. Repetition *in* an explicit paragraph
                // still needs neighbouring anchors to distinguish the positions.
                val explicit = hits.filter { hit -> byLine[hit.candidate.baseLineId]?.sectionOnly == false }
                if (hits.size == 1 && evidence.full.size == 1 && hits.single().candidate.baseLineId in byLine) {
                    local += Choices(number, hits)
                } else if (explicit.isNotEmpty()) {
                    declared += Choices(number, explicit) to Choices(number, hits)
                } else {
                    exact += Choices(number, hits)
                }
            }
            evidence.near.isNotEmpty() -> fuzzy += Choices(number, allowed(evidence.near))
            evidence.prefix.size == 1 -> openings += Choices(number, allowed(evidence.prefix))
            evidence.prefix.isNotEmpty() -> ambiguous++
        }
    }
    val pinned = TreeMap<Int, Found>()
    // Stronger evidence bounds each later pass. Contradictory proposals are never
    // accepted on the strength of SQL iteration order or the section's number alone.
    ambiguous += placeUnique(local, pinned)
    val consistent = ArrayList<Choices>()
    for ((paragraph, chapter) in declared) {
        if (withinBounds(paragraph, pinned).isEmpty()) exact += chapter else consistent += paragraph
    }
    for (tier in listOf(consistent, exact, fuzzy, openings)) ambiguous += placeUnique(tier, pinned)
    return Placements(pinned.values.toList(), comments.size - pinned.size - ambiguous, ambiguous)
}

private data class Evidence(val full: List<Found>, val near: List<Found>, val prefix: List<Found>)

/** The best whole-quote evidence is chosen across the entire chapter, before applying bounds. */
private fun quotationEvidence(c: Candidate, byLine: Map<Long, Candidate>, lines: List<ChapterLine>): Evidence {
    val full = ArrayList<Found>()
    val near = ArrayList<Found>()
    val prefix = ArrayList<Found>()
    var longest = 0
    fun located(line: ChapterLine, m: DibburMatcher.Match): Found {
        val original = byLine[line.id] ?: c
        return Found(original.copy(baseLineId = line.id), line.index, m, m.visEnd, original.baseLineId)
    }
    for (line in lines) {
        val evidence = DibburMatcher.chapterMatches(c.tokens, line.words)
        full += evidence.exact.map { located(line, it) }
        if (evidence.openingLength > longest) {
            prefix.clear()
            longest = evidence.openingLength
        }
        if (evidence.openingLength == longest) prefix += evidence.openings.map { located(line, it) }
    }
    if (full.isEmpty() && c.tokens.size >= 3) {
        for (line in lines) {
            near += DibburMatcher.chapterTypos(c.tokens, line.words).map { located(line, it) }
        }
    }
    return Evidence(full, near, prefix)
}

private fun withinBounds(choice: Choices, pinned: TreeMap<Int, Found>): List<Found> {
    val lower = pinned.lowerEntry(choice.number)?.value?.position ?: -1L
    val upper = pinned.higherEntry(choice.number)?.value?.position ?: Long.MAX_VALUE
    return choice.hits.filter { it.position > lower && it.position < upper }
}

/** Place only unique endpoints between strict neighbours. Retry ties after new neighbours are known. */
private fun placeUnique(choices: List<Choices>, pinned: TreeMap<Int, Found>): Int {
    var pending = choices.filter { it.hits.isNotEmpty() }
    var conflicts = 0
    while (pending.isNotEmpty()) {
        val proposed = ArrayList<Pair<Int, Found>>()
        val ties = ArrayList<Choices>()
        for (choice in pending) {
            val fits = withinBounds(choice, pinned)
            if (fits.size == 1) proposed += choice.number to fits.single()
            else if (fits.size > 1) ties += Choices(choice.number, fits)
        }
        val ordered = proposed.sortedBy { it.first }
        // Both sides of an inversion are suspect. Prefix maxima and suffix minima mark them in O(n).
        val bad = BooleanArray(ordered.size)
        var max = -1L
        for (i in ordered.indices) {
            val pos = ordered[i].second.position
            if (pos <= max) bad[i] = true
            max = maxOf(max, pos)
        }
        var min = Long.MAX_VALUE
        for (i in ordered.indices.reversed()) {
            val pos = ordered[i].second.position
            if (pos >= min) bad[i] = true
            min = minOf(min, pos)
        }
        for ((i, placement) in ordered.withIndex()) {
            if (bad[i]) conflicts++ else pinned[placement.first] = placement.second
        }
        if (bad.all { it }) return conflicts + ties.size
        pending = ties
    }
    return conflicts
}
