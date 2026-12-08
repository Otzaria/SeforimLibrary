package io.github.kdroidfilter.seforimlibrary.common.anchors

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.db.LineContentShape
import io.github.kdroidfilter.seforimlibrary.common.dh.DhExtractor
import java.sql.Connection

/**
 * A commentary whose print sets a letter in the base text after each comment's dibbur, and
 * whose Sefaria refs number the comments through the chapter (`יכין ברכות, א, יב, א`: the
 * twelfth comment of chapter 1, its first segment) the way the letters run.
 *
 * With [sign], the print instead sets that sign before the dibbur. With [commentsPerSeif], the
 * refs number the comments within each seif (`ביאור הלכה, א, א, ב`: siman 1, seif 1, second comment).
 * With [searchChapter], a dibbur missing from its linked base line is also searched in the other
 * lines of the base chapter, and the link moves to the line where it is found ([placeInChapter]).
 * Anchors out of number order in their chapter are searched again the same way.
 */
internal data class DibburAnchorRule(
    val commentaryTitleGlob: String,
    val baseTitleGlob: String,
    val sign: String? = null,
    val commentsPerSeif: Boolean = false,
    val sourceName: String? = null,
    val searchChapter: Boolean = false,
) {
    init {
        require(!searchChapter || sign == null) { "searchChapter places anchors after the dibbur only" }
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
        commentsPerSeif = true,
        sourceName = "Sefaria",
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
    /** Links whose base line does not hold the dibbur (also the other lines of a comment placed elsewhere). */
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
    /** Of the written anchors (searchChapter only): the opening of a long dibbur the base words otherwise further on. */
    val partial: Int = 0,
) {
    val written: Int get() = exact + fuzzy + printed + partial
}

/**
 * Base-side point anchors, labelled with the printed letter or sign, for the commentaries in
 * [rules] (`:generator-common:buildDibburAnchors`). Each COMMENTARY link's dibbur is located in
 * its base line by [DibburMatcher], the comments of a line in commentary order; the anchor
 * stands right after the quoted words, or right before them for a rule with a sign.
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
    /** The base line the link named before [placeInChapter] moved it. */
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

private fun anchorRule(conn: Connection, rule: DibburAnchorRule, batchSize: Int): DibburAnchorReport {
    val perSeif = rule.commentsPerSeif
    var candidates = 0
    var later = 0
    var noDibbur = 0
    var noLabel = 0
    var already = 0
    val byBaseLine = LinkedHashMap<Long, MutableList<Candidate>>()
    // Neighbours a previous run anchored are not reloaded, so their chapters are not matched again.
    val anchoredChapters = HashSet<Pair<Long, String>>()
    // A second link between the same two lines takes the first one's anchor.
    val duplicates = HashMap<Pair<Long, Long>, MutableList<Candidate>>()

    // Start with the matching books, then visit their indexed links, even before ANALYZE.
    conn.prepareStatement(
        """
        SELECT l.id, l.sourceLineId, l.targetLineId, cl.heRef, cl.content, l.targetBookId,
               EXISTS (SELECT 1 FROM link_anchor x WHERE x.linkId = l.id AND x.side = 0)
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
                if (rs.getInt(7) != 0) {
                    already++
                    (commentLabel(rs.getString(4), perSeif) as? CommentLabel.Letter)
                        ?.let { anchoredChapters += rs.getLong(6) to it.chapter }
                    continue
                }
                val label = when (val l = commentLabel(rs.getString(4), perSeif)) {
                    is CommentLabel.Letter -> l
                    CommentLabel.LaterSegment -> { later++; continue }
                    CommentLabel.None -> { noLabel++; continue }
                }
                val dh = DhExtractor.extract(rs.getString(5) ?: "", DhExtractor.Format.BOLD)
                val tokens = dh?.let { DibburMatcher.tokens(it.display) }.orEmpty()
                if (tokens.isEmpty()) {
                    noDibbur++
                    continue
                }
                val printed = if (perSeif) PrintedBiurHalachaStart.get(rs.getString(4), dh?.display) else null
                val c = Candidate(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(6), label, tokens, printed)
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
    val beforeDibbur = rule.sign != null
    fun found(c: Candidate, lineIndex: Int, words: List<DibburMatcher.Word>, match: DibburMatcher.Match): Found {
        val point = if (beforeDibbur) c.markerOffset(words[match.firstWord]) else match.visEnd
        return Found(c, lineIndex, match, point)
    }
    val accepted = ArrayList<Found>()
    val missing = ArrayList<Candidate>()
    var notFound = 0
    var ambiguousStarts = 0
    for ((baseLineId, list) in byBaseLine) {
        val (words, lineIndex, baseRef) = baseLines.getValue(baseLineId)
        val single = list.filter { linesPerComment.getValue(it.commentaryLineId) == 1 }
        val matches = if (beforeDibbur) {
            val result = DibburMatcher.orderedStarts(single.map { it.possibleStarts(words, baseRef) })
            ambiguousStarts += result.ambiguousCount
            notFound += result.matches.count { it == null } - result.ambiguousCount
            result.matches
        } else {
            DibburMatcher.matchInOrder(words, single.map { it.tokens }).also { matches -> notFound += matches.count { it == null } }
        }
        single.zip(matches).forEach { (c, m) ->
            if (m != null) accepted += found(c, lineIndex, words, m) else missing += c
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
        for (c in list.filter { linesPerComment.getValue(it.commentaryLineId) > 1 }.sortedBy { it.number }) {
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
    if (rule.searchChapter) {
        // A comment linked to several lines keeps its links: moving one would stack it on another.
        val disordered = outOfOrder(accepted).filter { linesPerComment.getValue(it.candidate.commentaryLineId) == 1 }
        accepted.removeAll(disordered)
        notFound += disordered.size
        // A disordered dibbur is in the base as quoted, so its opening alone is no evidence.
        val inChapter = placeInChapter(conn, missing + disordered.map { it.candidate }, accepted, disordered.mapTo(HashSet()) { it.candidate.linkId })
        accepted += inChapter
        notFound -= inChapter.size
    }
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
        conn.prepareStatement("UPDATE link SET sourceLineId = ? WHERE id = ?").use { ps ->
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
        ambiguous = ambiguousStarts + ambiguous.sumOf { group -> group.distinctBy { it.candidate.linkId }.size } - resolved.size,
        alreadyAnchored = already,
        resolvedByOrder = resolved.size,
        relinked = moved.size,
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

/**
 * Places [missing] in their base line's chapter (heRef without its last part), only where the dibbur
 * occurs once between the anchored comments numbered below and above it, or failing that anywhere,
 * by its opening ([longestOpening]). Links with a base-side
 * range or coverage stay, since moving their line would leave those behind.
 */
private fun placeInChapter(
    conn: Connection, missing: List<Candidate>, accepted: List<Found>, disordered: Set<Long> = emptySet(),
): List<Found> {
    if (missing.isEmpty()) return emptyList()
    val movable = HashSet<Long>()
    val baseOf = HashMap<Long, Pair<Long, String>>()
    conn.prepareStatement(
        """
        SELECT b.bookId, b.heRef,
               NOT EXISTS (SELECT 1 FROM link_range r WHERE r.linkId = ? AND r.side = 0)
               AND NOT EXISTS (SELECT 1 FROM link_coverage v WHERE v.linkId = ? AND v.side = 0)
        FROM line b WHERE b.id = ?
        """.trimIndent(),
    ).use { ps ->
        for (c in missing) {
            ps.setLong(1, c.linkId)
            ps.setLong(2, c.linkId)
            ps.setLong(3, c.baseLineId)
            ps.executeQuery().use { rs ->
                if (rs.next() && rs.getString(2) != null) {
                    baseOf[c.baseLineId] = rs.getLong(1) to rs.getString(2)
                    if (rs.getInt(3) != 0) movable += c.linkId
                }
            }
        }
    }
    val chapters = HashMap<Pair<Long, String>, List<ChapterLine>>()
    conn.prepareStatement("SELECT id, lineIndex, heRef, content FROM line WHERE bookId = ? ORDER BY lineIndex").use { ps ->
        for (bookId in baseOf.values.mapTo(HashSet()) { it.first }) {
            ps.setLong(1, bookId)
            ps.executeQuery().use { rs ->
                val lines = ArrayList<Pair<String, ChapterLine>>()
                while (rs.next()) {
                    val ref = rs.getString(3) ?: continue
                    lines += chapterOf(ref) to ChapterLine(rs.getLong(1), rs.getInt(2), rs.getString(4) ?: "")
                }
                lines.groupBy({ it.first }, { it.second }).forEach { (chapter, list) -> chapters[bookId to chapter] = list }
            }
        }
    }

    val placed = accepted.toMutableList()
    val result = ArrayList<Found>()
    fun place(f: Found) {
        placed += f
        result += f
    }
    fun bounds(c: Candidate): LongRange {
        val neighbours = placed.filter { it.candidate.sameChapter(c) && it.candidate.number != c.number }
        val after = neighbours.filter { it.candidate.number < c.number }.maxOfOrNull { it.position } ?: -1L
        val before = neighbours.filter { it.candidate.number > c.number }.minOfOrNull { it.position } ?: Long.MAX_VALUE
        return after + 1 until before
    }
    // Openings come second, so a long dibbur's opening cannot take a later comment's full dibbur.
    val byOpening = ArrayList<Pair<Candidate, List<ChapterLine>>>()
    for (c in missing.filter { it.linkId in movable }.sortedBy { it.number }) {
        val (bookId, ref) = baseOf[c.baseLineId] ?: continue
        val lines = chapters[bookId to chapterOf(ref)] ?: continue
        val range = bounds(c)
        val exactAll = chapterHits(c, c.tokens, lines, fuzzy = false)
        val exact = exactAll.filter { it.position in range }
        val typos = if (exact.isEmpty() && c.tokens.size >= 3) chapterHits(c, c.tokens, lines, fuzzy = true) else emptyList()
        val found = (if (exact.isEmpty()) typos.filter { it.position in range } else exact).singleOrNull()
        when {
            found != null -> place(found)
            exactAll.isEmpty() && typos.isEmpty() && c.linkId !in disordered -> byOpening += c to lines
        }
    }
    for ((c, lines) in byOpening) longestOpening(c, lines, bounds(c))?.let(::place)
    return result
}

private fun chapterHits(c: Candidate, tokens: List<DibburMatcher.Token>, lines: List<ChapterLine>, fuzzy: Boolean) =
    lines.flatMap { line ->
        DibburMatcher.findAll(tokens, line.words, fuzzy).map { m ->
            Found(c.copy(baseLineId = line.id), line.lineIndex, m, m.visEnd, c.baseLineId)
        }
    }

/**
 * A long dibbur the base words differently further on (`שלא להותיר דבר מבשר חגיגת י"ד` for
 * `…חגיגת ארבעה עשר`): its longest opening of three tokens or more, found once in the whole chapter
 * and within [range]. The anchor then follows that opening.
 */
private fun longestOpening(c: Candidate, lines: List<ChapterLine>, range: LongRange): Found? {
    for (size in c.tokens.size - 1 downTo OPENING_MIN_TOKENS) {
        val hits = chapterHits(c, c.tokens.subList(0, size), lines, fuzzy = false)
        if (hits.isEmpty()) continue
        val hit = hits.singleOrNull()?.takeIf { it.position in range } ?: return null
        return hit.copy(match = hit.match.copy(quality = DibburMatcher.Quality.PARTIAL))
    }
    return null
}

private const val OPENING_MIN_TOKENS = 3

/** Anchors that stand before a lower-numbered comment of their chapter, or after a higher one. */
private fun outOfOrder(accepted: List<Found>): Set<Found> {
    val bad = HashSet<Found>()
    for (chapter in accepted.groupBy { it.candidate.commentaryBookId to it.candidate.label.chapter }.values) {
        for (a in chapter) for (b in chapter) {
            if (a.candidate.number < b.candidate.number && a.position > b.position) {
                bad += a
                bad += b
            }
        }
    }
    return bad
}

private class ChapterLine(val id: Long, val lineIndex: Int, content: String) {
    val words by lazy { DibburMatcher.words(content) }
}

private fun chapterOf(heRef: String) = heRef.substringBeforeLast(',').trim()
