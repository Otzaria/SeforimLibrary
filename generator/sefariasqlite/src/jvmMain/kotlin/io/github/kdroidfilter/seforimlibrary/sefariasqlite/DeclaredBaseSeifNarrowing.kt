package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.db.LineContentShape
import java.sql.Connection

/**
 * Narrows ambiguous declared-base links only when an explicit printed section
 * or a numbered, anchored inline marker independently identifies the base.
 *
 * The evidence must agree with the line's Seifim leaf AND its siman. Link-derived
 * labels alone cannot choose between the very links from which they were built.
 * Conflicting evidence, unreadable text and unsupported addresses leave links
 * unchanged. No link is deleted and non-Shulchan-Aruch bases are not considered.
 *
 * A target range is lowered only if it is outside the independently confirmed
 * section on EVERY covered line; a base range is never narrowed.
 */
internal fun narrowDeclaredBasesToSeif(conn: Connection): DeclaredBaseNarrowingResult {
    check(conn.autoCommit) { "narrowDeclaredBasesToSeif requires an unowned JDBC connection" }
    val structures = conn.prepareStatement(
        """
        SELECT s.id, s.bookId, b.heRef, b.collectiveTitleEn
        FROM alt_toc_structure s JOIN book b ON b.id = s.bookId
        WHERE s.key = ? ORDER BY s.bookId
        """.trimIndent(),
    ).use { st ->
        st.setString(1, SEIFIM_STRUCTURE_KEY)
        st.executeQuery().use { rs ->
            buildList {
                while (rs.next()) add(SeifimBook(rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getString(4)))
            }
        }
    }
    val split = LineContentShape.isSplit(conn)
    var ambiguous = 0
    var resolved = 0
    val demoted = ArrayList<Long>()
    conn.prepareStatement(
        "SELECT ${LineContentShape.contentExpr(split)} FROM line l ${LineContentShape.contentJoin(split)} WHERE l.id = ? AND typeof(${LineContentShape.contentExpr(split)}) = 'text'",
    ).use { textStatement ->
        val readText: (Long) -> String? = { lineId ->
            textStatement.setLong(1, lineId)
            textStatement.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
        }
        for ((structureId, bookId, heRef, commentator) in structures) {
            val links = readDeclaredBaseLinks(conn, bookId)
            if (links.isEmpty()) continue
            val plan = planSeifNarrowing(
                entries = readSeifimEntries(conn, structureId),
                lines = readSeifimLines(conn, structureId),
                links = links,
                commentator = commentator,
                commentPrefix = "${heRef.orEmpty()},",
                readText = readText,
            )
            ambiguous += plan.ambiguousLines
            resolved += plan.resolvedLines
            demoted += plan.demotedLinkIds
        }
    }
    if (demoted.isNotEmpty()) {
        conn.autoCommit = false
        try {
            conn.prepareStatement("UPDATE link SET baseProvenance = 0 WHERE id = ? AND baseProvenance = 2").use { st ->
                for (chunk in demoted.chunked(1000)) {
                    for (id in chunk) {
                        st.setLong(1, id)
                        st.addBatch()
                    }
                    st.executeBatch()
                }
            }
            conn.commit()
        } catch (failure: Throwable) {
            runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
            throw failure
        } finally {
            conn.autoCommit = true
        }
    }
    return DeclaredBaseNarrowingResult(ambiguous, resolved, demoted.size)
}

private data class SeifimBook(val structureId: Long, val bookId: Long, val heRef: String?, val commentator: String?)

internal data class DeclaredBaseNarrowingResult(val ambiguousLines: Int, val resolvedLines: Int, val demotedLinks: Int)

/** A Seifim entry and its ancestor chain, used only to check the independently resolved address. */
internal data class SeifimEntry(val id: Long, val parentId: Long?, val text: String)

/** A covered commentary line, including the main-TOC number needed for paragraph addresses. */
internal data class SeifimLine(val lineId: Long, val entryId: Long, val heRef: String?, val commentNumber: Int? = null)

/**
 * A COMMENTARY link with provenance 2 from a שולחן ערוך line to the commentary
 * lines [firstLineIndex]..[lastLineIndex]. [baseRanged]: its base side spans
 * more than one line.
 */
internal data class DeclaredBaseLink(
    val linkId: Long,
    val baseBookId: Long,
    val baseLineId: Long,
    val baseHeRef: String?,
    val firstLineIndex: Long,
    val lastLineIndex: Long = firstLineIndex,
    val baseRanged: Boolean = false,
    val hasSourceAnchor: Boolean = false,
)

internal data class SeifNarrowingPlan(val ambiguousLines: Int, val resolvedLines: Int, val demotedLinkIds: List<Long>)

/**
 * Decides, for one book, which declared-base links lie outside their lines' se'if.
 * [lines] maps each covered commentary lineIndex to its main and alternate TOC metadata.
 */
internal fun planSeifNarrowing(
    entries: List<SeifimEntry>,
    lines: Map<Long, SeifimLine>,
    links: List<DeclaredBaseLink>,
    commentator: String? = null,
    commentPrefix: String = "",
    readText: (Long) -> String? = { null },
): SeifNarrowingPlan {
    val byId = entries.associateBy { it.id }
    val evidenceReader = SeifLinkEvidenceReader(commentator, commentPrefix, readText)
    // Resolve evidence across all base books before narrowing any one book pair.
    val linksByLine = LinkedHashMap<Long, MutableList<DeclaredBaseLink>>()
    for (link in links.sortedWith(compareBy({ it.firstLineIndex }, { it.linkId }))) {
        for (line in link.firstLineIndex..link.lastLineIndex) {
            linksByLine.getOrPut(line) { mutableListOf() } += link
        }
    }
    fun isAmbiguous(group: List<DeclaredBaseLink>) = group.map { it.baseLineId }.distinct().size > 1

    val outsideOn = HashSet<Long>()
    val keep = HashSet<Long>()
    val resolvedGroups = mutableListOf<List<DeclaredBaseLink>>()
    var ambiguous = 0
    for ((lineIndex, lineLinks) in linksByLine) {
        for (group in lineLinks.groupBy { it.baseBookId }.values) {
            if (!isAmbiguous(group)) {
                group.forEach { keep += it.linkId }
                continue
            }
            ambiguous++
            val outside = decideLine(lineIndex, group, lineLinks, byId, lines, evidenceReader)
            if (outside == null) {
                group.forEach { keep += it.linkId }
                continue
            }
            group.forEach { if (it.linkId in outside) outsideOn.add(it.linkId) else keep += it.linkId }
            resolvedGroups += group
        }
    }
    val demoted = outsideOn.filter { it !in keep }.sorted()
    val demotedSet = demoted.toHashSet()
    val resolved = resolvedGroups.count { group ->
        group.filter { it.linkId !in demotedSet }.map { it.baseLineId }.distinct().size == 1
    }
    return SeifNarrowingPlan(ambiguous, resolved, demoted)
}

/** The ids of [group] outside the line's se'if, or null when the line is left as is. */
private fun decideLine(
    lineIndex: Long,
    group: List<DeclaredBaseLink>,
    lineLinks: List<DeclaredBaseLink>,
    byId: Map<Long, SeifimEntry>,
    lines: Map<Long, SeifimLine>,
    evidenceReader: SeifLinkEvidenceReader,
): Set<Long>? {
    val line = lines[lineIndex] ?: return null
    val entry = byId[line.entryId] ?: return null
    val seif = seifOfLeaf(entry.text) ?: return null
    val siman = simanAbove(entry, byId) ?: return null
    if (lineLinks.any { it.baseRanged || seifAddressOfHeRef(it.baseHeRef) == null }) return null
    val candidates = lineLinks.map { link ->
        SeifLinkRow(
            lineId = line.lineId,
            lineIndex = lineIndex,
            baseHeRef = link.baseHeRef!!,
            baseBookId = link.baseBookId,
            baseLineId = link.baseLineId,
            commentHeRef = line.heRef,
            hasSourceAnchor = link.hasSourceAnchor,
            commentNumber = line.commentNumber,
        )
    }
    val confirmed = evidenceReader.read(candidates).confirmed ?: return null
    if (confirmed.baseBookId != group.first().baseBookId ||
        seifAddressOfHeRef(confirmed.baseHeRef) != (siman to seif)
    ) return null
    return group.filter { it.baseLineId != confirmed.baseLineId }.mapTo(HashSet()) { it.linkId }.ifEmpty { null }
}

private val SEIF_LEAF = Regex("""(?:סעיף\s+)?([א-ת"'׳״]{1,6})""")
private val SIMAN_ENTRY = Regex("""סימן\s+([א-ת"'׳״]{1,6})""")

/** "סעיף יח" or a bare "יח" → 18; anything else → null. */
internal fun seifOfLeaf(text: String): Int? =
    SEIF_LEAF.matchEntire(text.trim())?.let { sectionNumber(it.groupValues[1]) }

private fun simanAbove(entry: SeifimEntry, byId: Map<Long, SeifimEntry>): Int? {
    var parent = entry.parentId?.let(byId::get)
    while (parent != null) {
        SIMAN_ENTRY.matchEntire(parent.text.trim())?.let { return sectionNumber(it.groupValues[1]) }
        parent = parent.parentId?.let(byId::get)
    }
    return null
}

/** "שולחן ערוך, יורה דעה, קפט, יח" → (189, 18). */
internal fun seifAddressOfHeRef(heRef: String?): Pair<Int, Int>? {
    val segments = heRef?.split(',')?.map { it.trim() } ?: return null
    if (segments.size < 3) return null
    val siman = sectionNumber(segments[segments.size - 2]) ?: return null
    val seif = sectionNumber(segments.last()) ?: return null
    return siman to seif
}

private fun readDeclaredBaseLinks(conn: Connection, bookId: Long): List<DeclaredBaseLink> =
    conn.prepareStatement(
        """
        SELECT k.id, k.sourceBookId, k.sourceLineId, bl.heRef, tl.lineIndex, COALESCE(tr.endLineIndex, tl.lineIndex),
               EXISTS (SELECT 1 FROM link_range sr WHERE sr.linkId = k.id AND sr.side = 0),
               EXISTS (SELECT 1 FROM link_anchor a WHERE a.linkId = k.id AND a.side = 0 AND a.label != '')
        FROM link k
        JOIN connection_type c ON c.id = k.connectionTypeId
        JOIN book sb ON sb.id = k.sourceBookId
        JOIN line bl ON bl.id = k.sourceLineId
        JOIN line tl ON tl.id = k.targetLineId
        LEFT JOIN link_range tr ON tr.linkId = k.id AND tr.side = 1
        WHERE k.targetBookId = ? AND k.baseProvenance = 2 AND c.name = 'COMMENTARY'
          AND sb.title LIKE 'שולחן ערוך%'
        ORDER BY tl.lineIndex, k.id
        """.trimIndent(),
    ).use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs ->
            buildList {
                while (rs.next()) {
                    add(
                        DeclaredBaseLink(
                            linkId = rs.getLong(1),
                            baseBookId = rs.getLong(2),
                            baseLineId = rs.getLong(3),
                            baseHeRef = rs.getString(4),
                            firstLineIndex = rs.getLong(5),
                            lastLineIndex = rs.getLong(6),
                            baseRanged = rs.getBoolean(7),
                            hasSourceAnchor = rs.getBoolean(8),
                        ),
                    )
                }
            }
        }
    }

private fun readSeifimEntries(conn: Connection, structureId: Long): List<SeifimEntry> =
    conn.prepareStatement(
        """
        SELECT e.id, e.parentId, t.text
        FROM alt_toc_entry e
        JOIN tocText t ON t.id = e.textId
        WHERE e.structureId = ?
        """.trimIndent(),
    ).use { st ->
        st.setLong(1, structureId)
        st.executeQuery().use { rs ->
            buildList {
                while (rs.next()) {
                    add(
                        SeifimEntry(
                            id = rs.getLong(1),
                            parentId = rs.getLong(2).takeUnless { rs.wasNull() },
                            text = rs.getString(3),
                        ),
                    )
                }
            }
        }
    }

private fun readSeifimLines(conn: Connection, structureId: Long): Map<Long, SeifimLine> =
    conn.prepareStatement(
        """
        SELECT l.lineIndex, l.id, a.altTocEntryId, l.heRef, tt.text
        FROM line_alt_toc a JOIN line l ON l.id = a.lineId
        LEFT JOIN line_toc lt ON lt.lineId = l.id
        LEFT JOIN tocEntry te ON te.id = lt.tocEntryId
        LEFT JOIN tocText tt ON tt.id = te.textId
        WHERE a.structureId = ?
        """.trimIndent(),
    ).use { st ->
        st.setLong(1, structureId)
        st.executeQuery().use { rs ->
            buildMap {
                while (rs.next()) {
                    put(rs.getLong(1), SeifimLine(rs.getLong(2), rs.getLong(3), rs.getString(4), commentNumberOfHeading(rs.getString(5))))
                }
            }
        }
    }
