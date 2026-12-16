package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.db.LineContentShape
import java.sql.Connection

/**
 * Keeps `baseProvenance = 2` (declared base) only on the link that belongs to the
 * se'if of its ס"ק (Otzaria/otzaria#7315).
 *
 * [computeBaseProvenance] decides 2 per book pair: every COMMENTARY link from a
 * book the commentary declares in `base_text_titles` gets it. A ס"ק that cites
 * another se'if ("כדלקמן סכ"ה") therefore has two declared bases, and the app
 * (declaredSectionSourceForLine) leaves its se'if label unlinked. In v43 that is
 * 4,197 paragraphs in 62 Shulchan Aruch commentaries.
 *
 * The Seifim alt-TOC already assigns each ס"ק to one se'if. For every commentary
 * line with more than one declared-base line from the same שולחן ערוך book, the
 * link whose base heRef is that se'if (and siman, when the leaf hangs under a
 * "סימן" entry) keeps 2; the others get 0, the provenance of a lateral citation.
 * No link is removed, so the commentary panel still shows them.
 *
 * Nothing changes when the line has no Seifim leaf, the leaf is not a se'if
 * number, no candidate or more than one candidate matches, or the leaf's label
 * itself came from a citation (see [isCitationOpenedLeaf]).
 *
 * Runs at the end of synthesizeSeifimAltToc: it needs both the links and the
 * Seifim leaves. A second run finds no ambiguous line and changes nothing.
 */
internal fun narrowDeclaredBasesToSeif(conn: Connection): DeclaredBaseNarrowingResult {
    check(conn.autoCommit) { "narrowDeclaredBasesToSeif requires an unowned JDBC connection" }
    val structures = conn.prepareStatement(
        "SELECT id, bookId FROM alt_toc_structure WHERE key = ? ORDER BY bookId",
    ).use { st ->
        st.setString(1, SEIFIM_STRUCTURE_KEY)
        st.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.getLong(1) to rs.getLong(2)) } }
    }
    val split = LineContentShape.isSplit(conn)
    var lines = 0
    var resolved = 0
    val demoted = ArrayList<Long>()
    conn.prepareStatement(
        "SELECT ${LineContentShape.contentExpr(split)} FROM line l ${LineContentShape.contentJoin(split)} WHERE l.id = ?",
    ).use { textStatement ->
        val readText: (Long) -> String? = { lineId ->
            textStatement.setLong(1, lineId)
            textStatement.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
        }
        for ((structureId, bookId) in structures) {
            val groups = readDeclaredBaseGroups(conn, bookId)
            if (groups.isEmpty()) continue
            val plan = planSeifNarrowing(
                entries = readSeifimEntries(conn, structureId),
                entryOfLine = readLineEntries(conn, structureId),
                groups = groups,
                readText = readText,
            )
            lines += plan.ambiguousLines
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
    return DeclaredBaseNarrowingResult(lines, resolved, demoted.size)
}

internal data class DeclaredBaseNarrowingResult(val ambiguousLines: Int, val resolvedLines: Int, val demotedLinks: Int)

/** A Seifim alt-TOC entry; [anchorLineId] is the line its label is shown on. */
internal data class SeifimEntry(val id: Long, val parentId: Long?, val text: String, val anchorLineId: Long?, val anchorLineIndex: Long?)

/** A COMMENTARY link with provenance 2 from a שולחן ערוך line to a commentary line. */
internal data class DeclaredBaseLink(val linkId: Long, val baseLineId: Long, val baseHeRef: String?)

/** The declared-base links of one commentary line from one base book. */
internal data class DeclaredBaseGroup(val lineId: Long, val baseBookId: Long, val links: List<DeclaredBaseLink>)

internal data class SeifNarrowingPlan(val ambiguousLines: Int, val resolvedLines: Int, val demotedLinkIds: List<Long>)

/**
 * Decides, for one book, which declared-base links lie outside their line's se'if.
 * [groups] may hold unambiguous groups too; they are ignored.
 */
internal fun planSeifNarrowing(
    entries: List<SeifimEntry>,
    entryOfLine: Map<Long, Long>,
    groups: List<DeclaredBaseGroup>,
    readText: (Long) -> String? = { null },
): SeifNarrowingPlan {
    val byId = entries.associateBy { it.id }
    val previousSibling = HashMap<Long, SeifimEntry>()
    entries.filter { it.anchorLineIndex != null }
        .groupBy { it.parentId }
        .values
        .forEach { siblings ->
            siblings.sortedBy { it.anchorLineIndex }.zipWithNext { a, b -> previousSibling[b.id] = a }
        }
    val ambiguous = groups.filter { group -> group.links.map { it.baseLineId }.distinct().size > 1 }
    val groupByLine = ambiguous.associateBy { it.lineId to it.baseBookId }
    val demoted = ArrayList<Long>()
    var resolved = 0
    for (group in ambiguous) {
        val entry = entryOfLine[group.lineId]?.let(byId::get) ?: continue
        val seif = seifOfLeaf(entry.text) ?: continue
        if (isCitationOpenedLeaf(entry, seif, previousSibling[entry.id], group.baseBookId, groupByLine, readText)) continue
        val siman = simanAbove(entry, byId)
        val outside = linksOutsideSeif(group.links, seif, siman)
        if (outside.isEmpty()) continue
        resolved++
        demoted += outside
    }
    return SeifNarrowingPlan(ambiguous.size, resolved, demoted)
}

/**
 * The links of [links] outside se'if [seif] of siman [siman] (any siman when
 * null), provided exactly one base line is inside it; otherwise none.
 */
internal fun linksOutsideSeif(links: List<DeclaredBaseLink>, seif: Int, siman: Int?): List<Long> {
    if (links.map { it.baseLineId }.distinct().size < 2) return emptyList()
    val inside = links.filter { link ->
        val address = seifAddressOfHeRef(link.baseHeRef) ?: return@filter false
        address.second == seif && (siman == null || address.first == siman)
    }.map { it.baseLineId }.toSet()
    if (inside.size != 1) return emptyList()
    return links.filter { it.baseLineId !in inside }.map { it.linkId }
}

/**
 * computeSeifMarkers opens a leaf with a multi-linked line's first link. When that
 * goes back to an earlier se'if while the previous leaf's se'if is still one of
 * the anchor line's declared bases, the earlier se'if is a citation ("לעיל סעיף
 * י"ז") and the ס"ק continues the previous se'if, so the label cannot decide.
 * A printed "סעיף" at the start of the anchor line is a deliberate move back.
 */
internal fun isCitationOpenedLeaf(
    entry: SeifimEntry,
    seif: Int,
    previous: SeifimEntry?,
    baseBookId: Long,
    groupByLine: Map<Pair<Long, Long>, DeclaredBaseGroup>,
    readText: (Long) -> String?,
): Boolean {
    val anchor = entry.anchorLineId ?: return false
    val previousSeif = previous?.let { seifOfLeaf(it.text) } ?: return false
    if (seif >= previousSeif) return false
    val anchorGroup = groupByLine[anchor to baseBookId] ?: return false
    if (anchorGroup.links.none { seifAddressOfHeRef(it.baseHeRef)?.second == previousSeif }) return false
    return readText(anchor)?.let { EXPLICIT_SEIF_OPENING.containsMatchIn(it) } != true
}

private val SEIF_LEAF = Regex("""(?:סעיף\s+)?([א-ת"'׳״]{1,6})""")
private val SIMAN_ENTRY = Regex("""סימן\s+([א-ת"'׳״]{1,6})""")

/** "סעיף יח" or a bare "יח" → 18; anything else → null. */
internal fun seifOfLeaf(text: String): Int? =
    SEIF_LEAF.matchEntire(text.trim())?.let { gematriaValue(it.groupValues[1]) }

private fun simanAbove(entry: SeifimEntry, byId: Map<Long, SeifimEntry>): Int? {
    var parent = entry.parentId?.let(byId::get)
    while (parent != null) {
        SIMAN_ENTRY.matchEntire(parent.text.trim())?.let { return gematriaValue(it.groupValues[1]) }
        parent = parent.parentId?.let(byId::get)
    }
    return null
}

/** "שולחן ערוך, יורה דעה, קפט, יח" → (189, 18). */
internal fun seifAddressOfHeRef(heRef: String?): Pair<Int, Int>? {
    val segments = heRef?.split(',')?.map { it.trim() } ?: return null
    if (segments.size < 3) return null
    val siman = gematriaValue(segments[segments.size - 2]) ?: return null
    val seif = gematriaValue(segments.last()) ?: return null
    return siman to seif
}

private fun readDeclaredBaseGroups(conn: Connection, bookId: Long): List<DeclaredBaseGroup> {
    val links = LinkedHashMap<Pair<Long, Long>, MutableList<DeclaredBaseLink>>()
    conn.prepareStatement(
        """
        SELECT k.id, k.targetLineId, k.sourceBookId, k.sourceLineId, bl.heRef
        FROM link k
        JOIN connection_type c ON c.id = k.connectionTypeId
        JOIN book sb ON sb.id = k.sourceBookId
        JOIN line bl ON bl.id = k.sourceLineId
        WHERE k.targetBookId = ? AND k.baseProvenance = 2 AND c.name = 'COMMENTARY'
          AND sb.title LIKE 'שולחן ערוך%'
        ORDER BY k.targetLineId, k.sourceBookId, k.id
        """.trimIndent(),
    ).use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs ->
            while (rs.next()) {
                links.getOrPut(rs.getLong(2) to rs.getLong(3)) { mutableListOf() } +=
                    DeclaredBaseLink(rs.getLong(1), rs.getLong(4), rs.getString(5))
            }
        }
    }
    return links.map { (key, value) -> DeclaredBaseGroup(key.first, key.second, value) }
}

private fun readSeifimEntries(conn: Connection, structureId: Long): List<SeifimEntry> =
    conn.prepareStatement(
        """
        SELECT e.id, e.parentId, t.text, e.lineId, l.lineIndex
        FROM alt_toc_entry e
        JOIN tocText t ON t.id = e.textId
        LEFT JOIN line l ON l.id = e.lineId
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
                            anchorLineId = rs.getLong(4).takeUnless { rs.wasNull() },
                            anchorLineIndex = rs.getLong(5).takeUnless { rs.wasNull() },
                        ),
                    )
                }
            }
        }
    }

private fun readLineEntries(conn: Connection, structureId: Long): Map<Long, Long> =
    conn.prepareStatement("SELECT lineId, altTocEntryId FROM line_alt_toc WHERE structureId = ?").use { st ->
        st.setLong(1, structureId)
        st.executeQuery().use { rs -> buildMap { while (rs.next()) put(rs.getLong(1), rs.getLong(2)) } }
    }
