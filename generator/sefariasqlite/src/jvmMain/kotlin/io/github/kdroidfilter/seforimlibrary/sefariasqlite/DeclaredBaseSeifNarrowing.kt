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
 * A link whose target side is a range (link_range side 1) counts on every line of
 * the range, and is lowered only when it is outside the se'if on all of them: it
 * must stay the declared base of a line it alone explains.
 *
 * Nothing changes on a line that has no Seifim leaf, whose leaf is not a se'if
 * number, where no candidate or more than one matches, where a candidate covers
 * several base lines (link_range side 0), or whose leaf label itself came from a
 * citation (see [isCitationOpenedLeaf]).
 *
 * Runs at the end of synthesizeSeifimAltToc: it needs both the links and the
 * Seifim leaves. A second run finds nothing to lower.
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
    var ambiguous = 0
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
            val links = readDeclaredBaseLinks(conn, bookId)
            if (links.isEmpty()) continue
            val plan = planSeifNarrowing(
                entries = readSeifimEntries(conn, structureId),
                entryOfLine = readLineEntries(conn, structureId),
                links = links,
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

internal data class DeclaredBaseNarrowingResult(val ambiguousLines: Int, val resolvedLines: Int, val demotedLinks: Int)

/** A Seifim alt-TOC entry; its label is shown on [anchorLineIndex] (line [anchorLineId]). */
internal data class SeifimEntry(val id: Long, val parentId: Long?, val text: String, val anchorLineId: Long?, val anchorLineIndex: Long?)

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
)

internal data class SeifNarrowingPlan(val ambiguousLines: Int, val resolvedLines: Int, val demotedLinkIds: List<Long>)

/**
 * Decides, for one book, which declared-base links lie outside their lines' se'if.
 * [entryOfLine] maps a commentary lineIndex to its Seifim entry id.
 */
internal fun planSeifNarrowing(
    entries: List<SeifimEntry>,
    entryOfLine: Map<Long, Long>,
    links: List<DeclaredBaseLink>,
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
    // (commentary lineIndex, base book) → the declared-base links covering that line.
    val groups = LinkedHashMap<Pair<Long, Long>, MutableList<DeclaredBaseLink>>()
    for (link in links.sortedWith(compareBy({ it.firstLineIndex }, { it.linkId }))) {
        for (line in link.firstLineIndex..link.lastLineIndex) {
            groups.getOrPut(line to link.baseBookId) { mutableListOf() } += link
        }
    }
    fun isAmbiguous(group: List<DeclaredBaseLink>) = group.map { it.baseLineId }.distinct().size > 1

    val outsideOn = HashMap<Long, Int>()
    val keep = HashSet<Long>()
    val resolvedGroups = mutableListOf<List<DeclaredBaseLink>>()
    var ambiguous = 0
    for ((key, group) in groups) {
        if (!isAmbiguous(group)) {
            group.forEach { keep += it.linkId }
            continue
        }
        ambiguous++
        val outside = decideLine(key, group, byId, entryOfLine, previousSibling, groups, readText)
        if (outside == null) {
            group.forEach { keep += it.linkId }
            continue
        }
        group.forEach { if (it.linkId in outside) outsideOn.merge(it.linkId, 1, Int::plus) else keep += it.linkId }
        resolvedGroups += group
    }
    val demoted = outsideOn.keys.filter { it !in keep }.sorted()
    val demotedSet = demoted.toHashSet()
    val resolved = resolvedGroups.count { group ->
        group.filter { it.linkId !in demotedSet }.map { it.baseLineId }.distinct().size == 1
    }
    return SeifNarrowingPlan(ambiguous, resolved, demoted)
}

/** The ids of [group] outside the line's se'if, or null when the line is left as is. */
private fun decideLine(
    key: Pair<Long, Long>,
    group: List<DeclaredBaseLink>,
    byId: Map<Long, SeifimEntry>,
    entryOfLine: Map<Long, Long>,
    previousSibling: Map<Long, SeifimEntry>,
    groups: Map<Pair<Long, Long>, List<DeclaredBaseLink>>,
    readText: (Long) -> String?,
): Set<Long>? {
    val entry = entryOfLine[key.first]?.let(byId::get) ?: return null
    val seif = seifOfLeaf(entry.text) ?: return null
    if (group.any { it.baseRanged }) return null
    val anchorGroup = entry.anchorLineIndex?.let { groups[it to key.second] }.orEmpty()
    if (isCitationOpenedLeaf(entry, seif, previousSibling[entry.id], anchorGroup, readText)) return null
    val outside = linksOutsideSeif(group, seif, simanAbove(entry, byId))
    return outside.toSet().ifEmpty { null }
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
 * computeSeifMarkers opens a leaf with a multi-linked line's first (lowest)
 * link. When that goes back before the previous leaf's se'if although another
 * declared base of the anchor line does not, the lower se'if is a citation
 * ("כדלעיל סעיף ב'") and the label cannot decide. A se'if printed at the start
 * of the anchor line with the label's own number is a deliberate move back.
 */
internal fun isCitationOpenedLeaf(
    entry: SeifimEntry,
    seif: Int,
    previous: SeifimEntry?,
    anchorGroup: List<DeclaredBaseLink>,
    readText: (Long) -> String?,
): Boolean {
    val previousSeif = previous?.let { seifOfLeaf(it.text) } ?: return false
    if (seif >= previousSeif) return false
    if (anchorGroup.map { it.baseLineId }.distinct().size < 2) return false
    if (anchorGroup.none { (seifAddressOfHeRef(it.baseHeRef)?.second ?: 0) >= previousSeif }) return false
    val printed = entry.anchorLineId?.let(readText)?.let { PRINTED_SEIF_OPENING.find(it) }
    return printed == null || gematriaValue(printed.groupValues[1]) != seif
}

// A se'if number printed at the start of the line ("<small>סעיף ב</small> ..."),
// as synthesizeSeifimAltToc reads it, with the number captured.
private val PRINTED_SEIF_OPENING =
    Regex("""^\s*(?:<[^>]*>\s*)*\(?\s*(?:<[^>]*>\s*)*סעיף(?:\s|&nbsp;)+([א-ת"'׳״]{1,6})""")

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

private fun readDeclaredBaseLinks(conn: Connection, bookId: Long): List<DeclaredBaseLink> =
    conn.prepareStatement(
        """
        SELECT k.id, k.sourceBookId, k.sourceLineId, bl.heRef, tl.lineIndex, COALESCE(tr.endLineIndex, tl.lineIndex),
               EXISTS (SELECT 1 FROM link_range sr WHERE sr.linkId = k.id AND sr.side = 0)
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
                        ),
                    )
                }
            }
        }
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
    conn.prepareStatement(
        "SELECT l.lineIndex, a.altTocEntryId FROM line_alt_toc a JOIN line l ON l.id = a.lineId WHERE a.structureId = ?",
    ).use { st ->
        st.setLong(1, structureId)
        st.executeQuery().use { rs -> buildMap { while (rs.next()) put(rs.getLong(1), rs.getLong(2)) } }
    }
