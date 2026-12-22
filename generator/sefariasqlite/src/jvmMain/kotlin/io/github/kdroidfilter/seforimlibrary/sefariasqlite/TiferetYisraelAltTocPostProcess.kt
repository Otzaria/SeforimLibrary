package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateVerifier
import io.github.kdroidfilter.seforimlibrary.common.ids.altTocChildPath
import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.io.path.exists
import kotlin.system.exitProcess

/**
 * Alt-TOCs that tie Tiferet Yisrael's two parts to each other and to the mishna
 * (Otzaria/otzaria#5791). Sefaria numbers neither in the text; both come from its
 * COMMENTARY links:
 *
 * - **Boaz** gets a [SEIFIM_STRUCTURE_KEY] structure, one leaf per note labelled with
 *   its own number in the chapter, as printed and as in its ref ("בועז על משנה ברכות,
 *   א, ג" → "ג"; Otzaria/otzaria#7611). The app prints a leaf as the inline marker `[ג]`
 *   at the start of the note.
 * - **Yachin** shows where each Boaz note attaches: every COMMENTARY link from a Yachin
 *   comment of the note's chapter to the note gets a point `link_anchor` labelled with
 *   the note's number. Sefaria's Yachin text prints no Boaz marker, so the anchor sits at
 *   the end of the linked Yachin line (after all its visible chars, footnote bodies
 *   included, like every `link_anchor` offset).
 * - **Yachin** gets a `Topic` structure, one leaf "משנה X" at the first comment of each
 *   mishna. The app injects a leaf as a section heading above that comment.
 *
 * Leaves hang under the book's own "פרק" headings. Books are selected by their Sefaria
 * collective title and declared base (`book_base_text`), not by title text.
 *
 * This stage owns both keys for these books: a rerun replaces the structures with the
 * same build-state ids. Runs after every other alt-TOC writer and after the links.
 *
 * Usage:
 *   ./gradlew :sefariasqlite:buildTiferetYisraelAltToc -PseforimDb=/path/to/seforim.db
 */
fun main(args: Array<String>) {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("TiferetYisraelAltToc")

    val dbPath = resolveSeforimDbPath(args)
    if (!dbPath.exists()) {
        logger.e { "DB not found at $dbPath" }
        exitProcess(1)
    }
    try {
        val buildStatePath = resolveSeifimBuildStatePath(dbPath)
        check(Files.exists(buildStatePath)) {
            "build_state not found at $buildStatePath; run the DB generation pipeline first"
        }
        DriverManager.getConnection("jdbc:sqlite:$dbPath").use { conn ->
            conn.prepareStatement("ATTACH DATABASE ? AS seifim_state").use { st ->
                st.setString(1, buildStatePath.toAbsolutePath().toString())
                st.execute()
            }
            val result = writeTiferetYisraelAltTocs(conn, AttachedBuildStateIds(conn))
            logger.i {
                "Tiferet Yisrael alt-TOC done: Boaz books=${result.boazBooks} leaves=${result.boazLeaves}, " +
                    "Yachin books=${result.yachinBooks} leaves=${result.yachinLeaves}, " +
                    "Yachin anchors=${result.yachinAnchors} (links to another chapter skipped=${result.otherChapterLinks})"
            }
        }
        BuildStateVerifier.verifyFreshSnapshot(buildStatePath, dbPath, emptyMap())
    } catch (e: Exception) {
        logger.e(e) { "Failed to build the Tiferet Yisrael alt-TOCs; aborting" }
        exitProcess(1)
    }
}

internal const val YACHIN_COLLECTIVE_TITLE_HE = "יכין"
internal const val BOAZ_COLLECTIVE_TITLE_HE = "בועז"
internal const val BOAZ_STRUCTURE_HE_TITLE = "אותיות"
internal const val YACHIN_STRUCTURE_HE_TITLE = "משניות"

internal data class TiferetYisraelResult(
    val boazBooks: Int,
    val boazLeaves: Int,
    val yachinBooks: Int,
    val yachinLeaves: Int,
    val yachinAnchors: Int = 0,
    val otherChapterLinks: Int = 0,
)

/** A content line as both planners read it. */
internal data class TyLine(val id: Long, val index: Int, val heRef: String?, val tocEntryId: Long?)

/** A leaf to place: its line and label. */
internal data class TyLeaf(val line: TyLine, val label: String)

/** One Yachin comment: its first line and the mishnayot (numbers, same chapter) it is linked to. */
internal data class YachinComment(val chapter: Int, val firstLine: TyLine, val linkedMishnayot: Set<Int>)

/**
 * The address of [heRef] below [bookHeRef] ("יכין כלים, א, יד, א" → [א, יד, א]),
 * or null when it does not belong to the book.
 */
internal fun heRefAddress(heRef: String?, bookHeRef: String): List<String>? {
    if (heRef == null || !heRef.startsWith("$bookHeRef,")) return null
    return heRef.substring(bookHeRef.length + 1).split(',').map { it.trim() }
}

/** A Boaz note's address in its book: chapter and number ("בועז על משנה ברכות, א, ג" → [א, ג]). */
internal data class BoazNote(val chapter: String, val number: String)

/**
 * The note [heRef] addresses in the Boaz book, when its number is a canonical Hebrew
 * numeral ("ג", "טו"), else null. The number is the note's printed label.
 */
internal fun boazNote(heRef: String?, boazBookHeRef: String): BoazNote? {
    val address = heRefAddress(heRef, boazBookHeRef)?.takeIf { it.size == 2 } ?: return null
    val value = gematriaValue(address[1]) ?: return null
    return BoazNote(address[0], address[1]).takeIf { toGematria(value) == address[1] }
}

/**
 * True when [yachinHeRef] is a comment of [chapter] in the Yachin book ("יכין כלים, א, יד, א"
 * for chapter א): the place a note of that chapter attaches. A link to another chapter is a
 * cross-reference, not that place.
 */
internal fun isYachinCommentOfChapter(yachinHeRef: String?, chapter: String, yachinBookHeRef: String): Boolean {
    val address = heRefAddress(yachinHeRef, yachinBookHeRef) ?: return false
    return address.size == 3 && address[0] == chapter && gematriaValue(address[1]) != null
}

/**
 * The anchor point at the end of the full line: all its visible chars,
 * plus the visible chars of the footnote bodies moved out of it (they count at their place).
 */
internal fun lineEndAnchorOffset(content: String, noteBodies: List<String>): Int =
    countVisibleChars(content) + noteBodies.sumOf { countVisibleChars(it) }

/**
 * The mishna of each comment, by the links: the lowest linked mishna not before the
 * previous comment's, so a cross-reference to a later mishna does not jump ahead. A
 * comment with no such link stays in the previous comment's mishna (null at a chapter's start).
 */
internal fun assignMishnayot(comments: List<YachinComment>): List<Int?> {
    val assigned = ArrayList<Int?>(comments.size)
    var chapter: Int? = null
    var previous: Int? = null
    for (comment in comments) {
        if (comment.chapter != chapter) {
            chapter = comment.chapter
            previous = null
        }
        val chosen = comment.linkedMishnayot.filter { previous == null || it >= previous }.minOrNull() ?: previous
        assigned += chosen
        previous = chosen
    }
    return assigned
}

/** "משנה X" leaves at the first comment of each mishna. */
internal fun yachinMishnaLeaves(comments: List<YachinComment>, mishnaLetters: Map<Int, String>): List<TyLeaf> {
    val leaves = mutableListOf<TyLeaf>()
    var chapter: Int? = null
    var previous: Int? = null
    for ((comment, mishna) in comments.zip(assignMishnayot(comments))) {
        if (comment.chapter != chapter) {
            chapter = comment.chapter
            previous = null
        }
        if (mishna != null && mishna != previous) {
            leaves += TyLeaf(comment.firstLine, "משנה ${mishnaLetters[mishna] ?: error("no letter for mishna $mishna")}")
        }
        previous = mishna
    }
    return leaves
}

/**
 * Leaves under the deepest main-TOC "פרק" heading above them (the book's sole root, its
 * title, is not repeated); a chapter with no leaf gets no entry. Groups first, in reading order.
 */
internal fun planChapterGroupedEntries(leaves: List<TyLeaf>, toc: List<MarkerTocRow>): List<PlannedMarkerEntry> {
    val tocById = toc.associateBy { it.id }
    val soleRoot = toc.filter { it.parentId == null }.singleOrNull()?.id
    val planned = mutableListOf<PlannedMarkerEntry>()
    val pathByGroup = HashMap<Long, String>()
    val ordinalByParent = HashMap<String, Int>()
    fun childPath(parentPath: String): String {
        val ordinal = (ordinalByParent[parentPath] ?: 0) + 1
        ordinalByParent[parentPath] = ordinal
        return altTocChildPath(parentPath, ordinal)
    }
    for (leaf in leaves.sortedBy { it.line.index }) {
        val chain = generateSequence(leaf.line.tocEntryId?.let(tocById::get)) { it.parentId?.let(tocById::get) }
            .toList().asReversed().filter { it.id != soleRoot }
        val deepest = chain.indexOfLast { it.text.trimHeadingStart().startsWith("פרק") }
        val groups = if (deepest < 0) emptyList() else chain.subList(0, deepest + 1)
        var parentPath = ""
        groups.forEachIndexed { depth, group ->
            parentPath = pathByGroup.getOrPut(group.id) {
                val path = childPath(parentPath)
                planned += PlannedMarkerEntry(
                    path, parentPath.ifEmpty { null }, depth, group.text.trimHeadingStart().trim(),
                    group.lineId ?: leaf.line.id, group.lineIndex ?: leaf.line.index, isMarker = false,
                )
                path
            }
        }
        planned += PlannedMarkerEntry(
            childPath(parentPath), parentPath.ifEmpty { null }, groups.size,
            leaf.label, leaf.line.id, leaf.line.index, isMarker = true,
        )
    }
    return planned
}

/** Writes both structures for every Boaz and Yachin book in one transaction. */
internal fun writeTiferetYisraelAltTocs(
    conn: Connection,
    stableIds: AttachedBuildStateIds? = null,
): TiferetYisraelResult {
    check(conn.autoCommit) { "Tiferet Yisrael stage requires an unowned JDBC connection" }
    conn.autoCommit = false
    return try {
        var boazBooks = 0
        var boazLeaves = 0
        var yachinAnchors = 0
        var otherChapterLinks = 0
        for ((boaz, yachin) in readBooksWithBase(conn, BOAZ_COLLECTIVE_TITLE_HE, YACHIN_COLLECTIVE_TITLE_HE)) {
            val lines = readTyLines(conn, boaz.id)
            val notes = lines.mapNotNull { line -> boazNote(line.heRef, boaz.heRef)?.let { line.id to it } }.toMap()
            val leaves = lines.mapNotNull { line -> notes[line.id]?.let { TyLeaf(line, it.number) } }
            val written = writeGroupedStructure(conn, boaz.id, SEIFIM_STRUCTURE_KEY, BOAZ_STRUCTURE_HE_TITLE, leaves, lines, stableIds)
            if (written > 0) {
                boazBooks++
                boazLeaves += written
            }

            val links = readYachinBoazLinks(conn, yachin.id, boaz.id)
            val anchored = links.mapNotNull { link ->
                val note = notes[link.boazLineId] ?: return@mapNotNull null
                if (!isYachinCommentOfChapter(link.yachinHeRef, note.chapter, yachin.heRef)) {
                    otherChapterLinks++
                    return@mapNotNull null
                }
                link to note.number
            }
            yachinAnchors += writeYachinAnchors(conn, links.map { it.id }, anchored)
        }

        var yachinBooks = 0
        var yachinLeaves = 0
        for ((yachin, mishna) in readBooksWithBase(conn, YACHIN_COLLECTIVE_TITLE_HE, baseCollectiveTitleHe = null)) {
            val lines = readTyLines(conn, yachin.id)
            val linked = readCommentaryLinkRefs(conn, mishna.id, yachin.id)
            val mishnaLetters = HashMap<Int, String>()
            val comments = LinkedHashMap<Pair<Int, Int>, YachinComment>()
            for (line in lines) {
                val address = heRefAddress(line.heRef, yachin.heRef)?.takeIf { it.size == 3 } ?: continue
                val chapter = gematriaValue(address[0]) ?: continue
                val number = gematriaValue(address[1]) ?: continue
                val mishnayot = linked[line.id].orEmpty().mapNotNullTo(HashSet()) { heRef ->
                    val base = heRefAddress(heRef, mishna.heRef)?.takeIf { it.size == 2 } ?: return@mapNotNullTo null
                    if (gematriaValue(base[0]) != chapter) return@mapNotNullTo null
                    gematriaValue(base[1])?.also { mishnaLetters.putIfAbsent(it, base[1]) }
                }
                val key = chapter to number
                val comment = comments[key]
                comments[key] = comment?.copy(linkedMishnayot = comment.linkedMishnayot + mishnayot)
                    ?: YachinComment(chapter, line, mishnayot)
            }
            val leaves = yachinMishnaLeaves(comments.values.toList(), mishnaLetters)
            val written = writeGroupedStructure(conn, yachin.id, TOPIC_STRUCTURE_KEY, YACHIN_STRUCTURE_HE_TITLE, leaves, lines, stableIds)
            if (written > 0) {
                yachinBooks++
                yachinLeaves += written
            }
        }
        conn.commit()
        TiferetYisraelResult(boazBooks, boazLeaves, yachinBooks, yachinLeaves, yachinAnchors, otherChapterLinks)
    } catch (failure: Throwable) {
        runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        conn.autoCommit = true
    }
}

/** Replaces the book's [key] structure, or removes it when no leaf is verified. */
private fun writeGroupedStructure(
    conn: Connection,
    bookId: Long,
    key: String,
    heTitle: String,
    leaves: List<TyLeaf>,
    lines: List<TyLine>,
    stableIds: AttachedBuildStateIds?,
): Int {
    val planned = planChapterGroupedEntries(leaves, readMarkerToc(conn, bookId))
    // A chapter heading line belongs to its chapter, not to the previous chapter's last leaf.
    val owners = planned.associate { it.lineIndex to it.path }
    writeMarkerStructure(
        conn, bookId, key, heTitle, planned,
        lines.map { MarkerLineRow(it.id, it.index, "", it.tocEntryId) },
        stableIds, ownerPathByLineIndex = owners,
    )
    return planned.count { it.isMarker }
}

private data class TyBook(val id: Long, val heRef: String)

/** A COMMENTARY link from a Yachin line to a Boaz line. */
private data class YachinBoazLink(val id: Long, val yachinLineId: Long, val yachinHeRef: String, val boazLineId: Long)

private fun readYachinBoazLinks(conn: Connection, yachinBookId: Long, boazBookId: Long): List<YachinBoazLink> =
    conn.prepareStatement(
        """
        SELECT k.id, k.sourceLineId, sl.heRef, k.targetLineId
        FROM link k INDEXED BY idx_link_target_book
        JOIN connection_type c ON c.id = k.connectionTypeId
        JOIN line sl ON sl.id = k.sourceLineId
        WHERE k.sourceBookId = ? AND k.targetBookId = ? AND c.name = 'COMMENTARY' AND sl.heRef IS NOT NULL
        ORDER BY sl.lineIndex, k.id
        """.trimIndent(),
    ).use { st ->
        st.setLong(1, yachinBookId)
        st.setLong(2, boazBookId)
        st.executeQuery().use { rs ->
            buildList { while (rs.next()) add(YachinBoazLink(rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getLong(4))) }
        }
    }

/**
 * Replaces the Yachin-side anchors of [allLinks] (this stage owns them) with one point
 * anchor per [anchored] link at the end of its Yachin line, labelled with the Boaz number.
 */
private fun writeYachinAnchors(conn: Connection, allLinks: List<Long>, anchored: List<Pair<YachinBoazLink, String>>): Int {
    conn.prepareStatement("DELETE FROM link_anchor WHERE linkId = ? AND side = 0").use { st ->
        for (id in allLinks) {
            st.setLong(1, id)
            st.addBatch()
        }
        st.executeBatch()
    }
    if (anchored.isEmpty()) return 0
    val endByLine = HashMap<Long, Int>()
    conn.prepareStatement("SELECT content FROM line WHERE id = ?").use { lineSt ->
        conn.prepareStatement("SELECT body FROM line_note WHERE lineId = ? ORDER BY noteIndex").use { noteSt ->
            for ((link, _) in anchored) {
                endByLine.getOrPut(link.yachinLineId) {
                    lineSt.setLong(1, link.yachinLineId)
                    val content = lineSt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
                        ?: error("Yachin line ${link.yachinLineId} has no content")
                    noteSt.setLong(1, link.yachinLineId)
                    val bodies = noteSt.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.getString(1)) } }
                    lineEndAnchorOffset(content, bodies)
                }
            }
        }
    }
    conn.prepareStatement(
        "INSERT INTO link_anchor(linkId, side, charStart, charEnd, label) VALUES (?, 0, ?, NULL, ?)",
    ).use { st ->
        for ((link, label) in anchored) {
            st.setLong(1, link.id)
            st.setInt(2, endByLine.getValue(link.yachinLineId))
            st.setString(3, label)
            st.addBatch()
        }
        st.executeBatch()
    }
    return anchored.size
}

/** Books of [collectiveTitleHe] paired with their declared base (of [baseCollectiveTitleHe], or any). */
private fun readBooksWithBase(
    conn: Connection,
    collectiveTitleHe: String,
    baseCollectiveTitleHe: String?,
): List<Pair<TyBook, TyBook>> {
    val baseFilter = if (baseCollectiveTitleHe == null) "" else "AND base.collectiveTitleHe = ?"
    return conn.prepareStatement(
        """
        SELECT b.id, b.heRef, base.id, base.heRef
        FROM book b
        JOIN book_base_text bbt ON bbt.bookId = b.id
        JOIN book base ON base.id = bbt.baseBookId
        WHERE b.collectiveTitleHe = ? AND b.heRef IS NOT NULL AND base.heRef IS NOT NULL $baseFilter
        ORDER BY b.id, base.id
        """.trimIndent(),
    ).use { st ->
        st.setString(1, collectiveTitleHe)
        if (baseCollectiveTitleHe != null) st.setString(2, baseCollectiveTitleHe)
        st.executeQuery().use { rs ->
            buildList {
                while (rs.next()) add(TyBook(rs.getLong(1), rs.getString(2)) to TyBook(rs.getLong(3), rs.getString(4)))
            }
        }
    }.also { pairs ->
        val ambiguous = pairs.groupBy { it.first.id }.filterValues { it.size > 1 }.keys
        require(ambiguous.isEmpty()) { "'$collectiveTitleHe' books with more than one matching base: $ambiguous" }
    }
}

private fun readTyLines(conn: Connection, bookId: Long): List<TyLine> =
    conn.prepareStatement(
        """
        SELECT l.id, l.lineIndex, l.heRef, lt.tocEntryId
        FROM line l LEFT JOIN line_toc lt ON lt.lineId = l.id
        WHERE l.bookId = ? ORDER BY l.lineIndex
        """.trimIndent(),
    ).use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs ->
            buildList {
                while (rs.next()) {
                    add(TyLine(rs.getLong(1), rs.getInt(2), rs.getString(3), rs.getLong(4).takeUnless { rs.wasNull() }))
                }
            }
        }
    }

// INDEXED BY as in InheritChaptersAltTocPostProcess: without ANALYZE stats the planner
// picks a connection-type index and scans every COMMENTARY link per book.
internal val COMMENTARY_LINK_REFS_SQL =
    """
    SELECT k.targetLineId, sl.heRef
    FROM link k INDEXED BY idx_link_target_book
    JOIN connection_type c ON c.id = k.connectionTypeId
    JOIN line sl ON sl.id = k.sourceLineId
    WHERE k.sourceBookId = ? AND k.targetBookId = ? AND c.name = 'COMMENTARY' AND sl.heRef IS NOT NULL
    ORDER BY k.targetLineId, sl.lineIndex, k.id
    """.trimIndent()

/** Source-line heRefs of the COMMENTARY links from [sourceBookId] to [targetBookId], by target line, in source order. */
private fun readCommentaryLinkRefs(conn: Connection, sourceBookId: Long, targetBookId: Long): Map<Long, List<String>> =
    conn.prepareStatement(COMMENTARY_LINK_REFS_SQL).use { st ->
        st.setLong(1, sourceBookId)
        st.setLong(2, targetBookId)
        st.executeQuery().use { rs ->
            val byTarget = LinkedHashMap<Long, MutableList<String>>()
            while (rs.next()) byTarget.getOrPut(rs.getLong(1)) { mutableListOf() } += rs.getString(2)
            byTarget
        }
    }
