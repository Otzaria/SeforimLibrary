package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import co.touchlab.kermit.Logger
import org.jsoup.Jsoup
import java.sql.Connection

private data class HavroutaLine(val id: Long, val index: Int, val content: String)

/**
 * Extends a Havrouta explanation over the unlinked paragraphs that sit between two paragraphs
 * linked to the same Talmud line (otzaria#6604).
 *
 * The bold-text matcher links only paragraphs that quote the Talmud. The paragraphs between two
 * quotes of one Talmud line explain that line, but had no link, so the side commentary pane
 * skipped them. Only such a "sandwich" is extended: the link of the paragraph before the run gets
 * a range over the run, as [extendCuratedHavroutaContinuations] does for Bekhorot 52b:5.
 *
 * Left alone: runs at the start or end of a book, runs whose neighbours link to different Talmud
 * lines (the run may open the next passage), runs containing a heading or a Mishnah/Gemara label (a new
 * section starts there; the following quote is sometimes anchored to the previous line), and links
 * that already carry a range. Runs after the Havrouta links and the curated continuations exist.
 * Requires the working database shape, before splitLineContent.
 */
internal fun extendHavroutaSandwichRuns(conn: Connection, logger: Logger): Int {
    val books = conn.prepareStatement("SELECT id FROM book WHERE title LIKE 'חברותא על %' ORDER BY id").use { st ->
        st.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.getLong(1)) } }
    }
    check(conn.autoCommit) { "Havrouta sandwich runs require an unowned JDBC connection" }
    conn.autoCommit = false
    try {
        var extended = 0
        for (bookId in books) extended += extendBook(conn, bookId)
        conn.commit()
        if (extended > 0) logger.i { "Extended Havrouta explanations over $extended paragraphs between quotes of one line" }
        return extended
    } catch (failure: Throwable) {
        runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        conn.autoCommit = true
    }
}

/**
 * Lines of a Havrouta book already mapped to its base books. Every parameter is the Havrouta book id.
 * INDEXED BY: without ANALYZE stats the planner picks a connection-type index and scans every
 * COMMENTARY link per book.
 */
internal val HAVROUTA_BASE_MAPPED_LINES_SQL =
    """
    WITH bases AS (
        SELECT DISTINCT sourceBookId FROM link l INDEXED BY idx_link_target_book
        JOIN connection_type ct ON ct.id = l.connectionTypeId
        WHERE l.targetBookId = ? AND ct.name = 'COMMENTARY'
    ), base_links AS (
        SELECT l.id, l.targetLineId AS lineId FROM link l
        JOIN connection_type ct ON ct.id = l.connectionTypeId
        WHERE l.targetBookId = ? AND l.sourceBookId IN bases AND ct.name != 'LINKER'
        UNION ALL
        SELECT l.id, l.sourceLineId AS lineId FROM link l
        JOIN connection_type ct ON ct.id = l.connectionTypeId
        WHERE l.sourceBookId = ? AND l.targetBookId IN bases AND ct.name != 'LINKER'
    )
    SELECT lineId FROM base_links
    UNION
    SELECT c.lineId FROM link_coverage c JOIN base_links l ON l.id = c.linkId
    JOIN line ln ON ln.id = c.lineId WHERE ln.bookId = ?
    """.trimIndent()

private fun extendBook(conn: Connection, bookId: Long): Int {
    val lines = conn.prepareStatement("SELECT id, lineIndex, content FROM line WHERE bookId = ? ORDER BY lineIndex").use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs ->
            buildList {
                while (rs.next()) {
                    val content = rs.getString(3).orEmpty()
                    add(HavroutaLine(rs.getLong(1), rs.getInt(2), content))
                }
            }
        }
    }
    // commentary line -> (link id, Talmud line id) of its COMMENTARY links.
    val links = HashMap<Long, MutableList<Pair<Long, Long>>>()
    conn.prepareStatement(
        """
        SELECT l.targetLineId, l.id, l.sourceLineId FROM link l JOIN connection_type ct ON ct.id = l.connectionTypeId
        WHERE l.targetBookId = ? AND ct.name = 'COMMENTARY'
        """.trimIndent(),
    ).use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs -> while (rs.next()) links.getOrPut(rs.getLong(1)) { mutableListOf() } += rs.getLong(2) to rs.getLong(3) }
    }
    // Preserve mappings to the base books in either direction and of every non-LINKER
    // type. Footnotes from Havrouta to its Hearot are independent of its Talmud mapping.
    val mapped = conn.prepareStatement(HAVROUTA_BASE_MAPPED_LINES_SQL).use { st ->
        for (parameter in 1..4) st.setLong(parameter, bookId)
        st.executeQuery().use { rs -> buildSet { while (rs.next()) add(rs.getLong(1)) } }
    }
    val ranged = conn.prepareStatement(
        "SELECT r.linkId FROM link_range r JOIN link l ON l.id = r.linkId WHERE l.targetBookId = ?",
    ).use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs -> buildSet { while (rs.next()) add(rs.getLong(1)) } }
    }
    fun linked(line: HavroutaLine) = line.id in mapped

    val insertRange = conn.prepareStatement("INSERT INTO link_range(linkId, side, endLineId, endLineIndex) VALUES (?, 1, ?, ?)")
    val insertCoverage = conn.prepareStatement("INSERT INTO link_coverage(lineId, linkId, side) VALUES (?, ?, 1)")
    var extended = 0
    insertRange.use { _ ->
        insertCoverage.use { _ ->
            var i = 0
            while (i < lines.size) {
                if (linked(lines[i])) { i++; continue }
                var j = i
                while (j < lines.size && !linked(lines[j])) j++
                val before = lines.getOrNull(i - 1)?.let { links[it.id] }
                val after = lines.getOrNull(j)?.let { links[it.id] }
                val run = lines.subList(i, j)
                val sameLine = before != null && after != null &&
                    before.map { it.second }.toSet() == after.map { it.second }.toSet()
                val contiguous = i > 0 && j < lines.size &&
                    (i..j).all { lines[it].index == lines[it - 1].index + 1 }
                if (sameLine && contiguous && before.none { it.first in ranged } &&
                    after.none { it.first in ranged } && run.none {
                        SANDWICH_HEADING.containsMatchIn(it.content) || isSectionLabel(it.content)
                    }
                ) {
                    for ((linkId, _) in before) {
                        insertRange.setLong(1, linkId)
                        insertRange.setLong(2, run.last().id)
                        insertRange.setInt(3, run.last().index)
                        insertRange.addBatch()
                        for (line in run) {
                            insertCoverage.setLong(1, line.id)
                            insertCoverage.setLong(2, linkId)
                            insertCoverage.addBatch()
                        }
                    }
                    extended += run.size
                }
                i = j
            }
            insertRange.executeBatch()
            insertCoverage.executeBatch()
        }
    }
    return extended
}

private fun isSectionLabel(content: String): Boolean =
    SECTION_LABEL.containsMatchIn(Jsoup.parseBodyFragment(content).text().replace(NIQQUD, ""))

private val SANDWICH_HEADING = Regex("<h[1-6](?:\\s|>)", RegexOption.IGNORE_CASE)
private val SECTION_LABEL = Regex("^\\s*(?:מתני|(?:משנה|גמרא)\\s*:)")
private val NIQQUD = Regex("[\\u0591-\\u05C7]")
