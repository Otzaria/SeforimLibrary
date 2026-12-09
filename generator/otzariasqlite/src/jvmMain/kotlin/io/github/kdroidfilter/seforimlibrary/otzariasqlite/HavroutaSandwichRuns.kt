package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import co.touchlab.kermit.Logger
import org.jsoup.Jsoup
import java.sql.Connection

private data class HavroutaLine(val id: Long, val index: Int, val skip: Boolean)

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
 * lines (the run may open the next passage), runs containing a heading or a Mishnah label (a new
 * Mishnah starts there; the following quote is sometimes anchored to the previous line), and links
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

private fun extendBook(conn: Connection, bookId: Long): Int {
    val lines = conn.prepareStatement("SELECT id, lineIndex, content FROM line WHERE bookId = ? ORDER BY lineIndex").use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs ->
            buildList {
                while (rs.next()) {
                    val content = rs.getString(3).orEmpty()
                    add(HavroutaLine(rs.getLong(1), rs.getInt(2), SANDWICH_HEADING.containsMatchIn(content) || isMishnahLabel(content)))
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
    val covered = conn.prepareStatement(
        """
        SELECT c.lineId FROM link_coverage c JOIN line ln ON ln.id = c.lineId
        JOIN link l ON l.id = c.linkId JOIN connection_type ct ON ct.id = l.connectionTypeId
        WHERE ln.bookId = ? AND ct.name != 'LINKER'
        """.trimIndent(),
    ).use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs -> buildSet { while (rs.next()) add(rs.getLong(1)) } }
    }
    val ranged = conn.prepareStatement(
        "SELECT r.linkId FROM link_range r JOIN link l ON l.id = r.linkId WHERE l.targetBookId = ? AND r.side = 1",
    ).use { st ->
        st.setLong(1, bookId)
        st.executeQuery().use { rs -> buildSet { while (rs.next()) add(rs.getLong(1)) } }
    }
    fun linked(line: HavroutaLine) = line.id in links || line.id in covered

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
                if (sameLine && run.none { it.skip } && before!!.none { it.first in ranged }) {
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

private fun isMishnahLabel(content: String): Boolean =
    MISHNAH_LABEL.containsMatchIn(Jsoup.parseBodyFragment(content).text().replace(NIQQUD, ""))

private val SANDWICH_HEADING = Regex("<h[1-6](?:\\s|>)", RegexOption.IGNORE_CASE)
private val MISHNAH_LABEL = Regex("^\\s*(?:מתני|משנה\\s*:)")
private val NIQQUD = Regex("[\\u0591-\\u05C7]")
