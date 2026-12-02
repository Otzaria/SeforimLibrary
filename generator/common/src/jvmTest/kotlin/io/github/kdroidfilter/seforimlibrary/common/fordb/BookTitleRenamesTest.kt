package io.github.kdroidfilter.seforimlibrary.common.fordb

import co.touchlab.kermit.Logger
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** Minimal JDBC schema; filePath is a synthetic sentinel, not a production book column. */
class BookTitleRenamesTest {
    private val logger = Logger.withTag("BookTitleRenamesTest")

    @Test
    fun titleOnlyPassKeepsCanonicalFieldsContentHashAndRelatedRowsAndIsIdempotent() = database { path, conn ->
        conn.createStatement().use { statement ->
            statement.execute("INSERT INTO book VALUES (7418, 'Old title', 'Canonical ref', 10, 6015226646080402312, 'source/path.txt', 'metadata')")
            statement.execute("INSERT INTO line VALUES (123, 7418, 'canonical line ref', 'unchanged body')")
            statement.execute("INSERT INTO link VALUES (456, 123, 789)")
        }
        val before = canonicalRows(conn)
        assertEquals(1, renameBookTitlesInDatabase(path, listOf("Old title" to "New title"), logger))
        assertEquals("New title", bookTitle(conn, 7418))
        assertEquals(before, canonicalRows(conn))
        assertEquals(0, renameBookTitlesInDatabase(path, listOf("Old title" to "New title"), logger))
        assertEquals(before, canonicalRows(conn))
    }

    @Test
    fun laterOccupiedTargetRollsBackEarlierRenamesInTheSamePass() = database { path, conn ->
        conn.createStatement().use { statement ->
            statement.execute("INSERT INTO book(id,title) VALUES (1,'First'), (2,'Second'), (3,'Occupied')")
        }
        val failure = assertFailsWith<IllegalArgumentException> {
            renameBookTitlesInDatabase(path, listOf("First" to "Renamed first", "Second" to "Occupied"), logger)
        }
        assertTrue(failure.message.orEmpty().contains("already belongs to"))
        assertEquals("First", bookTitle(conn, 1))
        assertEquals("Second", bookTitle(conn, 2))
        assertEquals("Occupied", bookTitle(conn, 3))
    }

    @Test
    fun anAmbiguousOldTitleCannotRenameTwoDifferentBooks() = database { path, conn ->
        conn.createStatement().use { it.execute("INSERT INTO book(id,title) VALUES (1,'Same'), (2,'Same')") }
        val failure = assertFailsWith<IllegalArgumentException> {
            renameBookTitlesInDatabase(path, listOf("Same" to "New"), logger)
        }
        assertTrue(failure.message.orEmpty().contains("matched 2 books"))
        assertEquals("Same", bookTitle(conn, 1))
        assertEquals("Same", bookTitle(conn, 2))
    }

    @Test
    fun theSharedCsvParserKeepsTheExistingExactMatchSyntax() {
        assertEquals(
            listOf(" Title, \"quoted\" " to " New title "),
            parseBookTitleRenames(listOf("", "\" Title, \"\"quoted\"\" \",\" New title \"")),
        )
        assertFailsWith<IllegalArgumentException> { parseBookTitleRenames(listOf("Missing target")) }
        assertFailsWith<IllegalArgumentException> { parseBookTitleRenames(listOf("Old,   ")) }
    }

    @Test
    fun dependentRowsSeeEachChainedBookOnceWithItsFinalTitleAndRollBackTogether() = database { path, conn ->
        conn.createStatement().use { it.execute("INSERT INTO book(id,title) VALUES (1,'Old'), (2,'Untouched')") }
        var calls = 0
        assertFailsWith<IllegalStateException> {
            renameBookTitlesInDatabase(path, listOf("Old" to "Intermediate", "Intermediate" to "Final"), logger) { candidate, ids ->
                calls++
                assertEquals(setOf(1L), ids)
                assertEquals("Final", bookTitle(candidate, 1))
                candidate.createStatement().use { it.execute("INSERT INTO line VALUES (1,1,'ref','dependent edit')") }
                error("dependent data cannot be finalized")
            }
        }
        assertEquals(1, calls)
        assertEquals("Old", bookTitle(conn, 1))
        assertEquals("Untouched", bookTitle(conn, 2))
        assertEquals(emptyList(), canonicalRows(conn).getValue("line"))
    }

    @Test
    fun alreadyAppliedRulesStillReconcileEachResolvedBookOnce() = database { path, conn ->
        conn.createStatement().use { it.execute("INSERT INTO book(id,title) VALUES (1,'Final'), (2,'Untouched')") }
        var calls = 0
        val changed = renameBookTitlesInDatabase(path, listOf("Old" to "Final", "Old" to "Final"), logger) { candidate, ids ->
            calls++
            assertEquals(setOf(1L), ids)
            assertEquals("Final", bookTitle(candidate, 1))
        }
        assertEquals(0, changed)
        assertEquals(1, calls)
    }

    @Test
    fun anAmbiguousAlreadyAppliedTargetCannotReconcileUnrelatedBooks() = database { path, conn ->
        conn.createStatement().use { it.execute("INSERT INTO book(id,title) VALUES (1,'Final'), (2,'Final')") }
        var reconciled = false
        assertFailsWith<IllegalArgumentException> {
            renameBookTitlesInDatabase(path, listOf("Old" to "Final"), logger) { _, _ -> reconciled = true }
        }
        assertEquals(false, reconciled)
        assertEquals("Final", bookTitle(conn, 1))
        assertEquals("Final", bookTitle(conn, 2))
    }

    private fun bookTitle(conn: Connection, id: Long): String =
        conn.prepareStatement("SELECT title FROM book WHERE id=?").use { statement ->
            statement.setLong(1, id)
            statement.executeQuery().use { row -> check(row.next()); row.getString(1) }
        }

    private fun canonicalRows(conn: Connection): Map<String, List<List<String?>>> =
        mapOf(
            "book" to "SELECT id, heRef, sourceId, contentHash, filePath, metadata FROM book ORDER BY id",
            "line" to "SELECT * FROM line ORDER BY id",
            "link" to "SELECT * FROM link ORDER BY id",
        ).mapValues { (_, sql) ->
            conn.createStatement().use { statement ->
                statement.executeQuery(sql).use { rows ->
                    buildList {
                        while (rows.next()) add((1..rows.metaData.columnCount).map { rows.getString(it) })
                    }
                }
            }
        }

    private fun database(action: (Path, Connection) -> Unit) {
        val root = Files.createTempDirectory("book-display-renames-")
        val path = root.resolve("candidate.db")
        try {
            DriverManager.getConnection("jdbc:sqlite:$path").use { conn ->
                conn.createStatement().use { statement ->
                    statement.execute(
                        "CREATE TABLE book(id INTEGER PRIMARY KEY, title TEXT NOT NULL, heRef TEXT, sourceId INTEGER, " +
                            "contentHash INTEGER, filePath TEXT, metadata TEXT)",
                    )
                    statement.execute("CREATE TABLE line(id INTEGER PRIMARY KEY, bookId INTEGER, heRef TEXT, content TEXT)")
                    statement.execute("CREATE TABLE link(id INTEGER PRIMARY KEY, sourceLineId INTEGER, targetLineId INTEGER)")
                }
                action(path, conn)
            }
        } finally {
            Files.walk(root).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
        }
    }
}
