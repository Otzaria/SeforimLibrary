package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.test.assertNotNull
import kotlin.test.assertNull

class LinkerSourceLinesTest {
    private val lineSql = "SELECT id, content, heRef, heRef, lineIndex FROM line WHERE bookId = ? AND lineIndex = ?"
    private val book = ArtifactBookKey("Sefaria", "ספר")
    private val otherBook = ArtifactBookKey("Otzaria", "ספר אחר")
    private val unknownBook = ArtifactBookKey("Sefaria", "חסר")
    private val bookIds = mapOf(book to 1L, otherBook to 2L)

    private fun fixture(test: (String, Connection) -> Unit) {
        val dir = Files.createTempDirectory("linker-source-lines")
        try {
            val db = dir.resolve("a.db").toString()
            DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
                connection.createStatement().use { st ->
                    st.execute("CREATE TABLE line (id INTEGER PRIMARY KEY, bookId INTEGER, lineIndex INTEGER, content TEXT, heRef TEXT)")
                    st.execute("CREATE TABLE line_note (lineId INTEGER, noteIndex INTEGER, charPos INTEGER, body TEXT, hasMarker INTEGER)")
                    for (bookId in 1..2) for (i in 0 until LINES) {
                        st.execute("INSERT INTO line VALUES (${bookId * 1000 + i}, $bookId, $i, '(א) שורה $i של ספר $bookId', 'סימן $i')")
                        if (i % 3 == 0) st.execute("INSERT INTO line_note VALUES (${bookId * 1000 + i}, 0, 5, 'הערה $i', 0)")
                    }
                }
                test(db, connection)
            }
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    private fun record(key: ArtifactBookKey, line: Int, hash: String?) =
        ArtifactRecord(key, line, 0, 1, target_ref = "Genesis 1:1", source_hash = hash)

    private fun LinkerSourceLine?.fields() = this?.let { listOf(id, content, contextRef, semanticRef) }

    @Test
    fun linesReadAheadAreTheLinesReadOneByOne() = fixture { db, connection ->
        val open = { LinkerSourceLineReader(db, lineSql, hasLineNotes = true, turBookId = null) }
        val expected = LinkedHashMap<Pair<Long, Int>, LinkerSourceLine?>()
        open().use { one -> for (bookId in 1L..2L) for (i in 0..LINES) expected[bookId to i] = one.read(bookId, i) }
        val records = buildList {
            for (key in listOf(book, otherBook)) for (i in 0..LINES) {
                val content = expected.getValue(bookIds.getValue(key) to i)?.content.orEmpty()
                add(record(key, i, linkerContentHash(content)) to i)
                add(record(key, i, linkerContentHash(content.removePrefix("(א) "))) to null)
                add(record(key, i, "stale") to null)
            }
            add(record(unknownBook, 0, null) to null)
        }

        LinkerSourceLines(4, open).use { lines ->
            var erased = false
            val seen = lines.readAhead(records.asSequence(), bookIds::get).onEach { (rec, _) ->
                // Only what was already read survives this.
                if (!erased) connection.createStatement().use { it.execute("DELETE FROM line") }
                erased = true
                val at = (bookIds[rec.book_key] ?: return@onEach) to rec.line_index
                val line = lines.line(at.first, at.second)
                assertEquals(expected[at].fields(), line.fields(), "$at")
                assertEquals(expected[at]?.offsetShift(rec), line?.offsetShift(rec), "$rec")
            }.toList()
            assertEquals(records, seen)
        }
        assertNull(expected[1L to LINES])
        assertEquals(4, assertNotNull(expected[1L to 1]).offsetShift(records[4].first))
    }

    @Test
    fun aLineOutsideTheRecordsReadAheadIsStillRead() = fixture { db, _ ->
        LinkerSourceLines(2) { LinkerSourceLineReader(db, lineSql, hasLineNotes = false, turBookId = null) }.use { lines ->
            lines.readAhead(sequenceOf(record(book, 3, null) to null), bookIds::get).toList()
            assertEquals(1003L, lines.line(1, 3)?.id)
            assertEquals(2007L, lines.line(2, 7)?.id)
            assertNull(lines.line(2, LINES))
        }
    }

    @Test
    fun aFailedReaderDoesNotLeaveItsPeersRunningOnClosedConnections() = fixture { db, connection ->
        val opened = mutableListOf<LinkerSourceLineReader>()
        assertFailsWith<java.util.concurrent.CompletionException> {
            LinkerSourceLines(4) {
                LinkerSourceLineReader(db, lineSql, hasLineNotes = false, turBookId = null).also { opened += it }
            }.use { lines ->
                connection.createStatement().use { it.execute("DROP TABLE line") }
                val records = (0 until LINES).asSequence().map { record(book, it, null) to null }
                lines.readAhead(records, bookIds::get).toList()
            }
        }
        assertEquals(4, opened.size)
        assertTrue(opened.all { it.connection.isClosed })
    }

    @Test
    fun aFailedOpenClosesTheReadersAlreadyOpened() = fixture { db, _ ->
        val opened = mutableListOf<LinkerSourceLineReader>()
        assertFailsWith<IllegalStateException> {
            LinkerSourceLines(4) {
                if (opened.size == 2) error("injected open failure")
                LinkerSourceLineReader(db, lineSql, hasLineNotes = false, turBookId = null).also { opened += it }
            }
        }
        assertEquals(2, opened.size)
        assertTrue(opened.all { it.connection.isClosed })
    }

    private companion object {
        const val LINES = 200
    }
}
