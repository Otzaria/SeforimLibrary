package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Sefaria writes six of the seven V'Zot HaBerachah aliyah refs of Deuteronomy
 * with an en dash ("Deuteronomy 33:8–12"). Read as a range, each one starts at
 * its own verse; otherwise all of them fell back to the chapter start, which the
 * first aliyah already holds, and only ראשון and שביעי reached the book (#8094).
 */
class SefariaAltTocEnDashRangeTest {
    private val verses = mapOf(33 to 29, 34 to 12)

    @Test
    fun `aliyah refs written with an en dash start at their own verse`() = runBlocking {
        val repository = SeforimRepository(":memory:", JdbcSqliteDriver(JdbcSqliteDriver.IN_MEMORY))
        try {
            val categoryId = repository.insertCategory(Category(0, null, "תורה", 0, 0))
            val sourceId = repository.insertSource("Sefaria")
            val refs = verses.flatMap { (chapter, count) -> (1..count).map { chapter to it } }
            val totalLines = refs.size + 1
            val bookId = repository.insertBook(Book(
                id = 0, categoryId = categoryId, sourceId = sourceId, title = "דברים",
                heShortDesc = null, notesContent = null, order = 0f,
                totalLines = totalLines, isBaseBook = true, hasAltStructures = true,
            ))
            val lines = (0 until totalLines).associate { index ->
                ("דברים" to index) to repository.insertLine(Line(
                    id = 0, bookId = bookId, lineIndex = index, content = "פסוק", heRef = null,
                ))
            }
            // refEntry.lineIndex is 1-based: verse n of the list sits on line n.
            val refEntries = refs.mapIndexed { i, (chapter, verse) ->
                RefEntry(
                    ref = "Deuteronomy $chapter:$verse", heRef = "דברים $chapter:$verse",
                    path = "דברים", lineIndex = i + 2,
                )
            }
            fun lineOf(chapter: Int, verse: Int) =
                lines.getValue("דברים" to refs.indexOf(chapter to verse) + 1)
            val aliyot = listOf(
                "Deuteronomy 33:1–7", "Deuteronomy 33:8–12", "Deuteronomy 33:13–17",
                "Deuteronomy 33:18–21", "Deuteronomy 33:22–26", "Deuteronomy 33:27–29",
                "Deuteronomy 34:1-12",
            )
            val parasha = AltStructurePayload(
                "Parasha", "Parasha", "פרשה",
                listOf(AltNodePayload(
                    "V'Zot HaBerachah", "וזאת הברכה", "Deuteronomy 33:1-34:12", aliyot,
                    listOf("Aliyah"), "Aliyah", emptyList(), emptyList(), null, null, emptyList(),
                )),
            )
            val payload = BookPayload(
                enTitle = "Deuteronomy", heTitle = "דברים", categoriesHe = listOf("תורה"),
                lines = List(totalLines) { "line $it" }, refEntries = refEntries,
                headings = emptyList(), authors = emptyList(), description = null,
                heShortDesc = null, pubDates = emptyList(), altStructures = listOf(parasha),
            )
            val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(null), repository)
            assertTrue(SefariaAltTocBuilder(repository, bindings).buildAltTocStructuresForBook(
                payload, bookId, "דברים", lines, totalLines,
            ))
            val structure = repository.getAltTocStructuresForBook(bookId).single()
            val children = repository.getAltTocEntriesForStructure(structure.id)
                .filter { it.level == 1 }.sortedBy { it.id }
            assertEquals(
                listOf("ראשון", "שני", "שלישי", "רביעי", "חמישי", "שישי", "שביעי"),
                children.map { it.text },
            )
            assertEquals(
                listOf(33 to 1, 33 to 8, 33 to 13, 33 to 18, 33 to 22, 33 to 27, 34 to 1)
                    .map { (c, v) -> lineOf(c, v) },
                children.map { it.lineId },
            )
        } finally {
            repository.close()
        }
    }
}
