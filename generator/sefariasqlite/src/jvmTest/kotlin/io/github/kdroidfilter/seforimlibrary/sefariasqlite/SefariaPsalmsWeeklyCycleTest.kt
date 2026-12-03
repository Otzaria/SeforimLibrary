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
import kotlin.test.assertFalse
import kotlin.test.assertSame
import kotlin.test.assertTrue

class SefariaPsalmsWeeklyCycleTest {
    private val ranges = listOf(1..29, 30..50, 51..72, 73..89, 90..106, 107..119, 120..150)
    private val labels = listOf("יום ראשון", "יום שני", "יום שלישי", "יום רביעי", "יום חמישי", "יום שישי", "יום שבת")
    private val bookRanges = listOf(1..41, 42..72, 73..89, 90..106, 107..150)
    private val bookLabels = listOf("ספר ראשון", "ספר שני", "ספר שלישי", "ספר רביעי", "ספר חמישי")

    private fun bookStructure() = AltStructurePayload(
        "Book", "Psalms", "תהלים", bookRanges.mapIndexed { index, range ->
            AltNodePayload(
                "Book ${index + 1}", bookLabels[index], "Psalms ${range.first}-${range.last}",
                emptyList(), emptyList(), null, emptyList(), emptyList(), null, null, emptyList(),
            )
        },
    )

    @Test
    fun `seven consecutive ranges cover every chapter exactly once and preserve existing structures`() {
        val books = bookStructure()
        val month = AltStructurePayload("30 Day Cycle", "Psalms", "תהלים", emptyList())
        val completed = SefariaPsalmsWeeklyCycle.complete("Psalms", listOf(month, books))
        assertSame(month, completed[0])
        assertSame(books, completed[1])
        val weekly = completed.last()
        assertEquals("7 Day Cycle", weekly.key)
        assertEquals("לפי ימי השבוע", weekly.heTitle)
        assertEquals(labels, weekly.nodes.map { it.heTitle })
        assertEquals(ranges.map { "Psalms ${it.first}-${it.last}" }, weekly.nodes.map { it.wholeRef })
        assertEquals((1..150).toList(), weekly.nodes.flatMap { node ->
            val (first, last) = node.wholeRef!!.removePrefix("Psalms ").split('-').map(String::toInt)
            (first..last).toList()
        })
        assertTrue(weekly.nodes.all { it.refs.isEmpty() && it.children.isEmpty() })
        assertSame(completed, SefariaPsalmsWeeklyCycle.complete("Psalms", completed))
    }

    @Test
    fun `other books and source-provided weekly cycles are unchanged`() {
        val empty = emptyList<AltStructurePayload>()
        assertSame(empty, SefariaPsalmsWeeklyCycle.complete("Rashi on Psalms", empty))
        assertSame(empty, SefariaPsalmsWeeklyCycle.complete("Proverbs", empty))
        val supplied = listOf(AltStructurePayload("7 Day Cycle", "Source", "מקור", emptyList()))
        assertSame(supplied, SefariaPsalmsWeeklyCycle.complete("Psalms", supplied))
    }

    @Test
    fun `real builder creates stable weekly and five-book entries and maps all chapters`() = runBlocking {
        suspend fun build(): List<List<Any?>> {
            val repository = SeforimRepository(":memory:", JdbcSqliteDriver(JdbcSqliteDriver.IN_MEMORY))
            try {
                val categoryId = repository.insertCategory(Category(0, null, "כתובים", 0, 0))
                val sourceId = repository.insertSource("Sefaria")
                val bookId = repository.insertBook(Book(
                    id = 0, categoryId = categoryId, sourceId = sourceId, title = "תהלים",
                    heShortDesc = null, notesContent = null, order = 0f,
                    totalLines = 300, isBaseBook = true, hasAltStructures = true,
                ))
                val lines = (0 until 300).associate { index ->
                    ("תהלים" to index) to repository.insertLine(Line(
                        id = 0, bookId = bookId, lineIndex = index,
                        content = if (index % 2 == 0) "<h2>${index / 2 + 1}</h2>" else "פסוק א",
                        heRef = null,
                    ))
                }
                val payload = BookPayload(
                    enTitle = "Psalms", heTitle = "תהלים", categoriesHe = listOf("כתובים"),
                    lines = List(300) { "line $it" },
                    refEntries = (1..150).map { chapter -> RefEntry(
                        ref = "Psalms $chapter:1", heRef = "תהלים $chapter:א", path = "תהלים", lineIndex = chapter * 2,
                    ) },
                    headings = emptyList(), authors = emptyList(), description = null,
                    heShortDesc = null, pubDates = emptyList(), altStructures = listOf(bookStructure()),
                )
                val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(null), repository)
                assertTrue(SefariaAltTocBuilder(repository, bindings).buildAltTocStructuresForBook(
                    payload, bookId, "תהלים", lines, 300,
                ))
                val structures = repository.getAltTocStructuresForBook(bookId)
                assertEquals(setOf("Book", "7 Day Cycle"), structures.map { it.key }.toSet())
                val result = mutableListOf<List<Any?>>()
                for (structure in structures) {
                    val expectedRanges = if (structure.key == "Book") bookRanges else ranges
                    val expectedLabels = if (structure.key == "Book") bookLabels else labels
                    val entries = repository.getAltTocEntriesForStructure(structure.id).sortedBy { it.id }
                    assertEquals(expectedLabels, entries.map { it.text })
                    assertEquals(expectedRanges.map { lines["תהלים" to (it.first * 2 - 1)] }, entries.map { it.lineId })
                    assertTrue(entries.all { it.level == 0 && it.parentId == null })
                    assertFalse(entries.any { it.hasChildren })
                    for (chapter in 1..150) {
                        val owner = expectedRanges.indexOfFirst { chapter in it }
                        assertEquals(entries[owner].id, repository.getAltTocEntryIdForLine(
                            lines.getValue("תהלים" to (chapter * 2 - 1)), structure.id,
                        ), "${structure.key} chapter $chapter")
                    }
                    result.addAll(entries.map { listOf(structure.id, it.id, it.textId, it.lineId) })
                }
                return result
            } finally {
                repository.close()
            }
        }
        assertEquals(build(), build())
    }
}
