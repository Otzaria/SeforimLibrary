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

/** A Sefaria "Chapters" struct numbers its top-level entries by node position; other structs get none. */
class SefariaAltTocChapterNumbersTest {

    private fun node(
        heTitle: String,
        wholeRef: String?,
        children: List<AltNodePayload> = emptyList(),
        numericEquivalent: Int? = null,
    ) = AltNodePayload(
        title = null,
        heTitle = heTitle,
        wholeRef = wholeRef,
        refs = emptyList(),
        addressTypes = emptyList(),
        childLabel = null,
        addresses = emptyList(),
        skippedAddresses = emptyList(),
        startingAddress = null,
        offset = null,
        children = children,
        numericEquivalent = numericEquivalent,
    )

    /** (structure key, top-level entry text, its number) for every top-level entry built. */
    private fun build(structures: List<AltStructurePayload>): List<Triple<String, String, Int?>> = runBlocking {
        val driver = JdbcSqliteDriver(JdbcSqliteDriver.IN_MEMORY)
        val repository = SeforimRepository(":memory:", driver)
        val categoryId = repository.insertCategory(Category(id = 0, parentId = null, title = "משנה", level = 0, order = 0))
        val sourceId = repository.insertSource("Sefaria")
        val bookId = repository.insertBook(
            Book(id = 0, categoryId = categoryId, sourceId = sourceId, title = "ספר", totalLines = 10, hasAltStructures = true),
        )
        val bookPath = "ספר"
        val lineKeyToId = (0 until 10).associate { i ->
            (bookPath to i) to repository.insertLine(Line(id = 0, bookId = bookId, lineIndex = i, content = "שורה $i"))
        }
        val refEntries = listOf(1 to 2, 2 to 5, 3 to 8).map { (chapter, line) ->
            RefEntry(ref = "Sefer $chapter:1", heRef = "ספר $chapter:1", path = bookPath, lineIndex = line)
        }
        val payload = BookPayload(
            heTitle = "ספר",
            enTitle = "Sefer",
            categoriesHe = listOf("משנה"),
            lines = (0 until 10).map { "line $it" },
            refEntries = refEntries,
            headings = emptyList(),
            authors = emptyList(),
            description = null,
            heShortDesc = null,
            pubDates = emptyList(),
            altStructures = structures,
        )
        val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repository)
        SefariaAltTocBuilder(repository, bindings).buildAltTocStructuresForBook(payload, bookId, bookPath, lineKeyToId, 10)

        val result = repository.getAltTocStructuresForBook(bookId).flatMap { structure ->
            repository.getAltTocEntriesForStructure(structure.id).sortedBy { it.id }.map { entry ->
                Triple(structure.key, entry.text, repository.getAltTocEntryNumber(entry.id)).takeIf { entry.parentId == null }
            }.filterNotNull()
        }
        driver.close()
        result
    }

    @Test
    fun `chapters are numbered by node position, a skipped node keeping its number`() {
        val built = build(
            listOf(
                AltStructurePayload(
                    key = "Chapters",
                    title = null,
                    heTitle = null,
                    nodes = listOf(node("ראשון", "Sefer 1:1"), node("חסר", null), node("שלישי", "Sefer 3:1")),
                ),
            ),
        )
        assertEquals(listOf(Triple("Chapters", "ראשון", 1), Triple("Chapters", "שלישי", 3)), built)
    }

    @Test
    fun `numeric_equivalent wins over the position when a commentary skips chapters`() {
        val built = build(
            listOf(
                AltStructurePayload(
                    key = "Chapters",
                    title = null,
                    heTitle = null,
                    nodes = listOf(
                        node("ראשון", "Sefer 1:1", numericEquivalent = 1),
                        node("רביעי", "Sefer 2:1", numericEquivalent = 4),
                        node("שביעי", "Sefer 3:1", numericEquivalent = 7),
                    ),
                ),
            ),
        )
        assertEquals(listOf(1, 4, 7), built.map { it.third })
    }

    @Test
    fun `a chapter container keeps its number and its children get none`() {
        val built = build(
            listOf(
                AltStructurePayload(
                    key = "Chapters",
                    title = null,
                    heTitle = null,
                    nodes = listOf(
                        node("ראשון", "Sefer 1:1"),
                        node("שני", null, children = listOf(node("חלק", "Sefer 2:1"))),
                    ),
                ),
            ),
        )
        assertEquals(listOf(Triple("Chapters", "ראשון", 1), Triple("Chapters", "שני", 2)), built)
    }

    @Test
    fun `other structures get no numbers`() {
        val built = build(
            listOf(
                AltStructurePayload(
                    key = "Parasha",
                    title = null,
                    heTitle = null,
                    nodes = listOf(node("בראשית", "Sefer 1:1"), node("נח", "Sefer 2:1")),
                ),
            ),
        )
        assertEquals(listOf("בראשית", "נח"), built.map { it.second })
        assertTrue(built.all { it.third == null })
    }
}
