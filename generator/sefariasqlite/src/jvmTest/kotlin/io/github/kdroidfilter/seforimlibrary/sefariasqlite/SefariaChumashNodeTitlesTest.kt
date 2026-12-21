package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.ids.LineOccurrenceCounter
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SefariaChumashNodeTitlesTest {

    @Test
    fun mixedBookGetsThePlainForm() {
        // Divrei David on Rashi, Sefaria export 2026-12-17.
        val renames = SefariaChumashNodeTitles.renames(
            listOf("הקדמה", "בראשית", "ספר שמות", "ספר ויקרא", "במדבר", "ספר דברים"),
        )
        assertEquals(mapOf("ספר שמות" to "שמות", "ספר ויקרא" to "ויקרא", "ספר דברים" to "דברים"), renames)
    }

    @Test
    fun uniformBooksAreLeftAlone() {
        assertEquals(emptyMap(), SefariaChumashNodeTitles.renames(listOf("ספר בראשית", "ספר שמות", "ספר ויקרא")))
        assertEquals(emptyMap(), SefariaChumashNodeTitles.renames(listOf("הקדמה", "בראשית", "שמות")))
        // "ספר" followed by something that is not one of the five books is not touched.
        assertEquals(emptyMap(), SefariaChumashNodeTitles.renames(listOf("בראשית", "ספר הזהר")))
    }

    @Test
    fun onlyTopLevelHeadingsChangeAndRefsKeepSefariaNames() {
        val reader = SefariaBookPayloadReader(Json, Logger.withTag("SefariaChumashNodeTitlesTest"))
        val schema = Json.parseToJsonElement(
            """{"nodes":[
                {"title":"Genesis","heTitle":"בראשית","key":"Genesis","depth":1},
                {"title":"Exodus","heTitle":"ספר שמות","key":"Exodus","depth":1,"addressTypes":["Integer"]}
            ]}"""
        ).jsonObject
        val text = Json.parseToJsonElement("""{"Genesis":["א"],"Exodus":["ב"]}""")

        val payload = reader.walkTextWithSchema(schema, text, "דברי דוד על רש״י", "Divrei David on Rashi")

        assertTrue(payload.lines.contains("<h2>בראשית</h2>"))
        assertTrue(payload.lines.contains("<h2>שמות</h2>"))
        assertTrue(payload.lines.none { it == "<h2>ספר שמות</h2>" })
        assertTrue(payload.headings.any { it.title == "שמות" && it.level == 1 })
        assertTrue(payload.headings.none { it.title == "ספר שמות" })
        assertTrue(payload.refs.any { it.heRef.startsWith("דברי דוד על רש״י, ספר שמות, ") })
    }

    private fun walk(first: String = "טקסט") = SefariaBookPayloadReader(Json, Logger.withTag("SefariaChumashNodeTitlesTest"))
        .walkTextWithSchema(
            Json.parseToJsonElement("""{"nodes":[
              {"title":"Genesis","heTitle":"בראשית","key":"Genesis","depth":1},
              {"title":"Exodus","heTitle":"ספר שמות","key":"Exodus","depth":1,"addressTypes":["Integer"]}
            ]}""").jsonObject,
            Json.parseToJsonElement("""{"Genesis":["א"],"Exodus":["$first","המשך"]}"""), "ספר", "Book")

    @Test
    fun headingLineKeepsItsOriginalNaturalKey() {
        val built = walk()
        val idx = built.lines.indexOf("<h2>שמות</h2>")
        val key = built.lineKeyHashOverrides[idx] ?: IdAllocatorBindings.lineNaturalKeyHash(built.lines[idx])
        assertContentEquals(IdAllocatorBindings.lineNaturalKeyHash("<h2>ספר שמות</h2>"), key)
    }

    @Test
    fun tocKeepsItsOriginalAncestorTitle() {
        val heading = walk().headings.single { it.title == "שמות" }
        assertEquals("ספר שמות", heading.keyTitleOverride ?: heading.title)
    }

    @Test
    fun originalTitleSegmentIsStillFoldedIntoTheHeading() {
        val built = walk("ספר שמות")
        assertEquals(5, built.lines.size, "A display rename must not undo title folding")
        val headingIndex = built.lines.indexOf("<h2>שמות</h2>")
        assertTrue(headingIndex in built.titleSegmentHeadingLines)
        assertEquals(headingIndex, built.refs.first { it.ref.contains("Exodus") }.lineIndex - 1)
    }

    @Test
    fun headingLineAndDescendantTocIdsSurviveARebuild() = runBlocking {
        val built = SefariaBookPayloadReader(Json, Logger.withTag("SefariaChumashNodeTitlesTest"))
            .walkTextWithSchema(
                Json.parseToJsonElement("""{"nodes":[
                    {"title":"Genesis","heTitle":"בראשית","key":"Genesis","depth":1},
                    {"title":"Exodus","heTitle":"ספר שמות","key":"Exodus","nodes":[
                        {"title":"Chapter","heTitle":"פרק","key":"Chapter","depth":1}
                    ]}
                ]}""").jsonObject,
                Json.parseToJsonElement("""{"Genesis":["א"],"Exodus":{"Chapter":["טקסט"]}}"""),
                "ספר", "Book",
            )
        val headingIndex = built.lines.indexOf("<h2>שמות</h2>")
        // Reconstruct the source headings before the display correction, retaining
        // exactly the same refs, positions and text in all other lines.
        val original = built.copy(
            lines = built.lines.mapIndexed { index, line -> if (index == headingIndex) "<h2>ספר שמות</h2>" else line },
            headings = built.headings.map { heading ->
                if (heading.lineIndex == headingIndex) heading.copy(title = "ספר שמות", keyTitleOverride = null) else heading
            },
            lineKeyHashOverrides = built.lineKeyHashOverrides - headingIndex,
        )
        val allocator = InMemoryIdAllocator.load(null)
        suspend fun store(walk: SefariaBookPayloadReader.BuiltBookContent): Pair<List<Long>, Map<Long, Long>> {
            val driver = JdbcSqliteDriver(JdbcSqliteDriver.IN_MEMORY)
            SeforimDb.Schema.create(driver)
            val repo = SeforimRepository(":memory:", driver)
            try {
                val sourceId = repo.insertSource("Sefaria")
                val categoryId = repo.insertCategory(Category(0, null, "ספרים", level = 0, order = 0))
                val bookId = repo.insertBook(Book(
                    id = 0, categoryId = categoryId, sourceId = sourceId, title = "ספר",
                    heShortDesc = null, notesContent = null, order = 0f, totalLines = walk.lines.size,
                    isBaseBook = false, hasAltStructures = false,
                ))
                val payload = BookPayload(
                    heTitle = "ספר", enTitle = "Book", categoriesHe = emptyList(), lines = walk.lines,
                    refEntries = walk.refs, headings = walk.headings, authors = emptyList(),
                    description = null, heShortDesc = null, pubDates = emptyList(), altStructures = emptyList(),
                    lineKeyHashOverrides = walk.lineKeyHashOverrides,
                ).precomputeLineData()
                val occurrences = LineOccurrenceCounter()
                val hashes = requireNotNull(payload.precomputed?.lineKeyHashes)
                val lineIds = walk.lines.indices.map { index ->
                    allocator.lineId(bookId, hashes[index], occurrences.next(bookId, hashes[index]))
                }
                repo.insertLinesBatch(walk.lines.mapIndexed { index, content ->
                    Line(id = lineIds[index], bookId = bookId, lineIndex = index, content = content, heRef = null)
                })
                SefariaTocInserter(repo, IdAllocatorBindings(allocator, repo)).insertTocEntriesOptimized(
                    payload, bookId, "book", categoryId, "ספר",
                    lineIds.mapIndexed { index, id -> ("book" to index) to id }.toMap(), mutableListOf(),
                )
                val tocIds = driver.getConnection().createStatement().use { st ->
                    st.executeQuery("SELECT lineId, id FROM tocEntry").use { rs ->
                        buildMap { while (rs.next()) put(rs.getLong(1), rs.getLong(2)) }
                    }
                }
                return lineIds to tocIds
            } finally {
                repo.close()
            }
        }
        assertEquals(store(original), store(built), "A display correction must preserve line and descendant TOC ids")
    }
}
