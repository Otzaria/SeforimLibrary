package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SefariaRadbazAnchorsTest {
    private val version = "Teshuvot HaRadbaz, Warsaw 1882"
    private val raw = "<b>(ב) עוד </b>שאלת"

    @Test
    fun boundariesBeforeAtAndAfterInsertionKeepTheExactSourceRange() = withRepository { repository ->
        val book = book(raw)
        insert(repository, book)
        for (database in listOf(false, true)) {
            for ((range, expected) in listOf(
                (3 to 6) to listOf(0 to 3), // Only the printed (ב).
                (3 to 7) to listOf(0 to 4), // End exactly at the insertion: exclude paragraph (א).
                (7 to 10) to listOf(8 to 11), // Start at the insertion: skip paragraph (א).
                (3 to 10) to listOf(0 to 4, 8 to 11), // A crossing quote becomes two exact anchors.
                (15 to 19) to listOf(12 to 16), // After the closing bold tag.
            )) {
                repository.executeRawQuery("DELETE FROM link_anchor")
                generate(repository, book, pending(book, range.first, range.second), database)
                assertEquals(expected, repository.getLinkAnchors(9).map { it.charStart to it.charEnd },
                    "range=$range, database=$database")
                assertTrue(repository.getLinkAnchors(9).all { it.side == 0 && it.label == null })
            }
        }
    }

    @Test
    fun htmlEntitiesAndUtf16SurrogatePairsRetainTheStoredVisibleConvention() = withRepository { repository ->
        val source = "<b>(ב) עוד </b>א😀&amp;ב"
        val book = book(source)
        insert(repository, book)
        generate(repository, book, pending(book, source.length - 1, source.length), database = true)
        // Visible prefix: (ב) (א) עוד + space, then א, the two UTF-16 units of 😀, and &.
        assertEquals(listOf(16 to 17), repository.getLinkAnchors(9).map { it.charStart to it.charEnd })
    }

    @Test
    fun exactnessGatesUseTheOriginalSourceNotTheInsertedLabel() = withRepository { repository ->
        val book = book(raw)
        insert(repository, book)
        val valid = pending(book, 3, 10)
        for ((candidate, metadata) in listOf(
            valid.copy(incorrectSpan = "(ב) עוד") to book,
            valid.copy(startChar = raw.length - 1, endChar = raw.length + 1) to book,
            valid.copy(versionTitle = "Another edition") to book,
            valid to book.copy(singleVersionTitle = null),
            valid.copy(startChar = 0, endChar = 3) to book, // Tags alone do not become empty anchors.
        )) {
            generate(repository, metadata, candidate, database = true)
            assertTrue(repository.getLinkAnchors(9).isEmpty())
        }
        // A changed exception string no longer suppresses the real quotation.
        generate(repository, book, valid.copy(incorrectSpan = "טקסט אחר"), database = true)
        assertEquals(listOf(0 to 4, 8 to 11), repository.getLinkAnchors(9).map { it.charStart to it.charEnd })
    }

    @Test
    fun cleanedSegmentsStillRejectRawCharOffsets() = withRepository { repository ->
        val source = "<b>(ב) עוד </b>@04טקסט} שנוקה"
        val book = book(source)
        insert(repository, book)
        assertTrue(lineWasModifiedByCleaning(book.cleanShiftByLineIndex.getValue(book.refsByLineIndex.keys.single())))
        generate(repository, book, pending(book, 3, 10), database = true)
        assertTrue(repository.getLinkAnchors(9).isEmpty())
    }

    @Test
    fun anInsertionAndAnExistingFrontPrefixAreBothExcludedFromTheSourceKey() {
        val insertion = GeneratedTextInsertion(4, 4)
        val content = "דף (ב) (א) עוד"
        assertEquals("(ב) עוד", rawSegmentForKey(content, 3, insertion))
        assertEquals(listOf(3 to 7, 11 to 14), insertion.mapRange(0, 7, prefixLength = 3))
    }

    @Test
    fun unspacedSourceNumberMapsBothSidesWithoutQuotingEitherGeneratedSpace() {
        val fixture = Json.parseToJsonElement(
            javaClass.getResourceAsStream("/radbaz_volume_5_excerpt.json")!!.bufferedReader().use { it.readText() },
        ).jsonObject
        val source = fixture.getValue("unspacedResponsum").jsonObject.getValue("text").jsonArray[0].jsonPrimitive.content
        for (side in listOf(0, 1)) withRepository { repository ->
            val book = book(source)
            insert(repository, book, radbazIsTarget = side == 1)
            for (database in listOf(false, true)) {
                for ((range, expected) in listOf(
                    (3 to 8) to listOf(0 to 5), // End before the inserted separating space.
                    (8 to 12) to listOf(10 to 14), // Start after both spaces and the paragraph label.
                    (3 to 12) to listOf(0 to 5, 10 to 14),
                )) {
                    repository.executeRawQuery("DELETE FROM link_anchor")
                    val entry = pending(book, range.first, range.second).let {
                        if (side == 0) it else it.copy(srcLineId = 200, tgtLineId = 100, side = 1)
                    }
                    generate(repository, book, entry, database)
                    val anchors = repository.getLinkAnchors(9)
                    assertEquals(expected, anchors.map { it.charStart to it.charEnd }, "side=$side, range=$range, database=$database")
                    assertTrue(anchors.all { it.side == side && it.label == null })
                }
            }
        }
    }

    @Test
    fun ordinaryLongPrefixedLinesKeepBoundsAndKnownIncorrectSpanChecks() = withRepository { repository ->
        val source = "<b>שלום</b>" + "ש".repeat(10_000)
        val original = book(raw)
        val index = original.refsByLineIndex.keys.single()
        val lines = original.lines.toMutableList().also { it[index] = "(א) $source" }
        val book = original.copy(
            lines = lines,
            cleanShiftByLineIndex = mapOf(index to 4),
            generatedInsertionByLineIndex = emptyMap(),
        )
        insert(repository, book)
        val valid = pending(book, 3, 7)
        for (entry in listOf(
            valid.copy(endChar = source.length + 1),
            valid.copy(incorrectSpan = "שלום"),
        )) {
            generate(repository, book, entry, database = false)
            assertTrue(repository.getLinkAnchors(9).isEmpty())
        }
        generate(repository, book, valid.copy(incorrectSpan = "אחר"), database = false)
        assertEquals(listOf(4 to 8), repository.getLinkAnchors(9).map { it.charStart to it.charEnd })
    }

    private fun book(source: String): SefariaInlineAnchors.BookInput {
        val reader = SefariaBookPayloadReader(Json, Logger.withTag("RadbazAnchorsTest"))
        val built = reader.walkTextWithSchema(
            schemaObj = Json.parseToJsonElement(
                """{"depth":2,"sectionNames":["Teshuva","Paragraph"],"addressTypes":["Siman","Seif"]}""",
            ).jsonObject,
            textElement = JsonArray(listOf(JsonArray(listOf(source, "תשובה").map(::JsonPrimitive)))),
            bookHeTitle = "תשובות הרדב\"ז חלק ה",
            bookEnTitle = SefariaRadbazParagraphNumbers.BOOK_TITLE,
        )
        val first = built.refs.first()
        return SefariaInlineAnchors.BookInput(
            bookId = 1,
            enTitle = SefariaRadbazParagraphNumbers.BOOK_TITLE,
            bookPath = "radbaz",
            lines = built.lines,
            refsByLineIndex = mapOf(first.lineIndex - 1 to first),
            singleVersionTitle = version,
            cleanShiftByLineIndex = built.cleanShifts,
            generatedInsertionByLineIndex = built.generatedInsertions,
        )
    }

    private fun pending(book: SefariaInlineAnchors.BookInput, start: Int, end: Int) = PendingCharLevelAnchor(
        path = "radbaz", lineIndex0 = book.refsByLineIndex.keys.single(),
        srcLineId = 100, tgtLineId = 200, side = 0,
        startChar = start, endChar = end, versionTitle = version,
        language = "he", isWordBased = false,
    )

    private suspend fun generate(
        repository: SeforimRepository,
        book: SefariaInlineAnchors.BookInput,
        pending: PendingCharLevelAnchor,
        database: Boolean,
    ) {
        val importer = SefariaCharLevelAnchors(repository, Logger.withTag("RadbazAnchorsTest"))
        if (database) {
            importer.generateFromDatabase(listOf(pending), listOf(SefariaInlineAnchors.BookRef(
                bookId = book.bookId, enTitle = book.enTitle, bookPath = book.bookPath,
                singleVersionTitle = book.singleVersionTitle, cleanShiftByLineIndex = book.cleanShiftByLineIndex,
                generatedInsertionByLineIndex = book.generatedInsertionByLineIndex,
            )))
        } else {
            importer.generate(listOf(pending), listOf(book))
        }
    }

    private suspend fun insert(
        repository: SeforimRepository,
        input: SefariaInlineAnchors.BookInput,
        radbazIsTarget: Boolean = false,
    ) {
        val source = repository.insertSource("Sefaria-Test")
        val category = repository.insertCategory(Category(0, null, "שו\"ת", level = 0, order = 1))
        for (id in listOf(1L, 2L)) {
            repository.insertBook(Book(
                id = id, categoryId = category, sourceId = source, title = "ספר $id", heRef = "ספר $id",
                authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
                heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
                isBaseBook = false, totalLines = input.lines.size, hasAltStructures = false,
                hasTeamim = false, hasNekudot = false,
            ))
        }
        val index = input.refsByLineIndex.keys.single()
        repository.insertLinesBatch(listOf(
            Line(id = 100, bookId = 1, lineIndex = index, content = input.lines[index], heRef = null),
            Line(id = 200, bookId = 2, lineIndex = 0, content = "פסוק", heRef = null),
        ))
        repository.insertLinksBatch(listOf(Link(
            id = 9,
            sourceBookId = if (radbazIsTarget) 2 else 1,
            targetBookId = if (radbazIsTarget) 1 else 2,
            sourceLineId = if (radbazIsTarget) 200 else 100,
            targetLineId = if (radbazIsTarget) 100 else 200,
            targetLineIndex = if (radbazIsTarget) index else 0,
            connectionType = ConnectionType.QUOTATION,
        )))
    }

    private fun withRepository(test: suspend (SeforimRepository) -> Unit) = runBlocking {
        val driver = JdbcSqliteDriver(JdbcSqliteDriver.IN_MEMORY)
        try {
            SeforimDb.Schema.create(driver)
            test(SeforimRepository(":memory:", driver))
        } finally {
            driver.close()
        }
    }
}
