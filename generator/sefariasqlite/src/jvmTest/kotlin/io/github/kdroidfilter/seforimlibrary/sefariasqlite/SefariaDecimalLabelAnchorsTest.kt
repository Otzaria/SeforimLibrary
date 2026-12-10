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
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Notes by Rabbi Yehoshua Hartman on most Maharal books carry label-only itags with a
 * decimal number that runs on across the whole book (Otzaria/otzaria#6991). In v41,
 * Derech Chaim 3:17:21 carries `data-label="2086"`…, and Sefaria links it to notes
 * 3:17:189… which print "(2086)"…. Only Netzach Yisrael (which also has data-order)
 * got anchors; the eight other books got none.
 */
class SefariaDecimalLabelAnchorsTest {
    private val hartman = "Notes by Rabbi Yehoshua Hartman"

    @Test
    fun decimalLabelsAnchorToTheNoteThatPrintsThem() = runBlocking {
        val anchors = generate(
            notes = mapOf(1 to "(1898) ראשונה בפרק", 189 to "(2086) למי שזכה", 190 to "(2087) למי שזכה"),
            linkedSegments = listOf(1, 189, 190),
            labels = listOf("2086", "2087"),
        )
        assertEquals(mapOf(189 to listOf(4 to "2086"), 190 to listOf(8 to "2087")), anchors)
    }

    /** Introduction notes are one level deep like the base paragraphs. */
    @Test
    fun introductionNotesShareTheSingleLevelSection() = runBlocking {
        val anchors = generate(
            notes = mapOf(1 to "(1) מביא פסוק זה", 22 to "(22) פירוש", 23 to "(23) פירוש"),
            linkedSegments = listOf(22, 23),
            labels = listOf("22", "23"),
            baseRef = "Derech Chaim, Introduction 2",
            noteRef = { "$hartman on Derech Chaim, Introduction $it" },
        )
        assertEquals(mapOf(22 to listOf(4 to "22"), 23 to listOf(8 to "23")), anchors)
    }

    @Test
    fun decimalLabelWithoutPrintedNumberIsNotGuessed() = runBlocking {
        val anchors = generate(
            notes = mapOf(1 to "ראשונה בפרק", 2 to "שנייה", 3 to "שלישית"),
            linkedSegments = listOf(1, 2, 3),
            labels = listOf("2", "3"),
        )
        assertEquals(emptyMap(), anchors)
    }

    /** Runs the itag pass for one base line; returns note segment -> (charStart, label). */
    private suspend fun generate(
        notes: Map<Int, String>,
        linkedSegments: List<Int>,
        labels: List<String>,
        baseRef: String = "Derech Chaim 3:17:21",
        noteRef: (Int) -> String = { "$hartman on Derech Chaim 3:17:$it" },
    ): Map<Int, List<Pair<Int, String?>>> {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        val sourceId = repo.insertSource("Sefaria-Test")
        val catId = repo.insertCategory(Category(0, null, "מהר\"ל", level = 0, order = 1))
        fun book(id: Long, title: String) = Book(
            id = id, categoryId = catId, sourceId = sourceId, title = title, heRef = title,
            authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
            heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
            isBaseBook = id == 1L, totalLines = notes.size, hasAltStructures = false,
            hasTeamim = false, hasNekudot = false,
        )
        repo.insertBook(book(1, "דרך חיים"))
        repo.insertBook(book(2, "פירושים והערות מהרב יהושע הרטמן על דרך חיים"))

        // Four visible chars before each tag.
        val words = listOf("אבג ", "דהו ")
        val baseContent = labels.mapIndexed { i, label ->
            words[i] + "<i data-commentator=\"$hartman\" data-label=\"$label\"></i>"
        }.joinToString("")
        val segments = notes.keys.sorted()
        val noteLines = segments.map { notes.getValue(it) }
        val noteLineId = segments.withIndex().associate { (i, segment) -> segment to 200L + i }
        repo.insertLinesBatch(
            listOf(Line(id = 100, bookId = 1, lineIndex = 0, content = baseContent, heRef = "דרך חיים ג:יז:כא")) +
                segments.mapIndexed { i, segment ->
                    Line(id = noteLineId.getValue(segment), bookId = 2, lineIndex = i, content = noteLines[i],
                        heRef = "הרטמן ג:יז:$segment")
                }
        )
        repo.insertLinksBatch(
            linkedSegments.map { segment ->
                val target = noteLineId.getValue(segment)
                Link(id = target, sourceBookId = 1, targetBookId = 2, sourceLineId = 100, targetLineId = target,
                    targetLineIndex = (target - 200).toInt(), connectionType = ConnectionType.COMMENTARY)
            }
        )
        val books = listOf(
            SefariaInlineAnchors.BookInput(
                bookId = 1, enTitle = "Derech Chaim", bookPath = "dc",
                lines = listOf(baseContent),
                refsByLineIndex = mapOf(0 to RefEntry(baseRef, "דרך חיים ג:יז:כא", "dc", 1)),
            ),
            SefariaInlineAnchors.BookInput(
                bookId = 2, enTitle = "$hartman on Derech Chaim", bookPath = "hartman",
                lines = noteLines,
                refsByLineIndex = segments.withIndex().associate { (i, segment) ->
                    i to RefEntry(noteRef(segment), "הרטמן ג:יז:$segment", "hartman", i + 1)
                },
            ),
        )
        val bookMetaById = mapOf(
            1L to BookMeta(isBaseBook = true, categoryLevel = 0, priorityRank = 0),
            2L to BookMeta(
                isBaseBook = false, categoryLevel = 0, priorityRank = null,
                dependence = Dependence.COMMENTARY,
                sefariaDeclaredBaseTextBookIds = setOf(1L),
                collectiveTitleEn = hartman,
            ),
        )
        val refsByCanonical = books.flatMap { input ->
            input.refsByLineIndex.values.map { it.copy(path = input.bookPath) }
        }.groupBy { canonicalCitation(it.ref) }
        val lineKeyToId = mapOf("dc" to 0 to 100L) +
            segments.indices.associate { ("hartman" to it) to 200L + it }

        SefariaInlineAnchors(repo, Logger.withTag("DecimalLabelAnchorsTest")).generate(
            books = books,
            bookMetaById = bookMetaById,
            refsByCanonical = refsByCanonical,
            lineKeyToId = lineKeyToId,
        )
        return linkedSegments.associateWith { segment ->
            repo.getLinkAnchors(noteLineId.getValue(segment)).map { it.charStart to it.label }
        }.filterValues { it.isNotEmpty() }
    }
}
