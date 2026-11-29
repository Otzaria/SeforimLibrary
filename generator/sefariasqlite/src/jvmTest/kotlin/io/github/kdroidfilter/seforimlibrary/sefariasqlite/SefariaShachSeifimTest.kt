package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.ids.LegacyLineKey
import io.github.kdroidfilter.seforimlibrary.common.ids.LineOccurrenceCounter
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SefariaShachSeifimTest {
    @JvmField @Rule val tmp = TemporaryFolder()
    private val reader = SefariaBookPayloadReader(Json, Logger.withTag("ShachSeifimTest"))

    private data class SourceBook(
        val part: String,
        val hePart: String,
        val appendix: String,
        val heAppendix: String,
        val appendixSection: String,
    ) {
        val enTitle = "Siftei Kohen on Shulchan Arukh, $part"
        val heTitle = "שפתי כהן על שולחן ערוך $hePart"
        val baseTitle = "שולחן ערוך, $hePart"
    }

    private val books = listOf(
        SourceBook("Yoreh De'ah", "יורה דעה", "S'fek S'feka Summary", "דיני ספק ספקא בקצרה", "Seif"),
        SourceBook("Choshen Mishpat", "חושן משפט", "Dinei Migo", "דיני מיגו", "Halakhah"),
    )

    // Schema shape checked against Sefaria's /api/v2/raw/index endpoints on 2026-11-29;
    // Hebrew labels and base-link groups match the v41 audit in Otzaria/otzaria#6012. Body text is synthetic.
    private fun schema(book: SourceBook, nodeKey: String = "default"): JsonObject = Json.parseToJsonElement("""
        {"nodes":[
          {"key":"$nodeKey","default":true,"depth":3,
           "sectionNames":["Siman","Seif","Paragraph"],"heSectionNames":["סימן","סעיף","פסקה"],
           "addressTypes":["Siman","Seif","Integer"]},
          {"key":"${book.appendix}","title":"${book.appendix}","heTitle":"${book.heAppendix}","depth":1,
           "sectionNames":["${book.appendixSection}"],"addressTypes":["${book.appendixSection}"]}
        ]}
    """).jsonObject

    private fun text(book: SourceBook, echoTitle: Boolean = false): JsonObject = JsonObject(mapOf(
        "" to JsonArray(listOf(JsonArray((1..5).map { seif ->
            JsonArray(buildList {
                if (echoTitle && seif == 1) add(JsonPrimitive("סעיף א"))
                add(JsonPrimitive("פירוש $seif"))
                if (seif == 1) add(JsonPrimitive("המשך פירוש 1"))
            })
        }))),
        book.appendix to JsonArray(listOf(JsonPrimitive("נספח א"), JsonPrimitive("נספח ב"))),
    ))

    private fun read(book: SourceBook, echoTitle: Boolean = false): BookPayload {
        val root = tmp.newFolder().toPath()
        val schemas = Files.createDirectory(root.resolve("schemas"))
        Files.writeString(schemas.resolve("Shach.json"), """
            {"title":"${book.enTitle}","heTitle":"${book.heTitle}","schema":${schema(book)},
             "heCategories":["הלכה"],"categories":["Halakhah"]}
        """.trimIndent())
        val directory = Files.createDirectories(root.resolve("json/Shach"))
        val merged = directory.resolve("merged.json")
        Files.writeString(merged, """{"title":"${book.enTitle}","heTitle":"${book.heTitle}","text":${text(book, echoTitle)}}""")
        Files.writeString(directory.resolve("edition.json"), """
            {"actualLanguage":"he","versionTitle":"Fixture edition","text":${text(book, echoTitle)}}
        """.trimIndent())
        return requireNotNull(reader.parseBookFile(merged, schemas, reader.buildSchemaLookup(schemas)))
    }

    private fun expectedLines(book: SourceBook, sectionName: String) = listOf(
        "<h1>${book.heTitle}</h1>", "<h2>סימן א</h2>",
        "<h3>$sectionName א</h3>", "פירוש 1", "המשך פירוש 1",
        "<h3>$sectionName ב</h3>", "פירוש 2",
        "<h3>$sectionName ג</h3>", "פירוש 3",
        "<h3>$sectionName ד</h3>", "פירוש 4",
        "<h3>$sectionName ה</h3>", "פירוש 5",
        "<h2>${book.heAppendix}</h2>", "(א) נספח א", "(ב) נספח ב",
    )

    @Test fun bothDefaultNodesUseSeifKatanAndKeepParagraphsAndAppendices() {
        for (book in books) {
            val payload = read(book)
            assertEquals(expectedLines(book, "סעיף קטן"), payload.lines)
            assertEquals(listOf(2, 5, 7, 9, 11), payload.headings.filter { it.level == 2 }.map { it.lineIndex })
            assertEquals(listOf(4, 5, 7, 9, 11, 13, 15, 16), payload.refEntries.map { it.lineIndex })
            val raw = reader.walkTextWithSchema(schema(book, "unrelated"), text(book), book.heTitle, book.enTitle)
            assertEquals(expectedLines(book, "סעיף"), raw.lines)
            assertEquals(raw.refs, payload.refEntries)
            assertEquals(raw.cleanShifts, payload.cleanShiftByLineIndex)
        }
    }

    @Test fun otherBooksAndNonDefaultNodesKeepTheirSectionLabels() {
        for (book in books) {
            val control = reader.walkTextWithSchema(schema(book), text(book), "שולחן ערוך", "Shulchan Arukh, ${book.part}")
            assertEquals(listOf("סעיף א", "סעיף ב", "סעיף ג", "סעיף ד", "סעיף ה"),
                control.headings.filter { it.level == 2 }.map { it.title })
            assertTrue(control.lineKeyHashOverrides.isEmpty())
            val appendix = reader.walkTextWithSchema(schema(book, "unrelated"), text(book), book.heTitle, book.enTitle)
            assertEquals(expectedLines(book, "סעיף"), appendix.lines)
            assertTrue(appendix.lineKeyHashOverrides.isEmpty())
        }
    }

    @Test fun aRepeatedSourceHeadingStillFoldsWithAnIdenticalHebrewEdition() {
        for (book in books) {
            val payload = read(book, echoTitle = true)
            assertEquals(expectedLines(book, "סעיף קטן"), payload.lines)
            assertEquals(setOf(2), payload.titleSegmentHeadingLines)
            assertEquals(3, payload.refEntries.first().lineIndex)
            assertEquals(listOf("סעיף א"), payload.omittedLinesBefore.getValue(3).map { it.content })
        }
    }

    private fun legacyPayload(after: BookPayload, book: SourceBook): BookPayload {
        val oldLines = expectedLines(book, "סעיף")
        val heading = Regex("<h([1-5])>(.*?)</h[1-5]>")
        return after.copy(
            lines = oldLines,
            headings = oldLines.mapIndexedNotNull { index, line ->
                heading.matchEntire(line)?.let { Heading(it.groupValues[2], it.groupValues[1].toInt() - 1, index) }
            },
            lineKeyHashOverrides = emptyMap(),
        )
    }

    private fun allocate(allocator: InMemoryIdAllocator, payload: BookPayload): List<Long> {
        val pre = requireNotNull(payload.precomputeLineData().precomputed)
        val bookId = allocator.bookId("Sefaria", payload.heTitle)
        val occurrences = LineOccurrenceCounter()
        val legacyOccurrences = LineOccurrenceCounter()
        return payload.lines.indices.map { index ->
            pre.reserveOmittedLineOccurrences(bookId, index, occurrences, legacyOccurrences)
            val hash = pre.lineKeyHashes!![index]
            val legacyHash = pre.legacyLineKeyHashes!![index]
            allocator.lineId(bookId, hash, occurrences.next(bookId, hash),
                LegacyLineKey(legacyHash, legacyOccurrences.next(bookId, legacyHash)))
        }
    }

    private data class BuiltDb(
        val path: Path,
        val repository: SeforimRepository,
        val bookId: Long,
        val lineIds: List<Long>,
        val tocIds: Map<Long?, Pair<Long, Long?>>,
        val links: List<Triple<Long, Long, Long>>,
    )

    private suspend fun buildDb(book: SourceBook, payload: BookPayload, allocator: InMemoryIdAllocator): BuiltDb {
        val path = tmp.newFolder().toPath().resolve("seforim.db")
        val driver = JdbcSqliteDriver("jdbc:sqlite:$path")
        SeforimDb.Schema.create(driver)
        val repository = SeforimRepository(path.toString(), driver)
        val bindings = IdAllocatorBindings(allocator, repository)
        val sourceId = repository.insertSource("Sefaria")
        val categoryId = repository.insertCategory(Category(0, null, "הלכה", level = 0, order = 0))
        val bookId = allocator.bookId("Sefaria", book.heTitle)
        val lineIds = allocate(allocator, payload)
        repository.insertBook(Book(bookId, categoryId, sourceId, book.heTitle,
            heRef = book.heTitle, totalLines = payload.lines.size, collectiveTitleEn = "Siftei Kohen"))
        val refs = payload.refEntries.associateBy { it.lineIndex - 1 }
        repository.insertLinesBatch(payload.lines.mapIndexed { index, content ->
            Line(lineIds[index], bookId, index, content, heRef = refs[index]?.heRef)
        })
        val lineToc = mutableListOf<Pair<Long, Long>>()
        SefariaTocInserter(repository, bindings).insertTocEntriesOptimized(
            payload, bookId, "Shach", categoryId, book.heTitle,
            lineIds.mapIndexed { index, id -> ("Shach" to index) to id }.toMap(), lineToc,
        )
        repository.insertLineTocBatch(lineToc)

        val baseId = allocator.bookId("Sefaria", book.baseTitle)
        repository.insertBook(Book(baseId, categoryId, sourceId, book.baseTitle, heRef = book.baseTitle, isBaseBook = true))
        repository.insertBookBaseText(bookId, baseId)
        val baseLines = listOf("א", "ב", "ג").mapIndexed { index, letter ->
            val content = "בסיס סעיף $letter"
            Line(allocator.lineId(baseId, IdAllocatorBindings.lineNaturalKeyHash(content), 0), baseId, index, content,
                heRef = "${book.baseTitle}, א, $letter")
        }
        repository.insertLinesBatch(baseLines)
        val commentaryTypeId = bindings.upsertConnectionType(ConnectionType.COMMENTARY.name)
        val links = payload.refEntries.filter { it.ref.substringAfterLast(' ').startsWith("1:") }.map { ref ->
            val seifKatan = ref.ref.substringAfterLast(' ').split(':')[1].toInt()
            val baseLine = baseLines[if (book.part == "Choshen Mishpat" && seifKatan == 5) 1 else 0]
            val target = lineIds[ref.lineIndex - 1]
            val id = bindings.insertLinkStable(baseId, bookId, baseLine.id, target, (ref.lineIndex - 1).toLong(),
                commentaryTypeId)
            Triple(id, baseLine.id, target)
        }
        return BuiltDb(path, repository, bookId, lineIds,
            repository.getTocEntriesForBook(bookId).associate { it.lineId to (it.id to it.parentId) }, links)
    }

    @Test fun seededRebuildKeepsLineTocAndLinkIdsAndCreatesTheBaseSeifGroups() = runBlocking {
        for (book in books) {
            val after = read(book)
            val before = legacyPayload(after, book)
            val state = tmp.newFolder().toPath().resolve("build_state.db")
            val first = InMemoryIdAllocator.load(null)
            val old = buildDb(book, before, first)
            try {
                DriverManager.getConnection("jdbc:sqlite:${old.path}").use { conn ->
                    assertTrue(readLinkedSeifimCandidateSnapshots(conn).isEmpty())
                }
                first.snapshotTo(state)
                val second = InMemoryIdAllocator.load(state)
                val updated = buildDb(book, after, second)
                try {
                    assertEquals(old.lineIds, updated.lineIds, "heading and body line ids")
                    assertEquals(old.tocIds, updated.tocIds, "TOC ids, parents and navigation targets")
                    assertEquals(old.links, updated.links, "base link ids and both endpoints")
                    for (index in before.lines.indices) {
                        assertContentEquals(before.precomputed!!.lineKeyHashes!![index], after.precomputed!!.lineKeyHashes!![index])
                    }
                    val labels = if (book.part == "Choshen Mishpat") listOf("סעיף א", "סעיף ב") else listOf("סעיף א")
                    second.snapshotTo(state)
                    DriverManager.getConnection("jdbc:sqlite:${updated.path}").use { conn ->
                        conn.prepareStatement("ATTACH DATABASE ? AS seifim_state").use { statement ->
                            statement.setString(1, state.toString())
                            statement.execute()
                        }
                        val snapshot = readLinkedSeifimCandidateSnapshots(conn).single()
                        assertEquals(labels, snapshot.markers.map { it.label })
                        assertEquals(if (labels.size == 2) listOf(3L, 12L) else listOf(3L), snapshot.markers.map { it.lineIndex })
                        assertEquals(SeifimSynthesisResult(1, labels.size),
                            synthesizeSeifimAltTocs(conn, listOf(snapshot), AttachedBuildStateIds(conn)))
                    }
                    val structure = updated.repository.getAltTocStructuresForBook(updated.bookId).single()
                    assertEquals(SEIFIM_STRUCTURE_KEY, structure.key)
                    val entries = updated.repository.getAltTocEntriesForStructure(structure.id)
                    assertEquals(labels, entries.filter { it.text.startsWith("סעיף ") }.map { it.text })
                    assertTrue(entries.none { it.text.startsWith("סעיף קטן") || it.text == "סעיף ג" })
                    assertEquals(listOf(3, 12).take(labels.size).map { updated.lineIds[it] },
                        entries.filter { it.text.startsWith("סעיף ") }.map { it.lineId })
                    assertEquals(updated.lineIds, allocate(InMemoryIdAllocator.load(state), after), "next rebuild")
                } finally {
                    updated.repository.close()
                }
            } finally {
                old.repository.close()
            }
        }
    }
}
