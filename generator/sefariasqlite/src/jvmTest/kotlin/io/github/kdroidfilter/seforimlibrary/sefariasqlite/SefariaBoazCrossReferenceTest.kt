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
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SefariaBoazCrossReferenceTest {
    @JvmField @Rule val tmp = TemporaryFolder()
    private val logger = Logger.withTag("BoazCrossReferenceTest")
    private val baseMeta = BookMeta(isBaseBook = true, categoryLevel = 0, priorityRank = 0)
    private val boazMeta = BookMeta(
        isBaseBook = false, categoryLevel = 2, priorityRank = null,
        dependence = Dependence.COMMENTARY, baseTextBookIds = setOf(10L, 30L),
    )

    @Test
    fun blankCitationOutsideTheTypedHomeIsAReferenceInEitherCsvDirection() {
        val mishnahMeta = baseMeta.copy(topCategoryEn = "Mishnah")
        val evidence = MishnahCommentaryEvidence(
            alignedPairs = emptySet(),
            homes = mapOf("Boaz on Mishnah Tahorot 6:1" to setOf("Mishnah Tahorot 6:1")),
        )
        assertEquals(ConnectionType.REFERENCE, inferBlankConnectionType(
            20, 10, boazMeta, mishnahMeta, "Boaz on Mishnah Tahorot 6:1", "Mishnah Tahorot 6:7",
            mishnahEvidence = evidence,
        ))
        assertEquals(ConnectionType.REFERENCE, inferBlankConnectionType(
            10, 20, mishnahMeta, boazMeta, "Mishnah Tahorot 6:7", "Boaz on Mishnah Tahorot 6:1",
            mishnahEvidence = evidence,
        ))
    }

    @Test
    fun blankLinksWithoutTypedEvidenceKeepTheirCommentaryInference() {
        for ((comment, base) in listOf(
            "6:1" to "6:1",
            "6:2" to "6:1",
            "6:3" to "6:1",
            "6:1-3" to "6:1",
            "6:1" to "6:1-7",
            "6:2" to "6:7",
        )) {
            assertEquals(ConnectionType.COMMENTARY, inferBlankConnectionType(
                20, 10, boazMeta, baseMeta, "Boaz on Mishnah Tahorot $comment", "Mishnah Tahorot $base",
            ), "$comment → $base")
        }
    }

    private fun resource(name: String): String = requireNotNull(
        javaClass.getResourceAsStream("/boaz_tahorot_v41/$name"),
    ).bufferedReader().use { it.readText() }

    private data class Imported(
        val repository: SeforimRepository,
        val lineIds: Map<String, Long>,
        val links: List<Link>,
    ) {
        fun line(ref: String): Long = lineIds.getValue(canonicalCitation(ref))

        suspend fun targets(ref: String, type: ConnectionType): List<Long> =
            repository.getCommentariesForLineRange(
                listOf(line(ref)), connectionTypes = setOf(type), offset = 0, limit = 20,
            ).map { it.link.targetLineId }
    }

    private suspend fun importFixture(allocator: InMemoryIdAllocator, explicitReviewedLink: Boolean = false): Imported {
        val root = tmp.newFolder().toPath()
        val schemas = Files.createDirectory(root.resolve("schemas"))
        val fixture = Json.parseToJsonElement(resource("books.json")).jsonObject
        val mergedFiles = fixture.getValue("books").jsonArray.map { element ->
            val book = element.jsonObject
            val index = book.getValue("index").jsonObject
            val title = index.getValue("title").jsonPrimitive.content
            Files.writeString(schemas.resolve("${title.replace(' ', '_')}.json"), index.toString())
            val merged = Files.createDirectories(root.resolve("json/$title")).resolve("merged.json")
            Files.writeString(merged, book.getValue("merged").toString())
            merged
        }
        val reader = SefariaBookPayloadReader(Json, logger)
        val lookup = reader.buildSchemaLookup(schemas)
        val payloads = mergedFiles.map { file ->
            val payload = requireNotNull(reader.parseBookFile(file, schemas, lookup))
            // The production DirectImporter supplies a distinct path after reading each book.
            payload.copy(refEntries = payload.refEntries.map { it.copy(path = payload.enTitle) })
        }
        val driver = JdbcSqliteDriver(JdbcSqliteDriver.IN_MEMORY)
        SeforimDb.Schema.create(driver)
        val repository = SeforimRepository(":memory:", driver)
        val bindings = IdAllocatorBindings(allocator, repository)
        val sourceId = repository.insertSource("Sefaria")
        val categoryId = repository.insertCategory(Category(0, null, "משנה", level = 0, order = 0))
        val bookIds = payloads.associate { it.enTitle to allocator.bookId("Sefaria", it.heTitle) }
        val titleIds = payloads.flatMap { payload ->
            listOf(payload.enTitle, payload.heTitle).map { normalizeTitleKey(it)!! to bookIds.getValue(payload.enTitle) }
        }.toMap()
        val lineKeyToId = mutableMapOf<Pair<String, Int>, Long>()
        val lineIdToBookId = mutableMapOf<Long, Long>()
        val headingLineIds = mutableSetOf<Long>()
        for (payload in payloads) {
            val bookId = bookIds.getValue(payload.enTitle)
            repository.insertBook(Book(
                bookId, categoryId, sourceId, payload.heTitle, heRef = payload.heTitle,
                isBaseBook = payload.dependence == null, totalLines = payload.lines.size,
            ))
            val pre = requireNotNull(payload.precomputeLineData().precomputed)
            val occurrences = LineOccurrenceCounter()
            val legacyOccurrences = LineOccurrenceCounter()
            val refsByIndex = payload.refEntries.associateBy { it.lineIndex - 1 }
            val path = payload.refEntries.first().path
            val lines = payload.lines.mapIndexed { index, content ->
                pre.reserveOmittedLineOccurrences(bookId, index, occurrences, legacyOccurrences)
                val hash = pre.lineKeyHashes!![index]
                val legacyHash = pre.legacyLineKeyHashes!![index]
                val id = allocator.lineId(bookId, hash, occurrences.next(bookId, hash),
                    LegacyLineKey(legacyHash, legacyOccurrences.next(bookId, legacyHash)))
                lineKeyToId[path to index] = id
                lineIdToBookId[id] = bookId
                Line(id, bookId, index, content, heRef = refsByIndex[index]?.heRef)
            }
            repository.insertLinesBatch(lines)
            payload.headings.filterNot { it.lineIndex in payload.titleSegmentHeadingLines }.forEach {
                headingLineIds += lines[it.lineIndex].id
            }
        }
        val metadata = payloads.associate { payload ->
            val bases = payload.declaredBaseTextTitleKeys.mapNotNull { titleIds[it] }.toSet()
            bookIds.getValue(payload.enTitle) to BookMeta(
                isBaseBook = payload.dependence == null,
                categoryLevel = payload.categoriesHe.size - 1,
                priorityRank = null,
                dependence = payload.dependence,
                baseTextBookIds = bases,
                sefariaDeclaredBaseTextBookIds = bases,
                collectiveTitleEn = payload.collectiveTitleEn,
                topCategoryEn = payload.categoriesEn.firstOrNull(),
                enTitle = payload.enTitle,
            )
        }
        assertEquals(setOf(bookIds.getValue("Mishnah Tahorot"), bookIds.getValue("Yachin on Mishnah Tahorot")),
            metadata.getValue(bookIds.getValue("Boaz on Mishnah Tahorot")).baseTextBookIds)
        val refs = payloads.flatMap { it.refEntries }
        val linksDir = Files.createDirectory(root.resolve("links"))
        val csv = resource("links4.csv")
        // Explicit typing reproduces the old stored result and also proves that
        // a future authoritative commentary row still takes precedence over inference.
        Files.writeString(linksDir.resolve("links4.csv"), if (explicitReviewedLink) csv.replace(
            "Boaz on Mishnah Tahorot 6:1,Mishnah Tahorot 6:7,,",
            "Boaz on Mishnah Tahorot 6:1,Mishnah Tahorot 6:7,commentary,",
        ) else csv)
        val links = mutableListOf<Link>()
        SefariaLinksImporter(repository, bindings, logger).processLinksInParallel(
            linksDir = linksDir,
            refsByCanonical = refs.groupBy { canonicalCitation(it.ref) },
            refsByBase = refs.groupBy { canonicalBase(it.ref) }.mapValues { (_, entries) -> entries.minBy { it.lineIndex } },
            lineKeyToId = lineKeyToId,
            lineIdToBookId = lineIdToBookId,
            bookMetaById = metadata,
            headingLineIds = headingLineIds,
            refsByPath = refs.groupBy { it.path },
            onLinkStored = { links += it },
        )
        return Imported(repository, refs.associate {
            canonicalCitation(it.ref) to lineKeyToId.getValue(it.path to it.lineIndex - 1)
        }, links)
    }

    @Test
    fun exportRowsKeepTheHomeCommentaryAndExposeTheCitationAsAReference() = runBlocking {
        val first = InMemoryIdAllocator.load(null)
        val before = importFixture(first, explicitReviewedLink = true)
        try {
            val boazOne = before.line("Boaz on Mishnah Tahorot 6:1")
            val mishnahSeven = before.line("Mishnah Tahorot 6:7")
            assertEquals(mapOf("COMMENTARY" to 7L), before.repository.countLinksGroupedByType())
            assertEquals(listOf(boazOne), before.targets("Mishnah Tahorot 6:7", ConnectionType.COMMENTARY))
            val state = tmp.newFolder().toPath().resolve("build_state.db")
            first.snapshotTo(state)
            val after = importFixture(InMemoryIdAllocator.load(state))
            try {
                assertEquals(before.lineIds, after.lineIds, "all source addresses retain their line ids")
                assertEquals(mapOf("COMMENTARY" to 6L, "REFERENCE" to 1L), after.repository.countLinksGroupedByType())
                assertEquals((1..3).map { after.line("Boaz on Mishnah Tahorot 6:$it") },
                    after.targets("Mishnah Tahorot 6:1", ConnectionType.COMMENTARY))
                assertTrue(after.targets("Mishnah Tahorot 6:7", ConnectionType.COMMENTARY).isEmpty())
                assertEquals(listOf(mishnahSeven), after.targets("Boaz on Mishnah Tahorot 6:1", ConnectionType.REFERENCE))
                for ((yachin, boaz) in listOf(1 to 1, 4 to 2, 5 to 3)) {
                    assertEquals(listOf(after.line("Boaz on Mishnah Tahorot 6:$boaz")),
                        after.targets("Yachin on Mishnah Tahorot 6:$yachin:1", ConnectionType.COMMENTARY))
                }
                val oldUnchanged = before.links.filterNot { it.sourceLineId == mishnahSeven && it.targetLineId == boazOne }
                assertEquals(oldUnchanged.associateBy { it.id },
                    after.links.filter { it.connectionType == ConnectionType.COMMENTARY }.associateBy { it.id },
                    "the six genuine links keep their ids, endpoints and metadata")
                val reference = after.links.single { it.connectionType == ConnectionType.REFERENCE }
                assertEquals(boazOne to mishnahSeven, reference.sourceLineId to reference.targetLineId)
            } finally {
                after.repository.close()
            }
        } finally {
            before.repository.close()
        }
    }
}
