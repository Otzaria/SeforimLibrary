package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SefariaLinkSourceCorrectionsTest {
    @Test
    fun kehatiQuotesRambamAndTheInventedMishnahMustNeverFallBackToTheChapterStart() {
        val kehati = "Kehati on Mishnah Bikkurim 2:3:1"
        val wrong = "Mishnah Bikkurim 2:17"
        val rambam = "Mishneh Torah, First Fruits and other Gifts to Priests Outside the Sanctuary 2:17"
        val refs = listOf(
            RefEntry(path = "Kehati", lineIndex = 3, ref = kehati, heRef = ""),
            RefEntry(path = "Rambam", lineIndex = 17, ref = rambam, heRef = ""),
        ).groupBy { canonicalCitation(it.ref) }
        for ((first, second) in listOf(kehati to wrong, wrong to kehati)) {
            val corrected = assertNotNull(correctKnownSefariaLinkCitations(
                ConnectionType.OTHER, first, second, blankType = true,
            ))
            assertEquals(if (first == wrong) rambam else kehati, corrected.citation1)
            assertEquals(if (second == wrong) rambam else kehati, corrected.citation2)
            assertEquals(first == wrong, corrected.discardCharLevelData1)
            assertEquals(second == wrong, corrected.discardCharLevelData2)
            assertEquals(ConnectionType.REFERENCE, corrected.connectionType)
            assertTrue(corrected.hasExactEndpoints(refs))
            assertFalse(corrected.hasExactEndpoints(refs - canonicalCitation(rambam)))
            assertFalse(corrected.hasExactEndpoints(refs - canonicalCitation(kehati)))
            assertNull(correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, first, second))
        }
    }

    @Test
    fun onlyTheVerifiedCommentaryPairIsRewrittenInEitherCsvOrder() {
        assertEquals(
            CorrectedSefariaLinkCitations(RAMBAN, CORRECTED, discardCharLevelData2 = true),
            correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, RAMBAN, WRONG),
        )
        assertEquals(
            CorrectedSefariaLinkCitations(CORRECTED, RAMBAN, discardCharLevelData1 = true),
            correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, WRONG, RAMBAN),
        )
    }

    @Test
    fun otherConnectionTypesKeepTheirOriginalCitations() {
        for (type in ConnectionType.values().filter { it != ConnectionType.COMMENTARY }) {
            assertNull(correctKnownSefariaLinkCitations(type, RAMBAN, WRONG), type.name)
            assertNull(correctKnownSefariaLinkCitations(type, WRONG, RAMBAN), type.name)
        }
    }

    @Test
    fun neighbouringCommentsAndBaseSegmentsAreUnaffected() {
        for (comment in listOf(
            "Chiddushei Ramban on Shabbat 141b:1",
            "Chiddushei Ramban on Shabbat 141b:20",
            "Rashi on Shabbat 141b:2",
        )) {
            assertNull(correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, comment, WRONG))
            assertNull(correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, WRONG, comment))
        }
        for (base in listOf("Shabbat 141b:15", "Shabbat 141b:28", "Shabbat 142a:1")) {
            assertNull(correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, RAMBAN, base))
            assertNull(correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, base, RAMBAN))
        }
    }

    @Test
    fun anUpstreamCorrectionIsAlreadyANoOp() {
        val correction = assertNotNull(
            correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, RAMBAN, WRONG),
        )
        assertNull(
            correctKnownSefariaLinkCitations(
                ConnectionType.COMMENTARY, correction.citation1, correction.citation2,
            ),
        )
        assertNull(correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, CORRECTED, RAMBAN))
    }

    @Test
    fun aCuratedCorrectionRequiresExactUnambiguousEndpoints() {
        val correction = assertNotNull(
            correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, RAMBAN, WRONG),
        )
        val refs = exactRefs().groupBy { canonicalCitation(it.ref) }
        assertTrue(correction.hasExactEndpoints(refs))
        for (citation in listOf(RAMBAN, "Shabbat 141b:28", "Shabbat 142a:1")) {
            assertFalse(correction.hasExactEndpoints(refs - canonicalCitation(citation)), citation)
            val entry = refs.getValue(canonicalCitation(citation)).single()
            assertFalse(
                correction.hasExactEndpoints(
                    refs + (canonicalCitation(citation) to listOf(entry, entry.copy(path = "other"))),
                ),
                citation,
            )
        }
        val endKey = canonicalCitation("Shabbat 142a:1")
        val end = refs.getValue(endKey).single()
        assertFalse(correction.hasExactEndpoints(refs + (endKey to listOf(end.copy(path = "other")))))
        assertFalse(correction.hasExactEndpoints(refs + (endKey to listOf(end.copy(lineIndex = 1)))))
    }

    @Test
    fun originalCsvOrderProducesTheVerifiedCrossDafCoverage() = runBlocking {
        assertCorrectImport(reverse = false)
    }

    @Test
    fun reversedCsvOrderProducesTheSameCanonicalLinkAndCoverage() = runBlocking {
        assertCorrectImport(reverse = true)
    }

    @Test
    fun duplicateAndAlreadyCorrectedRowsProduceOneCommentaryLink() = runBlocking {
        withFixture {
            importRows(
                listOf(
                    reportedRow(),
                    reportedRow(reverse = true),
                    CsvRow(RAMBAN, CORRECTED),
                ),
            )
            assertEquals(listOf(listOf(102L, 201L)), queryLongs(
                "SELECT sourceLineId, targetLineId FROM link",
            ))
            assertEquals(listOf(listOf(104L, 0L)), queryLongs(
                "SELECT lineId, side FROM link_coverage",
            ))
            assertEquals(listOf(201L), selectedCommentaries(listOf(100, 102, 103, 104)))
        }
    }

    @Test
    fun onlyOffsetsFromTheReplacedCitationAreDiscarded() = runBlocking {
        for (reverse in listOf(false, true)) {
            withFixture {
                val offsets = """{"startChar":0,"endChar":4,"versionTitle":"fixture","language":"he"}"""
                val row = reportedRow(reverse).copy(char1 = offsets, char2 = offsets)
                val pending = importRows(listOf(row))
                assertEquals(1, pending.size)
                val anchor = pending.single()
                assertEquals("Ramban", anchor.path)
                assertEquals(1, anchor.lineIndex0)
                assertEquals(1, anchor.side)
                assertEquals(102L, anchor.srcLineId)
                assertEquals(201L, anchor.tgtLineId)
                assertEquals(0, anchor.startChar)
                assertEquals(4, anchor.endChar)
            }
        }
    }

    @Test
    fun exportedVisibilityVerdictsAndCountsSurviveTheCorrection() = runBlocking {
        for (reverse in listOf(false, true)) {
            withFixture {
                val row = if (reverse) {
                    reportedRow(true).copy(mask2 = 1)
                } else {
                    reportedRow().copy(mask1 = 1)
                }
                // requireExportedVisibility=true also checks exact input-side counts.
                importRows(listOf(row))
                assertEquals(listOf(listOf(1L, 1L)), queryLongs(
                    "SELECT side, reasonMask FROM link_suppressed_side",
                ))
                assertEquals(listOf(listOf(104L, 0L)), queryLongs(
                    "SELECT lineId, side FROM link_coverage",
                ))
            }
        }
    }

    @Test
    fun partialExportsDoNotFallBackToTheKnownWrongAmudAnchor() = runBlocking {
        for (missing in listOf(RAMBAN, "Shabbat 141b:28", "Shabbat 142a:1")) {
            withFixture {
                importRows(listOf(reportedRow(), controlRow()), omitted = setOf(missing))
                assertEquals(listOf(listOf(101L, 200L)), queryLongs(
                    "SELECT sourceLineId, targetLineId FROM link",
                ))
                assertEquals(emptyList(), queryLongs("SELECT linkId FROM link_range"))
                assertEquals(emptyList(), queryLongs("SELECT linkId FROM link_coverage"))
            }
        }
    }

    @Test
    fun repeatedImportKeepsLinkIdsCoverageAndAllBookTextUnchanged() = runBlocking {
        withFixture {
            val beforeText = textSnapshot()
            val rows = listOf(reportedRow(), controlRow())
            importRows(rows)
            val first = linkSnapshot()
            importRows(rows)
            assertEquals(first, linkSnapshot())
            assertEquals(beforeText, textSnapshot())
        }
    }

    private suspend fun assertCorrectImport(reverse: Boolean) {
        withFixture {
            val beforeText = textSnapshot()
            importRows(listOf(reportedRow(reverse), controlRow()))
            assertEquals(
                listOf(listOf(101L, 200L), listOf(102L, 201L)),
                queryLongs("SELECT sourceLineId, targetLineId FROM link ORDER BY targetLineId"),
            )
            assertEquals(
                listOf(listOf(0L, 104L, 4L, 102L, 201L)),
                queryLongs(
                    "SELECT r.side, r.endLineId, r.endLineIndex, l.sourceLineId, l.targetLineId " +
                        "FROM link_range r JOIN link l ON l.id = r.linkId",
                ),
            )
            assertEquals(
                listOf(listOf(104L, 0L, 102L, 201L)),
                queryLongs(
                    "SELECT c.lineId, c.side, l.sourceLineId, l.targetLineId " +
                        "FROM link_coverage c JOIN link l ON l.id = c.linkId",
                ),
            )
            assertEquals(listOf(201L), selectedCommentaries(listOf(102)))
            assertEquals(listOf(201L), selectedCommentaries(listOf(104)))
            for (outside in listOf(100, 103, 105)) {
                assertEquals(emptyList(), selectedCommentaries(listOf(outside)), outside.toString())
            }
            // Selecting both covered parts or the whole page does not duplicate Ramban.
            assertEquals(listOf(201L), selectedCommentaries(listOf(102, 103, 104)))
            assertEquals(listOf(200L, 201L), selectedCommentaries((100..104).toList()))
            // SOURCE is virtual: the inverse target lookup retains both range endpoints.
            assertEquals(
                listOf(listOf(102L, 104L)),
                queryLongs(
                    "SELECT l.sourceLineId, r.endLineId FROM link l " +
                        "JOIN link_range r ON r.linkId = l.id AND r.side = 0 " +
                        "WHERE l.targetLineId = 201",
                ),
            )
            assertEquals(beforeText, textSnapshot())
        }
    }

    private suspend fun withFixture(block: suspend Fixture.() -> Unit) {
        val directory = Files.createTempDirectory("seforim-ramban-link-correction")
        val fixture = Fixture(directory)
        try {
            fixture.initialize()
            fixture.block()
        } finally {
            fixture.repository.close()
            directory.toFile().deleteRecursively()
        }
    }

    private class Fixture(private val directory: Path) {
        private val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        val repository: SeforimRepository
        private val bindings: IdAllocatorBindings

        init {
            SeforimDb.Schema.create(driver)
            repository = SeforimRepository(":memory:", driver)
            bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repository)
        }

        suspend fun initialize() {
            val sourceId = repository.insertSource("Sefaria-correction-fixture")
            val categoryId = repository.insertCategory(
                Category(0, null, "תלמוד בבלי", level = 0, order = 1),
            )
            fun book(id: Long, title: String, base: Boolean, lines: Int) = Book(
                id = id, categoryId = categoryId, sourceId = sourceId, title = title, heRef = title,
                authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
                heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
                isBaseBook = base, totalLines = lines, hasAltStructures = false,
                hasTeamim = false, hasNekudot = false,
            )
            repository.insertBook(book(1, "שבת", true, 6))
            repository.insertBook(book(2, "חידושי רמב״ן על שבת", false, 2))
            // Small explicit fixture of the verified references. IDs are synthetic;
            // neither the production correction nor the test relies on v41 SQL IDs.
            repository.insertLinesBatch(listOf(
                Line(id = 100, bookId = 1, lineIndex = 0, content = "מאי איריא רפוי", heRef = "שבת קמא: טז"),
                Line(id = 101, bookId = 1, lineIndex = 1, content = "בקרת מקור אחרת", heRef = "שבת קמא: יז"),
                Line(id = 102, bookId = 1, lineIndex = 2, content = "אי הכי", heRef = "שבת קמא: כח"),
                Line(id = 103, bookId = 1, lineIndex = 3, content = "<h2>קמב.</h2>", heRef = ""),
                Line(id = 104, bookId = 1, lineIndex = 4, content = "מאי איריא אבן", heRef = "שבת קמב. א"),
                Line(id = 105, bookId = 1, lineIndex = 5, content = "בקרה לאחר הטווח", heRef = "שבת קמב. ב"),
                Line(id = 200, bookId = 2, lineIndex = 0, content = "פירוש בקרה", heRef = "רמב״ן שבת קמא: א"),
                Line(id = 201, bookId = 2, lineIndex = 1, content = "א״ה מאי איריא אבן אפי׳ דינר נמי", heRef = "רמב״ן שבת קמא: ב"),
            ))
        }

        suspend fun importRows(
            rows: List<CsvRow>,
            omitted: Set<String> = emptySet(),
        ): List<PendingCharLevelAnchor> {
            val linksDir = Files.createDirectories(directory.resolve("links"))
            val header = listOf(
                "Citation 1", "Citation 2", "Conection Type", "Char Level Data 1",
                "Char Level Data 2", "Suppression Mask 1", "Suppression Mask 2",
            )
            Files.writeString(
                linksDir.resolve("links0.csv"),
                (listOf(header) + rows.map { it.cells() }).joinToString("\n") { fields ->
                    fields.joinToString(",") { value -> "\"" + value.replace("\"", "\"\"") + "\"" }
                } + "\n",
            )
            writeVisibilityMetadata(directory, rows)
            val refs = exactRefs().filterNot { it.ref in omitted }
            val byCanonical = refs.groupBy { canonicalCitation(it.ref) }
            val byBase = refs.groupBy { canonicalBase(it.ref) }
                .mapValues { (_, entries) -> entries.minBy { it.lineIndex } }
            val lineKeys = buildMap<Pair<String, Int>, Long> {
                for (index in 0..5) put("Shabbat" to index, 100L + index)
                put("Ramban" to 0, 200L)
                put("Ramban" to 1, 201L)
            }
            val lineBooks = (100L..105L).associateWith { 1L } +
                mapOf(200L to 2L, 201L to 2L)
            val pending = ConcurrentLinkedQueue<PendingCharLevelAnchor>()
            SefariaLinksImporter(repository, bindings, Logger.withTag("RambanCorrectionTest"))
                .processLinksInParallel(
                    linksDir = linksDir,
                    refsByCanonical = byCanonical,
                    refsByBase = byBase,
                    lineKeyToId = lineKeys,
                    lineIdToBookId = lineBooks,
                    bookMetaById = mapOf(
                        1L to BookMeta(isBaseBook = true, categoryLevel = 0, priorityRank = 0),
                        2L to BookMeta(
                            isBaseBook = false, categoryLevel = 1, priorityRank = null,
                            dependence = Dependence.COMMENTARY, baseTextBookIds = setOf(1L),
                        ),
                    ),
                    headingLineIds = setOf(103L),
                    charLevelPending = pending,
                    refsByPath = refs.groupBy { it.path },
                    requireExportedVisibility = true,
                )
            return pending.toList()
        }

        fun queryLongs(sql: String): List<List<Long>> =
            driver.getConnection().createStatement().use { statement ->
                statement.executeQuery(sql).use { result ->
                    buildList {
                        while (result.next()) {
                            add((1..result.metaData.columnCount).map { result.getLong(it) })
                        }
                    }
                }
            }

        private fun queryStrings(sql: String): List<List<String>> =
            driver.getConnection().createStatement().use { statement ->
                statement.executeQuery(sql).use { result ->
                    buildList {
                        while (result.next()) {
                            add((1..result.metaData.columnCount).map { result.getString(it) ?: "<null>" })
                        }
                    }
                }
            }

        fun textSnapshot(): List<List<String>> =
            queryStrings("SELECT id, title, sourceId FROM book ORDER BY id") +
                queryStrings("SELECT id, bookId, lineIndex, content, heRef FROM line ORDER BY id")

        fun linkSnapshot(): List<List<Long>> =
            queryLongs("SELECT id, sourceLineId, targetLineId, connectionTypeId FROM link ORDER BY id") +
                queryLongs("SELECT linkId, side, endLineId, endLineIndex FROM link_range ORDER BY linkId, side") +
                queryLongs("SELECT lineId, linkId, side FROM link_coverage ORDER BY lineId, linkId, side")

        fun selectedCommentaries(ids: List<Int>): List<Long> {
            val selected = ids.joinToString(",")
            return queryLongs(
                "SELECT DISTINCT l.targetLineId FROM link l " +
                    "JOIN connection_type ct ON ct.id = l.connectionTypeId " +
                    "LEFT JOIN link_coverage c ON c.linkId = l.id AND c.side = 0 " +
                    "WHERE ct.name = 'COMMENTARY' AND l.targetBookId = 2 " +
                    "AND (l.sourceLineId IN ($selected) OR c.lineId IN ($selected)) " +
                    "AND NOT EXISTS (SELECT 1 FROM link_suppressed_side s " +
                    "WHERE s.linkId = l.id AND s.side = 0) ORDER BY l.targetLineId",
            ).map { it.single() }
        }
    }

    private data class CsvRow(
        val citation1: String,
        val citation2: String,
        val type: String = "commentary",
        val char1: String = "",
        val char2: String = "",
        val mask1: Int = 0,
        val mask2: Int = 0,
    ) {
        fun cells() = listOf(citation1, citation2, type, char1, char2, mask1.toString(), mask2.toString())
    }

    companion object {
        private const val RAMBAN = "Chiddushei Ramban on Shabbat 141b:2"
        private const val WRONG = "Shabbat 141b:16"
        private const val CORRECTED = "Shabbat 141b:28-142a:1"

        private fun reportedRow(reverse: Boolean = false) =
            if (reverse) CsvRow(WRONG, RAMBAN) else CsvRow(RAMBAN, WRONG)

        private fun controlRow() = CsvRow("Chiddushei Ramban on Shabbat 141b:1", "Shabbat 141b:17")

        private fun exactRefs() = listOf(
            RefEntry("Shabbat 141b:16", "", "Shabbat", 1),
            RefEntry("Shabbat 141b:17", "", "Shabbat", 2),
            RefEntry("Shabbat 141b:28", "", "Shabbat", 3),
            RefEntry("Shabbat 142a:1", "", "Shabbat", 5),
            RefEntry("Shabbat 142a:2", "", "Shabbat", 6),
            RefEntry("Chiddushei Ramban on Shabbat 141b:1", "", "Ramban", 1),
            RefEntry(RAMBAN, "", "Ramban", 2),
        )

        private fun writeVisibilityMetadata(directory: Path, rows: List<CsvRow>) {
            val refs = mapOf(
                "perek_refs" to listOf("Shabbat 1"),
                "parasha_refs" to listOf("Genesis 1:1-6:8"),
            )
            val metadata = buildJsonObject {
                put("schema_version", 1)
                put("sefaria_project_sha", "0".repeat(40))
                putJsonObject("mask_bits") {
                    for ((bit, name) in LINK_VISIBILITY_MASK_NAMES) put(bit, name)
                }
                for ((key, values) in refs) {
                    put(key, JsonArray(values.map(::JsonPrimitive)))
                    val digest = MessageDigest.getInstance("SHA-256")
                        .digest(values.joinToString("\n").toByteArray(Charsets.UTF_8))
                        .joinToString("") { "%02x".format(it) }
                    put(key + "_sha256", digest)
                }
                putJsonObject("counts") {
                    for ((key, values) in refs) put(key, values.size)
                    put("suppressed_side_1", rows.count { it.mask1 != 0 })
                    put("suppressed_side_2", rows.count { it.mask2 != 0 })
                    putJsonObject("suppressed_by_side_and_bit") {
                        for (side in 1..2) {
                            putJsonObject(side.toString()) {
                                for ((bit, name) in LINK_VISIBILITY_MASK_NAMES) {
                                    put(name, rows.count {
                                        val mask = if (side == 1) it.mask1 else it.mask2
                                        mask and bit.toInt() != 0
                                    })
                                }
                            }
                        }
                    }
                }
            }
            Files.createDirectories(directory.resolve("metadata"))
            Files.writeString(directory.resolve("metadata/link-visibility-v1.json"), metadata.toString())
        }
    }
}
