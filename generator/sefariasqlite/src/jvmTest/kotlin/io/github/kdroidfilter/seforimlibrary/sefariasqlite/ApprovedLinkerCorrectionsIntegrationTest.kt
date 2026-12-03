package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateSnapshot
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateWriter
import io.github.kdroidfilter.seforimlibrary.common.buildstate.IdTable
import io.github.kdroidfilter.seforimlibrary.common.linker.LinkerInputView
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.lang.reflect.InvocationTargetException
import java.nio.file.Files
import java.security.MessageDigest
import java.sql.DriverManager
import java.util.HexFormat
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Exercises the real importer, SQLite projection, stable allocator and report together. */
class ApprovedLinkerCorrectionsIntegrationTest {
    private val sourceKey = ArtifactBookKey("MoreBooks", "מקור")
    private val content = "עיין <b>ברכות ב.</b> ועוד ברכות ב."
    private val citation = "ברכות ב."
    private val firstStart = content.indexOf(citation)
    private val firstEnd = firstStart + citation.length
    private val original = "Berakhot 2a"
    private val precise = "Berakhot 2a:3"
    private val json = Json { encodeDefaults = true }

    private fun record(
        index: Int = 0,
        text: String = content,
        target: String = original,
        start: Int = text.indexOf(citation),
        bookKey: ArtifactBookKey = sourceKey,
    ) = ArtifactRecord(bookKey, index, start, start + citation.length, target, source_hash = linkerContentHash(text))

    private fun rule(
        id: String = "fixture-4614",
        source: ApprovedLinkerCorrectionSource = ApprovedLinkerCorrectionSource(
            sourceKey, 0, linkerContentHash(content), firstStart, firstEnd, "linker_raw_utf16", source_ref = "מקור, א",
        ),
        expected: String = original,
        replacement: String = precise,
    ) = ApprovedLinkerCorrection(
        id, source, expected, replacement,
        ApprovedLinkerCorrectionProvenance(
            "https://github.com/Otzaria/otzaria/issues/4614", "fixture-reviewer", "Synthetic test, not a real approved correction.",
        ),
    )

    @Test
    fun approvedTargetSurvivesRepeatedImportAndRegeneratedAutomaticArtifactsWithoutChangingThem() {
        Fixture().use { f ->
            val automatic = Files.readString(f.artifact)
            assertNull(f.run(listOf(rule())))
            assertEquals(listOf(Hit(0, 2, 2, 5, 13)), f.hits())
            assertEquals("applied", f.report().results.single().status)
            val ids = f.ids()
            assertNull(f.run(listOf(rule())))
            assertEquals(ids, f.ids(), "same corrected projection keeps its stable IDs")
            assertEquals(automatic, Files.readString(f.artifact), "import never mutates raw automatic artifacts")
            f.writeArtifacts(listOf(record())) // A full re-link emits the broad target again.
            assertNull(f.run(listOf(rule())))
            assertEquals(listOf(Hit(0, 2, 2, 5, 13)), f.hits())
            assertEquals(ids, f.ids())
            assertEquals(automatic, Files.readString(f.artifact))
            assertEquals(sha256(Files.readAllBytes(f.registry)), f.report().registry_sha256)
        }
    }

    @Test
    fun oneOccurrenceIsRefinedWhileAnotherOccurrenceOfTheSameCitationStaysBroad() {
        val second = record(start = content.lastIndexOf(citation))
        Fixture(records = listOf(record(), second)).use { f ->
            assertNull(f.run(listOf(rule())))
            assertEquals(listOf(2 to 2, 0 to 4), f.hits().map { it.targetIndex to it.endIndex })
            assertEquals(2, f.hits().size)
            assertEquals("applied", f.report().results.single().status)
        }
    }

    @Test
    fun anUnchangedSourceCanMoveWithOrWithoutASemanticRef() {
        for (semantic in listOf("מקור, א", null)) {
            Fixture(sources = listOf(SourceRow(9, content, semantic)), records = listOf(record(index = 9))).use { f ->
                val correction = rule(source = rule().source.copy(source_ref = semantic))
                assertNull(f.run(listOf(correction)))
                assertEquals(9, f.hits().single().sourceIndex)
                assertEquals(2, f.hits().single().targetIndex)
                assertTrue(f.report().results.single().relocated)
                assertEquals("applied", f.report().results.single().status)
            }
        }
    }

    @Test
    fun identicalSourceTextIsAmbiguousEvenWhenOnlyOneCopyHasAnAutomaticLink() {
        Fixture(sources = listOf(SourceRow(0, content, null), SourceRow(8, content, null))).use { f ->
            assertNull(f.run(listOf(rule(source = rule().source.copy(source_ref = null)))))
            assertEquals(0, f.hits().single().targetIndex)
            assertEquals(4, f.hits().single().endIndex)
            assertEquals("ambiguous", f.report().results.single().status)
        }
    }

    @Test
    fun aChangedSourceOrChangedAutomaticTargetNeedsReviewAndKeepsCurrentOutput() {
        val edited = content + " תוספת"
        Fixture(sources = listOf(SourceRow(0, edited)), records = listOf(record(text = edited))).use { f ->
            assertNull(f.run(listOf(rule())))
            assertEquals("stale", f.report().results.single().status)
            assertEquals(0, f.hits().single().targetIndex)
        }
        Fixture(records = listOf(record(target = "Berakhot 2a:2"))).use { f ->
            assertNull(f.run(listOf(rule())))
            assertEquals("stale", f.report().results.single().status)
            assertEquals("automatic_target_changed", f.report().results.single().reason)
            assertEquals(1, f.hits().single().targetIndex)
        }
    }

    @Test
    fun anUpstreamFixIsAlreadySatisfiedButAnAbsentAutomaticAnchorIsNeverCreated() {
        Fixture(records = listOf(record(target = precise))).use { f ->
            assertNull(f.run(listOf(rule())))
            assertEquals("already_satisfied", f.report().results.single().status)
            assertEquals(2, f.hits().single().targetIndex)
        }
        Fixture(records = emptyList()).use { f ->
            assertNull(f.run(listOf(rule())))
            assertEquals("missing", f.report().results.single().status)
            assertEquals(emptyList(), f.hits())
        }
    }

    @Test
    fun missingReplacementSegmentOrRangeEndCannotFallBackToAChapter() {
        for (target in listOf("Berakhot 2a:99", "Berakhot 2a:2-99")) {
            Fixture().use { f ->
                assertNull(f.run(listOf(rule(replacement = target))))
                assertEquals("unresolved_target", f.report().results.single().status)
                assertEquals(0, f.hits().single().targetIndex)
                assertEquals(4, f.hits().single().endIndex)
            }
        }
    }

    @Test
    fun aReplacementRangeUsesBothValidatedEndpoints() {
        Fixture().use { f ->
            assertNull(f.run(listOf(rule(replacement = "Berakhot 2a:2-4"))))
            assertEquals(1 to 3, f.hits().single().let { it.targetIndex to it.endIndex })
            assertEquals("applied", f.report().results.single().status)
        }
    }

    @Test
    fun sharedStartWithDifferentScopeRefusesOnlyTheCorrection() {
        val second = record(start = content.lastIndexOf(citation))
        for (first in listOf(record(), record(target = "Berakhot 2a:1"))) {
            Fixture(records = listOf(first, second)).use { f ->
                assertNull(f.run(listOf(rule(replacement = "Berakhot 2a:1"))))
                assertEquals("scope_conflict", f.report().results.single().status)
                assertEquals(listOf(0 to 4, 0 to 4), f.hits().map { it.targetIndex to it.endIndex })
            }
        }
    }

    @Test
    fun anAutomaticRangeWithoutAVisibleAnchorStillConflictsWithAPointCorrection() {
        // The automatic importer writes its range even for a raw HTML-only span.
        // It therefore shares the target start although it has no clickable anchor.
        val hidden = ArtifactRecord(sourceKey, 0, content.indexOf("<b>"), content.indexOf("<b>") + 3,
            original, source_hash = linkerContentHash(content))
        Fixture(records = listOf(record(), hidden)).use { f ->
            assertNull(f.run(listOf(rule(replacement = "Berakhot 2a:1"))))
            assertEquals("scope_conflict", f.report().results.single().status)
            assertEquals(listOf(Hit(0, 0, 4, 5, 13)), f.hits())
        }
    }

    @Test
    fun hashlessLegacyPeersKeepTheirScopeWhenAReviewedCorrectionWouldWidenOrNarrowIt() {
        val previous = "Berakhot 2a:4"
        for ((replacement, peerTarget) in listOf(
            "Berakhot 2a:1-3" to "Berakhot 2a:1",
            "Berakhot 2a:1" to "Berakhot 2a:1-3",
        )) {
            for (hidden in listOf(false, true)) {
                val peer = if (hidden) {
                    ArtifactRecord(sourceKey, 0, content.indexOf("<b>"), content.indexOf("<b>") + 3,
                        peerTarget, source_hash = null)
                } else record(target = peerTarget, start = content.lastIndexOf(citation)).copy(source_hash = null)
                Fixture(records = listOf(record(target = previous), peer)).use { f ->
                    assertNull(f.run(emptyList(), strict = false))
                    val baseline = f.hits()
                    val ids = f.ids()
                    assertNull(f.run(listOf(rule(expected = previous, replacement = replacement)), strict = false))
                    assertEquals(baseline, f.hits(), "a hashless peer must not change either occurrence's scope")
                    assertEquals(ids, f.ids())
                    assertTrue(f.report().import_completed)
                    assertEquals("scope_conflict", f.report().results.single().status)
                    assertEquals(1, f.report().needs_review)
                    assertEquals(0, f.report().counts.getValue("applied"))
                }
            }
        }
    }

    @Test
    fun aHashlessAutomaticOccurrenceCannotBecomeAnApprovedCorrection() {
        Fixture(records = listOf(record().copy(source_hash = null))).use { f ->
            assertNull(f.run(emptyList(), strict = false))
            val baseline = f.hits()
            assertNull(f.run(listOf(rule()), strict = false))
            assertEquals(baseline, f.hits())
            assertEquals("missing", f.report().results.single().status)
            assertEquals(0, f.report().counts.getValue("applied"))
        }
    }

    @Test
    fun finalSQLiteProjectionMustExistExactlyBeforeAReportCanClaimSuccess() {
        Fixture().use { f ->
            // Simulate a silent INSERT-side projection error. Batch enqueue and
            // SQLite execution succeed, but the stored navigation index is wrong.
            f.execute("CREATE TRIGGER fixture_corrupt_projection AFTER INSERT ON link " +
                "WHEN NEW.targetLineId=2002 BEGIN UPDATE link SET targetLineIndex=4 WHERE id=NEW.id; END")
            val failure = f.run(listOf(rule()))
            assertNotNull(failure)
            assertTrue(failure.message.orEmpty().contains("final link, anchor or target scope"), failure.toString())
            assertTrue(!f.report().import_completed)
            assertEquals(0, f.report().counts.getValue("applied"))
            assertEquals("import_did_not_complete", f.report().results.single().reason)
        }
    }

    @Test
    fun theExpectedOriginalRangeMustMatchExactly() {
        Fixture(records = listOf(record(target = "Berakhot 2a:1-3"))).use { f ->
            assertNull(f.run(listOf(rule())))
            assertEquals("stale", f.report().results.single().status)
            assertEquals(0 to 2, f.hits().single().let { it.targetIndex to it.endIndex })
        }
    }

    @Test
    fun aConflictingRegistryDoesNotChooseAnArbitraryReviewer() {
        Fixture().use { f ->
            assertNull(f.run(listOf(rule(), rule(id = "different-review", replacement = "Berakhot 2a:4"))))
            assertEquals(listOf("conflict", "conflict"), f.report().results.map { it.status })
            assertEquals(0, f.hits().single().targetIndex)
        }
    }

    @Test
    fun rawUtf16OffsetsFollowTheExistingStrippedPrefixPolicy() {
        val stored = "(א) 😀 עיין <b>ברכות ב.</b>"
        val raw = LinkerInputView.linkerContent(LinkerInputView.Mode.PLAIN, stored)
        val key = ArtifactBookKey("Sefaria", "מקור")
        val rec = record(text = raw, bookKey = key)
        Fixture(sources = listOf(SourceRow(0, stored)), records = listOf(rec), bookKey = key).use { f ->
            val source = rule().source.copy(book_key = key, source_hash = rec.source_hash!!, start = rec.start, end = rec.end)
            assertNull(f.run(listOf(rule(source = source))))
            assertEquals("applied", f.report().results.single().status)
            // Four prefix units + emoji (two UTF-16 units) + space + "עיין ".
            assertEquals(12, f.hits().single().start)
            assertEquals(20, f.hits().single().end)
        }
    }

    @Test
    fun theSourceHashAndOffsetsIncludePositionedNotesInInlineAndSplitContent() {
        val stored = "😀 עיין"
        val read = stored + "<i class=\"footnote\">" + citation + "</i>"
        val rec = record(text = read)
        for (split in listOf(false, true)) {
            Fixture(sources = listOf(SourceRow(0, stored)), records = listOf(rec),
                notes = listOf(stored.length to citation), splitLineContent = split).use { f ->
                val source = rule().source.copy(source_hash = rec.source_hash!!, start = rec.start, end = rec.end)
                assertNull(f.run(listOf(rule(source = source))))
                assertEquals("applied", f.report().results.single().status)
                assertEquals(listOf(Hit(0, 2, 2, 7, 15)), f.hits())
            }
        }
        // A reported hash over stored content cannot bypass the rehydrated-note guard,
        // including when the automatic engine already emits the desired target.
        Fixture(sources = listOf(SourceRow(0, stored)), records = listOf(rec.copy(target_ref = precise)),
            notes = listOf(stored.length to citation)).use { f ->
            val source = rule().source.copy(source_hash = linkerContentHash(stored), start = 0, end = 4)
            assertNull(f.run(listOf(rule(source = source))))
            assertEquals("stale", f.report().results.single().status)
            assertEquals(0, f.report().counts.getValue("already_satisfied"))
            assertEquals(listOf(Hit(0, 2, 2, 7, 15)), f.hits())
        }
    }

    @Test
    fun theMaskedTurInputAppliesToTheAuthoredCitationAndCannotApproveAMarker() {
        val attribute = LinkerInputView.TUR_SEIF_ATTRIBUTE
        val stored = "(א) <b $attribute>[סעיף א]</b> טקסט <b $attribute>[סעיפים ג, ד]</b> " + citation
        val raw = LinkerInputView.linkerContent(LinkerInputView.Mode.PLAIN, stored)
        val key = ArtifactBookKey("Sefaria", "טור")
        val rec = record(text = raw, bookKey = key)
        Fixture(sources = listOf(SourceRow(0, stored)), records = listOf(rec), bookKey = key).use { f ->
            val source = rule().source.copy(book_key = key, source_hash = rec.source_hash!!, start = rec.start, end = rec.end)
            assertNull(f.run(listOf(rule(source = source))))
            assertEquals("applied", f.report().results.single().status)
            assertEquals(listOf(Hit(0, 2, 2, 32, 40)), f.hits())
        }
        val markerStart = stored.indexOf("סעיף")
        val marker = ArtifactRecord(key, 0, markerStart, markerStart + 6, precise, source_hash = linkerContentHash(stored))
        Fixture(sources = listOf(SourceRow(0, stored)), records = listOf(marker), bookKey = key).use { f ->
            val source = rule().source.copy(book_key = key, source_hash = marker.source_hash!!, start = marker.start, end = marker.end)
            assertNull(f.run(listOf(rule(source = source))))
            assertEquals("stale", f.report().results.single().status)
            assertEquals("source_anchor_guard_rejected", f.report().results.single().reason)
            assertEquals(emptyList(), f.hits())
        }
    }

    @Test
    fun aHeadingCannotBecomeAlreadySatisfiedJustBecauseTheTargetMatches() {
        val stored = "<h2>" + citation + "</h2>"
        val rec = record(text = stored, target = precise)
        Fixture(sources = listOf(SourceRow(0, stored)), records = listOf(rec)).use { f ->
            val source = rule().source.copy(source_hash = rec.source_hash!!, start = rec.start, end = rec.end)
            assertNull(f.run(listOf(rule(source = source))))
            assertEquals("stale", f.report().results.single().status)
            assertEquals(emptyList(), f.hits())
        }
    }

    @Test
    fun aRejectedRegistryCannotEraseThePreviouslyImportedLinkLayer() {
        Fixture().use { f ->
            assertNull(f.run(emptyList()))
            val before = f.hits()
            val malformed = json.encodeToString(ApprovedLinkerCorrectionRegistry(1, listOf(rule())))
                .replace("\"offset_basis\":\"linker_raw_utf16\"", "\"offset_basis\":\"visible_utf16\"")
            assertNotNull(f.run(rawRegistry = malformed))
            assertEquals(before, f.hits())
        }
    }

    @Test
    fun aFailedImportCannotPublishAnAppliedVerdict() {
        val stale = record(index = 1).copy(source_hash = "0".repeat(16))
        Fixture(sources = listOf(SourceRow(0, content), SourceRow(1, "אחר " + content, "מקור, ב")),
            records = listOf(record(), stale)).use { f ->
            assertNotNull(f.run(listOf(rule()), strict = true))
            assertEquals(false, f.report().import_completed)
            assertEquals(0, f.report().counts.getValue("applied"))
            assertEquals("import_did_not_complete", f.report().results.single().reason)
        }
    }

    @Test
    fun theEmptyProductionRegistryStillProducesACompleteDigestBoundReport() {
        Fixture().use { f ->
            assertNull(f.run(emptyList()))
            assertTrue(f.report().import_completed)
            assertEquals(0, f.report().needs_review)
            assertEquals(emptyList(), f.report().results)
            assertTrue(f.report().counts.values.all { it == 0 })
        }
    }

    @Test
    fun collidingVisibleAnchorStartsRefuseTheCorrectionInEitherArtifactOrder() {
        // Raw spans differ, but <b> contributes no visible characters. SQLite's
        // anchor key would merge these after both records acquire the same target.
        val peer = record(target = precise, start = content.indexOf("<b>"))
        for (records in listOf(listOf(peer, record()), listOf(record(), peer))) {
            Fixture(records = records).use { f ->
                assertNull(f.run(emptyList()))
                val before = f.hits()
                val ids = f.ids()
                assertNull(f.run(listOf(rule())))
                assertEquals(before, f.hits())
                assertEquals(ids, f.ids())
                assertTrue(f.report().import_completed)
                val result = f.report().results.single()
                assertEquals("scope_conflict", result.status)
                assertEquals("shared_anchor_start_has_another_span", result.reason)
            }
        }
    }

    @Test
    fun severalSelectorsInOneBookPreserveIndependentHashesRefsAndRelocation() {
        val first = content + " ראשון"
        val second = content + " שני"
        Fixture(sources = listOf(SourceRow(0, first), SourceRow(9, second, "מקור, ב")),
            records = listOf(record(text = first), record(index = 9, text = second))).use { f ->
            val rules = listOf(
                rule(source = rule().source.copy(source_hash = linkerContentHash(first))),
                rule(id = "second", source = rule().source.copy(source_hash = linkerContentHash(second), source_ref = "מקור, ב")),
            )
            assertNull(f.run(rules))
            assertEquals(listOf(0 to 2, 9 to 2), f.hits().map { it.sourceIndex to it.targetIndex })
            assertEquals(listOf("applied", "applied"), f.report().results.map { it.status })
            assertEquals(listOf(false, true), f.report().results.map { it.relocated })
        }
    }

    private data class SourceRow(val index: Int, val content: String, val heRef: String? = "מקור, א")
    private data class Hit(val sourceIndex: Int, val targetIndex: Int, val endIndex: Int, val start: Int, val end: Int)

    private inner class Fixture(
        sources: List<SourceRow> = listOf(SourceRow(0, content)),
        records: List<ArtifactRecord> = listOf(record()),
        bookKey: ArtifactBookKey = sourceKey,
        notes: List<Pair<Int, String>> = emptyList(),
        splitLineContent: Boolean = false,
    ) : AutoCloseable {
        val directory = Files.createTempDirectory("approvedLinkerCorrections")
        val db = directory.resolve("seforim.db")
        val artifactDir = Files.createDirectory(directory.resolve("artifacts"))
        val artifact = artifactDir.resolve("source.jsonl")
        val registry = directory.resolve("reviewed.json")
        val reportFile = directory.resolve("report.json")
        private val sidecar = directory.resolve("sidecar.tsv")
        private val buildState = directory.resolve("buildstate.db")
        private val typeId: Long

        init {
            val repo = SeforimRepository(db.toString(), JdbcSqliteDriver(url = "jdbc:sqlite:" + db))
            try {
                runBlocking {
                    val source = repo.insertSource(bookKey.source_name)
                    val targetSource = if (bookKey.source_name == "Sefaria") source else repo.insertSource("Sefaria")
                    val category = repo.insertCategory(Category(0, null, "Fixture", level = 0, order = 1))
                    repo.insertBook(Book(1, categoryId = category, sourceId = source, title = bookKey.canonical_he_title,
                        heRef = bookKey.canonical_he_title))
                    repo.insertBook(Book(2, categoryId = category, sourceId = targetSource, title = "ברכות", heRef = "ברכות"))
                    repo.insertLinesBatch(sources.map { Line(1000L + it.index, 1, it.index, it.content, heRef = it.heRef) } +
                        (0..4).map { Line(2000L + it, 2, it, "טקסט יעד " + it, heRef = "ברכות ב., " + (it + 1)) })
                    repo.executeRawQuery("INSERT INTO connection_type(name) VALUES ('LINKER')")
                }
            } finally { repo.close() }
            DriverManager.getConnection("jdbc:sqlite:" + db).use { connection ->
                connection.prepareStatement("INSERT INTO line_note (lineId, noteIndex, charPos, hasMarker, body) VALUES (1000, ?, ?, 0, ?)").use { statement ->
                    notes.forEachIndexed { i, (charPos, body) ->
                        statement.setInt(1, i)
                        statement.setInt(2, charPos)
                        statement.setString(3, body)
                        statement.executeUpdate()
                    }
                }
                if (splitLineContent) connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE line_content (id INTEGER PRIMARY KEY NOT NULL, content TEXT NOT NULL)")
                    statement.execute("INSERT INTO line_content SELECT id, content FROM line")
                    statement.execute("ALTER TABLE line DROP COLUMN content")
                }
            }
            typeId = scalar("SELECT id FROM connection_type WHERE name='LINKER'")
            BuildStateWriter().write(BuildStateSnapshot.empty().copy(
                lookups = mapOf(IdTable.CONNECTION_TYPE to mapOf("LINKER" to typeId)),
            ), buildState)
            val refs = (0..4).map { RefEntry("Berakhot 2a:" + (it + 1), "ברכות ב., " + (it + 1), "Berakhot", it + 1) }
            writeLinkerSidecar(sidecar.toString(), refs, (0..4).associate { ("Berakhot" to it) to (2000L + it) },
                mapOf("Berakhot" to "ברכות"), "Sefaria")
            writeArtifacts(records)
        }

        fun writeArtifacts(records: List<ArtifactRecord>) {
            Files.writeString(artifact, records.joinToString("\n", postfix = "\n") { json.encodeToString(it) })
        }

        fun run(
            rules: List<ApprovedLinkerCorrection> = listOf(rule()),
            rawRegistry: String = json.encodeToString(ApprovedLinkerCorrectionRegistry(1, rules)),
            strict: Boolean = false,
        ): Throwable? {
            Files.writeString(registry, rawRegistry)
            val props = mapOf(
                "seforimDb" to db.toString(), "linkerArtifacts" to artifactDir.toString(),
                "linkerSidecar" to sidecar.toString(), "buildStatePath" to buildState.toString(),
                "linkerStrict" to strict.toString(), "linkerCorrections" to registry.toString(),
                "linkerCorrectionsSha256" to sha256(Files.readAllBytes(registry)), "linkerCorrectionsReport" to reportFile.toString(),
            )
            val previous = props.keys.associateWith(System::getProperty)
            val severity = Logger.config.minSeverity
            return try {
                props.forEach { (key, value) -> System.setProperty(key, value) }
                val main = Class.forName("io.github.kdroidfilter.seforimlibrary.sefariasqlite.GenerateLinkerLinksKt")
                    .getMethod("main", Array<String>::class.java)
                runCatching { main.invoke(null, arrayOf<String>() as Any) }.exceptionOrNull()
                    ?.let { (it as? InvocationTargetException)?.cause ?: it }
            } finally {
                previous.forEach { (key, value) -> if (value == null) System.clearProperty(key) else System.setProperty(key, value) }
                Logger.setMinSeverity(severity)
            }
        }

        fun report(): LinkerCorrectionsReport = Json.decodeFromString(Files.readString(reportFile))

        fun hits(): List<Hit> = DriverManager.getConnection("jdbc:sqlite:" + db).use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery(
                    "SELECT s.lineIndex,l.targetLineIndex,COALESCE(r.endLineIndex,l.targetLineIndex),a.charStart,a.charEnd " +
                        "FROM link l JOIN line s ON s.id=l.sourceLineId JOIN link_anchor a ON a.linkId=l.id " +
                        "LEFT JOIN link_range r ON r.linkId=l.id AND r.side=1 WHERE l.connectionTypeId=" + typeId +
                        " ORDER BY s.lineIndex,a.charStart",
                ).use { rows -> buildList {
                    while (rows.next()) add(Hit(rows.getInt(1), rows.getInt(2), rows.getInt(3), rows.getInt(4), rows.getInt(5)))
                } }
            }
        }

        fun ids(): List<Long> = DriverManager.getConnection("jdbc:sqlite:" + db).use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery("SELECT id FROM link WHERE connectionTypeId=" + typeId + " ORDER BY id").use { rows ->
                    buildList { while (rows.next()) add(rows.getLong(1)) }
                }
            }
        }

        fun execute(sql: String) {
            DriverManager.getConnection("jdbc:sqlite:" + db).use { connection ->
                connection.createStatement().use { it.execute(sql) }
            }
        }

        private fun scalar(sql: String): Long = DriverManager.getConnection("jdbc:sqlite:" + db).use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery(sql).use { rows -> check(rows.next()); rows.getLong(1) }
            }
        }

        override fun close() { directory.toFile().deleteRecursively() }
    }

    private fun sha256(bytes: ByteArray): String = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
}
