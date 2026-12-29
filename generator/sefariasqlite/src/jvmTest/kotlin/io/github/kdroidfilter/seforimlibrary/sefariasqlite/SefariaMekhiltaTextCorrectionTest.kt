package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateReader
import io.github.kdroidfilter.seforimlibrary.common.buildstate.LineKey
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.sql.DriverManager
import java.util.concurrent.TimeUnit
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** One reviewed letter, never a blanket substitution of the name across the corpus. */
class SefariaMekhiltaTextCorrectionTest {
    @Test
    fun correctsOnlyTheVerifiedLetterInTheCompleteArchivedParagraph() {
        val corrected = correct(raw)
        assertEquals(expected, corrected)
        assertEquals(raw.length, corrected.length)
        assertEquals(countVisibleChars(raw), countVisibleChars(corrected))
        val differences = raw.indices.filter { raw[it] != corrected[it] }
        assertEquals(1, differences.size)
        assertEquals('ר', raw[differences.single()])
        assertEquals('ד', corrected[differences.single()])
        assertTrue("ר' יהודה ביר' שמעון" in corrected)
        assertFalse("ר' יהורה ביר' שמעון" in corrected)
    }

    @Test
    fun recognizesTheRealDefaultNodesCanonicalAddress() {
        assertEquals(expected, correct(raw, ref = "$BOOK,  14:23"))
        assertSame(raw, correct(raw, ref = "$BOOK,  14:22"))
        assertSame(raw, correct(raw, ref = "$BOOK, Additions,  14:23"))
        assertSame(raw, correct(raw, ref = "$BOOK,  14:23-24"))
    }

    @Test
    fun doesNotGuessAnEditionOrAReference() {
        assertSame(raw, correct(raw, version = null))
        assertSame(raw, correct(raw, version = "Other Edition"))
        assertSame(raw, correct(raw, ref = null))
        assertSame(raw, correct(raw, ref = "$BOOK 14:22"))
        assertSame(raw, correct(raw, ref = "$BOOK, Additions 14:23"))
        assertSame(raw, correct(raw, book = "Mekhilta DeRabbi Yishmael"))
    }

    @Test
    fun rejectsPartialAndChangedSourceParagraphs() {
        for (content in listOf(
            "ר' יהורה ביר' שמעון",
            raw.dropLast(1),
            raw.replace("רבי יהודה אומר", "רבי יהודה אמר"),
            raw + "תוספת",
        )) {
            assertSame(content, correct(content))
        }
    }

    @Test
    fun isIdempotentAndKeepsAnUpstreamCorrection() {
        assertSame(expected, correct(expected))
        val once = correct(raw)
        assertSame(once, correct(once))
    }

    @Test
    fun retainsGeneratedNumberingAndOriginalNaturalKeyMaterial() {
        val prefix = "(כג) "
        val content = prefix + raw
        val corrected = SefariaMekhiltaTextCorrection.apply(
            content, BOOK, EDITION, REF, encodedShift = prefix.length,
        )
        assertEquals(prefix + expected, corrected)
        assertEquals(raw, rawSegmentForKey(content, prefix.length))
        assertNotEquals(
            IdAllocatorBindings.lineNaturalKeyHash(raw).toList(),
            IdAllocatorBindings.lineNaturalKeyHash(expected).toList(),
            "The corrected spelling would re-key the line if used before allocation",
        )
    }

    @Test
    fun selectedEditionIsExplicitWithoutClaimingMergedAnchorCoordinates() = runBlocking {
        withExport { root ->
            val default = payloads(root).single { it.enTitle == BOOK }
            assertEquals(EDITION, default.sourceVersionTitle)
            assertEquals(EDITION, default.singleVersionTitle)
            val preferred = payloads(
                root, SefariaPreferredVersions(mapOf(normalizeTitleKey(BOOK)!! to listOf("Hoffmann.json"))),
            ).single { it.enTitle == BOOK }
            assertEquals(EDITION, preferred.sourceVersionTitle)
            assertNull(preferred.singleVersionTitle)
            assertEquals(default.lines, preferred.lines)
            assertTrue(preferred.lines.any { "ר' יהורה ביר' שמעון" in it })
        }
    }

    @Test
    fun aMixedMergedExportDoesNotIdentifyOneSourceEdition() = runBlocking {
        withExport(mixed = true) { root ->
            val payload = payloads(root).single { it.enTitle == BOOK }
            assertNull(payload.sourceVersionTitle)
            assertNull(payload.singleVersionTitle)
            val entry = payload.refEntries.single { canonicalCitation(it.ref) == canonicalCitation(REF) }
            val content = payload.lines[entry.lineIndex - 1]
            assertSame(content, SefariaMekhiltaTextCorrection.apply(
                content, payload.enTitle, payload.sourceVersionTitle, entry.ref,
                payload.cleanShiftByLineIndex[entry.lineIndex - 1],
            ))
        }
    }

    @Test
    fun actualImporterPreservesNaturalAndLegacyIdsVersionsLinksAndReplay() = runBlocking {
        // Both old identity formats must lead to the same stored rows. The
        // allocator is seeded before the correction with untouched reader data.
        for (legacy in listOf(false, true)) {
            withExport { root ->
                val books = payloads(root).sortedBy { it.heTitle }
                val main = books.single { it.enTitle == BOOK }
                val target = main.refEntries.single { canonicalCitation(it.ref) == canonicalCitation(REF) }
                assertNotEquals(REF, target.ref, "The real default-node schema uses its internal address punctuation")
                val control = main.refEntries.single { canonicalCitation(it.ref) == canonicalCitation("$BOOK 14:22") }
                val source = books.single { it.enTitle == SOURCE_BOOK }
                val sourceRef = source.refEntries.single { it.ref == "$SOURCE_BOOK 1:1" }
                assertEquals(raw, rawSegmentForKey(
                    main.lines[target.lineIndex - 1],
                    main.cleanShiftByLineIndex[target.lineIndex - 1],
                ))
                assertFalse(main.boldDashDibburim)
                val allocator = InMemoryIdAllocator.load(path = null)
                val expectedRows = mutableListOf<List<String?>>()
                val expectedKeys = linkedMapOf<LineKey, Long>()
                val lineIds = mutableMapOf<Pair<String, Int>, Long>()
                for (book in books) {
                    val bookId = allocator.bookId("Sefaria", book.heTitle)
                    val naturalOccurrences = mutableMapOf<String, Int>()
                    val oldOccurrences = mutableMapOf<String, Int>()
                    val pre = book.precomputed!!
                    book.lines.forEachIndexed { index, original ->
                        val hash = pre.lineKeyHashes!![index]
                        val oldHash = pre.legacyLineKeyHashes!![index]
                        val occurrence = nextOccurrence(naturalOccurrences, hash)
                        val oldOccurrence = nextOccurrence(oldOccurrences, oldHash)
                        val id = if (legacy) allocator.lineId(bookId, oldHash, oldOccurrence)
                            else allocator.lineId(bookId, hash, occurrence)
                        expectedKeys[LineKey(bookId, hash, occurrence)] = id
                        lineIds[book.enTitle to index] = id
                        val isTarget = book.enTitle == BOOK && index == target.lineIndex - 1
                        val stored = if (isTarget) original.replace("ר' יהורה ביר' שמעון", "ר' יהודה ביר' שמעון")
                            else original
                        expectedRows += listOf(
                            id.toString(), book.heTitle, index.toString(), stored,
                            countVisibleChars(original).toString(), pre.refsByLineIndex[index]?.heRef,
                        )
                    }
                }
                val state = root.resolve("state.db")
                allocator.snapshotTo(state)
                writeLinks(root, sourceRef.ref, control.ref, target.ref)
                val db = root.resolve("import.db")
                importInIsolatedJvm(root, db, state)
                val lineSql = "SELECT l.id,b.title,l.lineIndex,l.content,l.charCount,l.heRef " +
                    "FROM line l JOIN book b ON b.id=l.bookId ORDER BY b.title,l.lineIndex"
                val actual = query(db, lineSql)
                assertEquals(expectedRows.sortedWith(compareBy({ it[1] }, { it[2]!!.toInt() })), actual)
                val migrated = BuildStateReader().read(state).lines
                assertEquals(expectedKeys, migrated, "No corrected-content key or second ID may be allocated")
                assertEquals(actual.size, migrated.values.toSet().size)
                val targetId = lineIds.getValue(BOOK to target.lineIndex - 1)
                val controlId = lineIds.getValue(BOOK to control.lineIndex - 1)
                val sourceId = lineIds.getValue(SOURCE_BOOK to sourceRef.lineIndex - 1)
                assertNotEquals(targetId, controlId, "Identical raw paragraphs retain distinct occurrence IDs")

                val linkSql = "SELECT id,sourceLineId,targetLineId,connectionTypeId FROM link ORDER BY id"
                val links = query(db, linkSql)
                assertEquals(2, links.size)
                assertEquals(
                    setOf(setOf(sourceId, controlId), setOf(sourceId, targetId)),
                    links.map { setOf(it[1]!!.toLong(), it[2]!!.toLong()) }.toSet(),
                )
                // The actual importer passes its post-correction exactness map
                // to generateFromDatabase. Old char offsets cannot label the
                // changed text, but both links and the unchanged side survive.
                for (link in links) {
                    val sourceSide = if (link[1]!!.toLong() == sourceId) 0 else 1
                    val paragraphSide = 1 - sourceSide
                    val corrected = targetId in setOf(link[1]!!.toLong(), link[2]!!.toLong())
                    val anchors = query(db,
                        "SELECT side,charStart,charEnd FROM link_anchor WHERE linkId=${link[0]} ORDER BY side",
                    )
                    assertEquals(if (corrected) listOf(sourceSide) else listOf(0, 1),
                        anchors.map { it[0]!!.toInt() })
                    val sourceAnchor = anchors.single { it[0]!!.toInt() == sourceSide }
                    val sourceContent = source.lines[sourceRef.lineIndex - 1]
                    val sourceStart = sourceContent.indexOf("מקור הציטוט")
                    assertTrue(sourceStart >= 0)
                    assertEquals(listOf(
                        countVisibleChars(sourceContent, sourceStart).toString(),
                        countVisibleChars(sourceContent, sourceStart + 4).toString(),
                    ), sourceAnchor.drop(1))
                    if (!corrected) {
                        val anchor = anchors.single { it[0]!!.toInt() == paragraphSide }
                        val original = main.lines[control.lineIndex - 1]
                        val start = original.indexOf("ר' יהורה ביר' שמעון")
                        assertEquals(countVisibleChars(original, start).toString(), anchor[1])
                        assertEquals(countVisibleChars(original, start + NAME.length).toString(), anchor[2])
                    }
                }

                val versionSql = "SELECT bv.versionTitle,vl.lineId,vl.content,vl.charCount " +
                    "FROM version_line vl JOIN book_version bv ON bv.id=vl.versionId " +
                    "ORDER BY bv.versionTitle,vl.lineId"
                val versions = query(db, versionSql)
                assertEquals(setOf(EDITION, "Other Edition"), versions.map { it[0] }.toSet())
                for (version in versions) {
                    val lineId = version[1]!!.toLong()
                    val index = lineIds.entries.single { it.value == lineId }.key.second
                    val original = main.lines[index]
                    val expectedVersion = if (version[0] == EDITION && lineId == targetId)
                        original.replace("ר' יהורה ביר' שמעון", "ר' יהודה ביר' שמעון") else original
                    assertEquals(expectedVersion, version[2])
                    assertEquals(countVisibleChars(expectedVersion).toString(), version[3])
                }
                assertEquals(2, versions.count { it[1] == targetId.toString() })
                assertTrue(versions.any { it[0] == "Other Edition" && it[1] == targetId.toString() && NAME in it[2]!! })
                assertEquals(2 * main.refEntries.size, versions.size)

                val anchorSql = "SELECT linkId,side,charStart,charEnd FROM link_anchor ORDER BY linkId,side,charStart"
                val anchors = query(db, anchorSql)
                val replay = root.resolve("replay.db")
                importInIsolatedJvm(root, replay, state)
                assertEquals(actual, query(replay, lineSql))
                assertEquals(versions, query(replay, versionSql))
                assertEquals(links, query(replay, linkSql))
                assertEquals(anchors, query(replay, anchorSql))
                assertEquals(expectedKeys, BuildStateReader().read(state).lines)
            }
        }
    }

    private fun correct(
        content: String,
        book: String = BOOK,
        version: String? = EDITION,
        ref: String? = REF,
    ) = SefariaMekhiltaTextCorrection.apply(content, book, version, ref)

    private suspend fun payloads(root: Path, preferred: SefariaPreferredVersions = SefariaPreferredVersions.Empty): List<BookPayload> {
        val reader = SefariaBookPayloadReader(Json { ignoreUnknownKeys = true },
            Logger.withTag("MekhiltaCorrectionFixture"), preferredVersions = preferred)
        val schemaDir = root.resolve("schemas")
        return reader.readBooksInParallel(root.resolve("json"), schemaDir, reader.buildSchemaLookup(schemaDir))
    }

    private suspend fun withExport(mixed: Boolean = false, block: suspend (Path) -> Unit) {
        val root = Files.createTempDirectory("sefaria-mekhilta-correction")
        try {
            writeFixture(root, mixed)
            block(root)
        } finally {
            Files.walk(root).use { paths ->
                paths.sorted(java.util.Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    companion object {
        private const val BOOK = "Mekhilta DeRabbi Shimon Ben Yochai"
        private const val EDITION = "Mechilta de-Rabbi Simon b. Jochai, Dr. D. Hoffman, Frankfurt 1905"
        private const val REF = "$BOOK 14:23"
        private const val NAME = "ר' יהורה ביר' שמעון"
        private const val SOURCE_BOOK = "Correction Source"
        private val raw = resource("paragraph-14-23.html").trimEnd()
        private val expected = raw.replace(NAME, "ר' יהודה ביר' שמעון")

        private fun resource(name: String): String = assertNotNull(
            SefariaMekhiltaTextCorrectionTest::class.java.getResource("/mekhilta-5272/$name"),
        ).readText()

        private fun strings(values: List<String>) = JsonArray(values.map(::JsonPrimitive))

        private fun writeFixture(root: Path, mixed: Boolean) {
            val schemaDir = Files.createDirectories(root.resolve("schemas"))
            Files.writeString(schemaDir.resolve("Mekhilta_DeRabbi_Shimon_Ben_Yochai.json"), resource("schema.json"))
            Files.writeString(root.resolve("table_of_contents.json"), "[]")
            val bookDir = Files.createDirectories(root.resolve("json/$BOOK/Hebrew"))
            val chapter = List(21) { "" } + listOf(raw, raw, "שם שלא נבדק: ר' יהורה ביר' שמעון")
            val chapters = JsonArray(List(13) { JsonArray(emptyList()) } + listOf(strings(chapter)))
            val text = buildJsonObject {
                put("", chapters)
                put("Additions", chapters)
            }
            fun edition(title: String, merged: Boolean) = buildJsonObject {
                put("title", BOOK); put("heTitle", "מכילתא דרבי שמעון בן יוחאי")
                put("language", "he"); put("actualLanguage", "he"); put("versionTitle", title)
                if (merged) {
                    val titles = if (mixed) listOf(EDITION, "Other Edition") else listOf(EDITION)
                    put("versions", JsonArray(titles.map { strings(listOf(it, "")) }))
                }
                put("text", text)
            }
            Files.writeString(bookDir.resolve("merged.json"), edition("merged", true).toString())
            Files.writeString(bookDir.resolve("Hoffmann.json"), edition(EDITION, false).toString())
            Files.writeString(bookDir.resolve("Other.json"), edition("Other Edition", false).toString())
            Files.writeString(schemaDir.resolve("Correction_Source.json"), buildJsonObject {
                put("schema", buildJsonObject {
                    put("title", SOURCE_BOOK); put("heTitle", "מקור בקרה")
                    put("nodeType", "JaggedArrayNode"); put("depth", 2)
                    put("sectionNames", strings(listOf("Chapter", "Verse")))
                    put("addressTypes", strings(listOf("Integer", "Integer")))
                })
                put("categories", strings(listOf("Midrash", "Halakhah")))
                put("heCategories", strings(listOf("מדרש", "הלכה")))
            }.toString())
            val sourceDir = Files.createDirectories(root.resolve("json/$SOURCE_BOOK/Hebrew"))
            Files.writeString(sourceDir.resolve("merged.json"), buildJsonObject {
                put("title", SOURCE_BOOK); put("heTitle", "מקור בקרה")
                put("language", "he"); put("versionTitle", "merged")
                put("versions", JsonArray(listOf(strings(listOf("Fixture Edition", "")))))
                put("text", JsonArray(listOf(strings(listOf("מקור הציטוט")))))
            }.toString())
        }

        private fun writeLinks(root: Path, sourceRef: String, controlRef: String, targetRef: String) {
            fun offsets(start: Int, end: Int, title: String) = buildJsonObject {
                put("startChar", start); put("endChar", end)
                put("versionTitle", title); put("language", "he")
            }.toString()
            val start = raw.indexOf(NAME)
            val rows = listOf(
                listOf("Citation 1", "Citation 2", "Conection Type", "Char Level Data 1",
                    "Char Level Data 2", "Suppression Mask 1", "Suppression Mask 2"),
            ) + listOf(controlRef, targetRef).map { ref ->
                listOf(sourceRef, ref, "quotation", offsets(0, 4, "Fixture Edition"),
                    offsets(start, start + NAME.length, EDITION), "0", "0")
            }
            val linksDir = Files.createDirectories(root.resolve("links"))
            Files.writeString(linksDir.resolve("links0.csv"),
                rows.joinToString("\n") { fields ->
                    fields.joinToString(",") { value -> "\"" + value.replace("\"", "\"\"") + "\"" }
                } + "\n",
            )
            val refSets = mapOf(
                "perek_refs" to listOf("$SOURCE_BOOK 1"),
                "parasha_refs" to listOf("Genesis 1:1-6:8"),
            )
            val metadata = buildJsonObject {
                put("schema_version", 1); put("sefaria_project_sha", "0".repeat(40))
                putJsonObject("mask_bits") { for ((bit, name) in LINK_VISIBILITY_MASK_NAMES) put(bit, name) }
                for ((key, refs) in refSets) {
                    put(key, strings(refs))
                    put(key + "_sha256", sha256(refs.joinToString("\n").toByteArray(Charsets.UTF_8)))
                }
                putJsonObject("counts") {
                    for ((key, refs) in refSets) put(key, refs.size)
                    put("suppressed_side_1", 0); put("suppressed_side_2", 0)
                    putJsonObject("suppressed_by_side_and_bit") {
                        for (side in 1..2) putJsonObject(side.toString()) {
                            for (name in LINK_VISIBILITY_MASK_NAMES.values) put(name, 0)
                        }
                    }
                }
            }
            Files.createDirectories(root.resolve("metadata"))
            Files.writeString(root.resolve("metadata/link-visibility-v1.json"), metadata.toString())
        }

        private fun nextOccurrence(counts: MutableMap<String, Int>, hash: ByteArray): Int {
            val key = hash.joinToString("") { "%02x".format(it) }
            val occurrence = counts[key] ?: 0
            counts[key] = occurrence + 1
            return occurrence
        }

        private fun query(db: Path, sql: String): List<List<String?>> =
            DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
                connection.createStatement().use { statement ->
                    statement.executeQuery(sql).use { rows ->
                        buildList {
                            while (rows.next()) add((1..rows.metaData.columnCount).map { rows.getString(it) })
                        }
                    }
                }
            }

        private fun sha256(bytes: ByteArray) =
            MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }

        /** Isolates the process-global ForDB cache; all input and metadata stay local. */
        private fun importInIsolatedJvm(export: Path, db: Path, state: Path) {
            val archive = export.resolve("fixture-fordb.zip")
            ZipOutputStream(Files.newOutputStream(archive)).use { zip ->
                for (name in FOR_DB_CSV_FILES.values) {
                    zip.putNextEntry(ZipEntry("ForDB/$name").apply { time = 0L })
                    zip.closeEntry()
                }
            }
            val urls = generateSequence(SefariaMekhiltaTextCorrectionTest::class.java.classLoader) { it.parent }
                .filterIsInstance<URLClassLoader>().flatMap { it.urLs.asSequence() }
                .filter { it.protocol == "file" }.map { Path.of(it.toURI()).toString() }
            val classpath = (urls + System.getProperty("java.class.path").split(java.io.File.pathSeparator).asSequence())
                .distinct().joinToString(java.io.File.pathSeparator)
            val log = export.resolve("import-${db.fileName}.log")
            val process = ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx512m",
                "--enable-native-access=ALL-UNNAMED", "-DforDbArchive=$archive",
                "-DforDbSha256=${sha256(Files.readAllBytes(archive))}", "-cp", classpath,
                SefariaMekhiltaTextCorrectionTest::class.java.name, export.toString(), db.toString(), state.toString(),
            ).redirectErrorStream(true).redirectOutput(log.toFile()).start()
            if (!process.waitFor(60, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor()
                error("Direct import fixture timed out: ${Files.readString(log)}")
            }
            assertEquals(0, process.exitValue(), Files.readString(log))
        }

        @JvmStatic
        fun main(args: Array<String>) = runBlocking {
            val driver = JdbcSqliteDriver("jdbc:sqlite:${args[1]}")
            val repository = SeforimRepository(args[1], driver)
            val allocator = InMemoryIdAllocator.load(Path.of(args[2]))
            try {
                SefariaDirectImporter(Path.of(args[0]), repository, SefariaSelection.AllowAll, allocator).import()
                allocator.snapshotTo(Path.of(args[2]))
            } finally {
                repository.close()
            }
        }
    }
}
