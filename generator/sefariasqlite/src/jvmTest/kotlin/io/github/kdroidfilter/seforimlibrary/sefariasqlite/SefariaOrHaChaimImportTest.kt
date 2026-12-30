package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateReader
import io.github.kdroidfilter.seforimlibrary.common.buildstate.LineKey
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.ids.LineOccurrenceCounter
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
import kotlin.test.assertNotNull

/** Real source regressions for the general HTML encoding, including edition rows and stable IDs. */
class SefariaOrHaChaimImportTest {
    @Test
    fun preservesEditorialWordsAndNaturalIds() = verifyImport(legacy = false)

    @Test
    fun preservesEditorialWordsWhenMigratingLegacyIds() = verifyImport(legacy = true)

    private fun verifyImport(legacy: Boolean) = runBlocking {
        val root = Files.createTempDirectory("sefaria-or-hachaim")
        try {
            writeFixture(root)
            val schemas = root.resolve("schemas")
            val reader = SefariaBookPayloadReader(Json { ignoreUnknownKeys = true }, Logger.withTag("OrHaChaimFixture"))
            val payload = reader.readBooksInParallel(root.resolve("json"), schemas, reader.buildSchemaLookup(schemas)).single()
            val pre = requireNotNull(payload.precomputed)
            val seeded = InMemoryIdAllocator.load(null)
            val bookId = seeded.bookId("Sefaria", HE_TITLE)
            val naturalOccurrences = LineOccurrenceCounter()
            val legacyOccurrences = LineOccurrenceCounter()
            val expectedKeys = linkedMapOf<LineKey, Long>()
            val sourceIds = payload.lines.indices.map { index ->
                val hash = pre.lineKeyHashes!![index]
                val oldHash = pre.legacyLineKeyHashes!![index]
                val occurrence = naturalOccurrences.next(bookId, hash)
                val oldOccurrence = legacyOccurrences.next(bookId, oldHash)
                val id = if (legacy) seeded.lineId(bookId, oldHash, oldOccurrence)
                    else seeded.lineId(bookId, hash, occurrence)
                expectedKeys[LineKey(bookId, hash, occurrence)] = id
                id
            }
            val state = root.resolve("state.db")
            seeded.snapshotTo(state)
            val first = root.resolve("first.db")
            importInIsolatedJvm(root, first, state)
            val lineSql = "SELECT l.id,l.lineIndex,l.content,l.charCount,l.heRef FROM line l JOIN book b ON b.id=l.bookId " +
                "WHERE b.title='$HE_TITLE' ORDER BY l.lineIndex"
            val lines = query(first, lineSql)
            assertEquals(sourceIds, lines.map { it[0]!!.toLong() }, "Encoding must happen after raw-source ID allocation")
            assertEquals(expectedKeys, BuildStateReader().read(state).lines, "No encoded-content key may be allocated")
            for ((ref, raw, word) in segments) {
                val encoded = raw.replace("<$word>", "&lt;$word&gt;")
                val row = assertNotNull(lines.singleOrNull { it[2] == encoded }, lines.joinToString("\n") { it.toString().take(200) })
                val sourceRef = payload.refEntries.single { canonicalCitation(it.ref) == canonicalCitation(ref) }
                val index = sourceRef.lineIndex - 1
                assertEquals(raw, rawSegmentForKey(payload.lines[index], payload.cleanShiftByLineIndex[index]))
                assertEquals(sourceIds[index].toString(), row[0])
                assertEquals(sourceRef.heRef, row[4])
                // The fixtures contain only <b> markup: count literal editorial brackets and words,
                // independently of countVisibleChars and the encoder under test.
                val visibleLength = raw.replace("<b>", "").replace("</b>", "").length.toString()
                assertEquals(visibleLength, row[3])
                assertEquals(visibleLength, countVisibleChars(encoded).toString())
                val versions = query(first, "SELECT bv.versionTitle,vl.content,vl.charCount FROM version_line vl " +
                    "JOIN book_version bv ON bv.id=vl.versionId WHERE vl.lineId=${row[0]} ORDER BY bv.versionTitle")
                assertEquals(listOf(OTHER_EDITION, EDITION), versions.map { it[0] })
                assertEquals(encoded, versions.last()[1])
                assertEquals(visibleLength, versions.last()[2])
                assertEquals(OTHER_TEXT, versions.first()[1])
                assertEquals(OTHER_TEXT.length.toString(), versions.first()[2])
            }
            assertFalse(lines.any { it[2]!!.contains("<חֹבֶקֶת>") || it[2]!!.contains("<לֶעָרִים>") })
            val versionSql = "SELECT bv.versionTitle,vl.lineId,vl.content,vl.charCount FROM version_line vl " +
                "JOIN book_version bv ON bv.id=vl.versionId ORDER BY bv.versionTitle,vl.lineId"
            val versions = query(first, versionSql)
            assertEquals(4, versions.size)
            // Rebuilding reuses every source key and produces identical main and edition rows.
            val replay = root.resolve("replay.db")
            importInIsolatedJvm(root, replay, state)
            assertEquals(lines, query(replay, lineSql))
            assertEquals(versions, query(replay, versionSql))
            assertEquals(expectedKeys, BuildStateReader().read(state).lines)
        } finally {
            Files.walk(root).use { paths ->
                paths.sorted(java.util.Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    companion object {
        private const val BOOK = "Or HaChaim on Deuteronomy"
        private const val EDITION = "Sefaria Vocalized Edition"

        // Byte for byte from Otzaria/SefariaExport 2026-12-11_03-13-48688316753-1, "Sefaria Vocalized
        // Edition.json" (merged.json has the same segments).
        private val segments = listOf(
            Triple("$BOOK 20:1:1", resource("20.1.1.html"), "חֹבֶקֶת"),
            Triple("$BOOK 20:10:9", resource("20.10.9.html"), "לֶעָרִים"),
        )

        private fun resource(name: String): String = assertNotNull(
            SefariaOrHaChaimImportTest::class.java.getResource("/or-hachaim-added-words/$name"),
        ).readText()
        private const val HE_TITLE = "אור החיים על דברים"
        private const val OTHER_TEXT = "נוסח אחר"
        private const val OTHER_EDITION = "Other Test Edition"

        private fun strings(values: List<String>) = JsonArray(values.map(::JsonPrimitive))

        /** Chapter 20 of the real addresses; every other slot is empty, as in Sefaria's sparse arrays. */
        private fun writeFixture(root: Path) {
            val schemaDir = Files.createDirectories(root.resolve("schemas"))
            Files.writeString(root.resolve("table_of_contents.json"), "[]")
            val categories = listOf("Tanakh", "Acharonim on Tanakh", "Or HaChaim", "Torah")
            Files.writeString(schemaDir.resolve("Or_HaChaim_on_Deuteronomy.json"), buildJsonObject {
                put("schema", buildJsonObject {
                    put("title", BOOK); put("heTitle", HE_TITLE)
                    put("nodeType", "JaggedArrayNode"); put("depth", 3)
                    put("sectionNames", strings(listOf("Chapter", "Verse", "Comment")))
                    put("addressTypes", strings(listOf("Perek", "Pasuk", "Integer")))
                })
                put("categories", strings(categories))
                put("heCategories", strings(listOf("תנ״ך", "אחרונים על התנ״ך", "אור החיים", "תורה")))
            }.toString())
            fun chapter(texts: List<String>) = JsonArray(
                List(19) { JsonArray(emptyList()) } + listOf(JsonArray(List(10) { verse ->
                    when (verse) {
                        0 -> strings(listOf(texts[0]))
                        9 -> strings(List(8) { "" } + texts[1])
                        else -> strings(emptyList())
                    }
                })),
            )
            val vocalized = segments.map { it.second }
            fun edition(title: String, texts: List<String>, versions: List<String>? = null) = buildJsonObject {
                put("title", BOOK); put("heTitle", HE_TITLE)
                put("language", "he"); put("actualLanguage", "he"); put("versionTitle", title)
                if (versions != null) put("versions", JsonArray(versions.map { strings(listOf(it, "")) }))
                put("text", chapter(texts))
            }.toString()
            val bookDir = Files.createDirectories(root.resolve("json/${categories.joinToString("/")}/$BOOK/Hebrew"))
            Files.writeString(bookDir.resolve("merged.json"), edition("merged", vocalized, listOf(EDITION)))
            Files.writeString(bookDir.resolve("Vocalized.json"), edition(EDITION, vocalized))
            Files.writeString(bookDir.resolve("OtherTestEdition.json"), edition(OTHER_EDITION, listOf(OTHER_TEXT, OTHER_TEXT)))
            writeEmptyLinks(root)
        }

        private fun writeEmptyLinks(root: Path) {
            val linksDir = Files.createDirectories(root.resolve("links"))
            Files.writeString(linksDir.resolve("links0.csv"),
                "\"Citation 1\",\"Citation 2\",\"Conection Type\",\"Char Level Data 1\"," +
                    "\"Char Level Data 2\",\"Suppression Mask 1\",\"Suppression Mask 2\"\n")
            val refSets = mapOf("perek_refs" to listOf("$BOOK 20"), "parasha_refs" to listOf("Genesis 1:1-6:8"))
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

        /** Isolates the process-global ForDB cache, as the Mekhilta importer test does. */
        private fun importInIsolatedJvm(export: Path, db: Path, state: Path) {
            val archive = export.resolve("fixture-fordb.zip")
            if (!Files.exists(archive)) ZipOutputStream(Files.newOutputStream(archive)).use { zip ->
                for (name in FOR_DB_CSV_FILES.values) {
                    zip.putNextEntry(ZipEntry("ForDB/$name").apply { time = 0L })
                    zip.closeEntry()
                }
            }
            val urls = generateSequence(SefariaOrHaChaimImportTest::class.java.classLoader) { it.parent }
                .filterIsInstance<URLClassLoader>().flatMap { it.urLs.asSequence() }
                .filter { it.protocol == "file" }.map { Path.of(it.toURI()).toString() }
            val classpath = (urls + System.getProperty("java.class.path").split(java.io.File.pathSeparator).asSequence())
                .distinct().joinToString(java.io.File.pathSeparator)
            val log = export.resolve("import-${db.fileName}.log")
            val process = ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx512m",
                "--enable-native-access=ALL-UNNAMED", "-DforDbArchive=$archive",
                "-DforDbSha256=${sha256(Files.readAllBytes(archive))}", "-cp", classpath,
                SefariaOrHaChaimImportTest::class.java.name, export.toString(), db.toString(), state.toString(),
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
