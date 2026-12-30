package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull

/** combined_versions.txt: two half-book version files become one edition. */
class SefariaCombinedVersionsTest {
    private val logger = Logger.withTag("SefariaCombinedVersionsTest")

    @Test
    fun partsShareOneEditionAndTheBookTextIsUntouched() = runBlocking {
        val tempDir = Files.createTempDirectory("seforim-combined-versions")
        val jsonDir = Files.createDirectories(tempDir.resolve("json"))
        val schemaDir = Files.createDirectories(tempDir.resolve("schemas"))
        val bookDir = Files.createDirectories(jsonDir.resolve("Test Book"))

        Files.writeString(schemaDir.resolve("Test_Book.json"), SCHEMA)
        Files.writeString(
            bookDir.resolve("merged.json"),
            book(null, listOf("ראשי א", "ראשי ב"), """"versions": [["$VOL1", null], ["$VOL2", null]],"""),
        )
        Files.writeString(bookDir.resolve("$VOL1.json"), book(VOL1, listOf("חלק א", "")))
        Files.writeString(bookDir.resolve("$VOL2.json"), book(VOL2, listOf("", "חלק ב")))

        val json = Json { ignoreUnknownKeys = true; coerceInputValues = true }
        val reader = SefariaBookPayloadReader(json, logger)
        val payload = reader.readBooksInParallel(jsonDir, schemaDir, reader.buildSchemaLookup(schemaDir)).single()
        assertEquals(listOf("ראשי א", "ראשי ב"), payload.lines.filter { it.startsWith("ראשי") })

        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        try {
            val sourceId = repo.insertSource("Sefaria-Test")
            val catId = repo.insertCategory(Category(0, null, "הלכה", level = 0, order = 1))
            val bookPath = buildBookPath(payload.categoriesHe, payload.heTitle)
            repo.insertBook(
                Book(
                    id = 1L, categoryId = catId, sourceId = sourceId,
                    title = payload.heTitle, heRef = payload.heTitle,
                    authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
                    heShortDesc = null, notesContent = null, order = 1f,
                    topics = emptyList(), isBaseBook = false, totalLines = payload.lines.size,
                    hasAltStructures = false, hasTeamim = false, hasNekudot = false,
                )
            )
            val lineKeyToId = mutableMapOf<Pair<String, Int>, Long>()
            repo.insertLinesBatch(
                payload.lines.mapIndexed { idx, content ->
                    val lineId = 100L + idx
                    lineKeyToId[bookPath to idx] = lineId
                    Line(id = lineId, bookId = 1L, lineIndex = idx, content = content, heRef = null)
                }
            )
            SefariaVersionsImporter(
                repo, InMemoryIdAllocator.load(path = null), json, reader, logger,
                combinedVersions = parseCombinedVersions(listOf("ספר בדיקה | $COMBINED | שם מאוחד | $VOL1 | $VOL2")),
            ).import(listOf(SefariaVersionsImporter.BookInput(payload, bookId = 1L, bookPath = bookPath)), lineKeyToId)

            val rows = driver.getConnection().createStatement().use { st ->
                st.executeQuery(
                    "SELECT bv.versionTitle, bv.heVersionTitle, bv.hasContent, vl.content FROM version_line vl " +
                        "JOIN book_version bv ON bv.id = vl.versionId ORDER BY vl.lineId"
                ).use { rs ->
                    buildList {
                        while (rs.next()) add(listOf(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4)))
                    }
                }
            }
            assertEquals(
                listOf(
                    listOf(COMBINED, "שם מאוחד", "1", "חלק א"),
                    listOf(COMBINED, "שם מאוחד", "1", "חלק ב"),
                ),
                rows,
            )
        } finally {
            repo.close()
        }
    }

    @Test
    fun shippedFileDeclaresTheUrimVeTumimEdition() {
        val entry = loadCombinedVersions(javaClass.classLoader, logger)
            .find("אורים ותומים, תומים", "Urim VeTumim, Tumim", "Urim veTumim, Warsaw 1881, Vol 2")
        assertEquals("אורים ותומים, וורשא תרמ״א", assertNotNull(entry).heVersionTitle)
    }

    @Test
    fun malformedEntriesFail() {
        assertFailsWith<MalformedCombinedVersionsException> { parseCombinedVersions(listOf("ספר | שם | עברי | חלק")) }
        assertFailsWith<MalformedCombinedVersionsException> {
            parseCombinedVersions(listOf("ספר | א | א | חלק | חלק"))
        }
    }

    private fun book(versionTitle: String?, body: List<String>, extra: String = ""): String {
        val version = versionTitle?.let { """"versionTitle": "$it", "actualLanguage": "he",""" }.orEmpty()
        return """
            {
              "title": "Test Book",
              "heTitle": "ספר בדיקה",
              "language": "he",
              $version
              $extra
              "text": ${body.joinToString(", ", "[", "]") { "\"$it\"" }}
            }
        """.trimIndent()
    }

    private companion object {
        const val VOL1 = "Test Edition, Vol 1"
        const val VOL2 = "Test Edition, Vol 2"
        const val COMBINED = "Test Edition"

        val SCHEMA = """
            {"heCategories":["הלכה"],"schema":{"title":"Test Book","heTitle":"ספר בדיקה","depth":1,
             "sectionNames":["Paragraph"],"heSectionNames":["פסקה"],"addressTypes":["Integer"]}}
        """.trimIndent()
    }
}
