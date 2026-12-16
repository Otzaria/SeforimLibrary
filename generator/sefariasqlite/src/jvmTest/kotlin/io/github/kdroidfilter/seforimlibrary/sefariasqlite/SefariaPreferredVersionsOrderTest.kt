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
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * preferred_versions.txt with several files (the Guide for the Perplexed case):
 * the first declared edition becomes the book's text, the next one fills only the
 * section the first lacks (Ibn Tibbon's introduction) and joins that same edition,
 * and the versions list shows the declared edition first, ahead of Sefaria's own
 * default (Makbili).
 */
class SefariaPreferredVersionsOrderTest {
    private val logger = Logger.withTag("SefariaPreferredVersionsOrderTest")

    @Test
    fun severalFilesPerBookAreParsedInOrder() {
        val parsed = parsePreferredVersions(
            listOf("ספר בדיקה | $TRANSLATION_FILE | $INTRO_FILE", "ספר שבור |", "ספר כפול | a.json | a.json"),
            logger,
        )
        assertEquals(
            mapOf(normalizeTitleKey("ספר בדיקה")!! to listOf(TRANSLATION_FILE, INTRO_FILE)),
            parsed.fileNamesByTitleKey,
        )
    }

    @Test
    fun laterFileFillsOnlyEmptyAddresses() {
        val primary = JsonObject(
            mapOf(
                "Intro" to JsonArray(emptyList()),
                "" to JsonArray(listOf(JsonPrimitive("ראשי א"), JsonPrimitive(""))),
            )
        )
        val fill = JsonObject(
            mapOf(
                "Intro" to JsonArray(listOf(JsonPrimitive("פתיחה"))),
                "" to JsonArray(listOf(JsonPrimitive("משני א"), JsonPrimitive("משני ב"), JsonPrimitive("משני ג"))),
            )
        )
        assertEquals(
            JsonObject(
                mapOf(
                    "Intro" to JsonArray(listOf(JsonPrimitive("פתיחה"))),
                    "" to JsonArray(listOf(JsonPrimitive("ראשי א"), JsonPrimitive("משני ב"), JsonPrimitive("משני ג"))),
                )
            ),
            mergeVersionTexts(primary, fill),
        )
    }

    @Test
    fun declaredEditionsBecomeTheTextAndLeadTheVersionsList() = runBlocking {
        val result = importFixture(
            parsePreferredVersions(listOf("ספר בדיקה | $TRANSLATION_FILE | $INTRO_FILE"), logger)
        )

        assertTrue(result.lines.any { it.contains("תרגום א") }, "the translation is the book's text")
        assertTrue(result.lines.any { it.contains("דברי שמואל המעתיק") }, "the introduction fills its section")
        assertFalse(result.lines.any { it.contains("מקבילי") }, "the other edition stays out of the text")
        assertEquals(listOf(TRANSLATION, OTHER), result.versionOrder)
        assertEquals(
            listOf("דברי שמואל המעתיק", "תרגום א", "תרגום ב"),
            result.versionLines.filter { it.first == TRANSLATION }.map { it.second },
            "the introduction is part of the translation edition",
        )
        assertTrue(result.versionLines.any { it.first == OTHER }, "the other edition still keeps its own text")
    }

    @Test
    fun withoutMappingSefariaPriorityKeepsItsOrder() = runBlocking {
        val result = importFixture(SefariaPreferredVersions.Empty)

        assertTrue(result.lines.any { it.contains("מקבילי") }, "merged.json is the book's text")
        assertEquals(OTHER, result.versionOrder.first())
    }

    @Test
    fun threeDeclaredFilesKeepTheFirstSupplementAtAnOverlappingAddress() = runBlocking {
        val result = importFixture(
            parsePreferredVersions(listOf("ספר בדיקה | $TRANSLATION_FILE | $INTRO_FILE | Third.json"), logger),
            additionalVersions = mapOf("Third.json" to book("Third", listOf("פתיחה אחרת"), emptyList())),
        )
        assertEquals(listOf(TRANSLATION, OTHER), result.versionOrder)
        assertEquals(
            listOf("דברי שמואל המעתיק", "תרגום א", "תרגום ב"),
            result.versionLines.filter { it.first == TRANSLATION }.map { it.second },
        )
    }

    @Test
    fun emptyPrimaryStillOwnsTheCombinedEdition() = runBlocking {
        val result = importFixture(
            parsePreferredVersions(listOf("ספר בדיקה | $TRANSLATION_FILE | $INTRO_FILE"), logger),
            primaryBody = emptyList(),
            introBody = listOf("מילוי א", "מילוי ב"),
        )
        assertEquals(listOf(TRANSLATION, OTHER), result.versionOrder)
        assertEquals(
            listOf("דברי שמואל המעתיק", "מילוי א", "מילוי ב"),
            result.versionLines.filter { it.first == TRANSLATION }.map { it.second },
        )
    }

    private data class Result(
        val lines: List<String>,
        val versionOrder: List<String>,
        val versionLines: List<Pair<String, String>>,
    )

    private suspend fun importFixture(
        preferredVersions: SefariaPreferredVersions,
        primaryBody: List<String> = listOf("תרגום א", "תרגום ב"),
        introBody: List<String> = emptyList(),
        additionalVersions: Map<String, String> = emptyMap(),
    ): Result {
        val tempDir = Files.createTempDirectory("seforim-preferred-order")
        val jsonDir = Files.createDirectories(tempDir.resolve("json"))
        val schemaDir = Files.createDirectories(tempDir.resolve("schemas"))
        val bookDir = Files.createDirectories(jsonDir.resolve("Test Book"))

        Files.writeString(schemaDir.resolve("Test_Book.json"), SCHEMA)
        Files.writeString(
            bookDir.resolve("merged.json"),
            book(
                versionTitle = null,
                intro = listOf("דברי שמואל המעתיק"),
                body = listOf("מקבילי א", "מקבילי ב"),
                extra = """"versions": [["$OTHER", null], ["$INTRO", null], ["$TRANSLATION", null]],""",
            ),
        )
        Files.writeString(bookDir.resolve("$OTHER.json"), book(OTHER, emptyList(), listOf("מקבילי א", "מקבילי ב"), """"priority": 6,"""))
        Files.writeString(bookDir.resolve(INTRO_FILE), book(INTRO, listOf("דברי שמואל המעתיק"), introBody))
        Files.writeString(bookDir.resolve(TRANSLATION_FILE), book(TRANSLATION, emptyList(), primaryBody))

        additionalVersions.forEach { (name, content) -> Files.writeString(bookDir.resolve(name), content) }

        val json = Json { ignoreUnknownKeys = true; coerceInputValues = true }
        val reader = SefariaBookPayloadReader(json, logger, preferredVersions = preferredVersions)
        val payload = reader.readBooksInParallel(jsonDir, schemaDir, reader.buildSchemaLookup(schemaDir)).single()

        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        try {
            val sourceId = repo.insertSource("Sefaria-Test")
            val catId = repo.insertCategory(Category(0, null, "מחשבת ישראל", level = 0, order = 1))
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
            SefariaVersionsImporter(repo, InMemoryIdAllocator.load(path = null), json, reader, logger)
                .import(listOf(SefariaVersionsImporter.BookInput(payload, bookId = 1L, bookPath = bookPath)), lineKeyToId)

            val conn = driver.getConnection()
            // The app's order: hasContent DESC, priority DESC, versionTitle.
            val order = conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT versionTitle FROM book_version WHERE bookId = 1 " +
                        "ORDER BY hasContent DESC, priority DESC, versionTitle"
                ).use { rs -> buildList { while (rs.next()) add(rs.getString(1)) } }
            }
            val withLines = conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT bv.versionTitle, vl.content FROM version_line vl " +
                        "JOIN book_version bv ON bv.id = vl.versionId ORDER BY bv.versionTitle, vl.lineId"
                ).use { rs -> buildList { while (rs.next()) add(rs.getString(1) to rs.getString(2)) } }
            }
            return Result(payload.lines, order, withLines)
        } finally {
            repo.close()
        }
    }

    private fun book(versionTitle: String?, intro: List<String>, body: List<String>, extra: String = ""): String {
        fun arr(items: List<String>) = items.joinToString(", ", "[", "]") { "\"$it\"" }
        val version = versionTitle?.let { """"versionTitle": "$it", "actualLanguage": "he",""" }.orEmpty()
        return """
            {
              "title": "Test Book",
              "heTitle": "ספר בדיקה",
              "language": "he",
              $version
              $extra
              "text": {"Intro": ${arr(intro)}, "Body": ${arr(body)}}
            }
        """.trimIndent()
    }

    private companion object {
        const val OTHER = "Makbili Edition"
        const val INTRO = "Ibn Tibon Introduction"
        const val TRANSLATION = "Translated by Ibn Tibon"
        const val INTRO_FILE = "$INTRO.json"
        const val TRANSLATION_FILE = "$TRANSLATION.json"

        val SCHEMA = """
            {"heCategories":["מחשבת ישראל"],"schema":{"title":"Test Book","heTitle":"ספר בדיקה","nodes":[
              {"key":"Intro","title":"Intro","heTitle":"פתיחת המעתיק","depth":1,
               "sectionNames":["Paragraph"],"heSectionNames":["פסקה"],"addressTypes":["Integer"]},
              {"key":"Body","title":"Body","heTitle":"גוף","depth":1,
               "sectionNames":["Paragraph"],"heSectionNames":["פסקה"],"addressTypes":["Integer"]}
            ]}}
        """.trimIndent()
    }
}
