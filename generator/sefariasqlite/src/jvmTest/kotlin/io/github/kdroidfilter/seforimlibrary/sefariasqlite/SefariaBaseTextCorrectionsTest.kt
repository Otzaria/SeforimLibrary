package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertSame
import kotlin.test.assertTrue

class SefariaBaseTextCorrectionsTest {
    private val logger = Logger.withTag("SefariaBaseTextCorrectionsTest")

    private fun titles(array: JsonArray?) = array.orEmpty().map { (it as JsonPrimitive).content }

    @Test
    fun bundledCorrectionsParseAndCoverTheReviewedBooks() {
        val corrections = SefariaBaseTextCorrections.load(javaClass.classLoader)

        assertEquals(
            listOf("Chidushei Agadot on Keritot", "Malbim on Leviticus", "Mechokekei Yehudah; Karnei Ohr",
                "Mechokekei Yehudah; Yahel Ohr", "Pardes Yosef", "Turei Zahav on Shulchan Arukh, Choshen Mishpat"),
            corrections.unusedBookTitles(),
        )
        val keritot = corrections.apply("Chidushei Agadot on Keritot", JsonArray(listOf(JsonPrimitive("Chullin"))), logger)
        assertEquals(listOf("Keritot"), titles(keritot))
    }

    @Test
    fun removesThenAddsKeepingTheDeclaredOrder() {
        val corrections = SefariaBaseTextCorrections.parse(
            listOf("# comment", "", "Book\tremove\tWrong", "Book\tadd\tRight", "Book\tadd\tSecond"),
        )
        val declared = JsonArray(
            listOf(
                JsonPrimitive("First"),
                buildJsonObject { put("en", "Wrong"); put("he", "שגוי") },
            ),
        )

        assertEquals(listOf("First", "Right", "Second"), titles(corrections.apply("Book", declared, logger)))
        assertEquals(emptyList(), corrections.unusedBookTitles())
    }

    @Test
    fun addsToABookWithoutDeclarationAndLeavesOtherBooksUntouched() {
        val corrections = SefariaBaseTextCorrections.parse(listOf("Book\tadd\tBase"))
        val other = JsonArray(listOf(JsonPrimitive("Genesis")))

        assertEquals(listOf("Base"), titles(corrections.apply("Book", null, logger)))
        assertSame(other, corrections.apply("Other", other, logger))
        assertEquals(null, corrections.apply("Other", null, logger))
    }

    @Test
    fun aCorrectionSefariaAlreadyMadeChangesNothing() {
        val corrections = SefariaBaseTextCorrections.parse(listOf("Book\tremove\tGone", "Book\tadd\tKept"))
        val declared = JsonArray(listOf(JsonPrimitive("Kept")))

        assertEquals(listOf("Kept"), titles(corrections.apply("Book", declared, logger)))
    }

    @Test
    fun rejectsMalformedOrContradictoryLines() {
        val invalid = listOf(
            listOf("Book\tadd"),
            listOf("Book\tadd\tBase\textra"),
            listOf("Book\treplace\tBase"),
            listOf("Book \tadd\tBase"),
            listOf("Book\tadd\tBook"),
            listOf("Book\tadd\tBase", "Book\tadd\tBase"),
            listOf("Book\tadd\tBase", "Book\tremove\tBase"),
        )
        for (lines in invalid) {
            assertFailsWith<IllegalArgumentException>(lines.toString()) { SefariaBaseTextCorrections.parse(lines) }
        }
    }

    @Test
    fun readerUsesTheCorrectedDeclarationForBasesAndSameTractateReferences() = runBlocking {
        val tempDir = Files.createTempDirectory("seforim-base-corrections")
        val schemaDir = Files.createDirectories(tempDir.resolve("schemas"))
        val jsonDir = Files.createDirectories(tempDir.resolve("json"))
        val bookDir = Files.createDirectories(jsonDir.resolve("Chidushei Agadot on Keritot"))
        for ((en, he) in listOf("Chullin" to "חולין", "Keritot" to "כריתות")) {
            Files.writeString(
                schemaDir.resolve("$en.json"),
                """{"title": "$en", "heTitle": "$he", "categories": ["Talmud", "Bavli"],
                   "schema": {"title": "$en", "heTitle": "$he"}}""",
            )
        }
        Files.writeString(
            schemaDir.resolve("Chidushei Agadot on Keritot.json"),
            """{"title": "Chidushei Agadot on Keritot", "heTitle": "חידושי אגדות על כריתות",
               "dependence": "Commentary", "base_text_titles": ["Chullin"],
               "schema": {"title": "Chidushei Agadot on Keritot", "heTitle": "חידושי אגדות על כריתות",
                 "depth": 1, "addressTypes": ["Integer"], "sectionNames": ["Paragraph"], "heSectionNames": ["פסקה"]}}""",
        )
        Files.writeString(
            bookDir.resolve("merged.json"),
            """{"title": "Chidushei Agadot on Keritot", "heTitle": "חידושי אגדות על כריתות",
               "text": ["כמו שכתבנו (כריתות דף ה.) ושם (חולין דף ה.)"]}""",
        )

        suspend fun read(corrections: SefariaBaseTextCorrections): BookPayload {
            val reader = SefariaBookPayloadReader(
                Json { ignoreUnknownKeys = true; coerceInputValues = true },
                logger,
                baseTextCorrections = corrections,
            )
            val lookup = reader.buildSchemaLookup(schemaDir)
            return reader.readBooksInParallel(jsonDir, schemaDir, lookup).single { it.enTitle == "Chidushei Agadot on Keritot" }
        }

        val asShipped = read(SefariaBaseTextCorrections.Empty)
        val corrected = read(SefariaBaseTextCorrections.load(javaClass.classLoader))

        assertEquals(listOf(normalizeTitleKey("Chullin")), asShipped.declaredBaseTextTitleKeys)
        assertEquals(listOf(normalizeTitleKey("Keritot")), corrected.declaredBaseTextTitleKeys)
        assertTrue(asShipped.lines.any { "(כריתות דף ה.) ושם (דף ה.)" in it }, asShipped.lines.toString())
        assertTrue(corrected.lines.any { "(דף ה.) ושם (חולין דף ה.)" in it }, corrected.lines.toString())
    }
}
