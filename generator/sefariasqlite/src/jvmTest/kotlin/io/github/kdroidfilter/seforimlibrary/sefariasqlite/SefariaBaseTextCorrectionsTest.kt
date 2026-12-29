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
            (listOf("Chidushei Agadot on Keritot", "Malbim on Leviticus", "Mechokekei Yehudah; Karnei Ohr",
                "Mechokekei Yehudah; Yahel Ohr", "Pardes Yosef", "Turei Zahav on Shulchan Arukh, Choshen Mishpat") +
                MAHARSHA_TRACTATES.map { "Chidushei Halachot on $it" }).sorted(),
            corrections.unusedBookTitles(),
        )
        val keritot = corrections.apply("Chidushei Agadot on Keritot", JsonArray(listOf(JsonPrimitive("Chullin"))), logger)
        assertEquals(listOf("Keritot"), titles(keritot))
    }

    // Otzaria/otzaria#8393: Sefaria types Maharsha's rows to the Tosafot of its tractate as commentary, but the
    // index declares only the tractate; without the declaration they were oriented only where link density
    // happened to chain Tosafot (9 of the 28 tractates) and fell to OTHER elsewhere.
    @Test
    fun maharshaDeclaresTheTosafotOfItsOwnTractate() {
        val corrections = SefariaBaseTextCorrections.load(javaClass.classLoader)

        for (tractate in MAHARSHA_TRACTATES) {
            val declared = JsonArray(listOf(JsonPrimitive(tractate)))
            assertEquals(
                listOf(tractate, "Tosafot on $tractate"),
                titles(corrections.apply("Chidushei Halachot on $tractate", declared, logger)),
            )
        }
        // Horayot and Nedarim have no Maharsha row to Tosafot; Chidushei Agadot is another work.
        for (book in listOf("Chidushei Halachot on Horayot", "Chidushei Halachot on Nedarim", "Chidushei Agadot on Shabbat")) {
            val declared = JsonArray(listOf(JsonPrimitive(book.substringAfter(" on "))))
            assertSame(declared, corrections.apply(book, declared, logger), book)
        }
    }

    @Test
    fun aSecondCorrectedBaseKeepsTheTractatesOwnReferencesStripped() = runBlocking {
        val tempDir = Files.createTempDirectory("seforim-base-corrections-maharsha")
        val schemaDir = Files.createDirectories(tempDir.resolve("schemas"))
        val jsonDir = Files.createDirectories(tempDir.resolve("json"))
        val title = "Chidushei Halachot on Shabbat"
        Files.writeString(
            schemaDir.resolve("Shabbat.json"),
            """{"title": "Shabbat", "heTitle": "שבת", "categories": ["Talmud", "Bavli"],
               "schema": {"title": "Shabbat", "heTitle": "שבת"}}""",
        )
        Files.writeString(
            schemaDir.resolve("Tosafot on Shabbat.json"),
            """{"title": "Tosafot on Shabbat", "heTitle": "תוספות על שבת", "dependence": "Commentary",
               "base_text_titles": ["Shabbat"], "categories": ["Talmud", "Bavli", "Rishonim on Talmud"],
               "schema": {"title": "Tosafot on Shabbat", "heTitle": "תוספות על שבת"}}""",
        )
        Files.writeString(
            schemaDir.resolve("$title.json"),
            """{"title": "$title", "heTitle": "חידושי הלכות על שבת", "dependence": "Commentary",
               "base_text_titles": ["Shabbat"], "categories": ["Talmud", "Bavli", "Acharonim on Talmud"],
               "schema": {"title": "$title", "heTitle": "חידושי הלכות על שבת",
                 "depth": 1, "addressTypes": ["Integer"], "sectionNames": ["Paragraph"], "heSectionNames": ["פסקה"]}}""",
        )
        val bookDir = Files.createDirectories(jsonDir.resolve(title))
        Files.writeString(
            bookDir.resolve("merged.json"),
            """{"title": "$title", "heTitle": "חידושי הלכות על שבת", "text": ["בתוספות ועיין (שבת דף ה.)"]}""",
        )

        suspend fun read(corrections: SefariaBaseTextCorrections): BookPayload {
            val reader = SefariaBookPayloadReader(
                Json { ignoreUnknownKeys = true; coerceInputValues = true },
                logger,
                baseTextCorrections = corrections,
            )
            val lookup = reader.buildSchemaLookup(schemaDir)
            return reader.readBooksInParallel(jsonDir, schemaDir, lookup).single { it.enTitle == title }
        }

        val asShipped = read(SefariaBaseTextCorrections.Empty)
        val corrected = read(SefariaBaseTextCorrections.load(javaClass.classLoader))

        assertEquals(listOf(normalizeTitleKey("Shabbat")), asShipped.declaredBaseTextTitleKeys)
        assertEquals(
            listOf(normalizeTitleKey("Shabbat"), normalizeTitleKey("Tosafot on Shabbat")),
            corrected.declaredBaseTextTitleKeys,
        )
        for (payload in listOf(asShipped, corrected)) {
            assertTrue(payload.lines.any { "(דף ה.)" in it && "שבת דף" !in it }, payload.lines.toString())
        }
    }

    @Test
    fun onlyAnUnambiguousOriginalOrReplacementBaseCanShortenReferences() {
        val corrections = SefariaBaseTextCorrections.load(javaClass.classLoader)
        val shabbat = buildJsonObject { put("en", "Shabbat"); put("he", "שבת") }
        val maharsha = "Chidushei Halachot on Shabbat"
        val multiple = JsonArray(listOf(shabbat, JsonPrimitive("Missing schema")))
        assertEquals(null, corrections.referenceBaseTitle("Other", multiple))
        assertEquals(null, corrections.referenceBaseTitle(maharsha, corrections.apply(maharsha, multiple, logger)))
        val alreadyCorrected = JsonArray(listOf(shabbat, JsonPrimitive("Tosafot on Shabbat")))
        assertEquals("Shabbat", corrections.referenceBaseTitle(maharsha, alreadyCorrected))
        assertEquals(null, corrections.referenceBaseTitle("Other", alreadyCorrected))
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

private val MAHARSHA_TRACTATES = listOf(
    "Avodah Zarah", "Bava Batra", "Bava Kamma", "Bava Metzia", "Beitzah", "Bekhorot", "Berakhot", "Chagigah",
    "Chullin", "Eruvin", "Gittin", "Ketubot", "Kiddushin", "Makkot", "Megillah", "Menachot", "Moed Katan",
    "Niddah", "Pesachim", "Rosh Hashanah", "Sanhedrin", "Shabbat", "Shevuot", "Sotah", "Sukkah", "Taanit",
    "Yevamot", "Yoma",
)
