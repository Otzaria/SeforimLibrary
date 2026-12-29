package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** scripts/sefaria_selection.py decides; these pin that the importer follows it exactly or stops. */
class SefariaSelectionTest {
    private val root: Path = Files.createTempDirectory("sefaria-selection-test")
    private val merged = "json/Book/merged.json"

    init {
        Files.createDirectories(root.resolve("schemas"))
        Files.createDirectories(root.resolve("json/Book"))
        Files.writeString(
            root.resolve("schemas/Book.json"),
            """{"heCategories":["הלכה"],"schema":{"title":"Book","heTitle":"ספר","nodeType":"JaggedArrayNode",
               "depth":1,"sectionNames":["Paragraph"],"addressTypes":["Integer"]}}""",
        )
        write("merged.json", """{"title":"Book","heTitle":"ספר","language":"he","text":["א","זר"],
            "versions":[["Approved",""],["New",""]]}""")
        write("Approved.json", """{"title":"Book","versionTitle":"Approved","actualLanguage":"he","language":"he","text":["א",""]}""")
        write("New.json", """{"title":"Book","versionTitle":"New","actualLanguage":"he","language":"he","text":["ב","זר"]}""")
    }

    @AfterTest
    fun clean() {
        root.toFile().deleteRecursively()
    }

    private fun write(name: String, text: String) = Files.writeString(root.resolve("json/Book").resolve(name), text)

    private fun select(vararg books: String) = SefariaSelection.parse(root, decisions(*books))

    private fun read(selection: SefariaSelection): List<BookPayload> = runBlocking {
        val reader = SefariaBookPayloadReader(
            Json { ignoreUnknownKeys = true; coerceInputValues = true }, Logger.withTag("SefariaSelectionTest"),
            selection = selection,
        )
        val schemas = root.resolve("schemas")
        reader.readBooksInParallel(root.resolve("json"), schemas, reader.buildSchemaLookup(schemas))
    }

    @Test
    fun `text of an edition nobody approved does not reach the book`() {
        val plain = read(select(bookDecision(merged, "Book", "ספר")))
        assertTrue(plain.single().lines.any { "זר" in it }, plain.single().lines.toString())
        val rebuilt = read(select(bookDecision(merged, "Book", "ספר", textFrom = listOf("Approved.json"))))
        assertTrue(rebuilt.single().lines.any { "א" in it })
        assertFalse(rebuilt.single().lines.any { "זר" in it }, rebuilt.single().lines.toString())
    }

    @Test
    fun `an approved text file that is gone stops the import`() {
        assertFailsWith<SefariaSelectionException> {
            read(select(bookDecision(merged, "Book", "ספר", textFrom = listOf("Gone.json"))))
        }
    }

    @Test
    fun `a book without a decision, or decided under another title, stops`() {
        val path = root.resolve(merged)
        val selection = select(bookDecision(merged, "Book", "ספר"))
        assertTrue(selection.allowsBook(path, "Book", "ספר"))
        assertFailsWith<SefariaSelectionException> { selection.allowsBook(path, "Book", "ספר אחר") }
        assertFailsWith<SefariaSelectionException> {
            selection.allowsBook(root.resolve("json/Other/merged.json"), "Other", "אחר")
        }
    }

    @Test
    fun `only allow lets a book or an edition in`() {
        val selection = select(
            bookDecision(merged, "Book", "ספר", editions = mapOf("Approved" to "allow", "New" to "undecided", "Bad" to "reject")),
            bookDecision("json/B/merged.json", "B", "ב", decision = "undecided"),
        )
        val dir = root.resolve("json/Book").toString()
        assertEquals(listOf(true, false, false), listOf("Approved", "New", "Bad").map { selection.allowsEdition(dir, it) })
        assertFailsWith<SefariaSelectionException> { selection.allowsEdition(dir, "Unheard of") }
        assertFalse(selection.allowsBook(root.resolve("json/B/merged.json"), "B", "ב"))
    }

    @Test
    fun `an approved book the importer could not read stops`() {
        val selection = select(bookDecision(merged, "Book", "ספר"), bookDecision("json/B/merged.json", "B", "ב"))
        selection.requireAllFound(listOf(root.resolve(merged), root.resolve("json/B/merged.json")))
        assertFailsWith<SefariaSelectionException> { selection.requireAllFound(listOf(root.resolve(merged))) }
    }

    @Test
    fun `decisions of another format, approving nothing, or made with other declared editions are refused`() {
        val book = bookDecision(merged, "Book", "ספר")
        assertFailsWith<SefariaSelectionException> { SefariaSelection.parse(root, decisions(book, format = 2)) }
        assertFailsWith<SefariaSelectionException> { SefariaSelection.parse(root, decisions()) }
        assertFailsWith<SefariaSelectionException> {
            SefariaSelection.parse(root, decisions(bookDecision(merged, "Book", "ספר", decision = "reject")))
        }
        assertFailsWith<SefariaSelectionException> { SefariaSelection.parse(root, decisions(book), "0".repeat(64)) }
    }
}
