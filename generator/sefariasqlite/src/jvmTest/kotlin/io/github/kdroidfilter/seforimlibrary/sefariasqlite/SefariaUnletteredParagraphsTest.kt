package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse

// Teshuvot Rashi: Sefaria splits a responsum into "פסקה" segments that neither its text
// nor the 1943 print letters, so they stay bare (Otzaria/otzaria#7556). Other responsa
// with the same schema keep their letters.
class SefariaUnletteredParagraphsTest {

    private fun readBook(title: String): BookPayload = runBlocking {
        val tempDir = Files.createTempDirectory("seforim-test")
        val schemaDir = Files.createDirectories(tempDir.resolve("schemas"))
        val bookDir = Files.createDirectories(tempDir.resolve("json").resolve(title))
        Files.writeString(schemaDir.resolve("${title.replace(' ', '_')}.json"), schemaJson(title))
        Files.writeString(bookDir.resolve("merged.json"), mergedJson(title))
        val reader = SefariaBookPayloadReader(
            Json { ignoreUnknownKeys = true; coerceInputValues = true },
            Logger.withTag("SefariaUnletteredParagraphsTest")
        )
        reader.readBooksInParallel(tempDir.resolve("json"), schemaDir, reader.buildSchemaLookup(schemaDir)).single()
    }

    @Test
    fun teshuvotRashiParagraphsStayBare() {
        val lines = readBook("Teshuvot Rashi").lines
        assertContains(lines, "פסקה ראשונה")
        assertContains(lines, "פסקה שנייה")
        assertFalse(lines.any { it.startsWith("(") && it.endsWith("פסקה ראשונה") })
    }

    @Test
    fun otherResponsaWithTheSameSchemaKeepTheirLetters() {
        val lines = readBook("Teshuvot HaRivash").lines
        assertContains(lines, "(א) פסקה ראשונה")
        assertContains(lines, "(ב) פסקה שנייה")
    }

    @Test
    fun removingGeneratedLettersPreservesSourceLabelsRefsHeadingsAndNaturalKeys() {
        val reader = SefariaBookPayloadReader(Json, Logger.withTag("UnletteredParagraphs"))
        val schema = Json.parseToJsonElement(schemaJson("Teshuvot Rashi")).jsonObject.getValue("schema").jsonObject
        // The third paragraph has its own printed (ב), as in responsum 39:3.
        val text = Json.parseToJsonElement("""[["ראשונה", "שנייה", "(ב) וששאלתם"], ["יחידה"]]""")
        val bare = reader.walkTextWithSchema(schema, text, "תשובות רש״י", "Teshuvot Rashi")
        val numbered = reader.walkTextWithSchema(schema, text, "תשובות רש״י", "Other Responsa")
        assertEquals(numbered.headings, bare.headings)
        assertEquals(numbered.refs.map { it.copy(ref = it.ref.replace("Other Responsa", "Teshuvot Rashi")) }, bare.refs)
        assertEquals(listOf("א, א", "א, ב", "א, ג", "ב, א").map { "תשובות רש״י, $it" }, bare.refs.map { it.heRef })
        assertEquals("(ב) וששאלתם", bare.lines[bare.refs[2].lineIndex - 1])
        for (index in bare.lines.indices) {
            assertEquals(
                rawSegmentForKey(numbered.lines[index], numbered.cleanShifts[index]),
                rawSegmentForKey(bare.lines[index], bare.cleanShifts[index]),
                "Natural key source at line $index",
            )
        }
        // Editions use the same walk without key overrides; their text must agree.
        val edition = reader.walkTextWithSchema(
            schema, text, "תשובות רש״י", "Teshuvot Rashi", collectLineKeyOverrides = false,
        )
        assertEquals(bare.lines, edition.lines)
        assertEquals(bare.refs, edition.refs)
        assertEquals(bare.cleanShifts, edition.cleanShifts)
    }

    private companion object {
        fun schemaJson(title: String) = """
            {"title": "$title", "heTitle": "$title",
             "schema": {"nodeType": "JaggedArrayNode", "depth": 2, "addressTypes": ["Siman", "Seif"],
               "sectionNames": ["Teshuva", "Paragraph"], "heSectionNames": ["", "פסקה"],
               "title": "$title", "heTitle": "$title", "key": "$title"}}
        """.trimIndent()

        fun mergedJson(title: String) = """
            {"title": "$title", "heTitle": "$title", "text": [["פסקה ראשונה", "פסקה שנייה"], ["תשובה בלי פסקאות"]]}
        """.trimIndent()
    }
}
