package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/**
 * Otzaria/otzaria#7988: the entries (ערכים) of Sefer HeArukh and of Hafla'ah ShebaArakhin
 * had no TOC entries, so Find-ref and the in-book heading search could not reach them.
 */
class SefariaHeadwordEntriesTest {
    @Test
    fun arukhEntriesGetOneTocEntryPerHeadwordOnTheirOwnLine() {
        val text = listOf(
            "<b>אות אלף</b>",
            "<b><big>אא</big></b>   [דאס איזט]",
            "<b><big>אב</big></b> פירוש ראשון",
            "<b><big>אב</big></b> פירוש שני",
            "<b><big>אבוב רועה</big></b> פי' כלי זמר",
        )
        val payload = readBook(ARUKH, "ספר הערוך", "<big>", text)

        // No line is added or changed: line ids, links and bookmarks stay.
        assertEquals(listOf("<h1>ספר הערוך</h1>", "<h2>הקדמה</h2>", INTRO, "<h2>אות האל\"ף</h2>") + text, payload.lines)
        assertEquals(
            listOf(
                Heading("ספר הערוך", 0, 0),
                Heading("הקדמה", 1, 1),
                Heading("אות האל\"ף", 1, 3),
                Heading("אא", 2, 5),
                Heading("אב", 2, 6),
                Heading("אבוב רועה", 2, 8),
            ),
            payload.headings,
        )
    }

    @Test
    fun haflaahEntriesSkipTheClosingLineOfALetter() {
        val text = listOf(
            "<b>אב</b> הרואה בסוגיא",
            "<b>בד</b> א' פי' כרכי",
            "<b>בד</b> ב' (כריתות דף ה')",
            "<b>נשלם אות האל\"ף</b>",
        )
        val payload = readBook(HAFLAAH, "הפלאה שבערכין על ספר הערוך", "", text)

        assertEquals(listOf("אב", "בד"), payload.headings.filter { it.level == 2 }.map { it.title })
        assertEquals(listOf(4, 5), payload.headings.filter { it.level == 2 }.map { it.lineIndex })
    }

    @Test
    fun otherBooksAndOtherNodesKeepBoldOpeningsAsText() {
        val payload = readBook("FakeBook", "ספר", "<big>", listOf("<b><big>אא</big></b> טקסט"))

        assertEquals(listOf(0, 1, 1), payload.headings.map { it.level })
        assertNull(entryHeadword("FakeBook", "FakeBook, Letter Alef ", "<b><big>אא</big></b> טקסט"))
        assertNull(entryHeadword(ARUKH, "$ARUKH, Introduction ", "<b><big>אא</big></b> טקסט"))
        assertNull(entryHeadword(HAFLAAH, "$HAFLAAH, Addenda ", "<b>ערך טרש</b> ד' בפרק"))
    }

    @Test
    fun headwordIsTheBoldOpeningOnly() {
        val letter = "$ARUKH, Letter Alef "
        assertEquals("אב", entryHeadword(ARUKH, letter, "<b><big>אב\u00A0</big></b> [פאטר]"))
        assertNull(entryHeadword(ARUKH, letter, "<b>אות אלף</b>"))
        assertNull(entryHeadword(ARUKH, letter, "טקסט <b><big>אב</big></b>"))
        val haflaah = "$HAFLAAH, Letter Bet "
        assertEquals("בי בר הבו", entryHeadword(HAFLAAH, haflaah, "<b>בי בר הבו</b> (ברכות דף נג)"))
        assertNull(entryHeadword(HAFLAAH, haflaah, "<b>נשלם ערך אות הבית</b> "))
        assertEquals("נגד ב'", entryHeadword(HAFLAAH, haflaah, "<b>נגד ב'.</b> פסחים דף נ\"ב"))
        assertNull(entryHeadword(HAFLAAH, haflaah, "<b>אב</b>"))
    }

    private fun readBook(title: String, heTitle: String, big: String, letterText: List<String>) = runBlocking {
        val tempDir = Files.createTempDirectory("seforim-headword-entries")
        val schemaDir = Files.createDirectories(tempDir.resolve("schemas"))
        val bookDir = Files.createDirectories(tempDir.resolve("json").resolve(title))
        Files.writeString(schemaDir.resolve("${title.replace(' ', '_')}.json"), schemaJson(title, heTitle))
        val introJson = Json.encodeToString(listOf(INTRO.replace("<big>", big)))
        val letterJson = Json.encodeToString(letterText)
        Files.writeString(
            bookDir.resolve("merged.json"),
            """{"title": "$title", "heTitle": "$heTitle", "text": {"Introduction": $introJson, "Letter Alef": $letterJson}}""",
        )

        val reader = SefariaBookPayloadReader(
            Json { ignoreUnknownKeys = true; coerceInputValues = true },
            Logger.withTag("SefariaHeadwordEntriesTest"),
        )
        val schemaLookup = reader.buildSchemaLookup(schemaDir)
        reader.readBooksInParallel(tempDir.resolve("json"), schemaDir, schemaLookup).single()
    }

    private fun schemaJson(title: String, heTitle: String) = """
        {
          "title": "$title",
          "heTitle": "$heTitle",
          "schema": {
            "title": "$title",
            "heTitle": "$heTitle",
            "key": "$title",
            "nodes": [
              {"nodeType": "JaggedArrayNode", "depth": 1, "addressTypes": ["Integer"], "sectionNames": ["Paragraph"],
               "heSectionNames": ["פסקה"], "key": "Introduction", "title": "Introduction", "heTitle": "הקדמה"},
              {"nodeType": "JaggedArrayNode", "depth": 1, "addressTypes": ["Integer"], "sectionNames": ["Paragraph"],
               "heSectionNames": ["פסקה"], "key": "Letter Alef", "title": "Letter Alef", "heTitle": "אות האל\"ף"}
            ]
          }
        }
    """.trimIndent()

    private companion object {
        const val ARUKH = "Sefer HeArukh"
        const val HAFLAAH = "Hafla'ah ShebaArakhin on Sefer HeArukh"
        const val INTRO = "<b><big>ביום</big></b> ברא אלקים אדם"
    }
}
