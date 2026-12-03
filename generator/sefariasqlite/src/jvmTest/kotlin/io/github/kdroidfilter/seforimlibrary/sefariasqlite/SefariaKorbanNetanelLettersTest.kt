package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * Otzaria/otzaria#4898: Korban Netanel's notes on Rosh Yoma show the letter Rosh's itag prints on
 * them (data-label), never one counted from data-order; a note no itag labels stays bare.
 */
class SefariaKorbanNetanelLettersTest {
    @Test
    fun notesShowTheLetterRoshPrintsOnThem() {
        // Avodat Yom HaKippurim 2 as Sefaria has it: the first note is order 1, printed ו.
        val notes = listOf("והנה סדר העבודה", "ומ\"ש הרא\"ש")
        val payloads = read(
            Book(ROSH, "רא\"ש על יומא", listOf(itag("ו", 1) + "פסקה", itag("ז", 2) + "פסקה")),
            Book(KN, "קרבן נתנאל על יומא", notes),
        )
        val korbanNetanel = payloads.getValue(KN)

        assertEquals(listOf("(ו) והנה סדר העבודה", "(ז) ומ\"ש הרא\"ש"), korbanNetanel.notes())
        // Line ids stay: the key hashes each note without its prefix.
        val keys = requireNotNull(korbanNetanel.precomputed?.lineKeyHashes)
        notes.zip(korbanNetanel.refEntries).forEach { (note, entry) ->
            assertContentEquals(IdAllocatorBindings.lineNaturalKeyHash(note), keys[entry.lineIndex - 1])
        }
    }

    @Test
    fun aNoteRoshDoesNotLabelStaysBare() {
        // The second note has no itag; the third's itag carries data-order alone.
        val payloads = read(
            Book(ROSH, "רא\"ש על יומא", listOf(itag("ו", 1) + """<i data-commentator="Korban Netanel" data-order="3"></i>פסקה""")),
            Book(KN, "קרבן נתנאל על יומא", listOf("והנה סדר העבודה", "שם בגמרא", "כן כתב הטור")),
        )

        assertEquals(listOf("(ו) והנה סדר העבודה", "שם בגמרא", "כן כתב הטור"), payloads.getValue(KN).notes())
    }

    @Test
    fun aNoteThatPrintsItsLetterIsNotPrefixedTwice() {
        val payloads = read(
            Book(ROSH, "רא\"ש על יומא", listOf(itag("ו", 1))),
            Book(KN, "קרבן נתנאל על יומא", listOf("ו) והנה סדר העבודה")),
        )

        assertEquals(listOf("ו) והנה סדר העבודה"), payloads.getValue(KN).notes())
    }

    @Test
    fun aNoteThatPrintsItsLetterInBracketsIsNotPrefixedTwice() {
        val payloads = read(
            Book(ROSH, "רא\"ש על יומא", listOf(itag("ת", 1) + itag("ו", 2))),
            Book(KN, "קרבן נתנאל על יומא", listOf("[ת] אמעברא דמצדד", "[ז] שלא הי' רשאי")),
        )

        assertEquals(listOf("[ת] אמעברא דמצדד", "(ו) [ז] שלא הי' רשאי"), payloads.getValue(KN).notes())
    }

    @Test
    fun beerHaGolahStillFailsOnAnItagWithoutItsLetter() {
        assertFailsWith<SefariaSchemaException> {
            read(
                Book(OC, "שולחן ערוך אורח חיים", listOf("""<i data-commentator="Be'er HaGolah" data-order="1"></i>בתי כנסיות""")),
                Book(BH_OC, "באר הגולה על שולחן ערוך אורח חיים", listOf("מגילה דף כ\"ח")),
            )
        }
    }

    private class Book(val title: String, val heTitle: String, val paragraph: List<String>)

    private fun BookPayload.notes() = refEntries.map { lines[it.lineIndex - 1] }

    /** One-paragraph books, read together as the export holds them. */
    private fun read(vararg books: Book): Map<String, BookPayload> = runBlocking {
        val tempDir = Files.createTempDirectory("seforim-korban-netanel-letters")
        val schemaDir = Files.createDirectories(tempDir.resolve("schemas"))
        for (book in books) {
            val bookDir = Files.createDirectories(tempDir.resolve("json").resolve(book.title))
            Files.writeString(schemaDir.resolve("${book.title.replace(' ', '_')}.json"), schemaJson(book.title, book.heTitle))
            Files.writeString(
                bookDir.resolve("merged.json"),
                """{"title": ${JsonPrimitive(book.title)}, "heTitle": ${JsonPrimitive(book.heTitle)}, "text": [${JsonArray(book.paragraph.map(::JsonPrimitive))}]}""",
            )
        }
        val reader = SefariaBookPayloadReader(
            Json { ignoreUnknownKeys = true; coerceInputValues = true },
            Logger.withTag("SefariaKorbanNetanelLettersTest"),
        )
        reader.readBooksInParallel(tempDir.resolve("json"), schemaDir, reader.buildSchemaLookup(schemaDir))
            .associateBy { it.enTitle }
    }

    private fun schemaJson(title: String, heTitle: String) = """
        {
          "title": ${JsonPrimitive(title)},
          "heTitle": ${JsonPrimitive(heTitle)},
          "schema": {
            "nodeType": "JaggedArrayNode",
            "depth": 2,
            "addressTypes": ["Integer", "Integer"],
            "sectionNames": ["Paragraph", "Comment"],
            "heSectionNames": ["פסקה", "פירוש"],
            "title": ${JsonPrimitive(title)},
            "heTitle": ${JsonPrimitive(heTitle)}
          }
        }
    """.trimIndent()

    private companion object {
        const val ROSH = "Rosh on Yoma"
        const val KN = "Korban Netanel on Yoma"
        const val OC = "Shulchan Arukh, Orach Chayim"
        const val BH_OC = "Be'er HaGolah on Shulchan Arukh, Orach Chayim"

        fun itag(label: String, order: Int) =
            """<i data-commentator="Korban Netanel" data-label="$label" data-order="$order"></i>"""
    }
}
