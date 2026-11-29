package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.ids.LineOccurrenceCounter
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Source examples from Otzaria/otzaria#6106; the local number is not the paragraph number. */
class SefariaRadbazParagraphNumbersTest {
    private val fixture = Json.parseToJsonElement(
        javaClass.getResourceAsStream("/radbaz_volume_5_excerpt.json")!!.bufferedReader().use { it.readText() },
    ).jsonObject
    private val title = fixture.getValue("title").jsonPrimitive.content
    private val heTitle = fixture.getValue("heTitle").jsonPrimitive.content
    private val version = fixture.getValue("versionTitle").jsonPrimitive.content
    private val firstResponsum = fixture.getValue("firstResponsum").jsonPrimitive.int
    private val excerpt = fixture.getValue("text").jsonArray

    @Test
    fun printedAlephIsNotMistakenForTheFirstParagraphLabel() {
        val payload = readExcerpt()
        assertEquals(
            source(0, 0).replaceFirst("(א) ", "(א) (א) "),
            paragraph(payload, 1374, 1),
        )
    }

    @Test
    fun printedBetAndGimelPrecedeTheFirstParagraphLabel() {
        val payload = readExcerpt()
        for ((responsum, letter) in listOf(1375 to "ב", 1376 to "ג")) {
            assertEquals(
                source(responsum - firstResponsum, 0).replaceFirst("($letter) ", "($letter) (א) "),
                paragraph(payload, responsum, 1),
            )
        }
    }

    @Test
    fun oneParagraphResponsumKeepsOnlyItsPrintedNumber() {
        assertEquals(source(3, 0), paragraph(readExcerpt(), 1377, 1))
    }

    @Test
    fun secondParagraphKeepsItsNumberAndCanonicalAddress() {
        val payload = readExcerpt()
        assertEquals("(ב) ${source(0, 1)}", paragraph(payload, 1374, 2))
        assertEquals(
            listOf("1374:1", "1374:2", "1375:1", "1375:2", "1376:1", "1376:2", "1377:1", "1378:1", "1378:2")
                .map { "$title $it" },
            payload.refEntries.map { it.ref },
        )
    }

    @Test
    fun laterParagraphNumbersAreNotReinterpretedAsResponsumNumbers() {
        val payload = readBook(
            listOf(listOf("<b>(ח) שאלה </b>ארוכה", "תשובה ראשונה", "<b>(ד) ציטוט </b>באמצע", "סיום")),
        )
        assertEquals("<b>(ח) (א) שאלה </b>ארוכה", paragraph(payload, 1, 1))
        assertEquals("(ב) תשובה ראשונה", paragraph(payload, 1, 2))
        assertEquals("(ג) <b>(ד) ציטוט </b>באמצע", paragraph(payload, 1, 3))
        assertEquals("(ד) סיום", paragraph(payload, 1, 4))
    }

    @Test
    fun otherVolumesAndUnrelatedBooksKeepTheirExistingLabelRules() {
        for (other in listOf("Teshuvot HaRadbaz Volume 4", "Another Responsa Book")) {
            val payload = readBook(listOf(listOf("<b>(ב) עוד </b>שאלה", "תשובה")), other)
            assertEquals("(א) <b>(ב) עוד </b>שאלה", paragraph(payload, 1, 1, other))
        }
    }

    @Test
    fun aFirstParagraphWithoutThePrintedNumberKeepsItsPrefix() {
        val payload = readBook(listOf(listOf("<b>עוד </b>שאלה", "תשובה")))
        assertEquals("(א) <b>עוד </b>שאלה", paragraph(payload, 1, 1))
    }

    @Test
    fun printedNumberFormattingDoesNotRequireMovingOrRewritingSourceTags() {
        for ((raw, expected) in listOf(
            "(טו) שאלה" to "(טו) (א) שאלה",
            "<b>(ט\"ו)</b> שאלה" to "<b>(ט\"ו)</b> (א) שאלה",
            "<b>(ב) </b>שאלה" to "<b>(ב) (א) </b>שאלה",
            "(טו)שאלה" to "(טו) (א) שאלה",
            "<b>(ט\"ו)</b>שאלה" to "<b>(ט\"ו)</b> (א) שאלה",
        )) {
            val payload = readBook(listOf(listOf(raw, "תשובה")))
            assertEquals(expected, paragraph(payload, 1, 1))
        }
        val word = readBook(listOf(listOf("<b>(שם) נאמר </b>דבר", "תשובה")))
        assertEquals("(א) <b>(שם) נאמר </b>דבר", paragraph(word, 1, 1))
    }

    @Test
    fun sourceKeysAndPersistedIdsSurviveTheNewNumberPosition() {
        val payload = readExcerpt()
        assertSourceKeysAndPersistedIds(payload) { ref ->
            val (responsum, paragraph) = ref.ref.removePrefix("$title ").split(':').map(String::toInt)
            source(responsum - firstResponsum, paragraph - 1)
        }
        // This also exercises remapping after the 1,373 empty responsa are omitted.
        val insertionRefs = payload.refEntries.filter { it.lineIndex - 1 in payload.generatedInsertionByLineIndex }
        assertEquals(listOf(1374, 1375, 1376, 1378).map { "$title $it:1" }, insertionRefs.map { it.ref })
    }

    @Test
    fun unspacedSourceNumberGetsASeparatorWithoutChangingItsSourceOrIds() {
        val example = fixture.getValue("unspacedResponsum").jsonObject
        val responsum = example.getValue("number").jsonPrimitive.int
        val paragraphs = example.getValue("text").jsonArray.map { it.jsonPrimitive.content }
        val payload = readBook(List(responsum - 1) { emptyList<String>() } + listOf(paragraphs))
        assertEquals(
            cleanSefariaLine(paragraphs[0]).replaceFirst("(רלד)", "(רלד) (א) "),
            paragraph(payload, responsum, 1),
        )
        assertEquals("(ב) ${cleanSefariaLine(paragraphs[1])}", paragraph(payload, responsum, 2))
        assertEquals(listOf("$title $responsum:1", "$title $responsum:2"), payload.refEntries.map { it.ref })
        val index = payload.refEntries.first().lineIndex - 1
        assertEquals(5, payload.generatedInsertionByLineIndex.getValue(index).length)
        assertSourceKeysAndPersistedIds(payload) { ref ->
            cleanSefariaLine(paragraphs[ref.ref.substringAfterLast(':').toInt() - 1])
        }
    }

    @Test
    fun cleaningStillMarksRawOffsetsAsInexactWithoutChangingSourceKeys() {
        val raw = "<b>(ב) עוד </b>@04טקסט} שנוקה"
        val payload = readBook(listOf(listOf(raw, "תשובה"))).precomputeLineData()
        val index = payload.refEntries.first().lineIndex - 1
        assertTrue(lineWasModifiedByCleaning(payload.cleanShiftByLineIndex.getValue(index)))
        assertEquals(0, generatedPrefixLength(payload.cleanShiftByLineIndex.getValue(index)))
        assertContentEquals(
            IdAllocatorBindings.lineNaturalKeyHash(cleanSefariaLine(raw)),
            payload.precomputed!!.lineKeyHashes!![index],
        )
    }

    @Test
    fun alternativeVersionWalkKeepsTheSameAddressAndInsertionMapping() {
        val reader = SefariaBookPayloadReader(Json, Logger.withTag("RadbazVersionTest"))
        val original = "<b>(ב) עוד </b>נוסח חלופי"
        val built = reader.walkTextWithSchema(
            schemaObj = Json.parseToJsonElement(
                """{"depth":2,"sectionNames":["Teshuva","Paragraph"],"addressTypes":["Siman","Seif"]}""",
            ).jsonObject,
            textElement = JsonArray(listOf(JsonArray(listOf(original, "תשובה").map(::JsonPrimitive)))),
            bookHeTitle = heTitle,
            bookEnTitle = title,
            collectLineKeyOverrides = false,
            foldTitleSegments = false,
        )
        val first = built.refs.first()
        val index = first.lineIndex - 1
        assertEquals("$title 1:1", first.ref)
        assertEquals("<b>(ב) (א) עוד </b>נוסח חלופי", built.lines[index])
        assertEquals(original, rawSegmentForKey(built.lines[index], built.cleanShifts[index], built.generatedInsertions[index]))
    }

    private fun assertSourceKeysAndPersistedIds(book: BookPayload, sourceForRef: (RefEntry) -> String) {
        val payload = book.precomputeLineData()
        val precomputed = requireNotNull(payload.precomputed)
        val oldAllocator = InMemoryIdAllocator.load(null)
        val bookId = oldAllocator.bookId("Sefaria", heTitle)
        val oldOccurrences = LineOccurrenceCounter()
        val oldIds = payload.refEntries.map { ref ->
            val source = sourceForRef(ref)
            val hash = IdAllocatorBindings.lineNaturalKeyHash(source)
            assertContentEquals(hash, precomputed.lineKeyHashes!![ref.lineIndex - 1])
            assertEquals(
                source,
                rawSegmentForKey(
                    payload.lines[ref.lineIndex - 1],
                    payload.cleanShiftByLineIndex[ref.lineIndex - 1],
                    payload.generatedInsertionByLineIndex[ref.lineIndex - 1],
                ),
            )
            oldAllocator.lineId(bookId, hash, oldOccurrences.next(bookId, hash))
        }
        val temp = Files.createTempDirectory("radbaz-line-ids")
        try {
            val state = temp.resolve("build_state.db")
            oldAllocator.snapshotTo(state)
            val restored = InMemoryIdAllocator.load(state)
            assertEquals(bookId, restored.bookId("Sefaria", heTitle))
            val occurrences = LineOccurrenceCounter()
            val newIds = payload.refEntries.map { ref ->
                val hash = precomputed.lineKeyHashes!![ref.lineIndex - 1]
                restored.lineId(bookId, hash, occurrences.next(bookId, hash))
            }
            assertEquals(oldIds, newIds)
            assertEquals(oldIds.size, newIds.toSet().size)
        } finally {
            temp.toFile().deleteRecursively()
        }
    }

    private fun source(responsum: Int, paragraph: Int) =
        cleanSefariaLine(excerpt[responsum].jsonArray[paragraph].jsonPrimitive.content)

    private fun readExcerpt() = readBook(
        List(firstResponsum - 1) { emptyList<String>() } +
            excerpt.map { paragraphs -> paragraphs.jsonArray.map { it.jsonPrimitive.content } },
    )

    private fun paragraph(payload: BookPayload, responsum: Int, paragraph: Int, bookTitle: String = title): String {
        val ref = payload.refEntries.single { it.ref == "$bookTitle $responsum:$paragraph" }
        return payload.lines[ref.lineIndex - 1]
    }

    private fun readBook(text: List<List<String>>, bookTitle: String = title): BookPayload = runBlocking {
        val temp = Files.createTempDirectory("radbaz-paragraphs")
        try {
            val schemaDir = Files.createDirectories(temp.resolve("schemas"))
            val textDir = Files.createDirectories(temp.resolve("json").resolve("radbaz"))
            Files.writeString(schemaDir.resolve("radbaz.json"), buildJsonObject {
                put("title", bookTitle)
                put("heTitle", heTitle)
                put("schema", buildJsonObject {
                    put("title", bookTitle)
                    put("heTitle", heTitle)
                    put("depth", 2)
                    put("sectionNames", JsonArray(listOf("Teshuva", "Paragraph").map(::JsonPrimitive)))
                    put("addressTypes", JsonArray(listOf("Siman", "Seif").map(::JsonPrimitive)))
                })
            }.toString())
            Files.writeString(textDir.resolve("merged.json"), buildJsonObject {
                put("title", bookTitle)
                put("heTitle", heTitle)
                put("versions", JsonArray(listOf(JsonArray(listOf(JsonPrimitive(version), JsonPrimitive(""))))))
                put("text", JsonArray(text.map { JsonArray(it.map(::JsonPrimitive)) }))
            }.toString())
            val reader = SefariaBookPayloadReader(Json, Logger.withTag("RadbazParagraphNumbersTest"))
            reader.readBooksInParallel(temp.resolve("json"), schemaDir, reader.buildSchemaLookup(schemaDir)).single()
        } finally {
            temp.toFile().deleteRecursively()
        }
    }
}
