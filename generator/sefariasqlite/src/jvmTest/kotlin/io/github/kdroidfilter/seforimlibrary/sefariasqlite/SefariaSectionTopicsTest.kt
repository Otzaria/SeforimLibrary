package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.serialization.json.Json
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull

class SefariaSectionTopicsTest {
    private val logger = Logger.withTag("SefariaSectionTopicsTest")

    @Test
    fun updatesBothAParentAndItsChildBySchemaAddress() {
        withBook { read ->
            val before = read(SefariaSectionTopics.Empty)
            val after = read(SefariaSectionTopics.parse(sequenceOf(
                "Book\tספר, חלק שני, א\tשער א\tהענוה",
                "Book\tספר, חלק שני, א, א\tפרק א\tאהבה & שמחה",
            )))

            assertEquals(before.refEntries, after.refEntries)
            assertEquals(before.lines.size, after.lines.size)
            assertEquals(before.headings.map { it.lineIndex to it.level }, after.headings.map { it.lineIndex to it.level })
            assertEquals(listOf("שער א — הענוה", "פרק א — אהבה & שמחה"),
                after.headings.filter { it.keyTitleOverride != null }.map { it.title })
            assertEquals(1, after.lines.count { it == "<h3>שער א</h3>" })
            assertEquals(1, after.lines.count { it == "<h4>פרק א — אהבה &amp; שמחה</h4>" })

            val beforeKeys = requireNotNull(before.precomputed?.lineKeyHashes)
            val afterKeys = requireNotNull(after.precomputed?.lineKeyHashes)
            val beforeLegacy = requireNotNull(before.precomputed?.legacyLineKeyHashes)
            val afterLegacy = requireNotNull(after.precomputed?.legacyLineKeyHashes)
            for (index in beforeKeys.indices) {
                assertContentEquals(beforeKeys[index], afterKeys[index], "line $index")
                // Ref-bearing headings also keep their old ref-based lookup.
                if (before.refEntries.any { it.lineIndex == index + 1 }) {
                    assertContentEquals(beforeLegacy[index], afterLegacy[index], "legacy line $index")
                }
            }
        }
    }

    @Test
    fun ignoresAnAbsentSectionAChangedHeadingAndAnUnrelatedBook() {
        withBook { read ->
            val before = read(SefariaSectionTopics.Empty)
            val after = read(SefariaSectionTopics.parse(sequenceOf(
                "Book\tספר, חלק ראשון, א\tשער ב\tהענוה",
                "Book\tספר, חלק ראשון, ט\tשער ט\tהגאוה",
                "Other\tספר, חלק ראשון, א\tשער א\tהשמחה",
            )))
            assertEquals(before.lines, after.lines)
            assertEquals(before.headings.map { it.title }, after.headings.map { it.title })
        }
    }

    @Test
    fun malformedRowsAndDuplicateSectionsAreRejected() {
        for (row in listOf(
            "Book\tספר, א",
            "Book\tספר\tשער א\tהענוה",
            "Book\tספר, א\tשער א\t",
            "Book\tספר, א\tשער א\t<b>הענוה</b>",
            "Book\tספר, א\tפתיחה\tהענוה",
        )) {
            assertFailsWith<IllegalArgumentException>(row) { SefariaSectionTopics.parse(sequenceOf(row)) }
        }
        val row = "Book\tספר, א\tשער א\tהענוה"
        assertFailsWith<IllegalArgumentException> { SefariaSectionTopics.parse(sequenceOf(row, row)) }
    }

    @Test
    fun aPartHeadingGetsItsTopicLikeAGate() {
        val topics = SefariaSectionTopics.parse(sequenceOf("Book\tספר, א\tחלק א\tחוש העין"))
        assertNotNull(topics.forBook("Book"))
        // Otzaria/otzaria#7988: the five parts of Tikkun Middot HaNefesh are named by their senses.
        val bundled = SefariaSectionTopics.load(javaClass.classLoader)
        assertNotNull(bundled.forBook("The Improvement of the Moral Qualities"))
    }

    @Test
    fun theBundledFileIncludesBooksWithAndWithoutNamedParts() {
        val topics = SefariaSectionTopics.load(javaClass.classLoader)
        assertNotNull(topics.forBook("Orchot Tzadikim"))
        assertNotNull(topics.forBook("Pardes Rimmonim"))
        assertNull(topics.forBook("Genesis"))
    }

    private fun withBook(check: ((SefariaSectionTopics) -> BookPayload) -> Unit) {
        val root = Files.createTempDirectory("section-topics")
        try {
            val schema = """
                {
                  "schema": {"nodes": [
                    {"title":"Part One","heTitle":"חלק ראשון","key":"Part One","depth":3,
                     "sectionNames":["Gate","Chapter","Paragraph"],"heSectionNames":["שער","פרק","פסקה"],
                     "addressTypes":["Integer","Integer","Integer"]},
                    {"title":"Part Two","heTitle":"חלק שני","key":"Part Two","depth":3,
                     "sectionNames":["Gate","Chapter","Paragraph"],"heSectionNames":["שער","פרק","פסקה"],
                     "addressTypes":["Integer","Integer","Integer"]}
                  ]},
                  "categories":["Test"],"heCategories":["Test"]
                }
            """.trimIndent()
            Files.writeString(root.resolve("Book.json"), schema)
            val merged = Files.writeString(root.resolve("merged.json"),
                """{"title":"Book","heTitle":"ספר","text":{"Part One":[[["ראשון"]]],"Part Two":[[["פרק א:","שני"]]]}}""",
            )
            check { topics ->
                val reader = SefariaBookPayloadReader(Json, logger, sectionTopics = topics)
                requireNotNull(reader.parseBookFile(merged, root, reader.buildSchemaLookup(root))).precomputeLineData()
            }
        } finally {
            root.toFile().deleteRecursively()
        }
    }
}
