package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertSame
import kotlin.test.assertTrue

class SefariaSectionTopicsTest {
    private val logger = Logger.withTag("SefariaSectionTopicsTest")

    private val built = SefariaBookPayloadReader(Json, logger).walkTextWithSchema(
        Json.parseToJsonElement("""{"nodes":[
            {"title":"Part One","heTitle":"חלק ראשון","key":"Part One","depth":2,
             "sectionNames":["Chapter","Paragraph"],"heSectionNames":["פרק","פסקה"],"addressTypes":["Integer","Integer"]},
            {"title":"Part Two","heTitle":"חלק שני","key":"Part Two","depth":2,
             "sectionNames":["Chapter","Paragraph"],"heSectionNames":["פרק","פסקה"],"addressTypes":["Integer","Integer"]}
        ]}""").jsonObject,
        Json.parseToJsonElement("""{"Part One":[["א","ב"],["ג"]],"Part Two":[["ד"]]}"""),
        "ספר", "Book",
    )

    private fun apply(vararg rows: String) =
        SefariaSectionTopics.parse(rows.toList()).apply("ספר", built, logger)

    @Test
    fun onlyTheNamedSectionChangesAndNothingMoves() {
        val result = apply("ספר, חלק שני, א\tפרק א — הענוה")
        val index = result.lines.indexOf("<h3>פרק א — הענוה</h3>")

        assertEquals("<h3>פרק א</h3>", built.lines[index])
        assertEquals(built.lines.filterIndexed { i, _ -> i != index }, result.lines.filterIndexed { i, _ -> i != index })
        assertEquals(built.refs, result.refs)
        assertEquals(built.headings.map { it.lineIndex to it.level }, result.headings.map { it.lineIndex to it.level })
        val heading = result.headings.single { it.title == "פרק א — הענוה" }
        assertEquals(index, heading.lineIndex)
        assertEquals("פרק א", heading.keyTitleOverride)
        assertContentEquals(
            IdAllocatorBindings.lineNaturalKeyHash("<h3>פרק א</h3>"),
            result.lineKeyHashOverrides[index],
        )
    }

    @Test
    fun aHeadingThatChangedUpstreamIsLeftAlone() {
        val result = apply("ספר, חלק ראשון, א\tשער א — הענוה", "ספר, חלק ראשון, ט\tפרק ט — הענוה")
        assertEquals(built.lines, result.lines)
        assertEquals(built.headings, result.headings)
    }

    @Test
    fun otherBooksAreReturnedAsTheyAre() {
        assertSame(built, SefariaSectionTopics.parse(listOf("אחר, א\tפרק א — הענוה")).apply("ספר", built, logger))
    }

    @Test
    fun malformedRowsAreRejected() {
        for (row in listOf("ספר, א", "ספר\tפרק א — הענוה", "ספר, א\tפרק א", "ספר, א\tפרק א — <b>הענוה</b>")) {
            assertFailsWith<IllegalArgumentException>(row) { SefariaSectionTopics.parse(listOf(row)) }
        }
        assertFailsWith<IllegalArgumentException> {
            SefariaSectionTopics.parse(listOf("ספר, א\tפרק א — הענוה", "ספר, א\tפרק א — הגאוה"))
        }
    }

    @Test
    fun theBundledFileLoads() {
        assertTrue(SefariaSectionTopics.load(javaClass.classLoader).size > 0)
    }
}
