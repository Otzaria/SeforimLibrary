package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SefariaChumashNodeTitlesTest {

    @Test
    fun mixedBookGetsThePlainForm() {
        // Divrei David on Rashi, Sefaria export 2026-12-17.
        val renames = SefariaChumashNodeTitles.renames(
            listOf("הקדמה", "בראשית", "ספר שמות", "ספר ויקרא", "במדבר", "ספר דברים"),
        )
        assertEquals(mapOf("ספר שמות" to "שמות", "ספר ויקרא" to "ויקרא", "ספר דברים" to "דברים"), renames)
    }

    @Test
    fun uniformBooksAreLeftAlone() {
        assertEquals(emptyMap(), SefariaChumashNodeTitles.renames(listOf("ספר בראשית", "ספר שמות", "ספר ויקרא")))
        assertEquals(emptyMap(), SefariaChumashNodeTitles.renames(listOf("הקדמה", "בראשית", "שמות")))
        // "ספר" followed by something that is not one of the five books is not touched.
        assertEquals(emptyMap(), SefariaChumashNodeTitles.renames(listOf("בראשית", "ספר הזהר")))
    }

    @Test
    fun onlyTopLevelHeadingsChangeAndRefsKeepSefariaNames() {
        val reader = SefariaBookPayloadReader(Json, Logger.withTag("SefariaChumashNodeTitlesTest"))
        val schema = Json.parseToJsonElement(
            """{"nodes":[
                {"title":"Genesis","heTitle":"בראשית","key":"Genesis","depth":1},
                {"title":"Exodus","heTitle":"ספר שמות","key":"Exodus","depth":1}
            ]}"""
        ).jsonObject
        val text = Json.parseToJsonElement("""{"Genesis":["א"],"Exodus":["ב"]}""")

        val payload = reader.walkTextWithSchema(schema, text, "דברי דוד על רש״י", "Divrei David on Rashi")

        assertTrue(payload.lines.contains("<h2>בראשית</h2>"))
        assertTrue(payload.lines.contains("<h2>שמות</h2>"))
        assertTrue(payload.lines.none { it == "<h2>ספר שמות</h2>" })
        assertTrue(payload.headings.any { it.title == "שמות" && it.level == 1 })
        assertTrue(payload.headings.none { it.title == "ספר שמות" })
        assertTrue(payload.refs.any { it.heRef.startsWith("דברי דוד על רש״י, ספר שמות, ") })
    }
}
