package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

// Otzaria/otzaria#6293. Segments are the Makbili edition's own (Sefaria, Guide for the Perplexed, Part 1).
class SefariaGuideSubheadingsTest {

    private val json = Json { ignoreUnknownKeys = true }
    private val reader = SefariaBookPayloadReader(json, Logger.withTag("SefariaGuideSubheadingsTest"))
    private val schema = json.parseToJsonElement(
        """{"depth":2,"sectionNames":["Chapter","Paragraph"],"addressTypes":["Perek","Integer"]}""",
    ).jsonObject
    private val title = SefariaGuideSubheadings.BOOK_TITLE
    private val heTitle = "מורה נבוכים"

    private val chapterOpening = "<b>המונח כיסא</b><br><span class=\"mediumGrey\">שלוש משמעויות. משמעות א: כפשוטה</span>" +
        "<br><sup>1</sup> \"כסא\". <br><sup>א)</sup> קביעתו העיקרית בלשון היא שמו של הכיסא." +
        "<br><span class=\"mediumGrey\">משמעות ב: כיסא ה' במשמעות מקדש ושמים</span><br><sup>2</sup> <sup>ב)</sup> וכיוון"
    private val second = "<span class=\"mediumGrey\">סיכום</span><br><sup>54</sup> בעניין זה של ה\"אפשריות\""
    private val plain = "ובהשאלה הזאת כל <b>לשון ראיה</b> שנאמר"
    private val inlineNumber = "כמו שצוין בהנחה העשרים ושתיים. <sup>14</sup>הוכח אם כן"

    private fun walk(vararg chapters: List<String>, enTitle: String = title, collect: Boolean = true, edition: String? = SefariaGuideSubheadings.EDITION) =
        reader.walkTextWithSchema(
            schemaObj = schema,
            textElement = JsonArray(chapters.map { segments -> JsonArray(segments.map(::JsonPrimitive)) }),
            bookHeTitle = heTitle,
            bookEnTitle = enTitle,
            collectLineKeyOverrides = collect,
            versionTitle = edition,
        )

    private fun keyHash(built: SefariaBookPayloadReader.BuiltBookContent, lineIndex: Int): ByteArray {
        val payload = BookPayload(
            heTitle = heTitle, enTitle = title, categoriesHe = listOf("מחשבת ישראל"),
            lines = built.lines, refEntries = built.refs, headings = built.headings,
            authors = emptyList(), description = null, heShortDesc = null,
            pubDates = emptyList(), altStructures = emptyList(),
            cleanShiftByLineIndex = built.cleanShifts,
            lineKeyHashOverrides = built.lineKeyHashOverrides,
        ).precomputeLineData()
        return requireNotNull(payload.precomputed).lineKeyHashes!![lineIndex]
    }

    @Test
    fun chapterAndSubheadingsStayWithTheTextThatOwnsThem() {
        val built = walk(listOf(chapterOpening, second), listOf(plain))
        assertEquals(
            listOf(
                "<h1>מורה נבוכים</h1>",
                "<h2>פרק א</h2>",
                "<b>המונח כיסא</b><br><b>שלוש משמעויות. משמעות א: כפשוטה</b><br>(1) \"כסא\". " +
                    "<br><sup>א)</sup> קביעתו העיקרית בלשון היא שמו של הכיסא." +
                    "<br><b>משמעות ב: כיסא ה' במשמעות מקדש ושמים</b><br>(2) <sup>ב)</sup> וכיוון",
                "<b>סיכום</b><br>(54) בעניין זה של ה\"אפשריות\"",
                "<h2>פרק ב</h2>",
                plain,
            ),
            built.lines,
        )
        assertEquals(
            listOf(heTitle to 0, "פרק א" to 1, "שלוש משמעויות. משמעות א: כפשוטה" to 2, "סיכום" to 2, "פרק ב" to 1),
            built.headings.map { it.title to it.level },
        )
        val tocTargets = built.headings.filter { it.level == 2 }.map { it.lineIndex }
        assertEquals(built.refs.take(2).map { it.lineIndex - 1 }, tocTargets)
    }

    @Test
    fun everyExistingLineKeepsItsIndexAndKey() {
        val raw = walk(listOf(chapterOpening, second), listOf(plain), edition = null)
        val built = walk(listOf(chapterOpening, second), listOf(plain))
        assertEquals(raw.refs, built.refs)
        assertEquals(raw.headings, built.headings.filter { it.level < 2 })
        assertEquals(raw.lines.size, built.lines.size)
        for (i in raw.lines.indices) assertContentEquals(keyHash(raw, i), keyHash(built, i))
        assertTrue(lineWasModifiedByCleaning(requireNotNull(built.cleanShifts[2])))
    }

    @Test
    fun alternateEditionsKeepTheirOwnMarkers() {
        assertEquals(walk(listOf(chapterOpening)).lines, walk(listOf(chapterOpening), collect = false).lines)
        val other = walk(listOf(chapterOpening), collect = false, edition = "Other")
        assertEquals(cleanSefariaLine(chapterOpening), other.lines.last())
        assertEquals(listOf(heTitle, "פרק א"), other.headings.map { it.title })
        assertEquals(other.lines, walk(listOf(chapterOpening), enTitle = "Other Book").lines)
    }

    @Test
    fun chapterStartingWithAVerseKeepsItsHeadingOnTheSecondAddress() {
        val verse = "<b>נַעֲשֶׂה אָדָם בְּצַלְמֵנוּ כִּדְמוּתֵנוּ</b> (בראשית א,כו)"
        val built = walk(listOf(verse, chapterOpening, "<b>עניין</b><br>טקסט"))
        assertEquals(verse, built.lines[2])
        assertEquals(3, built.headings.last().lineIndex)
        assertEquals(3, built.refs[1].lineIndex - 1)
        assertEquals("<b>עניין</b><br>טקסט", built.lines.last())
    }

    @Test
    fun paragraphLabelsAreSpacedAndHebrewLettersArePreserved() {
        assertEquals("כמו שצוין בהנחה העשרים ושתיים. (14) הוכח אם כן", walk(listOf(inlineNumber)).lines.last())
        assertEquals("מבוא.<br>(10) הנה", walk(listOf("מבוא.<br><sup>10</sup>הנה")).lines.last())
        assertEquals("נמצאת (15)<br><small>ביאור</small>", walk(listOf("נמצאת<sup>15</sup><br><small>ביאור</small>")).lines.last())
        assertEquals("נמצא. (3) הוא", walk(listOf("נמצא.<sup>3</sup> הוא")).lines.last())
        assertEquals("<sup>א)</sup>", walk(listOf("<sup>א)</sup>")).lines.last())
    }

    @Test
    fun titleOnlySegmentStaysAtItsOwnAddress() {
        val built = walk(listOf("""<span class="mediumGrey">שיר סיום</span><br>"""))
        assertEquals("<b>שיר סיום</b><br>", built.lines.last())
        assertEquals(listOf(heTitle, "פרק א"), built.headings.map { it.title })
    }

    @Test
    fun mixedMainTextOnlyFormatsSegmentsPresentInTheEdition() {
        val dir = Files.createTempDirectory("guide-editions")
        try {
            val makbili = SefariaGuideSubheadings.EDITION
            val foreign = """<span class="mediumGrey">כותרת אחרת</span><br><sup>2</sup> הערה"""
            fun doc(version: String, vararg lines: String): String {
                val text = JsonArray(listOf(JsonArray(lines.map(::JsonPrimitive))))
                return """{"title":"$title","heTitle":"$heTitle","versionTitle":"$version","actualLanguage":"he",
                    "versions":[["$makbili","source"],["Other","source"]],"text":$text}"""
            }
            val schemas = Files.createDirectory(dir.resolve("schemas"))
            val book = Files.createDirectory(dir.resolve("book"))
            Files.writeString(schemas.resolve("Guide_for_the_Perplexed.json"), """{"schema":$schema}""")
            Files.writeString(book.resolve("$makbili.json"), doc(makbili, second))
            val merged = book.resolve("merged.json")
            Files.writeString(merged, doc("merged", second, foreign, second))
            val payload = requireNotNull(reader.parseBookFile(merged, schemas, reader.buildSchemaLookup(schemas)))
            assertEquals("<b>סיכום</b><br>(54) בעניין זה של ה\"אפשריות\"", payload.lines[2])
            assertEquals(cleanSefariaLine(foreign), payload.lines[3])
            // Same bytes as the first segment, at an address absent from Makbili.
            assertEquals(cleanSefariaLine(second), payload.lines[4])
            assertEquals(listOf(heTitle, "פרק א", "סיכום"), payload.headings.map { it.title })
        } finally {
            dir.toFile().deleteRecursively()
        }
    }
}
