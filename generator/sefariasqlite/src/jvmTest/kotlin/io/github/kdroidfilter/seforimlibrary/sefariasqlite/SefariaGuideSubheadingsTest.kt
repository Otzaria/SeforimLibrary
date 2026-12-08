package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNull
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

    private fun walk(vararg chapters: List<String>, enTitle: String = title, collect: Boolean = true) =
        reader.walkTextWithSchema(
            schemaObj = schema,
            textElement = JsonArray(chapters.map { segments -> JsonArray(segments.map(::JsonPrimitive)) }),
            bookHeTitle = heTitle,
            bookEnTitle = enTitle,
            collectLineKeyOverrides = collect,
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
    fun `chapter title and opening subheading leave the segment, the inner one stays bold`() {
        val built = walk(listOf(chapterOpening, second), listOf(plain))

        assertEquals(
            listOf(
                "<h1>מורה נבוכים</h1>",
                "<h2>פרק א</h2>",
                "<b>המונח כיסא</b>",
                "<h3>שלוש משמעויות. משמעות א: כפשוטה</h3>",
                "(1) \"כסא\". <br><sup>א)</sup> קביעתו העיקרית בלשון היא שמו של הכיסא." +
                    "<br><b>משמעות ב: כיסא ה' במשמעות מקדש ושמים</b><br>(2) <sup>ב)</sup> וכיוון",
                "<h3>סיכום</h3>",
                "(54) בעניין זה של ה\"אפשריות\"",
                "<h2>פרק ב</h2>",
                plain,
            ),
            built.lines,
        )
        // The subheadings are navigation entries one level below their chapter.
        assertEquals(
            listOf(
                heTitle to 0,
                "פרק א" to 1,
                "שלוש משמעויות. משמעות א: כפשוטה" to 2,
                "סיכום" to 2,
                "פרק ב" to 1,
            ),
            built.headings.map { it.title to it.level },
        )
        // Each ref stays on its segment's text line.
        assertEquals(listOf(5, 7, 9), built.refs.map { it.lineIndex })
        assertEquals(listOf("$title 1:1", "$title 1:2", "$title 2:1"), built.refs.map { it.ref })
    }

    @Test
    fun `segment lines keep their ids and headings their toc keys`() {
        val built = walk(listOf(chapterOpening, second), listOf(plain))

        // Line ids key on the segment as it was before the split.
        assertContentEquals(
            IdAllocatorBindings.lineNaturalKeyHash(cleanSefariaLine(chapterOpening, collapseInlineBreaks = true)),
            keyHash(built, 4),
        )
        assertContentEquals(
            IdAllocatorBindings.lineNaturalKeyHash(cleanSefariaLine(second, collapseInlineBreaks = true)),
            keyHash(built, 6),
        )
        assertContentEquals(IdAllocatorBindings.lineNaturalKeyHash(plain), keyHash(built, 8))
        assertTrue(lineWasModifiedByCleaning(requireNotNull(built.cleanShifts[4])))
        // "פרק ב" sat on line 4 before the three added lines.
        assertEquals(
            listOf(0 to 0, 1 to 1, 3 to 3, 5 to 5, 7 to 4),
            built.headings.map { it.lineIndex to it.keyLineIndex },
        )
    }

    @Test
    fun `an edition walk stores the same text at each ref`() {
        val main = walk(listOf(chapterOpening, second))
        val edition = walk(listOf(chapterOpening, second), collect = false)

        assertEquals(
            main.refs.map { main.lines[it.lineIndex - 1] },
            edition.refs.map { edition.lines[it.lineIndex - 1] },
        )
    }

    @Test
    fun `paragraph numbers read as labels`() {
        assertEquals("כמו שצוין בהנחה העשרים ושתיים. (14) הוכח אם כן", walk(listOf(plain, inlineNumber)).lines.last())
    }

    @Test
    fun `a bold run opens a chapter only at its start`() {
        val bold = "<b>עניין</b><br><sup>3</sup> טקסט"
        assertEquals(listOf(plain, "<b>עניין</b><br>(3) טקסט"), walk(listOf(plain, bold)).lines.drop(2))
        assertEquals(listOf("<b>עניין</b>", "(3) טקסט"), walk(listOf(bold)).lines.drop(2))
    }

    @Test
    fun `a chapter opening with a verse has its title and subheading in the second segment`() {
        // Part 1 1:1 is the verse, 1:2 opens with the chapter title.
        val verse = "<b>נַעֲשֶׂה אָדָם בְּצַלְמֵנוּ כִּדְמוּתֵנוּ</b> (בראשית א,כו)"
        val opening = "<b>המונחים צלם ודמות</b><br><span class=\"mediumGrey\">משמעות שגויה של המונח צלם</span>" +
            "<br><sup>1</sup> <b>צלם ודמות</b>. אנשים חשבו"
        val built = walk(listOf(verse, opening, "<b>עניין</b><br>טקסט"))

        assertEquals(
            listOf(
                verse,
                "<b>המונחים צלם ודמות</b>",
                "<h3>משמעות שגויה של המונח צלם</h3>",
                "(1) <b>צלם ודמות</b>. אנשים חשבו",
                // Without a subheading after it, a bold run past the first segment stays.
                "<b>עניין</b><br>טקסט",
            ),
            built.lines.drop(2),
        )
        assertEquals(listOf(3, 6, 7), built.refs.map { it.lineIndex })
        assertContentEquals(
            IdAllocatorBindings.lineNaturalKeyHash(cleanSefariaLine(opening, collapseInlineBreaks = true)),
            keyHash(built, 5),
        )
    }

    @Test
    fun `a number touching the text is spaced from it but not from a tag`() {
        assertEquals(
            "שנאמר \"וזה שמו\". (3) הוא זה",
            walk(listOf(plain, "שנאמר \"וזה שמו\".<sup>3</sup> הוא זה")).lines.last(),
        )
        assertEquals(
            "<small>הנחה טו: הזמן</small> נמצאת (15)<br><small>ביאור</small>",
            walk(listOf(plain, "<small>הנחה טו: הזמן</small> נמצאת<sup>15</sup><br><small>ביאור</small>")).lines.last(),
        )
        assertEquals("מבוא.<br>(10) הנה", walk(listOf(plain, "מבוא.<br><sup>10</sup>הנה")).lines.last())
    }

    @Test
    fun `a segment that is only marks keeps them inline`() {
        val onlyHeading = "<span class=\"mediumGrey\">שיר סיום</span><br>"
        val built = walk(listOf(plain, onlyHeading))

        assertEquals("<b>שיר סיום</b><br>", built.lines.last())
        assertEquals(listOf(heTitle, "פרק א"), built.headings.map { it.title })
    }

    @Test
    fun `other books are untouched`() {
        assertNull(SefariaGuideSubheadings.split("Other Book", chapterOpening, opensSection = true))
        assertNull(SefariaGuideSubheadings.split(title, plain, opensSection = true))
        assertEquals(cleanSefariaLine(second), walk(listOf(second), enTitle = "Other Book").lines.last())
    }
}
