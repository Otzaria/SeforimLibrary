package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SeifLinkEvidenceTest {
    private fun row(seif: String, anchor: Boolean = false) = SeifLinkRow(
        lineId = 1000, lineIndex = 37, baseHeRef = "שולחן ערוך, אורח חיים, לב, $seif",
        baseBookId = 382, baseLineId = gematriaValue(seif)!!.toLong(),
        commentHeRef = "חכמת שלמה, לב, א", hasSourceAnchor = anchor,
    )

    @Test
    fun `printed first section wins over a cited lower section without collective metadata`() {
        // Chokhmat Shlomo OC 32: source opens סעיף כ"ה, then cites לעיל [סעיף א']
        val markers = computeSeifMarkers(listOf(row("א"), row("כה")), commentPrefix = "חכמת שלמה,") {
            "<b>סעיף כ\"ה</b> וה\"ה ... הש\"ע לעיל [סעיף א']"
        }
        assertEquals(listOf(SeifMarker(1000, 37, "סעיף כה")), markers)
    }

    @Test
    fun `printed forward sections are not mistaken for the first of several links`() {
        val rows = listOf(row("א").copy(lineId = 999, lineIndex = 36)) + listOf(row("ב"), row("כה"))
        val markers = computeSeifMarkers(rows, commentPrefix = "חכמת שלמה,") { id ->
            if (id == 1000L) "<small>סעיף כה</small> ... סעיף ב" else "סעיף א ..."
        }
        assertEquals(listOf("סעיף א", "סעיף כה"), markers.map { it.label })
    }

    @Test
    fun `printed section with no matching candidate does not authorize inline narrowing`() {
        val evidence = SeifLinkEvidenceReader("Chokhmat Shlomo", "חכמת שלמה,") { id ->
            if (id == 1000L) "סעיף ג ..." else """<i data-commentator="Chokhmat Shlomo" data-order="1"></i>"""
        }.read(listOf(row("א", true), row("כה")))
        assertTrue(evidence.hasPrintedOpening)
        assertNull(evidence.confirmed)
    }

    @Test
    fun `printed evidence must select a unique base across books and simanim`() {
        val candidates = listOf(row("כה"), row("כה").copy(baseBookId = 383, baseLineId = 999))
        val reader = SeifLinkEvidenceReader(null, "חכמת שלמה,") { "סעיף כה ..." }
        assertNull(reader.read(candidates).confirmed)
        assertNull(reader.read(listOf(row("כה").copy(baseHeRef = "שולחן ערוך, אורח חיים, לג, כה"))).confirmed)
    }

    @Test
    fun `a three part Shach ref is resolved only when main TOC identifies its comment number`() {
        // Shach YD 189:55 cites 17 but comments on 19. Main TOC: סעיף קטן נה.
        val rows = listOf(
            SeifLinkRow(1000, 7468, "שולחן ערוך, יורה דעה, קפט, יז", 383, 17,
                "שפתי כהן, קפט, נה, א", false, 55),
            SeifLinkRow(1000, 7468, "שולחן ערוך, יורה דעה, קפט, יט", 383, 19,
                "שפתי כהן, קפט, נה, א", true, 55),
        )
        val texts = mapOf(1000L to "<b>ה״ז וסת.</b> ואפילו מאן דסובר לעיל סעיף י״ז", 17L to "מובאה",
            19L to """<i data-commentator="Siftei Kohen" data-order="55"></i>""")
        assertEquals("סעיף יט", computeSeifMarkers(rows, "Siftei Kohen", "שפתי כהן,", texts::get).single().label)
        assertEquals("סעיף יז", computeSeifMarkers(rows.map { it.copy(commentNumber = null) },
            "Siftei Kohen", "שפתי כהן,", texts::get).single().label)
    }

    @Test
    fun `printed numerals use full tokens and normalize common HTML entities`() {
        for (text in listOf("<small>סעיף י\"ב</small>", "סעיף י&quot;ב ...", "(סעיף י״ב) ...", "סעי' יב ...", "סעיף&nbsp;יב.", "סעיף י<span>&quot;</span>ב ...", "<b>סעיף י</b><span>ב</span> ...")) {
            assertEquals(12, printedSeifOpening(text), text)
        }
        for (text in listOf("סעיף י&#x22;ב ...", "סעיף י&unknown;ב ...", "כדלעיל סעיף יב", "סעיף קטן א", "סעיף זה", "סעיף אבגדהוז")) {
            assertNull(printedSeifOpening(text), text)
        }
    }

    @Test
    fun `only explicit main TOC comment headings confirm paragraph addresses`() {
        assertEquals(55, commentNumberOfHeading("סעיף קטן נה"))
        assertNull(commentNumberOfHeading("סעיף נה"))
        assertNull(commentNumberOfHeading("פסקה נה"))
        assertNull(commentNumberOfHeading(null))
    }

    @Test
    fun `duplicate rows do not make a unique anchored base ambiguous`() {
        val candidate = row("א", true)
        val reader = SeifLinkEvidenceReader("Chokhmat Shlomo", "חכמת שלמה,") { id ->
            if (id == 1000L) "טקסט" else """<i data-commentator="Chokhmat Shlomo" data-order="1"></i>"""
        }
        assertEquals(candidate, reader.read(listOf(candidate, candidate, row("כה"))).confirmed)
    }
}
