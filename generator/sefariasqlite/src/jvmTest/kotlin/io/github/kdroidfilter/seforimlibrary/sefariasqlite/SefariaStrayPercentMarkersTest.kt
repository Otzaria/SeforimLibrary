package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertSame

// Otzaria/otzaria#6805: Beit Yosef's printed markers carry a stray '%' in Sefaria's text.
class SefariaStrayPercentMarkersTest {

    private fun clean(line: String) = SefariaStrayPercentMarkers.apply("Beit Yosef", line)

    @Test
    fun `drops the percent of a bracketed marker letter`() {
        assertEquals(
            "וכן משמע בירושלמי ע\"כ [א] ודע דאיתא תו במתניתין",
            clean("וכן משמע בירושלמי ע\"כ [%א] ודע דאיתא תו במתניתין"),
        )
        assertEquals("הר\"ן בתשובה סימן ס\"פ: [ג] שפחה", clean("הר\"ן בתשובה סימן ס\"פ: [%ג] שפחה"))
        assertEquals("ע\"כ: [יב] ומ\"ש", clean("ע\"כ: [%יב] ומ\"ש"))
    }

    @Test
    fun `drops the percent of a parenthesized marker and keeps its words`() {
        assertEquals("עד כאן לשונו: (כא וכן כתב רי\"ו). וכתב", clean("עד כאן לשונו: (%כא וכן כתב רי\"ו). וכתב"))
        assertEquals("נאמן (יט ): ובתשובה", clean("נאמן (%יט ): ובתשובה"))
    }

    @Test
    fun `keeps the parenthesis that opens the displaced passage in Even HaEzer 120`() {
        // The '(' closes after "ואמרי לה פסול)" further on; only the '%' is noise.
        assertEquals(
            "נקט לה: [(מד\"ה נמצא עד תיבת פסול שייך לקמן בסמוך] נמצא",
            clean("נקט לה: [(%מד\"ה נמצא עד תיבת פסול שייך לקמן בסמוך] נמצא"),
        )
    }

    @Test
    fun `keeps every marker in a line and the commentator tags around them`() {
        val itag = """<i data-commentator="Hagahot" data-order="1"></i>"""
        assertEquals(
            "בתשובה (כד וכן כתב רי\"ו): $itag [ב]$itag דבר",
            clean("בתשובה (%כד וכן כתב רי\"ו): $itag [%ב]$itag דבר"),
        )
    }

    @Test
    fun `leaves other percent signs and other books alone`() {
        val other = "(%%% יח) [%] 50% (%) [% א]"
        assertSame(other, clean(other))
        val elsewhere = "פסקי הרא\"ש (%יהודה)"
        assertSame(elsewhere, SefariaStrayPercentMarkers.apply("Tur", elsewhere))
        val plain = "[א] ודע"
        assertSame(plain, clean(plain))
    }
}
