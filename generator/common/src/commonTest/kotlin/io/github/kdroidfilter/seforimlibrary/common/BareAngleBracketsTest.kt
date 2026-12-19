package io.github.kdroidfilter.seforimlibrary.common

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertSame
import kotlin.test.assertTrue

class BareAngleBracketsTest {
    @Test
    fun `editorial brackets from the library become text`() {
        val cases = mapOf(
            // Pri Megadim, Eshel Avraham 32.
            "ציור <תמונה> כזה" to "ציור &lt;תמונה&gt; כזה",
            "ע\"ש <חסר>" to "ע\"ש &lt;חסר&gt;",
            // Targum Sheni on Esther, Paris manuscript.
            "<נ\"א מן לקדמין> הוה" to "&lt;נ\"א מן לקדמין&gt; הוה",
            "אתיה<י>ב" to "אתיה&lt;י&gt;ב",
            "וי[<י>]מי" to "וי[&lt;י&gt;]מי",
            "א<יי>ל[י]ן" to "א&lt;יי&gt;ל[י]ן",
            // Targum Yerushalmi's legend line.
            "<אאא> = בשוליים" to "&lt;אאא&gt; = בשוליים",
            // Or HaChaim on Deuteronomy 20:1:1.
            "<חֹבֶקֶת>" to "&lt;חֹבֶקֶת&gt;",
        )
        for ((raw, expected) in cases) assertEquals(expected, encodeBareAngleBrackets(raw), raw)
    }

    @Test
    fun `real tags are copied unchanged`() {
        val tags = listOf(
            "<b>אמר</b> רבי",
            "שורה<br/>שנייה<br>",
            "<span class=\"x\" data-a='1'>טקסט</span>",
            "<i data-commentator=\"x\" data-order=\"1\"></i>",
            "<!-- הערה > פנימית -->אחרי",
            "<img src=\"data:image/png;base64,AAAA\" alt=\"a\">",
            "<?xml version=\"1.0\"?><B>X</B>",
            "",
            "טקסט בלי תגיות > עם סימן גדול",
        )
        for (html in tags) assertSame(html, encodeBareAngleBrackets(html), html)
    }

    @Test
    fun `text brackets in attributes and comments are never rewritten`() {
        val tags = listOf(
            "<span title=\"<א>\">טקסט</span>",
            "<!-- <א> > <ב> -->טקסט",
            "<span title=\"> <א>\">טקסט</span>",
            "<span title='> <א>'>טקסט</span>",
        )
        for (html in tags) {
            assertSame(html, encodeBareAngleBrackets(html), html)
            assertEquals("&lt;חסר&gt;" + html, encodeBareAngleBrackets("<חסר>" + html), html)
            assertEquals(html + "&lt;חסר&gt;", encodeBareAngleBrackets(html + "<חסר>"), html)
        }
    }

    @Test
    fun `brackets inside and between real tags`() {
        assertEquals("<b>אתיה&lt;י&gt;ב</b>", encodeBareAngleBrackets("<b>אתיה<י>ב</b>"))
        assertEquals("<small>&lt;חסר&gt;</small><br>", encodeBareAngleBrackets("<small><חסר></small><br>"))
        // A tag's own '>' is never a closing bracket, even while one is open.
        assertEquals("&lt;א <b>ב</b> ג&gt;", encodeBareAngleBrackets("<א <b>ב</b> ג>"))
        assertEquals("&lt;&lt;א&gt;&gt;", encodeBareAngleBrackets("<<א>>"))
    }

    @Test
    fun `a digit or a space after the bracket is text`() {
        assertEquals("a &lt; 5", encodeBareAngleBrackets("a < 5"))
        assertEquals("&lt;5&gt;", encodeBareAngleBrackets("<5>"))
        assertEquals("x &lt;", encodeBareAngleBrackets("x <"))
        // An unmatched '>' is plain text already and stays as it is.
        assertEquals("&lt;א&gt; >", encodeBareAngleBrackets("<א> >"))
    }

    @Test
    fun `encoding twice changes nothing and keeps existing entities`() {
        val inputs = listOf("ציור <תמונה> <b>כזה</b>", "וי[<י>]מי", "&lt;כבר&gt; <חסר>", "<<א>>", "a < 5", "<א> >")
        for (raw in inputs) {
            val once = encodeBareAngleBrackets(raw)
            assertSame(once, encodeBareAngleBrackets(once), raw)
        }
        assertEquals("&lt;כבר&gt; &lt;חסר&gt;", encodeBareAngleBrackets("&lt;כבר&gt; <חסר>"))
        assertFalse("&amp;lt;" in encodeBareAngleBrackets("&lt;כבר&gt; <חסר>"))
    }

    @Test
    fun `a line counts the same before and after encoding`() {
        val lines = listOf("ציור <תמונה> <b>כזה</b>", "וי[<י>]מי", "a < 5", "<א <b>ב</b> ג>", "<5>")
        for (raw in lines) {
            val encoded = encodeBareAngleBrackets(raw)
            assertEquals(visibleUnits(encoded).size, countVisibleChars(raw), raw)
            assertEquals(countVisibleChars(encoded), countVisibleChars(raw), raw)
        }
        assertEquals(8, countVisibleChars("אתיה<י>ב"))
        assertEquals(listOf("<", "ח", ">"), visibleUnits("<ח>"))
    }

    @Test
    fun `tag start follows the html5 rule`() {
        for (s in listOf("<b", "</b", "<!--", "<?x", "<Z")) assertTrue(isHtmlTagStart(s, 0), s)
        for (s in listOf("<א", "<5", "< b", "<", "<[")) assertFalse(isHtmlTagStart(s, 0), s)
    }
}
