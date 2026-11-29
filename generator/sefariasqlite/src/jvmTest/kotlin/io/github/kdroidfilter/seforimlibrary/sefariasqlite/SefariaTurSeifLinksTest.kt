package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SefariaTurSeifLinksTest {
    @Test
    fun `section and siman come from the Tur source rather than an earlier citation`() {
        val content = SefariaTurSeifMarkers.marker(listOf("א")) + " טקסט"
        for ((source, target) in listOf(
            "Tur, Orach Chayim, 676:1" to "Shulchan Arukh, Orach Chayim 676:1",
            "Tur, Choshen Mishpat, 76:2" to "Shulchan Arukh, Choshen Mishpat 76:1",
            "Tur, Yoreh De'ah, 217:1" to "Shulchan Arukh, Yoreh De'ah 217:1",
            "Tur, Even HaEzer, 118:1" to "Shulchan Arukh, Even HaEzer 118:1",
        )) {
            val link = turSeifTargets(source, content).single()
            assertEquals(target, link.ref)
            assertEquals("סעיף א", content.substring(link.start, link.end))
        }
    }

    @Test
    fun `combined and repeated markers keep individual targets and positions`() {
        val content = "פתיחה &amp; " + SefariaTurSeifMarkers.marker(listOf("טז", "טו")) +
            " גוף " + SefariaTurSeifMarkers.marker(listOf("טו"))
        val links = turSeifTargets("Tur, Orach Chayim 8:1", content)
        assertEquals(listOf(15, 16, 15), links.map { it.ref.substringAfterLast(':').toInt() })
        assertEquals(listOf("טו", "טז", "סעיף טו"), links.map { content.substring(it.start, it.end) })
        assertTrue(links.zipWithNext().all { (a, b) -> a.end <= b.start })
    }

    @Test
    fun `historical untagged citations and non-segment references never invent links`() {
        assertTrue(turSeifTargets("Tur, Orach Chayim 676:1", "<b>[סעיף א]</b> טקסט").isEmpty())
        val marker = SefariaTurSeifMarkers.marker(listOf("א"))
        for (source in listOf(
            "Beit Yosef, Orach Chayim 676:1",
            "Tur, Orach Chayim 676",
            "Tur, Orach Chayim 676:1-2",
            "Tur, Orach Chayim 0:1",
            "Tur, Unknown Section 676:1",
            "Tur, Orach Chayim 99999999999999:1",
        )) {
            assertTrue(turSeifTargets(source, marker).isEmpty(), source)
        }
    }
}
