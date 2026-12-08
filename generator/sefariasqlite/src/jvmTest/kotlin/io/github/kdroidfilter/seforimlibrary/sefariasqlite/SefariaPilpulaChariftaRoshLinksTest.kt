package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

// Otzaria/otzaria#6170: Pilpula Charifta linked to the Rosh paragraph its dibbur quotes.
class SefariaPilpulaChariftaRoshLinksTest {
    private val logger = Logger.withTag("pilpula")
    private val entries = SefariaPilpulaChariftaRoshLinks.load(SefariaPilpulaChariftaRoshLinks::class.java.classLoader)

    @Test
    fun `resource names the verified targets from the report`() {
        val byCommentary = entries.associate { it.commentaryRef to it.baseRef }
        // Bava Metzia 1:5-1:10 explain Rosh 1:2 (the Tosefta), not the segments Sefaria numbered 2:x.
        assertEquals("Rosh on Bava Metzia 1:2:1", byCommentary["Pilpula Charifta on Bava Metzia 1:7"])
        assertEquals("Rosh on Bava Metzia 1:1:1", byCommentary["Pilpula Charifta on Bava Metzia 1:1"])
        // Sefaria sends this one to Rosh Sanhedrin 3:4:2; it quotes "קרי ביה שמע" of 1:11.
        assertEquals("Rosh on Sanhedrin 1:11:1", byCommentary["Pilpula Charifta on Sanhedrin 16:2"])
        // The Makkot control link Sefaria already gets right stays Sefaria's.
        assertFalse("Pilpula Charifta on Makkot 1:1" in byCommentary)
    }

    @Test
    fun `bava metzia rows stay within the chapter of the segment`() {
        val bavaMetzia = entries.filter { it.commentaryRef.startsWith("Pilpula Charifta on Bava Metzia ") }
        assertTrue(bavaMetzia.size > 300)
        for (entry in bavaMetzia) {
            val chapter = entry.commentaryRef.substringAfterLast(' ').substringBefore(':')
            val roshChapter = entry.baseRef.substringAfterLast(' ').substringBefore(':')
            assertEquals(chapter, roshChapter, entry.toString())
        }
    }

    @Test
    fun `rejects malformed rows`() {
        assertFailsWith<IllegalArgumentException> { SefariaPilpulaChariftaRoshLinks.parse(sequenceOf("a\tb")) }
        assertFailsWith<IllegalArgumentException> {
            SefariaPilpulaChariftaRoshLinks.parse(sequenceOf("Rashi on Shabbat 2a:1\tShabbat 2a:1\tאבג דהו"))
        }
        assertFailsWith<IllegalArgumentException> {
            SefariaPilpulaChariftaRoshLinks.parse(
                sequenceOf("Pilpula Charifta on Makkot 1:1\tRosh on Shevuot 1:1:1\tרמז לעדים זוממין"),
            )
        }
        assertFailsWith<IllegalArgumentException> {
            SefariaPilpulaChariftaRoshLinks.parse(
                sequenceOf("Pilpula Charifta on Makkot 1:1\tRosh on Makkot 1:1:1\tרמז לעדים זוממין."),
            )
        }
        assertFailsWith<IllegalArgumentException> {
            SefariaPilpulaChariftaRoshLinks.parse(
                sequenceOf(
                    "Pilpula Charifta on Makkot 1:1\tRosh on Makkot 1:1:1\tרמז לעדים",
                    "Pilpula Charifta on Makkot 1:1\tRosh on Makkot 1:1:2\tרמז לעדים",
                ),
            )
        }
    }

    @Test
    fun `drops every Bava Metzia row and only listed segments elsewhere`() {
        val drop = SefariaPilpulaChariftaRoshLinks::replacesSefariaRow
        // The row from the report, in both CSV orders, and one naming a missing segment.
        assertTrue(drop("Rosh on Bava Metzia 1:2:1", "Pilpula Charifta on Bava Metzia 2:1"))
        assertTrue(drop("Pilpula Charifta on Bava Metzia 2:1", "Rosh on Bava Metzia 1:2:1"))
        assertTrue(drop("Pilpula Charifta on Bava Metzia 11:1", "Rosh on Bava Metzia 1:11:1"))
        assertTrue(drop("Pilpula Charifta on Sanhedrin 16:2", "Rosh on Sanhedrin 3:4:2"))
        assertFalse(drop("Pilpula Charifta on Makkot 1:1", "Rosh on Makkot 1:1:2"))
        // Links to other books and to another tractate's Rosh are Sefaria's.
        assertFalse(drop("Pilpula Charifta on Bava Metzia 1:5", "Bava Metzia 2a:1"))
        assertFalse(drop("Pilpula Charifta on Bava Metzia 6:33", "Rosh on Bava Kamma 1:6:1"))
        assertFalse(drop("Rosh on Bava Metzia 1:2:1", "Bava Metzia 2a:1"))
    }

    @Test
    fun `dibbur is matched on visible text`() {
        val segment = "<b>  ה\"ג  </b> ואין להוציא ממנו בספק. כו'"
        assertTrue(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith(segment, "ואין להוציא ממנו"))
        assertFalse(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith(segment, "ממנו בספק"))
        assertTrue(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith("<b>אפ\"ה אמרינן</b> יחלוקו.", "אפה אמרינן יחלוקו"))
        val rosh = "תנו רבנן <small>(תוספתא בפרקין)</small> הוֹדָאַת בעל דין כמאה עדים דמי."
        assertTrue(SefariaPilpulaChariftaRoshLinks.baseQuotes(rosh, "תנו רבנן הודאת בעל דין"))
        assertFalse(SefariaPilpulaChariftaRoshLinks.baseQuotes(rosh, "רבנן הודאת בעל דינא"))
    }

    @Test
    fun `writes a link only while both texts still carry the dibbur`() = runBlocking {
        val rows = listOf(
            SefariaPilpulaChariftaRoshLinks.Entry(
                "Pilpula Charifta on Bava Metzia 1:7", "Rosh on Bava Metzia 1:2:1", "והלא אין מקחו בידו",
            ),
            SefariaPilpulaChariftaRoshLinks.Entry(
                "Pilpula Charifta on Bava Metzia 1:9", "Rosh on Bava Metzia 1:2:1", "ולכל הפחות תועיל",
            ),
            SefariaPilpulaChariftaRoshLinks.Entry(
                "Pilpula Charifta on Bava Metzia 1:10", "Rosh on Bava Metzia 1:2:1", "שיטול בלא שבועה",
            ),
            SefariaPilpulaChariftaRoshLinks.Entry(
                "Pilpula Charifta on Bava Metzia 9:9", "Rosh on Bava Metzia 1:2:1", "שיטול בלא שבועה",
            ),
        )
        val lines = mapOf(
            "Rosh on Bava Metzia 1:2:1" to (100L to "והלא אין מקחו בידו ולכל הפחות תועיל לו"),
            "Pilpula Charifta on Bava Metzia 1:7" to (200L to "<b>והלא אין מקחו בידו.</b> קושיא זו"),
            "Pilpula Charifta on Bava Metzia 1:9" to (201L to "<b>ולכל הפחות תועיל.</b> פירוש"),
            "Pilpula Charifta on Bava Metzia 1:10" to (202L to "<b>שיטול בלא שבועה.</b> פירוש"),
        )
        val refsByCanonical = lines.keys.mapIndexed { i, ref ->
            canonicalCitation(ref) to listOf(RefEntry(ref, ref, ref.substringBeforeLast(' '), i + 1))
        }.toMap()
        val lineKeyToId = lines.keys.mapIndexed { i, ref ->
            (ref.substringBeforeLast(' ') to i) to lines.getValue(ref).first
        }.toMap()
        val lineIdToBookId = lines.values.associate { (id, _) -> id to if (id < 200) 1L else 2L }
        val content = lines.values.associate { it }

        val resolved = SefariaPilpulaChariftaRoshLinks.resolve(rows, refsByCanonical, lineKeyToId, lineIdToBookId, logger)
        assertEquals(3, resolved.size) // 9:9 names no line
        val written = SefariaPilpulaChariftaRoshLinks.linksToWrite(resolved, { content[it] }, logger)
        // 1:10's dibbur is not in this Rosh paragraph.
        assertEquals(listOf(200L, 201L), written.map { it.commentaryLineId })
        assertTrue(written.all { it.baseLineId == 100L && it.baseBookId == 1L && it.commentaryBookId == 2L })
    }
}
