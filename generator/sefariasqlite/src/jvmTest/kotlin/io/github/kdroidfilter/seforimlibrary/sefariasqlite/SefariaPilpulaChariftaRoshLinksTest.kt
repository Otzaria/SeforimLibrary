package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.sefariasqlite.SefariaPilpulaChariftaRoshLinks.Entry
import io.github.kdroidfilter.seforimlibrary.sefariasqlite.SefariaPilpulaChariftaRoshLinks.Evidence
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

// Otzaria/otzaria#6170: Pilpula Charifta linked to the Rosh paragraph it comments on.
class SefariaPilpulaChariftaRoshLinksTest {
    private val logger = Logger.withTag("pilpula")
    private val entries = SefariaPilpulaChariftaRoshLinks.load(SefariaPilpulaChariftaRoshLinks::class.java.classLoader)
    private val byCommentary = entries.associateBy { it.commentaryRef }

    private fun target(ref: String) = byCommentary[ref]?.baseRef

    @Test
    fun `resource names the verified targets from the report`() {
        // Bava Metzia 1:5-1:10 explain Rosh 1:2 (the Tosefta), not the segments Sefaria numbered 2:x.
        for (segment in 5..10) assertEquals("Rosh on Bava Metzia 1:2:1", target("Pilpula Charifta on Bava Metzia 1:$segment"))
        assertEquals("Rosh on Bava Metzia 1:1:1", target("Pilpula Charifta on Bava Metzia 1:1"))
        // ת"ר stands for the Rosh's "תנו רבנן".
        val tannuRabanan = byCommentary.getValue("Pilpula Charifta on Bava Metzia 1:5")
        assertEquals("תר" to "תנו רבנן", tannuRabanan.opening to tannuRabanan.baseGuard)
        // Sefaria sends this one to Rosh Sanhedrin 3:4:2; it quotes "קרי ביה שמע" of 1:11.
        assertEquals("Rosh on Sanhedrin 1:11:1", target("Pilpula Charifta on Sanhedrin 16:2"))
        // Between two comments on Rosh Avodah Zarah 1:16, not Sefaria's 1:15:2.
        for (segment in listOf(3, 4, 7, 8)) {
            assertEquals("Rosh on Avodah Zarah 1:16:2", target("Pilpula Charifta on Avodah Zarah 15:$segment"))
        }
        // The Makkot control link Sefaria already gets right stays Sefaria's.
        assertFalse("Pilpula Charifta on Makkot 1:1" in byCommentary)
    }

    @Test
    fun `bava metzia rows stay within the perek and skip the hadran lines`() {
        val bavaMetzia = entries.filter { it.commentaryRef.startsWith("Pilpula Charifta on Bava Metzia ") }
        assertTrue(bavaMetzia.size > 550)
        for (entry in bavaMetzia) {
            val chapter = entry.commentaryRef.substringAfterLast(' ').substringBefore(':')
            assertEquals(chapter, entry.baseRef!!.substringAfterLast(' ').substringBefore(':'), entry.toString())
        }
        assertFalse("Pilpula Charifta on Bava Metzia 1:159" in byCommentary) // הדרן עלך פרק ראשון
        assertTrue(entries.none { it.opening?.startsWith("הדרן") == true })
    }

    @Test
    fun `rejects malformed rows`() {
        fun parse(vararg rows: String) = SefariaPilpulaChariftaRoshLinks.parse(rows.asSequence())
        val ok = "Pilpula Charifta on Makkot 1:1\tRosh on Makkot 1:1:1\tרמז לעדים\tרמז לעדים\tdibbur"
        assertEquals(1, parse("# note", "", ok).size)
        assertFailsWith<IllegalArgumentException> { parse("a\tb\tc") }
        assertFailsWith<IllegalArgumentException> { parse(ok.replace("dibbur", "guess")) }
        assertFailsWith<IllegalArgumentException> { parse(ok.replace("Pilpula Charifta on Makkot", "Rashi on Makkot")) }
        assertFailsWith<IllegalArgumentException> { parse(ok.replace("Rosh on Makkot", "Rosh on Shevuot")) }
        assertFailsWith<IllegalArgumentException> { parse(ok.replace("רמז לעדים\tdibbur", "רמז לעדים.\tdibbur")) }
        assertFailsWith<IllegalArgumentException> { parse(ok, ok.replace("1:1:1", "1:1:2")) }
        assertFailsWith<IllegalArgumentException> { parse("Pilpula Charifta on Makkot 1:1\tRosh on Makkot 1:1:1\t-\t-\tout-of-range") }
        val dropped = parse("Pilpula Charifta on Makkot 1:1\t-\t-\t-\tout-of-range").single()
        assertEquals(Evidence.OUT_OF_RANGE, dropped.evidence)
        assertNull(dropped.baseRef)
    }

    @Test
    fun `drops every Bava Metzia row and only listed segments elsewhere`() {
        val drop = SefariaPilpulaChariftaRoshLinks::replacesSefariaRow
        // The row from the report, in both CSV orders, and one naming a missing segment.
        assertTrue(drop("Rosh on Bava Metzia 1:2:1", "Pilpula Charifta on Bava Metzia 2:1"))
        assertTrue(drop("Pilpula Charifta on Bava Metzia 2:1", "Rosh on Bava Metzia 1:2:1"))
        assertTrue(drop("Pilpula Charifta on Bava Metzia 11:1", "Rosh on Bava Metzia 1:11:1"))
        assertTrue(drop("Pilpula Charifta on Sanhedrin 16:2", "Rosh on Sanhedrin 3:4:2"))
        // Unproven, and Sefaria's Rosh halakha lies outside the range of its proven neighbours.
        assertTrue(drop("Pilpula Charifta on Bava Batra 108:1", "Rosh on Bava Batra 3:29:1"))
        assertFalse(drop("Pilpula Charifta on Makkot 1:1", "Rosh on Makkot 1:1:2"))
        // Links to other books and to another tractate's Rosh are Sefaria's.
        assertFalse(drop("Pilpula Charifta on Bava Metzia 1:5", "Bava Metzia 2a:1"))
        assertFalse(drop("Pilpula Charifta on Bava Metzia 6:33", "Rosh on Bava Kamma 1:6:1"))
        assertFalse(drop("Rosh on Bava Metzia 1:2:1", "Bava Metzia 2a:1"))
    }

    @Test
    fun `opening and guard are matched on visible text`() {
        val segment = "<b>  ה\"ג  </b> ואין להוציא ממנו בספק. כו'"
        assertTrue(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith(segment, "ואין להוציא ממנו"))
        assertFalse(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith(segment, "ממנו בספק"))
        assertTrue(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith("<b>ת\"ר כו'.</b> תוספתא", "תר"))
        val rosh = "תנו רבנן <small>(תוספתא בפרקין)</small> הוֹדָאַת בעל דין כמאה עדים דמי."
        assertTrue(SefariaPilpulaChariftaRoshLinks.baseQuotes(rosh, "תנו רבנן הודאת בעל דין"))
        assertFalse(SefariaPilpulaChariftaRoshLinks.baseQuotes(rosh, "רבנן הודאת בעל דינא"))
    }

    private val sample = listOf(
        Entry("Pilpula Charifta on Bava Metzia 1:7", "Rosh on Bava Metzia 1:2:1", "והלא אין מקחו בידו", "והלא אין מקחו בידו", Evidence.DIBBUR),
        Entry("Pilpula Charifta on Bava Metzia 1:9", "Rosh on Bava Metzia 1:2:1", "ולכל הפחות", "תנו רבנן", Evidence.RANGE_HALAKHA),
        Entry("Pilpula Charifta on Bava Metzia 1:10", "Rosh on Bava Metzia 1:2:1", "שיטול בלא שבועה", "שיטול בלא שבועה", Evidence.DIBBUR),
        Entry("Pilpula Charifta on Bava Metzia 9:9", "Rosh on Bava Metzia 1:2:1", "שיטול בלא", "שיטול בלא", Evidence.DIBBUR),
        Entry("Pilpula Charifta on Bava Metzia 1:8", null, null, null, Evidence.OUT_OF_RANGE),
    )
    private val lines = mapOf(
        "Rosh on Bava Metzia 1:2:1" to (100L to "תנו רבנן והלא אין מקחו בידו ולכל הפחות תועיל לו"),
        "Pilpula Charifta on Bava Metzia 1:7" to (200L to "<b>והלא אין מקחו בידו.</b> קושיא זו"),
        "Pilpula Charifta on Bava Metzia 1:8" to (201L to "<b>נ\"ל.</b> פירוש"),
        "Pilpula Charifta on Bava Metzia 1:9" to (202L to "<b>ולכל הפחות תועיל.</b> פירוש"),
        "Pilpula Charifta on Bava Metzia 1:10" to (203L to "<b>שיטול בלא שבועה.</b> פירוש"),
    )
    private val refsByCanonical = lines.keys.mapIndexed { i, ref ->
        canonicalCitation(ref) to listOf(RefEntry(ref, ref, ref.substringBeforeLast(' '), i + 1))
    }.toMap()

    @Test
    fun `writes a link only while the segment opening and the Rosh guard still match`() = runBlocking {
        val lineKeyToId = lines.keys.mapIndexed { i, ref -> (ref.substringBeforeLast(' ') to i) to lines.getValue(ref).first }.toMap()
        val lineIdToBookId = lines.values.associate { (id, _) -> id to if (id < 200) 1L else 2L }
        val content = lines.values.associate { it }

        val resolved = SefariaPilpulaChariftaRoshLinks.resolve(sample, refsByCanonical, lineKeyToId, lineIdToBookId, logger)
        assertEquals(3, resolved.size) // 9:9 names no line; the dropped row writes nothing
        val written = SefariaPilpulaChariftaRoshLinks.linksToWrite(resolved, { content[it] }, logger)
        // 1:10's dibbur is not in this Rosh paragraph.
        assertEquals(listOf(200L, 202L), written.map { it.commentaryLineId })
        assertTrue(written.all { it.baseLineId == 100L && it.baseBookId == 1L && it.commentaryBookId == 2L })
    }

    @Test
    fun `fails the build when too few links of an imported tractate match`() {
        // 4 linking rows in an imported tractate: 4 written pass, 3 fall below 90%.
        SefariaPilpulaChariftaRoshLinks.requireMostWritten(4, refsByCanonical, sample)
        assertFailsWith<IllegalStateException> { SefariaPilpulaChariftaRoshLinks.requireMostWritten(3, refsByCanonical, sample) }
        // An import without the book owes nothing.
        SefariaPilpulaChariftaRoshLinks.requireMostWritten(0, emptyMap(), sample)
        // The bundled resource against an import of all its segments.
        val all = entries.associate { canonicalCitation(it.commentaryRef) to emptyList<RefEntry>() }
        assertFailsWith<IllegalStateException> { SefariaPilpulaChariftaRoshLinks.requireMostWritten(0, all) }
    }
}
