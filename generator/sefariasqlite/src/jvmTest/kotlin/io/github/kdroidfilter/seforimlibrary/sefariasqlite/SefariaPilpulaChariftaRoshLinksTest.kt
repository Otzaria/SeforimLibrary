package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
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
        // Same halakha, different paragraphs: the Rosh quotes the dibbur in just one of them.
        assertNull(target("Pilpula Charifta on Bava Metzia 4:34")) // neighbours span two paragraphs
        assertEquals("Rosh on Bava Metzia 5:34:2", target("Pilpula Charifta on Bava Metzia 5:38"))
        assertEquals("Rosh on Avodah Zarah 1:13:1", target("Pilpula Charifta on Avodah Zarah 13:1"))
        assertEquals("Rosh on Avodah Zarah 1:14:2", target("Pilpula Charifta on Avodah Zarah 14:1"))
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
        for (entry in bavaMetzia.filter { it.baseRef != null }) {
            val chapter = entry.commentaryRef.substringAfterLast(' ').substringBefore(':')
            assertEquals(chapter, entry.baseRef!!.substringAfterLast(' ').substringBefore(':'), entry.toString())
        }
        assertFalse("Pilpula Charifta on Bava Metzia 1:159" in byCommentary) // הדרן עלך פרק ראשון
        assertTrue(entries.none { it.opening?.startsWith("הדרן") == true })
    }

    @Test
    fun `rejects malformed rows`() {
        fun parse(vararg rows: String) = SefariaPilpulaChariftaRoshLinks.parse(rows.asSequence())
        val ok = "Pilpula Charifta on Makkot 1:1\tRosh on Makkot 1:1:1\tרמז לעדים\tרמז לעדים\tdibbur\t-"
        assertEquals(1, parse("# note", "", ok).size)
        assertFailsWith<IllegalArgumentException> { parse("a\tb\tc") }
        assertFailsWith<IllegalArgumentException> { parse(ok.replace("dibbur", "guess")) }
        assertFailsWith<IllegalArgumentException> { parse(ok.replace("Pilpula Charifta on Makkot", "Rashi on Makkot")) }
        assertFailsWith<IllegalArgumentException> { parse(ok.replace("Rosh on Makkot", "Rosh on Shevuot")) }
        assertFailsWith<IllegalArgumentException> { parse(ok.replace("רמז לעדים\tdibbur", "רמז לעדים.\tdibbur")) }
        assertFailsWith<IllegalArgumentException> { parse(ok, ok.replace("1:1:1", "1:1:2")) }
        assertFailsWith<IllegalArgumentException> { parse("Pilpula Charifta on Makkot 1:1\tRosh on Makkot 1:1:1\t-\t-\tout-of-range") }
        val dropped = parse("Pilpula Charifta on Makkot 1:1\t-\t-\t-\tout-of-range\t1:2:1").single()
        assertEquals(Evidence.OUT_OF_RANGE, dropped.evidence)
        assertNull(dropped.baseRef)
    }

    @Test
    fun `only the obsolete source pairs are retired`() {
        fun drop(c1: String, c2: String) = SefariaPilpulaChariftaRoshLinks.replacesSefariaRow(ConnectionType.COMMENTARY, c1, c2)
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
        assertFalse(SefariaPilpulaChariftaRoshLinks.replacesSefariaRow(
            ConnectionType.REFERENCE, "Pilpula Charifta on Bava Metzia 2:1", "Rosh on Bava Metzia 1:2:1",
        ))
        // Sefaria independently corrected a retired pair or contributed a previously unlisted segment.
        assertFalse(drop("Pilpula Charifta on Bava Metzia 1:5", "Rosh on Bava Metzia 1:2:1"))
        assertFalse(drop("Pilpula Charifta on Bava Metzia 99:9", "Rosh on Bava Metzia 1:1:1"))
        assertFailsWith<IllegalStateException> {
            drop("Pilpula Charifta on Avodah Zarah 13:1", "Rosh on Avodah Zarah 1:16:1")
        }
    }

    @Test
    fun `opening and guard are matched on visible text`() {
        val segment = "<b>  ה\"ג  </b> ואין להוציא ממנו בספק. כו'"
        assertTrue(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith(segment, "ואין להוציא ממנו"))
        assertFalse(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith(segment, "ממנו בספק"))
        assertTrue(SefariaPilpulaChariftaRoshLinks.commentaryOpensWith("<b>ת\"ר כו'.</b> תוספתא", "תר"))
        val rosh = "תנו רבנן <small>(תוספתא בפרקין)</small> הוֹדָאַת בעל דין כמאה עדים דמי."
        val paragraph = SefariaPilpulaChariftaRoshLinks.searchableParagraph(rosh)
        assertTrue(" תנו רבנן הודאת בעל דין " in paragraph)
        assertFalse(" רבנן הודאת בעל דינא " in paragraph)
    }

    private val sample = listOf(
        Entry("Pilpula Charifta on Bava Metzia 1:7", "Rosh on Bava Metzia 1:2:1", "והלא אין מקחו בידו", "והלא אין מקחו בידו", Evidence.DIBBUR),
        Entry("Pilpula Charifta on Bava Metzia 1:9", "Rosh on Bava Metzia 1:2:1", "ולכל הפחות", "תנו רבנן", Evidence.RANGE_PARAGRAPH),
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
        val reads = mutableMapOf<Long, Int>()
        val written = SefariaPilpulaChariftaRoshLinks.linksToWrite(resolved, {
            reads[it] = reads.getOrDefault(it, 0) + 1
            content[it]
        }, logger)
        assertEquals(1, reads[100L]) // three guards share one Rosh paragraph
        // 1:10's dibbur is not in this Rosh paragraph.
        assertEquals(listOf(200L, 202L), written.map { it.commentaryLineId })
        assertTrue(written.all { it.baseLineId == 100L && it.baseBookId == 1L && it.commentaryBookId == 2L })
    }

    private fun rows(tractate: String, count: Int) = (1..count).map {
        Entry("Pilpula Charifta on $tractate 1:$it", "Rosh on $tractate 1:1:1", "אבג", "אבג", Evidence.DIBBUR)
    }

    /** Resolves [rows] to fake lines and writes the first [written] of them. */
    private fun outcome(rows: List<Entry>, written: Int): Pair<List<DerivedCommentaryLink>, List<SefariaPilpulaChariftaRoshLinks.Resolved>> {
        val resolved = rows.mapIndexed { i, entry ->
            SefariaPilpulaChariftaRoshLinks.Resolved(entry, 2L, 1000L + i, i, 1L, 1L)
        }
        val links = resolved.take(written).map {
            DerivedCommentaryLink(DerivedLinkStage.CURATED, it.baseBookId, it.commentaryBookId, it.baseLineId, it.commentaryLineId, it.commentaryLineIndex)
        }
        return links to resolved
    }

    @Test
    fun `the threshold applies to each imported tractate on its own`() {
        val bavaMetzia = rows("Bava Metzia", 40)
        val makkot = rows("Makkot", 3)
        val imported = setOf("bava metzia", "makkot")
        // 40 of 43 overall would pass a pooled 90%, but Makkot lost all of its links.
        val (links, resolved) = outcome(bavaMetzia + makkot, 40)
        val error = assertFailsWith<IllegalStateException> {
            SefariaPilpulaChariftaRoshLinks.requireMostWritten(links, resolved, imported, bavaMetzia + makkot)
        }
        assertTrue("makkot 0 of 3" in error.message!!, error.message)
        assertFalse("bava metzia" in error.message!!, error.message)
        // 36 of 40 is exactly 90%; Makkot is not in this import.
        val (enough, resolvedBm) = outcome(bavaMetzia, 36)
        SefariaPilpulaChariftaRoshLinks.requireMostWritten(enough, resolvedBm, setOf("bava metzia"), bavaMetzia + makkot)
        val (tooFew, _) = outcome(bavaMetzia, 35)
        assertFailsWith<IllegalStateException> {
            SefariaPilpulaChariftaRoshLinks.requireMostWritten(tooFew, resolvedBm, setOf("bava metzia"), bavaMetzia + makkot)
        }
        // An import without any of the books owes nothing.
        SefariaPilpulaChariftaRoshLinks.requireMostWritten(emptyList(), emptyList(), emptySet(), bavaMetzia + makkot)
    }

    @Test
    fun `a tractate counts as imported by its book even when none of the listed refs exist`() {
        // Sefaria renumbered the book: only segments the resource does not name are in the import.
        val imported = SefariaPilpulaChariftaRoshLinks.importedTractates(
            sequenceOf("Pilpula Charifta on Bava Metzia", "Rosh on Makkot", "Pilpula Charifta on Makkotiyot")
        )
        assertEquals(setOf("bava metzia", "makkotiyot"), imported)
        val error = assertFailsWith<IllegalStateException> {
            SefariaPilpulaChariftaRoshLinks.requireMostWritten(
                emptyList(), emptyList(), imported,
            )
        }
        assertTrue("bava metzia 0 of " in error.message!!, error.message)
        assertFalse("makkot" in error.message!!, error.message)
    }

    @Test
    fun `the bundled resource owes links in every tractate`() {
        val all = setOf("avodah zarah", "bava batra", "bava metzia", "makkot", "sanhedrin", "shevuot")
        val error = assertFailsWith<IllegalStateException> {
            SefariaPilpulaChariftaRoshLinks.requireMostWritten(emptyList(), emptyList(), all)
        }
        for (tractate in all) assertTrue("$tractate 0 of " in error.message!!, error.message)
    }
}
