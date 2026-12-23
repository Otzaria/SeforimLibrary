package io.github.kdroidfilter.seforimlibrary.common.anchors

import org.junit.Test
import kotlin.test.assertEquals

/** Tiferet Yisrael's letters in Mishnah Ohalot 7:1–2 (Otzaria/otzaria#7989). */
class DibburMatcherOrderTest {
    private fun ends(line: String, vararg dibburim: String): List<String?> {
        val matches = DibburMatcher.matchInOrder(DibburMatcher.words(line), dibburim.map { DibburMatcher.tokens(it) })
        // The base text up to each anchor's point: where the printed letter stands.
        return matches.map { m -> m?.let { line.substring(0, it.visEnd).substringAfterLast(", ").substringAfterLast(". ") } }
    }

    @Test
    fun `a truncated word in full spelling matches the base's defective spelling`() {
        val line = "כל העליות שעל גבה, אפלו הן עשר, טמאות. היתה עליה אחת. סמך לה סכות, טמאות."
        assertEquals(
            listOf("כל העליות שעל גבה", "אפלו הן עשר", "טמאות", "היתה עליה אחת"),
            ends(line, "כל העליות שעל גבה", "אפי' הן עשר", "טמאות", "היתה עלייה אחת"),
        )
    }

    @Test
    fun `a truncated word in full spelling does not match a base word no longer than it`() {
        // `טמאי'` is `טמאים`, not `טמאה`; `שהי'` is `שהיה`, not `שהה`.
        assertEquals(listOf<String?>(null), ends("הכלים טמאה.", "הכלים טמאי'"))
        assertEquals(listOf<String?>(null), ends("אם שהה בה.", "אם שהי'"))
        assertEquals(listOf<String?>("הכלים טמאים"), ends("הכלים טמאים.", "הכלים טמאי'"))
    }

    @Test
    fun `a short spelling variant does not jump over the next comments quoted before it`() {
        val line = "כל שפועי אהלין, כאהלין. אהל שהוא שופע ויורד, וכלה עד כאצבע, טמאה באהל, כלים שתחת השפוע, טמאים."
        assertEquals(
            // באהלין (the base's כאהלין) must not take באהל: the next comments quote it and the words before it.
            listOf(null, "וכלה עד כאצבע", "טמאה באהל", "כלים שתחת השפוע"),
            ends(line, "באהלין", "וכלה עד כאצבע", "טומאה באהל", "כלים שתחת השיפוע"),
        )
    }

    @Test
    fun `a longer spelling variant keeps its place after earlier repetitions of the next comments`() {
        val line = "מקצת טמאה בבית ומקצתה כנגד ארבה, הבית טמא, וכנגד הטמאה טמא, דברי רבי מאיר. " +
            "רבי יהודה אומר, הבית טמא, כנגד הטמאה טהור. רבי יוסי אומר, אם יש בטמאה כדי שתחלק " +
            "ותטמא את הבית ותטמא כנגד הטמאה, טמא. ואם לאו, הבית טמא, כנגד הטמאה טהור:"
        val m = DibburMatcher.matchInOrder(
            DibburMatcher.words(line),
            listOf("מקצת טומאה בבית ומקצתה כנגד ארובה", "וכנגד הטומאה טמא", "ותטמא כנגד הטומאה", "טמא", "כנגד הטומאה טהור")
                .map { DibburMatcher.tokens(it) },
        )
        val yosi = line.indexOf("רבי יוסי")
        assertEquals(listOf(true, true, true, true, true), m.map { it != null })
        // R. Yossi's clause, not R. Yehuda's identical words before it.
        assertEquals(true, m.drop(2).all { it!!.visEnd > yosi })
    }
}
