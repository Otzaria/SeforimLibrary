package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

// Otzaria/otzaria#8042, Otzaria/otzaria-library#1560: blank rows from a comment on
// שולחן ערוך to other se'ifim of its siman are citations, not commentary.
class SefariaShulchanArukhSeifCitationTest {
    private val yorehDeahMeta = BookMeta(
        isBaseBook = true, categoryLevel = 0, priorityRank = 0, topCategoryEn = "Halakhah",
        enTitle = "Shulchan Arukh, Yoreh De'ah",
    )
    private val commentaryMeta = BookMeta(
        isBaseBook = false, categoryLevel = 2, priorityRank = null,
        dependence = Dependence.COMMENTARY, baseTextBookIds = setOf(BASE),
    )

    // From the 2026-12-17 export: Siftei Kohen 189:50:1 is typed on se'if 18 and
    // cites se'if 25 ("כדלקמן סכ"ה"), which the export ships as a blank row.
    private val homes = mapOf(
        "Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1" to setOf("Shulchan Arukh, Yoreh De'ah 189:18"),
        "Siftei Kohen on Shulchan Arukh, Yoreh De'ah 69:31:1" to setOf("Shulchan Arukh, Yoreh De'ah 69:6-8"),
    )

    private fun infer(
        comment: String,
        base: String,
        seifHomes: Map<String, Set<String>> = homes,
        baseMeta: BookMeta = yorehDeahMeta,
    ): ConnectionType? = inferBlankConnectionType(
        COMMENT, BASE, commentaryMeta, baseMeta, comment, base, seifHomes = seifHomes,
    )

    @Test
    fun citedSeifOutsideTheTypedHomeIsAReference() {
        assertEquals(ConnectionType.REFERENCE,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1", "Shulchan Arukh, Yoreh De'ah 189:25"))
        // Either CSV column order.
        assertEquals(ConnectionType.REFERENCE, inferBlankConnectionType(
            BASE, COMMENT, yorehDeahMeta, commentaryMeta,
            "Shulchan Arukh, Yoreh De'ah 189:25", "Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1",
            seifHomes = homes,
        ))
    }

    @Test
    fun theTypedHomeAndSeifimInsideAHomeRangeStayCommentary() {
        assertEquals(ConnectionType.COMMENTARY,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1", "Shulchan Arukh, Yoreh De'ah 189:18"))
        assertEquals(ConnectionType.COMMENTARY,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 69:31:1", "Shulchan Arukh, Yoreh De'ah 69:7"))
        assertEquals(ConnectionType.REFERENCE,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 69:31:1", "Shulchan Arukh, Yoreh De'ah 69:20"))
    }

    @Test
    fun aCommentWithoutTypedRowsKeepsItsBlankRows() {
        // Nothing independent says which se'if it is on, so the row is left as it was.
        assertEquals(ConnectionType.COMMENTARY,
            infer("Pitchei Teshuva on Shulchan Arukh, Yoreh De'ah 102:8", "Shulchan Arukh, Yoreh De'ah 102:4"))
        assertEquals(ConnectionType.COMMENTARY,
            infer("Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1", "Shulchan Arukh, Yoreh De'ah 189:25",
                seifHomes = emptyMap()))
    }

    @Test
    fun otherBasesAreNotTouched() {
        val turMeta = yorehDeahMeta.copy(enTitle = "Tur, Yoreh De'ah")
        assertEquals(ConnectionType.COMMENTARY, infer(
            "Siftei Kohen on Shulchan Arukh, Yoreh De'ah 189:50:1", "Shulchan Arukh, Yoreh De'ah 189:25",
            baseMeta = turMeta,
        ))
    }

    @Test
    fun onlyTheFourPartsAreShulchanArukhBases() {
        assertTrue(isShulchanArukhBaseText(yorehDeahMeta))
        assertTrue(isShulchanArukhBaseText(yorehDeahMeta.copy(enTitle = "Shulchan Arukh, Choshen Mishpat")))
        assertFalse(isShulchanArukhBaseText(yorehDeahMeta.copy(enTitle = "Shulchan Arukh HaRav")))
        assertFalse(isShulchanArukhBaseText(commentaryMeta.copy(enTitle = "Shulchan Arukh, Yoreh De'ah")))
        assertFalse(isShulchanArukhBaseText(null))
    }

    private companion object {
        const val COMMENT = 1L
        const val BASE = 2L
    }
}
