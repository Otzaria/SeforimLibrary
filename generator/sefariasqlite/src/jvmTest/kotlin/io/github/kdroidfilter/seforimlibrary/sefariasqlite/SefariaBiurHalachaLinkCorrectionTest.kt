package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SefariaBiurHalachaLinkCorrectionTest {
    private val comment = "Biur Halacha 62:3:2"
    private val wrong = "Shulchan Arukh, Orach Chayim 62:3"
    private val corrected = "Shulchan Arukh, Orach Chayim 62:4"

    @Test
    fun onlyTheSecondYatzaMovesInEitherCsvOrder() {
        val commentary = ConnectionType.COMMENTARY
        assertEquals(
            CorrectedSefariaLinkCitations(comment, corrected, discardCharLevelData2 = true),
            correctKnownSefariaLinkCitations(commentary, comment, wrong),
        )
        assertEquals(
            CorrectedSefariaLinkCitations(corrected, comment, discardCharLevelData1 = true),
            correctKnownSefariaLinkCitations(commentary, wrong, comment),
        )
        assertNull(correctKnownSefariaLinkCitations(commentary, "Biur Halacha 62:3:1", wrong))
        assertNull(correctKnownSefariaLinkCitations(commentary, comment, corrected))
        assertNull(correctKnownSefariaLinkCitations(commentary, comment, "Shulchan Arukh, Orach Chayim 185:5"))
        for (type in ConnectionType.values().filter { it != commentary }) {
            assertNull(correctKnownSefariaLinkCitations(type, comment, wrong))
            assertNull(correctKnownSefariaLinkCitations(type, wrong, comment))
        }
    }

    @Test
    fun missingRainInWinterMovesToSeifFiveWithoutRelocatingTheAdjacentComments() {
        val comment = "Biur Halacha 114:4:4"
        val wrong = "Shulchan Arukh, Orach Chayim 114:4"
        val corrected = "Shulchan Arukh, Orach Chayim 114:5"
        val commentary = ConnectionType.COMMENTARY
        assertEquals(
            CorrectedSefariaLinkCitations(comment, corrected, discardCharLevelData2 = true),
            correctKnownSefariaLinkCitations(commentary, comment, wrong),
        )
        assertEquals(
            CorrectedSefariaLinkCitations(corrected, comment, discardCharLevelData1 = true),
            correctKnownSefariaLinkCitations(commentary, wrong, comment),
        )
        assertNull(correctKnownSefariaLinkCitations(commentary, "Biur Halacha 114:4:3", wrong))
        assertNull(correctKnownSefariaLinkCitations(commentary, "Biur Halacha 114:5:1", corrected))
        assertNull(correctKnownSefariaLinkCitations(commentary, comment, corrected))
        for (type in ConnectionType.values().filter { it != commentary }) {
            assertNull(correctKnownSefariaLinkCitations(type, comment, wrong))
        }
    }

    @Test
    fun bothSegmentRefsMustBePresentUnambiguousAndInDifferentBooks() {
        val correction = assertNotNull(correctKnownSefariaLinkCitations(ConnectionType.COMMENTARY, comment, wrong))
        val ref = RefEntry(comment, "", "Biur Halacha", 10)
        val base = RefEntry(corrected, "", "Shulchan Arukh", 20)
        val commentKey = canonicalCitation(comment)
        val baseKey = canonicalCitation(corrected)
        val refs = mapOf(commentKey to listOf(ref), baseKey to listOf(base))
        assertTrue(correction.hasExactEndpoints(refs))
        assertFalse(correction.hasExactEndpoints(refs - commentKey))
        assertFalse(correction.hasExactEndpoints(refs - baseKey))
        assertFalse(correction.hasExactEndpoints(refs + (baseKey to listOf(base, base.copy(lineIndex = 21)))))
        assertFalse(correction.hasExactEndpoints(refs + (baseKey to listOf(base.copy(path = ref.path)))))
    }
}
