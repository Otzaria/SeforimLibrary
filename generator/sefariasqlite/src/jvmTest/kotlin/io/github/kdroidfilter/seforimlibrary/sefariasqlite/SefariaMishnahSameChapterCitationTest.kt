package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import org.junit.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

// Otzaria/otzaria#6107: blank commentary→mishnah links inside one chapter.
class SefariaMishnahSameChapterCitationTest {
    private val mishnahMeta = BookMeta(
        isBaseBook = true, categoryLevel = 0, priorityRank = 0, topCategoryEn = "Mishnah",
    )
    private val tanakhMeta = mishnahMeta.copy(topCategoryEn = "Tanakh")
    private val commentaryMeta = BookMeta(
        isBaseBook = false, categoryLevel = 2, priorityRank = null,
        dependence = Dependence.COMMENTARY, baseTextBookIds = setOf(BASE),
    )

    private fun infer(
        comment: String,
        base: String,
        evidence: MishnahCommentaryEvidence,
        baseMeta: BookMeta = mishnahMeta,
    ): ConnectionType? = inferBlankConnectionType(
        COMMENT, BASE, commentaryMeta, baseMeta, comment, base, mishnahEvidence = evidence,
    )

    private val aligned = MishnahCommentaryEvidence(setOf(COMMENT to BASE), emptyMap())

    @Test
    fun alignedCommentaryCitingAnotherMishnahIsAReference() {
        // Tosafot Yom Tov on Sukkah 4:1 cites 4:9; Sheviit 1:2 says "עיין במשנה ה".
        assertEquals(ConnectionType.REFERENCE,
            infer("Tosafot Yom Tov on Mishnah Sukkah 4:1:1", "Mishnah Sukkah 4:9", aligned))
        assertEquals(ConnectionType.REFERENCE,
            infer("Tosafot Yom Tov on Mishnah Sheviit 1:2:1", "Mishnah Sheviit 1:5", aligned))
        assertEquals(ConnectionType.REFERENCE, inferBlankConnectionType(
            BASE, COMMENT, mishnahMeta, commentaryMeta,
            "Mishnah Sukkah 4:9", "Tosafot Yom Tov on Mishnah Sukkah 4:1:1", mishnahEvidence = aligned,
        ))
    }

    @Test
    fun alignedCommentaryOnItsOwnMishnahStaysCommentary() {
        assertEquals(ConnectionType.COMMENTARY,
            infer("Tosafot Yom Tov on Mishnah Sukkah 4:1:1", "Mishnah Sukkah 4:1", aligned))
    }

    @Test
    fun unalignedCommentaryWithoutTypedHomeStaysCommentary() {
        // Yachin and Boaz number their notes per chapter, so the number says nothing.
        assertEquals(ConnectionType.COMMENTARY,
            infer("Boaz on Mishnah Tahorot 10:10", "Mishnah Tahorot 10:7", MishnahCommentaryEvidence.EMPTY))
    }

    @Test
    fun typedHomeDecidesForPerChapterNumbering() {
        val evidence = MishnahCommentaryEvidence(emptySet(), mapOf(
            "Yachin on Mishnah Horayot 1:11:1" to setOf("Mishnah Horayot 1:1"),
            "Boaz on Mishnah Tahorot 6:2" to setOf("Mishnah Tahorot 6:1"),
        ))
        assertEquals(ConnectionType.REFERENCE,
            infer("Yachin on Mishnah Horayot 1:11:1", "Mishnah Horayot 1:4", evidence))
        assertEquals(ConnectionType.COMMENTARY,
            infer("Yachin on Mishnah Horayot 1:11:1", "Mishnah Horayot 1:1", evidence))
        // Boaz 6:2 genuinely expounds mishnah 6:1 although its own number is 2.
        assertEquals(ConnectionType.COMMENTARY,
            infer("Boaz on Mishnah Tahorot 6:2", "Mishnah Tahorot 6:1", evidence))
    }

    @Test
    fun rangesAndMultiMishnahHomesStayCommentary() {
        val evidence = MishnahCommentaryEvidence(setOf(COMMENT to BASE), mapOf(
            "Rambam on Mishnah Kelim 6:1:1" to setOf("Mishnah Kelim 6:1-3"),
            "Rambam on Mishnah Kelim 7:1:1" to setOf("Mishnah Kelim 7:1", "Mishnah Kelim 7:2"),
            "Rambam on Mishnah Kelim 8:8:1" to setOf("Mishnah Kelim 8:8-9:2"),
        ))
        assertEquals(ConnectionType.COMMENTARY, infer("Rambam on Mishnah Kelim 6:1:1", "Mishnah Kelim 6:3", evidence))
        assertEquals(ConnectionType.REFERENCE, infer("Rambam on Mishnah Kelim 6:1:1", "Mishnah Kelim 6:4", evidence))
        assertEquals(ConnectionType.COMMENTARY, infer("Rambam on Mishnah Kelim 7:1:1", "Mishnah Kelim 7:2", evidence))
        // A home of unknown shape (cross-chapter range) never demotes.
        assertEquals(ConnectionType.COMMENTARY, infer("Rambam on Mishnah Kelim 8:8:1", "Mishnah Kelim 8:3", evidence))
        // A ranged base side is not a single mishnah.
        assertEquals(ConnectionType.COMMENTARY,
            infer("Tosafot Yom Tov on Mishnah Kelim 6:1:1", "Mishnah Kelim 6:1-3", evidence))
        assertEquals(ConnectionType.COMMENTARY,
            infer("Tosafot Yom Tov on Mishnah Kelim 6:1-2:1", "Mishnah Kelim 6:4", evidence))
    }

    @Test
    fun rangedCommentaryDoesNotVoteOrLoseCoverageAcrossItsParagraphs() {
        val base = "Mishnah Kelim 6:4"
        for (address in listOf("6:1:1-2", "6:1:1-2:3", "6:1-2:1")) {
            val comment = "Rambam on Mishnah Kelim $address"
            val withHome = MishnahCommentaryEvidence(setOf(COMMENT to BASE),
                mapOf(comment to setOf("Mishnah Kelim 6:1")))
            assertEquals(null, dependantSegmentIndex(comment))
            assertEquals(ConnectionType.COMMENTARY, infer(comment, base, aligned))
            assertEquals(ConnectionType.COMMENTARY, infer(comment, base, withHome))
        }
    }

    @Test
    fun malformedAndOverflowingHomesDoNotDemoteLinksOrFailTheImport() {
        val comment = "Rambam on Mishnah Kelim 6:1:1"
        for (home in listOf("6:7-2", "6:1-9999999999", "9999999999:1", "6:9999999999")) {
            val evidence = MishnahCommentaryEvidence(setOf(COMMENT to BASE),
                mapOf(comment to setOf("Mishnah Kelim $home")))
            assertEquals(ConnectionType.COMMENTARY, infer(comment, "Mishnah Kelim 6:4", evidence))
        }
        assertEquals(ConnectionType.COMMENTARY, infer(comment, "Mishnah Kelim 6:9999999999", aligned))
    }

    @Test
    fun verifiedBoazReferenceSurvivesAnExportWithoutTypedHomes() {
        assertEquals(ConnectionType.REFERENCE, infer(
            "Boaz on Mishnah Tahorot 6:1", "Mishnah Tahorot 6:7", MishnahCommentaryEvidence.EMPTY,
        ))
    }

    @Test
    fun verifiedMultiMishnahCommentaryIsKept() {
        val evidence = MishnahCommentaryEvidence(setOf(COMMENT to BASE),
            mapOf("Rambam on Mishnah Sotah 3:4:1" to setOf("Mishnah Sotah 3:4")))
        assertEquals(ConnectionType.COMMENTARY, infer("Rambam on Mishnah Sotah 3:4:1", "Mishnah Sotah 3:5", evidence))
    }

    @Test
    fun homesInAnotherBookAndNonMishnahBasesAreIgnored() {
        val yachinOnly = MishnahCommentaryEvidence(emptySet(),
            mapOf("Boaz on Mishnah Tahorot 6:1" to setOf("Yachin on Mishnah Tahorot 6:1:1")))
        assertEquals(ConnectionType.COMMENTARY,
            infer("Boaz on Mishnah Tahorot 6:1", "Mishnah Tahorot 6:7", yachinOnly))
        val evidence = MishnahCommentaryEvidence(setOf(COMMENT to BASE),
            mapOf("Abarbanel on Jonah 1:1:9" to setOf("Jonah 1:1")))
        // Verse commentaries often span verses; the gate is Mishnah-only.
        assertEquals(ConnectionType.COMMENTARY,
            infer("Abarbanel on Jonah 1:1:9", "Jonah 1:2", evidence, baseMeta = tanakhMeta))
    }

    @Test
    fun alignmentNeedsEnoughTypedRowsAndAClearMajority() {
        assertTrue(isMishnahSegmentAligned(sameMishnahRows = 14_439, otherMishnahRows = 0))
        assertTrue(isMishnahSegmentAligned(sameMishnahRows = 129, otherMishnahRows = 1))
        // Boaz on Mishnah Niddah: two rows that happen to match their own number.
        assertFalse(isMishnahSegmentAligned(sameMishnahRows = 2, otherMishnahRows = 0))
        // Boaz / Yachin overall, Rambam on Nedarim (merges mishnayot).
        assertFalse(isMishnahSegmentAligned(sameMishnahRows = 293, otherMishnahRows = 1_126))
        assertFalse(isMishnahSegmentAligned(sameMishnahRows = 78, otherMishnahRows = 11))
    }

    private companion object {
        const val COMMENT = 20L
        const val BASE = 10L
    }
}
