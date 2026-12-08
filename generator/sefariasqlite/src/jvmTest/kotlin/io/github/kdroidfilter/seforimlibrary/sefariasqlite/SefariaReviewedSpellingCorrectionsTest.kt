package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertSame
import kotlin.test.assertTrue

class SefariaReviewedSpellingCorrectionsTest {
    private val corrections = SefariaReviewedSpellingCorrections.corrections

    @Test
    fun everyEntryChangesOnlyTheReshOfOneName() {
        assertEquals(79, corrections.size)
        for (fix in corrections) {
            assertEquals(1, Regex("יהורה").findAll(fix.old).count(), fix.old)
            val diff = fix.old.indices.filter { fix.old[it] != fix.new[it] }
            assertEquals(1, diff.size, fix.old)
            assertEquals('ר', fix.old[diff.single()])
            assertEquals('ד', fix.new[diff.single()])
        }
        assertEquals(corrections.size, corrections.map { it.book to it.old to it.ref }.toSet().size)
    }

    @Test
    fun correctsTheReviewedSegmentAndKeepsLength() {
        val content = "<b>ר' יהורה אומר הבית הראשון הוא ביתו.</b> פי' הבית הראשון שבעיר"
        val corrected = apply(content, MAASROT, "$MAASROT 2:3:8")
        assertEquals(content.replace("ר' יהורה", "ר' יהודה"), corrected)
        assertEquals(content.length, corrected.length)
        assertEquals(countVisibleChars(content), countVisibleChars(corrected))
    }

    @Test
    fun matchesTheReadersDefaultNodeAddress() {
        val content = "ומה שפסק ר\"ח ז\"ל כר' יהורה ולא כרבי יוסי"
        val expected = content.replace("יהורה", "יהודה")
        val tur = "וכ\"כ הר\"ר יהורה ברצלוני שאם טוען"
        assertEquals(tur.replace("יהורה", "יהודה"), apply(tur, "Tur", "Tur, Choshen Mishpat,  75:20"))
        assertEquals(tur.replace("יהורה", "יהודה"), apply(tur, "Tur", "Tur, Choshen Mishpat 75:20"))
        assertEquals(expected, apply(content, "HaMaor HaGadol on Yevamot", "HaMaor HaGadol on Yevamot 10a:1"))
    }

    @Test
    fun doesNotGuessBookAddressOrAmbiguousPhrase() {
        val content = "<b>ר' יהורה אומר הבית הראשון הוא ביתו.</b>"
        assertSame(content, apply(content, MAASROT, null))
        assertSame(content, apply(content, MAASROT, "$MAASROT 2:3:7"))
        assertSame(content, apply(content, MAASROT, "$MAASROT 2:3:8-9"))
        assertSame(content, apply(content, "Melekhet Shelomoh on Mishnah Terumot", "$MAASROT 2:3:8"))
        val twice = "$content ר' יהורה אומר"
        assertSame(twice, apply(twice, MAASROT, "$MAASROT 2:3:8"))
        val other = "טומאת היולדת וטיהורה"
        assertSame(other, apply(other, MAASROT, "$MAASROT 2:3:8"))
    }

    @Test
    fun appliesSeveralFixesInOneSegmentAndIsIdempotent() {
        val ref = "Shita Mekubetzet on Bava Kamma 28b:11"
        val book = "Shita Mekubetzet on Bava Kamma"
        val content = "ורבי יהורה סבר דמכל מקום. אי נמי יש לומר דודאי לרבי יהורה נתקל לאו פושע"
        val corrected = apply(content, book, ref)
        assertEquals(content.replace("יהורה", "יהודה"), corrected)
        assertSame(corrected, apply(corrected, book, ref))
        assertTrue("יהורה" !in corrected)
    }

    private fun apply(content: String, book: String, ref: String?) =
        SefariaReviewedSpellingCorrections.apply(content, book, ref)

    private companion object {
        const val MAASROT = "Melekhet Shelomoh on Mishnah Maasrot"
    }
}
