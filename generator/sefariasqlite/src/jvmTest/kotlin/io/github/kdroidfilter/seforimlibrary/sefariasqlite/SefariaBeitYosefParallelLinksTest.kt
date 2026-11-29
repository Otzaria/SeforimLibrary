package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class SefariaBeitYosefParallelLinksTest {
    private val parts = listOf("Orach Chayim", "Yoreh De'ah", "Even HaEzer", "Choshen Mishpat")

    private fun ref(title: String, address: String, path: String, line: Int) =
        RefEntry("$title, $address", "", path, line)

    private fun source(address: String, line: Int, path: String = "Beit Yosef") =
        ref("Beit Yosef", address, path, line)

    private fun target(part: String, address: String, line: Int, path: String = "Shulchan Arukh $part") =
        ref("Shulchan Arukh", "$part $address", path, line)

    private fun links(vararg refs: RefEntry) = beitYosefShulchanArukhSimanLinks(refs.toList().groupBy { it.path })

    @Test
    fun simanOneStaysWithinItsPartWithOneBeitYosefBookAndFourShulchanArukhBooks() {
        val refs = mutableListOf(source("Introduction 1", 1))
        parts.forEachIndexed { index, part ->
            refs += source("$part 1:1:1", 10 + index * 10)
            refs += source("$part 1:2:3", 12 + index * 10)
            refs += target(part, "1:1", 3)
            refs += target(part, "1:2", 5)
        }
        val actual = beitYosefShulchanArukhSimanLinks(refs.groupBy { it.path })
        assertEquals(4, actual.size)
        parts.forEachIndexed { index, part ->
            assertEquals("Beit Yosef, $part 1:1:1", actual[index].source.first.ref)
            assertEquals("Beit Yosef, $part 1:2:3", actual[index].source.last.ref)
            assertEquals("Shulchan Arukh, $part 1:1", actual[index].target.first.ref)
            assertEquals("Shulchan Arukh, $part 1:2", actual[index].target.last.ref)
        }
    }

    @Test
    fun reportedSiman676IncludesEveryParagraphAndSeifButStopsBeforeTheNextSiman() {
        val actual = links(
            source("Orach Chayim 676:1:1", 20),
            source("Orach Chayim 676:1:2", 21),
            source("Orach Chayim 676:2:1", 25),
            source("Orach Chayim 677:1:1", 28),
            target("Orach Chayim", "676:1", 10),
            target("Orach Chayim", "676:2", 12),
            target("Orach Chayim", "676:5", 15),
            target("Orach Chayim", "677:1", 18),
        )
        assertEquals(
            listOf(listOf(20, 25, 10, 15), listOf(28, 28, 18, 18)),
            actual.map { listOf(it.source.first.lineIndex, it.source.last.lineIndex, it.target.first.lineIndex, it.target.last.lineIndex) },
        )
    }

    @Test
    fun finalSimanNeedsNoFollowingHeadingAndMissingSimanimAreNotGuessed() {
        val actual = links(
            source("Orach Chayim 1:1:1", 2),
            source("Choshen Mishpat 426:1:1", 7),
            source("Choshen Mishpat 427:1:1", 9),
            source("Choshen Mishpat 427:2:1", 12),
            target("Orach Chayim", "10:1", 2),
            target("Yoreh De'ah", "1:1", 2),
            target("Choshen Mishpat", "427:1", 4),
        ).single()
        assertEquals("Beit Yosef, Choshen Mishpat 427:1:1", actual.source.first.ref)
        assertEquals(12, actual.source.last.lineIndex)
        assertEquals("Shulchan Arukh, Choshen Mishpat 427:1", actual.target.first.ref)
        assertEquals(actual.target.first, actual.target.last)
    }

    @Test
    fun emptyOrAbsentBooksProduceNoLinks() {
        assertTrue(beitYosefShulchanArukhSimanLinks(emptyMap()).isEmpty())
        assertTrue(links(source("Orach Chayim 1:1:1", 1)).isEmpty())
        assertTrue(links(target("Orach Chayim", "1:1", 1)).isEmpty())
    }

    @Test
    fun introductionsHeadingsForeignWorksAndInvalidAddressesAreNotSimanSegments() {
        val invalid = listOf(
            "Introduction 1", "Orach Chayim 1", "Orach Chayim 1:0:1",
            "Orach Chayim 0:1:1", "Orach Chayim -1:1:1", "Orach Chayim 1:1-2",
            "Orach Chayim 1:1:1 appendix", "Orach Chayim 2147483648:1:1",
            "Other Part 1:1:1",
        )
        for (address in invalid) {
            assertTrue(links(source(address, 1), target("Orach Chayim", "1:1", 1)).isEmpty(), address)
        }
        assertTrue(
            links(ref("Commentary on Beit Yosef", "Orach Chayim 1:1:1", "Other", 1), target("Orach Chayim", "1:1", 1)).isEmpty(),
        )
        assertTrue(
            links(source("Orach Chayim 1:1:1", 1), ref("Kitzur Shulchan Arukh", "Orach Chayim 1:1", "Other", 1)).isEmpty(),
        )
    }

    @Test
    fun normalizedStructuralRefsAndShuffledInputKeepPhysicalLineOrder() {
        val first = RefEntry("  BEIT YOSEF, Orach Chayim,  1:1:1  ", "", "by", 4)
        val last = source("Orach Chayim 1:2:1", 9, "by")
        val actual = links(last, first, target("Orach Chayim", "1:2", 8), target("Orach Chayim", "1:1", 3)).single()
        assertEquals(first, actual.source.first)
        assertEquals(last, actual.source.last)
        assertEquals(3, actual.target.first.lineIndex)
        assertEquals(8, actual.target.last.lineIndex)
    }

    @Test
    fun duplicateBookPathsAreAmbiguousOnEitherSide() {
        val sourceOne = source("Orach Chayim 1:1:1", 1)
        val targetOne = target("Orach Chayim", "1:1", 1)
        assertTrue(links(sourceOne, sourceOne.copy(path = "second Beit Yosef"), targetOne).isEmpty())
        assertTrue(links(sourceOne, targetOne, targetOne.copy(path = "second Shulchan Arukh")).isEmpty())
    }

    @Test
    fun repeatedDisjointSimanDoesNotCoverAnInterveningSimanOrUnknownNode() {
        for (intervening in listOf("Orach Chayim 2:1:1", "Orach Chayim, Appendix 1")) {
            assertTrue(
                links(
                    source("Orach Chayim 1:1:1", 1), source(intervening, 2),
                    source("Orach Chayim 1:2:1", 3), target("Orach Chayim", "1:1", 1),
                ).isEmpty(),
                intervening,
            )
        }
    }
}
