package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateSnapshot
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateWriter
import io.github.kdroidfilter.seforimlibrary.common.ids.altTocChildPath
import io.github.kdroidfilter.seforimlibrary.core.models.AltTocEntry
import io.github.kdroidfilter.seforimlibrary.core.models.AltTocStructure
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.core.models.TocEntry
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class InheritChaptersParsingTest {

    @Test
    fun `daf headings in every amud notation`() {
        assertEquals(AmudSpan(26, 26), parseDafHeading("דף יג."))
        assertEquals(AmudSpan(27, 27), parseDafHeading("יג:"))
        assertEquals(AmudSpan(26, 26), parseDafHeading("דף יג ע\"א"))
        assertEquals(AmudSpan(27, 27), parseDafHeading("דף יג ע״ב"))
        assertEquals(AmudSpan(27, 27), parseDafHeading("דף יג עמוד ב"))
        assertEquals(AmudSpan(26, 27), parseDafHeading("דף יג"))
        assertEquals(AmudSpan(30, 30), parseDafHeading("﻿דף טו. - תוספת"))
        assertEquals(AmudSpan(44, 44), parseDafHeading("דף כ\"ב."))
    }

    @Test
    fun `a back-reference daf heading names its daf`() {
        assertEquals(AmudSpan(18, 18), parseDafHeading("(לעיל) דף ט."))
        assertEquals(AmudSpan(63, 63), parseDafHeading("[לקמן] דף לא:"))
        assertTrue(isCrossReferenceHeading("(לעיל) דף ט."))
        assertFalse(isCrossReferenceHeading("דף ט."))
        assertNull(parseDafHeading("(הגהה) דף ט."))
    }

    private val zevachim = listOf(
        BaseChapter("כל הזבחים", 1, 4), BaseChapter("כל הזבחים שקבלו דמן", 2, 31), BaseChapter("כל הפסולין", 3, 63),
    )

    @Test
    fun `closing and opening lines name their chapter`() {
        fun mark(text: String) = parseChapterMark(7, text, zevachim)
        assertEquals(ChapterMark(7, 0), mark("הדרן עלך כל הזבחים"))
        assertEquals(ChapterMark(7, 1), mark("<b>הדרן עלך כל הזבחים שקבלו דמן</b>"), "the longest name it starts with")
        assertEquals(ChapterMark(7, 2), mark("וכן עיקר: 0הדרן עלך פרק שלישי"), "a comment ending with the closing")
        assertEquals(ChapterMark(7, null), mark("סליק פירקא בס\"ד"))
        assertEquals(ChapterMark(7, 1), mark("סליקו להו כל הזבחים שקבלו דמן"))
        assertEquals(ChapterMark(7, 1, closes = false), mark("<b>פרק שני. כל הזבחים שקבלו דמן</b>"))
        assertEquals(ChapterMark(7, null, closes = false), mark("פרק הקומץ זוטא"))
        // Aramaic, not a closing: no name after "סליק להו", or negated, or in mid-argument.
        assertNull(mark("חושבנא הוא דלא סליק להו:"))
        assertNull(mark("עמרא וכיתנא לא סליק להו צבעא בהדי הדדי"))
        assertNull(mark("ואע\"ג דמן כמה דורות סליקו להו רבנן התרת חכם לשבועה, מלתא דמצוה שאני דלאו דבר הרשות הוא ולכן"))
        assertNull(mark("ובזה יש לומר רמז הדרן עלך שילוח הקן וסליקא מסכת חולין דהיינו מה שמסיים במשנה ומתחיל בברכות"))
        assertNull(mark("גרסינן בגמרא"))
    }

    @Test
    fun `other headings are not daf headings`() {
        for (text in listOf("הקדמה", "פרק ב", "דף הקדמה", "אמת ליעקב על ברכות", "דף יי.", "ע\"א")) {
            assertNull(parseDafHeading(text), text)
        }
    }

    @Test
    fun `base heRef gives the chapter start amud`() {
        assertEquals(26, parseHeRefAmud("ברכות, יג., טז"))
        assertEquals(35, parseHeRefAmud("ברכות, יז:, יב"))
        assertNull(parseHeRefAmud("ספרי במדבר, א, ב"))
        assertNull(parseHeRefAmud(null))
    }

    @Test
    fun `longest non-decreasing run drops strays on both sides`() {
        val values = listOf(5, 0, 0, 1, 0, 1, 2, 2, 0)
        assertEquals(listOf(1, 2, 3, 5, 6, 7), longestNonDecreasingRun(values))
    }

    @Test
    fun `title base takes the longest matching suffix`() {
        val bases = mapOf("ברכות" to 1L, "רש\"י על ברכות" to 2L, "חולין" to 3L)
        assertEquals(1L, titleChaptersBase("מאירי על ברכות", bases))
        assertEquals(2L, titleChaptersBase("מהרש\"א על רש\"י על ברכות", bases))
        assertEquals(3L, titleChaptersBase("קרן אורה על מסכת חולין", bases))
        assertNull(titleChaptersBase("משנה ברכות", bases))
    }

    /** Bases 1 (ברכות) and 2 (רי"ף ברכות) share chapters; 3 (תוספות על ב"ב) and 4 (רשב"ם) share others. */
    private val groups = mapOf(1L to "B", 2L to "B", 3L to "BB", 4L to "BB")
    private val baseOf = mapOf(1L to 1L, 2L to 2L, 3L to 3L, 4L to 4L)
    private val baseIds = groups.keys

    private fun choose(
        title: Long?,
        declared: List<Long>,
        links: Map<Long, Int>,
        groupOf: Map<Long, String> = groups,
        baseOfSource: Map<Long, Long> = baseOf,
    ) = chooseChaptersBase(title, declared, links, groupOf, baseOfSource, baseIds)

    @Test
    fun `base choice follows the data before the title`() {
        // Links point at the declared Rif base, not the tractate the title names.
        assertEquals(ChaptersBaseChoice(2L, ChaptersBaseRule.LINKS, setOf(1L, 2L)), choose(1L, listOf(2L), mapOf(2L to 348, 1L to 3)))
        // Links only to a non-Chapters book (Yerushalmi): the title is wrong.
        assertNull(choose(1L, listOf(9L), mapOf(9L to 10)))
        // A minority share is not enough.
        assertNull(choose(1L, emptyList(), mapOf(9L to 1500, 1L to 80)))
        // A declared base that the links contradict.
        assertNull(choose(1L, listOf(9L), mapOf(1L to 80)))
        assertEquals(ChaptersBaseChoice(1L, ChaptersBaseRule.LINKS, setOf(1L)), choose(1L, emptyList(), mapOf(8L to 3400, 1L to 3100)))
        assertEquals(ChaptersBaseChoice(2L, ChaptersBaseRule.DECLARED), choose(null, listOf(2L), emptyMap()))
        assertNull(choose(1L, listOf(9L), emptyMap()))
        assertEquals(ChaptersBaseChoice(1L, ChaptersBaseRule.TITLE), choose(1L, emptyList(), emptyMap()))
    }

    @Test
    fun `a tie between bases with the same chapters is resolved`() {
        // 7 links from Tosafot, 7 from Rashbam on the same tractate: one group, lowest id wins.
        assertEquals(ChaptersBaseChoice(3L, ChaptersBaseRule.LINKS, setOf(3L, 4L)), choose(null, emptyList(), mapOf(3L to 7, 4L to 7)))
        assertEquals(4L, choose(4L, emptyList(), mapOf(3L to 7, 4L to 7))?.baseId, "the title's base breaks the tie")
        // Different chapter lists still tie out.
        assertNull(choose(null, emptyList(), mapOf(1L to 7, 3L to 7)))
    }

    @Test
    fun `credited commentary links count for their base`() {
        // 37 links from a commentary (20) the first pass gave Rif chapters, 1 from the Rif.
        val links = mapOf(20L to 37, 2L to 1)
        assertNull(choose(2L, listOf(2L, 20L), links), "first pass: 1 of 38 links")
        val credited = choose(2L, listOf(2L, 20L), links, groups + (20L to "B"), baseOf + (20L to 2L))
        assertEquals(ChaptersBaseChoice(2L, ChaptersBaseRule.LINKS, setOf(2L, 20L)), credited)
    }

    /** The daf partition of [layoutChapters] without pagination. */
    private fun buildDafChildren(anchors: List<ChapterAnchor>, headings: List<ChaptersHeading>) =
        layoutChapters(chapters, anchors, headings)!!.dafs

    @Test
    fun `daf children fall in their chapter by line`() {
        val anchors = listOf(ChapterAnchor(chapters[0], 1, 0), ChapterAnchor(chapters[1], 6, 1))
        val headings = listOf(
            ChaptersHeading(0, "ספר", id = 1),
            ChaptersHeading(1, "דף ב.", id = 2, parentId = 1),
            ChaptersHeading(2, "הגהות", id = 3, parentId = 2),
            ChaptersHeading(4, "דף ג.", id = 4, parentId = 1),
            ChaptersHeading(5, "חדושים", id = 5, parentId = 4),
            ChaptersHeading(7, "חדושים", id = 6, parentId = 4),
            ChaptersHeading(8, "דף ג:", id = 7, parentId = 1),
            ChaptersHeading(9, "סיום", id = 8, parentId = 1),
        )
        val dafs = buildDafChildren(anchors, headings)
        assertEquals(
            listOf(
                listOf(DafNode("דף ב.", 1, listOf(DafNode("הגהות", 2))), DafNode("דף ג.", 4, listOf(DafNode("חדושים", 5)))),
                // "דף ג." opens above the chapter-2 anchor, so it and its in-range heading stay in chapter 1.
                listOf(DafNode("חדושים", 7), DafNode("דף ג:", 8)),
            ),
            dafs,
        )
    }

    @Test
    fun `daf headings above the base's first chapter open it`() {
        // Book-title heading, then dafs; the first linked line comes after "דף לח.".
        val anchors = listOf(ChapterAnchor(chapters[0], 3, 0), ChapterAnchor(chapters[1], 6, 1))
        val headings = listOf(
            ChaptersHeading(0, "קרן לדוד על סוכה", id = 1),
            ChaptersHeading(1, "דף לח.", id = 2, parentId = 1),
            ChaptersHeading(4, "דף לט.", id = 3, parentId = 1),
            ChaptersHeading(7, "דף מ.", id = 4, parentId = 1),
        )
        val layout = layoutChapters(chapters, anchors, headings)!!
        assertEquals(listOf(1L, 6L), layout.anchors.map { it.lineIndex }, "the anchor is never below its first daf")
        assertEquals(listOf(listOf(DafNode("דף לח.", 1), DafNode("דף לט.", 4)), listOf(DafNode("דף מ.", 7))), layout.dafs)
    }

    @Test
    fun `without pagination dafs above a later first chapter leave the book unstructured`() {
        // הגהות הב"ח על רי"ף מכות: "דף א." above "אלו הן הלוקין", the Rif's third chapter.
        val anchors = listOf(ChapterAnchor(chapters[2], 5, 2))
        val headings = listOf(ChaptersHeading(0, "הגהות", id = 1), ChaptersHeading(2, "דף א.", id = 2, parentId = 1), ChaptersHeading(4, "דף ד:", id = 3, parentId = 1))
        assertNull(layoutChapters(chapters, anchors, headings))
        // Nothing above it: nothing to place.
        assertEquals(listOf(listOf(DafNode("דף ד:", 4))), layoutChapters(chapters, listOf(ChapterAnchor(chapters[2], 4, 2)), headings.drop(2))!!.dafs)
    }

    @Test
    fun `nested amud survives a chapter boundary with its complete subtree exactly once`() {
        val anchors = listOf(ChapterAnchor(chapters[0], 1, 0), ChapterAnchor(chapters[1], 10, 1))
        val headings = listOf(
            ChaptersHeading(1, "דף יג", 1),
            ChaptersHeading(2, "יג.", 2, 1),
            ChaptersHeading(3, "ביאור א", 3, 2),
            ChaptersHeading(9, "קבוצה", 4, 1),
            ChaptersHeading(10, "יג:", 5, 4),
            ChaptersHeading(11, "ביאור ב", 6, 5),
            ChaptersHeading(12, "הערה", 7, 6),
            ChaptersHeading(13, "יד.", 8, 5),
        )
        assertEquals(
            listOf(
                listOf(DafNode("דף יג", 1, listOf(DafNode("יג.", 2, listOf(DafNode("ביאור א", 3))), DafNode("קבוצה", 9)))),
                listOf(DafNode("יג:", 10, listOf(DafNode("ביאור ב", 11, listOf(DafNode("הערה", 12))), DafNode("יד.", 13)))),
            ),
            buildDafChildren(anchors, headings),
        )
    }

    @Test
    fun `crossing non-daf descendants are promoted with all their children`() {
        val anchors = listOf(ChapterAnchor(chapters[0], 1, 0), ChapterAnchor(chapters[1], 5, 1), ChapterAnchor(chapters[2], 9, 2))
        val headings = listOf(
            ChaptersHeading(1, "דף יג", 1),
            ChaptersHeading(3, "ביאור", 2, 1),
            ChaptersHeading(5, "הערה", 3, 2),
            ChaptersHeading(6, "תוספת", 4, 3),
            ChaptersHeading(9, "סיום", 5, 4),
        )
        assertEquals(listOf(
            listOf(DafNode("דף יג", 1, listOf(DafNode("ביאור", 3)))),
            listOf(DafNode("הערה", 5, listOf(DafNode("תוספת", 6)))),
            listOf(DafNode("סיום", 9)),
        ), buildDafChildren(anchors, headings))
    }

    @Test
    fun `cyclic source headings are retained once without looping`() {
        val anchors = listOf(ChapterAnchor(chapters[0], 1, 0))
        assertEquals(listOf(listOf(DafNode("דף יג", 1, listOf(DafNode("יג.", 1))))), buildDafChildren(anchors, listOf(ChaptersHeading(1, "דף יג", 1, 2), ChaptersHeading(1, "יג.", 2, 1))))
    }

    @Test
    fun `chapter names do not establish pagination and a sparse donor is never used`() {
        val bavli = ChaptersBase(1, "ברכות", chapters, isBaseBook = true)
        val rif = ChaptersBase(2, "רי״ף ברכות", chapters.mapIndexed { i, c -> c.copy(amud = listOf(2, 14, 20)[i]) })
        val sparse = ChaptersBase(3, "פירוש על ברכות", chapters.mapIndexed { i, c -> c.copy(amud = listOf(5, 7, 10)[i]) })
        val bases = mapOf(1L to bavli, 2L to rif, 3L to sparse)
        assertEquals(bavli, chooseDafBoundaryBase(1, emptyList(), rif, bases))
        assertEquals(bavli, chooseDafBoundaryBase(1, listOf(1), sparse, bases))
        assertNull(chooseDafBoundaryBase(2, listOf(1), rif, bases), "do not follow Rif's declared tractate")
        assertNull(chooseDafBoundaryBase(3, listOf(1), sparse, bases), "title names a sparse commentary")
        assertNull(chooseDafBoundaryBase(1, listOf(1, 2), rif, bases), "explicit pagination conflicts")
        assertNull(chooseDafBoundaryBase(null, listOf(3), sparse, bases))
        assertNull(chooseDafBoundaryBase(null, listOf(1, 9), sparse, bases), "unknown declared base")
    }

    @Test
    fun `canonical donor places Bavli chapters despite a Rif link base`() {
        val bavli = chapters.mapIndexed { i, c -> c.copy(amud = listOf(4, 26, 35)[i]) }
        val rif = chapters.mapIndexed { i, c -> c.copy(amud = listOf(2, 14, 20)[i]) }
        val headings = listOf(ChaptersHeading(10, "דף ב."), ChaptersHeading(20, "דף ז."), ChaptersHeading(30, "דף י."), ChaptersHeading(40, "דף יג."), ChaptersHeading(50, "דף יז:"))
        assertEquals(listOf(10L, 40L, 50L), computeChapterAnchors(rif, (0L..55L).toList(), headings, mapOf(11L to 0), bavli).map { it.lineIndex })
        assertEquals(listOf(12L), computeChapterAnchors(rif, (0L..55L).toList(), headings, mapOf(12L to 0)).map { it.lineIndex }, "without pagination evidence neither fallback nor snap-back is allowed")
        // No line stands between "דף ב." and the first linked line: the heading opens that material.
        assertEquals(listOf(10L), computeChapterAnchors(rif, (0L..55L).toList(), headings, mapOf(11L to 0)).map { it.lineIndex })
    }

    @Test
    fun `link evidence vetoes title pagination before both fallback and snap-back`() {
        val bavli = chapters.mapIndexed { i, c -> c.copy(amud = listOf(4, 26, 35)[i]) }
        val headings = listOf(ChaptersHeading(10, "דף ב."), ChaptersHeading(20, "דף ז."), ChaptersHeading(30, "דף יג."), ChaptersHeading(40, "דף יז:"))
        assertEquals(listOf(12L, 22L), computeChapterAnchors(bavli, (0L..45L).toList(), headings, mapOf(12L to 0, 22L to 1), bavli).map { it.lineIndex })
        // A daf heading right above a chapter's first linked line opens it with or without pagination.
        assertEquals(listOf(10L, 20L), computeChapterAnchors(bavli, (0L..45L).toList(), headings, mapOf(11L to 0, 21L to 1), bavli).map { it.lineIndex })
    }

    @Test
    fun `a numbered perek heading must sit in that chapter`() {
        val anchors = listOf(ChapterAnchor(chapters[1], 10, 1), ChapterAnchor(chapters[2], 14, 2))
        // "פרק ב" inside chapter 2: consistent; a lone title-like "פרק" name is ignored.
        assertTrue(perekHeadingsAgree(anchors, listOf(ChaptersHeading(10, "פרק ב"), ChaptersHeading(2, "פרק מאימתי"))))
        // Rosh on Yoma: "פרק ח" (here "פרק ג") on a line the structure gives to chapter 2.
        assertFalse(perekHeadingsAgree(anchors, listOf(ChaptersHeading(10, "פרק ג"))))
        // Above the first anchor nothing covers the heading.
        assertTrue(perekHeadingsAgree(anchors, listOf(ChaptersHeading(1, "פרק א"))))
    }

    @Test
    fun `chapter names in the main TOC mark it as already naming chapters`() {
        assertTrue(hasOwnChapterHeadings(listOf(ChaptersHeading(0, "מאימתי קורין"), ChaptersHeading(9, "היה קורא בתורה")), chapters))
        assertTrue(hasOwnChapterHeadings(listOf(ChaptersHeading(0, "פרק א"), ChaptersHeading(9, "פרק ב")), chapters))
        assertFalse(hasOwnChapterHeadings(listOf(ChaptersHeading(0, "דף ב."), ChaptersHeading(9, "ד\"ה מאימתי")), chapters))
    }

    private val chapters = listOf(
        BaseChapter("מאימתי", lineIndex = 2, amud = 4),
        BaseChapter("היה קורא", lineIndex = 8, amud = 6),
        BaseChapter("מי שמתו", lineIndex = 12, amud = 8),
    )

    /** Commentary line → base line, as chapter numbers. */
    private fun byChapter(baseLineByLine: Map<Long, Long>) =
        baseLineByLine.mapValues { chapterOfBaseLine(chapters, it.value) }

    @Test
    fun `link anchors snap to daf headings and ignore stray back-links`() {
        val headings = listOf(
            ChaptersHeading(1, "דף ב."),
            ChaptersHeading(4, "דף ג."),
            ChaptersHeading(10, "דף ד."),
        )
        val links = mapOf(2L to 2L, 3L to 3L, 5L to 7L, 6L to 8L, 8L to 3L, 9L to 10L, 11L to 12L, 12L to 13L)
        val anchors = computeChapterAnchors(chapters, (0L..12L).toList(), headings, byChapter(links), dafChapters = chapters)
        assertEquals(listOf("מאימתי" to 1L, "היה קורא" to 6L, "מי שמתו" to 10L), anchors.map { it.chapter.text to it.lineIndex })
    }

    @Test
    fun `link anchors climb non-daf heading lines and drop chapters without material`() {
        val headings = listOf(ChaptersHeading(3, "ד\"ה מאימתי"), ChaptersHeading(4, "בא"))
        val links = mapOf(5L to 2L, 6L to 13L)
        val anchors = computeChapterAnchors(chapters, (0L..6L).toList(), headings, byChapter(links), dafChapters = chapters)
        assertEquals(listOf("מאימתי" to 3L, "מי שמתו" to 6L), anchors.map { it.chapter.text to it.lineIndex })
    }

    @Test
    fun `full daf headings beat sparse links`() {
        val headings = listOf(ChaptersHeading(1, "דף ב."), ChaptersHeading(4, "דף ג."), ChaptersHeading(10, "דף ד."))
        val anchors = computeChapterAnchors(chapters, (0L..12L).toList(), headings, byChapter(mapOf(2L to 2L)), dafChapters = chapters)
        assertEquals(listOf("מאימתי" to 1L, "היה קורא" to 4L, "מי שמתו" to 10L), anchors.map { it.chapter.text to it.lineIndex })
    }

    @Test
    fun `daf fallback anchors a mid-amud chapter at its amud heading`() {
        val headings = listOf(
            ChaptersHeading(0, "אמת ליעקב על ברכות"),
            ChaptersHeading(1, "דף ב ע\"ב"),
            ChaptersHeading(3, "דף ג עמוד א"),
            ChaptersHeading(5, "דף ג:"),
        )
        val anchors = computeChapterAnchors(chapters, (0L..6L).toList(), headings, emptyMap(), dafChapters = chapters)
        // Chapter 3 (4a) is past the commentary's last heading: partial coverage.
        assertEquals(listOf("מאימתי" to 1L, "היה קורא" to 3L), anchors.map { it.chapter.text to it.lineIndex })
    }

    @Test
    fun `daf fallback skips a chapter the commentary does not reach`() {
        val headings = listOf(ChaptersHeading(1, "דף ב."), ChaptersHeading(2, "דף ד."), ChaptersHeading(3, "דף ה"))
        val anchors = computeChapterAnchors(chapters, (0L..4L).toList(), headings, emptyMap(), dafChapters = chapters)
        assertEquals(listOf("מאימתי" to 1L, "מי שמתו" to 2L), anchors.map { it.chapter.text to it.lineIndex })
    }

    /** רי"ף שבת: יציאות השבת (1a), במה מדליקין (8b), כירה (15b). */
    private val rifShabbat = listOf(
        BaseChapter("יציאות השבת", lineIndex = 3, amud = 2),
        BaseChapter("במה מדליקין", lineIndex = 132, amud = 17),
        BaseChapter("כירה", lineIndex = 260, amud = 31),
    )

    @Test
    fun `links from the base prove its pagination only when they land on the heading's amud`() {
        val headings = listOf(ChaptersHeading(2, "דף ד."), ChaptersHeading(8, "דף י."), ChaptersHeading(12, "דף טו."))
        assertTrue(linksProvePagination(headings, mapOf(9L to listOf(20), 13L to listOf(30))))
        assertFalse(linksProvePagination(headings, mapOf(9L to listOf(20))), "one link is not proof")
        // A commentary headed by Bavli pages that links to the Rif.
        assertFalse(linksProvePagination(headings, mapOf(9L to listOf(20), 13L to listOf(30), 14L to listOf(17))))
        assertFalse(linksProvePagination(emptyList(), mapOf(9L to listOf(20), 13L to listOf(30))))
    }

    @Test
    fun `Rif pagination places the chapter links miss and the dafs in each gap`() {
        // חידושי אנשי שם על שבת: the Rif links start at "דף יא." in במה מדליקין; the
        // dafs above it are יציאות השבת's, which only the Ran's links touch.
        val headings = listOf(
            ChaptersHeading(0, "חידושי אנשי שם על שבת", id = 1),
            ChaptersHeading(2, "דף ד.", id = 2, parentId = 1),
            ChaptersHeading(4, "דף ד:", id = 3, parentId = 1),
            ChaptersHeading(6, "דף ז:", id = 4, parentId = 1),
            ChaptersHeading(8, "דף י.", id = 5, parentId = 1),
            ChaptersHeading(10, "דף יא.", id = 6, parentId = 1),
            ChaptersHeading(12, "דף טו.", id = 7, parentId = 1),
            ChaptersHeading(14, "דף יח.", id = 8, parentId = 1),
            ChaptersHeading(16, "דף יט.", id = 9, parentId = 1),
            ChaptersHeading(18, "דף כא.", id = 10, parentId = 1),
        )
        val links = mapOf(11L to 1, 13L to 1, 19L to 2)
        val lines = (0L..20L).toList()
        // Before: במה מדליקין at its first linked line, with the dafs of יציאות השבת under it.
        val unproven = computeChapterAnchors(rifShabbat, lines, headings, links)
        assertEquals(listOf(1 to 10L, 2 to 18L), unproven.map { it.index to it.lineIndex })
        assertNull(layoutChapters(rifShabbat, unproven, headings), "nothing tells which chapter ד. is in")

        val anchors = computeChapterAnchors(rifShabbat, lines, headings, links, linkPagination = rifShabbat)
        assertEquals(listOf(0 to 2L, 1 to 8L, 2 to 14L), anchors.map { it.index to it.lineIndex })
        val layout = layoutChapters(rifShabbat, anchors, headings, rifShabbat)!!
        assertEquals(anchors, layout.anchors)
        assertEquals(
            listOf(listOf("דף ד.", "דף ד:", "דף ז:"), listOf("דף י.", "דף יא.", "דף טו."), listOf("דף יח.", "דף יט.", "דף כא.")),
            layout.dafs.map { dafs -> dafs.map { it.text } },
        )
    }

    @Test
    fun `a daf heading right above a chapter's first linked line opens it without pagination`() {
        // הגהות הב"ח על רי"ף שבת: "דף ט." at 111, the Rif's במה מדליקין from 112; "דף ח:" keeps
        // יציאות השבת's line 109. "דף א." at 2 opens the book's first chapter.
        val headings = listOf(ChaptersHeading(2, "דף א."), ChaptersHeading(108, "דף ח:"), ChaptersHeading(111, "דף ט."))
        val anchors = computeChapterAnchors(rifShabbat, (0L..115L).toList(), headings, mapOf(3L to 0, 109L to 0, 112L to 1))
        assertEquals(listOf(0 to 2L, 1 to 111L), anchors.map { it.index to it.lineIndex })
        assertEquals(
            listOf(listOf("דף א.", "דף ח:"), listOf("דף ט.")),
            layoutChapters(rifShabbat, anchors, headings)!!.dafs.map { dafs -> dafs.map { it.text } },
        )
    }

    @Test
    fun `a chapter does not open above the previous chapter's closing line`() {
        // ר"ן על חולין: "דף לו:" (1316), the end of גיד הנשה and "הדרן עלך גיד הנשה" (1319),
        // then כל הבשר's first Rif-linked line (1320). Rif pagination, proved by the links.
        val headings = listOf(ChaptersHeading(1, "דף א."), ChaptersHeading(6, "דף ח:"), ChaptersHeading(10, "דף ט."))
        val links = mapOf(2L to 0, 4L to 0, 9L to 1, 11L to 1)
        val lines = (0L..12L).toList()
        val closing = listOf(ChapterMark(8, 0))
        val anchors = computeChapterAnchors(rifShabbat, lines, headings, links, linkPagination = rifShabbat, marks = closing)
        assertEquals(listOf(0 to 1L, 1 to 9L), anchors.map { it.index to it.lineIndex })
        assertEquals(
            listOf(listOf("דף א.", "דף ח:"), listOf("דף ט.")),
            layoutChapters(rifShabbat, anchors, headings, rifShabbat, closing)!!.dafs.map { dafs -> dafs.map { it.text } },
        )
        // An unnamed closing ("סליק פירקא") closes the chapter before too.
        assertEquals(
            listOf(0 to 1L, 1 to 9L),
            computeChapterAnchors(rifShabbat, lines, headings, links, linkPagination = rifShabbat, marks = listOf(ChapterMark(8, null)))
                .map { it.index to it.lineIndex },
        )
        // A closing that names this chapter or a later one is out of place: the heading opens it.
        assertEquals(
            listOf(0 to 1L, 1 to 6L),
            computeChapterAnchors(rifShabbat, lines, headings, links, linkPagination = rifShabbat, marks = listOf(ChapterMark(8, 1)))
                .map { it.index to it.lineIndex },
        )
        // A gloss book marks no closing: the chapter's first amud heading opens it.
        assertEquals(
            listOf(0 to 1L, 1 to 6L),
            computeChapterAnchors(rifShabbat, lines, headings, links, linkPagination = rifShabbat).map { it.index to it.lineIndex },
        )
    }

    @Test
    fun `a mid-amud chapter placed by its daf heading opens below the previous chapter's closing`() {
        // צאן קדשים על ערכין: "דף ז:" (151), the end of הכל מעריכין, "הדרן עלך הכל מעריכין" (154).
        val headings = listOf(ChaptersHeading(1, "דף א."), ChaptersHeading(4, "דף ח:"), ChaptersHeading(9, "דף טו:"))
        val lines = (0L..12L).toList()
        val closing = ChapterMark(6, 0)
        val anchors = computeChapterAnchors(rifShabbat, lines, headings, emptyMap(), dafChapters = rifShabbat, marks = listOf(closing))
        assertEquals(listOf(0 to 1L, 1 to 7L, 2 to 9L), anchors.map { it.index to it.lineIndex })
        // Two runs over each amud (ברכת הזבח: "חדושים" opens the chapter at 5, "הגהות" closes the
        // previous one at 6): no line divides the amud, and its heading opens the chapter.
        val interleaved = listOf(ChapterMark(5, null, closes = false), closing)
        assertEquals(
            listOf(0 to 1L, 1 to 4L, 2 to 9L),
            computeChapterAnchors(rifShabbat, lines, headings, emptyMap(), dafChapters = rifShabbat, marks = interleaved)
                .map { it.index to it.lineIndex },
        )
        // A closing on the book's last line opens nothing.
        assertEquals(
            listOf(0 to 1L, 1 to 4L, 2 to 9L),
            computeChapterAnchors(rifShabbat, lines, headings, emptyMap(), dafChapters = rifShabbat, marks = listOf(ChapterMark(12, 1)))
                .map { it.index to it.lineIndex },
        )
    }

    /** סוכה: סוכה (2a), הישן (20b), לולב הגזול (29b), לולב וערבה (42b). */
    private val sukkah = listOf(
        BaseChapter("סוכה", 1, 4), BaseChapter("הישן", 2, 41), BaseChapter("לולב הגזול", 3, 59), BaseChapter("לולב וערבה", 4, 85),
    )

    @Test
    fun `a chapter the commentary leaves and comes back to is written once per run`() {
        // קרן לדוד על סוכה: לח. and "(לעיל) לא." (לולב הגזול), "(לעיל) ט." and יא. (סוכה), then לא: and מב.
        val headings = listOf(
            ChaptersHeading(0, "קרן לדוד על סוכה", id = 1),
            ChaptersHeading(2, "דף לח.", id = 2, parentId = 1),
            ChaptersHeading(4, "(לעיל) דף לא.", id = 3, parentId = 1),
            ChaptersHeading(6, "(לעיל) דף ט.", id = 4, parentId = 1),
            ChaptersHeading(9, "דף יא.", id = 5, parentId = 1),
            ChaptersHeading(12, "דף לא:", id = 6, parentId = 1),
            ChaptersHeading(14, "דף מב.", id = 7, parentId = 1),
        )
        val anchors = computeChapterAnchors(sukkah, (0L..15L).toList(), headings, emptyMap(), dafChapters = sukkah)
        assertEquals(listOf(0 to 6L, 2 to 12L), anchors.map { it.index to it.lineIndex })
        val layout = layoutChapters(sukkah, anchors, headings, sukkah)!!
        assertEquals(
            listOf(Triple("סוכה", 6L, 0), Triple("לולב הגזול", 2L, 0), Triple("לולב הגזול", 12L, 1)),
            layout.anchors.map { Triple(it.chapter.text, it.lineIndex, it.occurrence) },
        )
        assertEquals(
            listOf(
                listOf("(לעיל) דף ט." to 6L, "דף יא." to 9L),
                listOf("דף לח." to 2L, "(לעיל) דף לא." to 4L),
                listOf("דף לא:" to 12L, "דף מב." to 14L),
            ),
            layout.dafs.map { dafs -> dafs.map { it.text to it.lineIndex } },
        )
    }

    @Test
    fun `a back-reference section is its daf's chapter where it stands`() {
        // קרן לדוד על שבת: "(לעיל) דף יב:" (יציאות השבת) inside במה מדליקין, before במה בהמה.
        val shabbat = listOf(BaseChapter("יציאות השבת", 1, 4), BaseChapter("במה מדליקין", 2, 41), BaseChapter("במה בהמה", 3, 102))
        val headings = listOf(
            ChaptersHeading(1, "דף כא:", id = 1),
            ChaptersHeading(5, "דף כה.", id = 2),
            ChaptersHeading(8, "(לעיל) דף יב:", id = 3),
            ChaptersHeading(9, "הגהה", id = 4, parentId = 3),
            ChaptersHeading(12, "דף נד:", id = 5),
        )
        val anchors = computeChapterAnchors(shabbat, (0L..14L).toList(), headings, emptyMap(), dafChapters = shabbat)
        assertEquals(listOf(1 to 1L, 2 to 12L), anchors.map { it.index to it.lineIndex })
        val layout = layoutChapters(shabbat, anchors, headings, shabbat)!!
        assertEquals(listOf(0 to 8L, 1 to 1L, 2 to 12L), layout.anchors.map { it.index to it.lineIndex })
        assertEquals(
            listOf(
                listOf(DafNode("(לעיל) דף יב:", 8, listOf(DafNode("הגהה", 9)))),
                listOf(DafNode("דף כא:", 1), DafNode("דף כה.", 5)),
                listOf(DafNode("דף נד:", 12)),
            ),
            layout.dafs,
        )
        // Without pagination the section stays where its line puts it.
        assertEquals(
            listOf(listOf("דף כא:", "דף כה.", "(לעיל) דף יב:"), listOf("דף נד:")),
            layoutChapters(shabbat, anchors, headings)!!.dafs.map { dafs -> dafs.map { it.text } },
        )
    }

    @Test
    fun `out-of-order dafs above the first chapter open chapters nothing else reaches`() {
        // קרן לדוד על שבת opens with "דף קלה." (רבי אליעזר דמילה) and "דף קנג:" (מי שהחשיך).
        val shabbat = listOf(
            BaseChapter("יציאות השבת", 1, 4), BaseChapter("במה מדליקין", 2, 41), BaseChapter("כירה", 3, 73),
            BaseChapter("רבי אליעזר דמילה", 4, 260), BaseChapter("מי שהחשיך", 5, 300),
        )
        val headings = listOf(
            ChaptersHeading(0, "קרן לדוד על שבת", id = 1),
            ChaptersHeading(2, "דף קלה.", id = 2, parentId = 1),
            ChaptersHeading(3, "הערה", id = 3, parentId = 2),
            ChaptersHeading(4, "דף קנג:", id = 4, parentId = 1),
            ChaptersHeading(8, "דף כא:", id = 5, parentId = 1),
            ChaptersHeading(24, "דף כה.", id = 6, parentId = 1),
            ChaptersHeading(33, "דף נד:", id = 7, parentId = 1),
        )
        val anchors = computeChapterAnchors(shabbat, (0L..40L).toList(), headings, emptyMap(), dafChapters = shabbat)
        assertEquals(listOf(1 to 8L, 2 to 33L), anchors.map { it.index to it.lineIndex })
        val layout = layoutChapters(shabbat, anchors, headings, shabbat)!!
        assertEquals(listOf(1 to 8L, 2 to 33L, 3 to 2L, 4 to 4L), layout.anchors.map { it.index to it.lineIndex })
        assertEquals(
            listOf(
                listOf(DafNode("דף כא:", 8), DafNode("דף כה.", 24)),
                listOf(DafNode("דף נד:", 33)),
                listOf(DafNode("דף קלה.", 2, listOf(DafNode("הערה", 3)))),
                listOf(DafNode("דף קנג:", 4)),
            ),
            layout.dafs,
        )
    }

    @Test
    fun `a gap heading past the chapter's amud interval is not its opening`() {
        // A cross-reference "דף צ." between two chapters stays where its line puts it.
        val headings = listOf(ChaptersHeading(1, "דף ב."), ChaptersHeading(5, "דף צ."), ChaptersHeading(7, "דף ג."))
        val anchors = computeChapterAnchors(chapters, (0L..10L).toList(), headings, mapOf(2L to 0, 4L to 0, 8L to 1), dafChapters = chapters)
        assertEquals(listOf(0 to 1L, 1 to 7L), anchors.map { it.index to it.lineIndex })
        assertEquals(
            listOf(listOf("דף ב.", "דף צ."), listOf("דף ג.")),
            layoutChapters(chapters, anchors, headings, chapters)!!.dafs.map { dafs -> dafs.map { it.text } },
        )
    }

    @Test
    fun `no daf fallback for a base without amud refs`() {
        val offDaf = chapters.map { it.copy(amud = null) }
        assertTrue(computeChapterAnchors(offDaf, (0L..3L).toList(), listOf(ChaptersHeading(1, "דף ב.")), emptyMap(), dafChapters = offDaf).isEmpty())
    }
}

/** End-to-end over a temp-file DB: candidate read, write, rerun. */
class InheritChaptersAltTocIntegrationTest {

    private val dbFile = Files.createTempFile("inherit-chapters-test", ".db")
    private val driver = JdbcSqliteDriver(url = "jdbc:sqlite:$dbFile")
    private lateinit var repo: SeforimRepository
    private val tempFiles = mutableListOf<Path>()

    @AfterTest
    fun tearDown() {
        if (::repo.isInitialized) repo.close()
        Files.deleteIfExists(dbFile)
        tempFiles.forEach { Files.deleteIfExists(it) }
    }

    private data class Seeded(val baseId: Long, val linkedId: Long, val dafId: Long, val ownAltId: Long, val perekId: Long)

    /**
     * Base "ברכות" with a Sefaria Chapters structure (2a, mid-3a, 4a); a linked
     * commentary; an Otzaria commentary with daf headings only; one with its
     * own (JSON-style) Topic structure; one whose TOC already names chapters.
     */
    private fun seed(): Seeded = runBlocking {
        SeforimDb.Schema.create(driver)
        repo = SeforimRepository(dbFile.toString(), driver)
        val sefaria = repo.insertSource("Sefaria")
        val otzaria = repo.insertSource("Otzaria")
        val cat = repo.insertCategory(Category(0, null, "תלמוד", level = 0, order = 1))

        val baseId = repo.insertBook(Book(categoryId = cat, sourceId = sefaria, title = "ברכות", heRef = "ברכות", isBaseBook = true))
        val baseRefs = listOf(
            null, null, "ברכות, ב., א", "ברכות, ב., ב", null, "ברכות, ב:, א", null,
            "ברכות, ג., א", "ברכות, ג., ב", null, "ברכות, ג:, א", null, "ברכות, ד., א", "ברכות, ד., ב",
        )
        val baseLines = baseRefs.mapIndexed { i, ref ->
            repo.insertLine(Line(bookId = baseId, lineIndex = i, content = "שורה $i", heRef = ref))
        }
        val structureId = repo.upsertAltTocStructure(
            AltTocStructure(bookId = baseId, key = "Chapters", title = "Berakhot", heTitle = "ברכות"),
        )
        for ((text, line) in listOf("מאימתי" to 2, "היה קורא" to 8, "מי שמתו" to 12)) {
            repo.insertAltTocEntry(AltTocEntry(structureId = structureId, text = text, level = 0, lineId = baseLines[line]))
        }
        repo.updateHasAltStructures(baseId, true)

        suspend fun book(title: String, source: Long) =
            repo.insertBook(Book(categoryId = cat, sourceId = source, title = title, heRef = title))

        suspend fun lines(bookId: Long, count: Int, headings: Map<Int, String>): List<Long> {
            val ids = (0 until count).map { i ->
                repo.insertLine(Line(bookId = bookId, lineIndex = i, content = headings[i] ?: "פירוש $i"))
            }
            for ((i, text) in headings) {
                repo.insertTocEntry(TocEntry(bookId = bookId, parentId = null, text = text, level = 1, lineId = ids[i]))
            }
            return ids
        }

        val linkedId = book("מפרש על ברכות", sefaria)
        repo.insertBookBaseText(linkedId, baseId)
        val linkedLines = lines(linkedId, 13, mapOf(1 to "דף ב.", 4 to "דף ג.", 10 to "דף ד."))
        val links = mapOf(2 to 2, 3 to 3, 5 to 7, 6 to 8, 8 to 3, 9 to 10, 11 to 12, 12 to 13)
        for ((commentaryLine, baseLine) in links) {
            repo.insertLink(
                Link(
                    sourceBookId = baseId, targetBookId = linkedId,
                    sourceLineId = baseLines[baseLine], targetLineId = linkedLines[commentaryLine],
                    targetLineIndex = commentaryLine, connectionType = ConnectionType.COMMENTARY,
                ),
            )
        }

        val dafId = book("אמת ליעקב על ברכות", otzaria)
        lines(dafId, 7, mapOf(0 to "אמת ליעקב על ברכות", 1 to "דף ב ע\"ב", 3 to "דף ג עמוד א", 5 to "דף ג:"))

        val ownAltId = book("הגהות על ברכות", otzaria)
        val ownLines = lines(ownAltId, 4, mapOf(1 to "דף ב.", 2 to "דף ג."))
        val topic = repo.upsertAltTocStructure(AltTocStructure(bookId = ownAltId, key = "Topic", heTitle = "נושאים"))
        repo.insertAltTocEntry(AltTocEntry(structureId = topic, text = "נושא", level = 0, lineId = ownLines[1]))
        repo.updateHasAltStructures(ownAltId, true)

        val perekId = book("ביאור על ברכות", otzaria)
        lines(perekId, 5, mapOf(0 to "פרק ראשון - מאימתי", 1 to "דף ב.", 3 to "פרק שני - היה קורא", 4 to "דף יג."))

        Seeded(baseId, linkedId, dafId, ownAltId, perekId)
    }

    private fun attachEmptyBuildState(conn: Connection, existing: Path? = null): Path {
        val state = existing ?: Files.createTempFile("inherit-chapters-buildstate", ".db").also {
            Files.delete(it)
            BuildStateWriter().write(BuildStateSnapshot.empty(), it)
            tempFiles.add(it)
        }
        conn.prepareStatement("ATTACH DATABASE ? AS seifim_state").use { st ->
            st.setString(1, state.toString())
            st.execute()
        }
        return state
    }

    private fun run(state: Path? = null): Pair<InheritChaptersResult, Path?> =
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            val attached = state?.let { attachEmptyBuildState(conn, it) }
            val ids = attached?.let { AttachedBuildStateIds(conn) }
            val stats = InheritChaptersStats()
            val snapshots = readInheritChaptersSnapshots(conn, stats)
            synthesizeInheritedChapters(conn, snapshots, ids, stats.unreliableBases) to attached
        }

    private fun entries(bookId: Long): List<AltTocEntry> = runBlocking {
        val structure = repo.getAltTocStructuresForBook(bookId).single { it.key == CHAPTERS_STRUCTURE_KEY }
        repo.getAltTocEntriesForStructure(structure.id).sortedBy { it.id }
    }

    private fun lineIndexOf(entry: AltTocEntry): Long = runBlocking { repo.getLine(entry.lineId!!)!!.lineIndex.toLong() }

    /** (entry text, anchor lineIndex) of the book's chapters. */
    private fun chapters(bookId: Long): List<Pair<String, Long>> =
        entries(bookId).filter { it.parentId == null }.map { it.text to lineIndexOf(it) }

    /** Chapter text → its daf entries' (text, lineIndex). */
    private fun dafs(bookId: Long): Map<String, List<Pair<String, Long>>> {
        val all = entries(bookId)
        return all.filter { it.parentId == null }.associate { chapter ->
            chapter.text to all.filter { it.parentId == chapter.id }.map { it.text to lineIndexOf(it) }
        }
    }

    /** lineIndex → owning entry text, for every mapped line of [bookId]. */
    private fun lineOwners(bookId: Long): Map<Long, String> =
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.prepareStatement(
                """
                SELECT l.lineIndex, t.text FROM line_alt_toc m
                JOIN line l ON l.id = m.lineId
                JOIN alt_toc_entry e ON e.id = m.altTocEntryId
                JOIN tocText t ON t.id = e.textId
                WHERE l.bookId = ?
                """.trimIndent(),
            ).use { st ->
                st.setLong(1, bookId)
                st.executeQuery().use { rs ->
                    buildMap { while (rs.next()) put(rs.getLong(1), rs.getString(2)) }
                }
            }
        }

    private fun dump(file: Path = dbFile): List<String> = DriverManager.getConnection("jdbc:sqlite:$file").use { conn ->
        listOf(
            "SELECT * FROM alt_toc_structure ORDER BY id",
            "SELECT * FROM alt_toc_entry ORDER BY id",
            "SELECT * FROM line_alt_toc ORDER BY lineId, structureId",
            "SELECT * FROM alt_toc_entry_number ORDER BY altTocEntryId",
            "SELECT * FROM schema_meta ORDER BY key",
            "SELECT * FROM tocText ORDER BY id",
            "SELECT id, hasAltStructures FROM book ORDER BY id",
        ).flatMap { sql ->
            conn.createStatement().use { st ->
                st.executeQuery(sql).use { rs ->
                    val columns = rs.metaData.columnCount
                    buildList { while (rs.next()) add((1..columns).joinToString("|") { "${rs.getObject(it)}" }) }
                }
            }
        }
    }

    @Test
    fun `linked and daf-heading commentaries inherit the base chapters`() = runBlocking {
        val seeded = seed()
        val (result, _) = run()
        assertEquals(InheritChaptersResult(structures = 2, entries = 11), result)

        assertEquals(listOf("מאימתי" to 1L, "היה קורא" to 6L, "מי שמתו" to 10L), chapters(seeded.linkedId))
        assertEquals(listOf("מאימתי" to 1L, "היה קורא" to 3L), chapters(seeded.dafId))

        val structure = repo.getAltTocStructuresForBook(seeded.linkedId).single()
        assertEquals(INHERITED_CHAPTERS_TITLE_EN, structure.title)
        assertEquals("פרקים", structure.heTitle)
        val roots = entries(seeded.linkedId).filter { it.parentId == null }
        assertTrue(roots.all { it.level == 0 })
        assertEquals(listOf(true, false, true), roots.map { it.hasChildren })
        assertEquals(listOf(false, false, true), roots.map { it.isLastChild })

        // The book's own daf headings, verbatim, under the chapter whose range holds their line.
        assertEquals(
            mapOf(
                "מאימתי" to listOf("דף ב." to 1L, "דף ג." to 4L),
                "היה קורא" to emptyList(),
                "מי שמתו" to listOf("דף ד." to 10L),
            ),
            dafs(seeded.linkedId),
        )
        assertEquals(
            mapOf("מאימתי" to listOf("דף ב ע\"ב" to 1L), "היה קורא" to listOf("דף ג עמוד א" to 3L, "דף ג:" to 5L)),
            dafs(seeded.dafId),
        )
        val dafEntries = entries(seeded.dafId).filter { it.parentId != null }
        assertTrue(dafEntries.all { it.level == 1 && !it.hasChildren })
        assertEquals(listOf(true, false, true), dafEntries.map { it.isLastChild })

        assertTrue(repo.getBook(seeded.linkedId)!!.hasAltStructures)
        assertTrue(repo.getBook(seeded.dafId)!!.hasAltStructures)
        assertFalse(repo.getBook(seeded.perekId)!!.hasAltStructures)
    }

    @Test
    fun `inherited chapters keep the base chapter numbers when an earlier chapter is dropped`() = runBlocking {
        val seeded = seed()
        val baseEntries = entries(seeded.baseId)
        baseEntries.forEachIndexed { i, entry -> repo.setAltTocEntryNumber(entry.id, i + 1) }
        val base = repo.getBook(seeded.baseId)!!
        val laterId = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = "חידושים על ברכות", heRef = "חידושים על ברכות"))
        val laterLines = (0 until 5).map { repo.insertLine(Line(bookId = laterId, lineIndex = it, content = "חידוש $it")) }
        listOf(1 to "דף ג.", 3 to "דף ד.").forEach { (i, text) -> repo.insertTocEntry(TocEntry(bookId = laterId, text = text, level = 1, lineId = laterLines[i])) }
        run()

        suspend fun numbers(bookId: Long) = entries(bookId).filter { it.parentId == null }.map { it.text to repo.getAltTocEntryNumber(it.id) }
        assertEquals(listOf("היה קורא" to 2, "מי שמתו" to 3), numbers(laterId))
        assertEquals(listOf("מאימתי" to 1, "היה קורא" to 2, "מי שמתו" to 3), numbers(seeded.linkedId))
        // Daf entries below the chapters carry no number.
        assertTrue(entries(seeded.linkedId).filter { it.parentId != null }.all { repo.getAltTocEntryNumber(it.id) == null })
    }

    @Test
    fun `an unnumbered base leaves its inherited chapters unnumbered`() = runBlocking {
        val seeded = seed()
        run()
        assertTrue(entries(seeded.linkedId).all { repo.getAltTocEntryNumber(it.id) == null })
    }

    @Test
    fun `a link winner with different pagination cannot donate daf boundaries`() = runBlocking {
        val seeded = seed()
        val base = repo.getBook(seeded.baseId)!!
        val rifId = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = "רי״ף ברכות", heRef = "רי״ף ברכות"))
        val rifLines = (0 until 4).map { i -> repo.insertLine(Line(bookId = rifId, lineIndex = i, content = "רי״ף $i", heRef = listOf("רי״ף ברכות, א., א", "רי״ף ברכות, ז., א", "רי״ף ברכות, י., א", null)[i])) }
        val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = rifId, key = "Chapters"))
        listOf("מאימתי", "היה קורא", "מי שמתו").forEachIndexed { i, text -> repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = text, level = 0, lineId = rifLines[i])) }
        val target = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = "חדש על ברכות"))
        repo.insertBookBaseText(target, seeded.baseId)
        val targetLines = (0 until 10).map { repo.insertLine(Line(bookId = target, lineIndex = it, content = "פירוש $it")) }
        listOf(1 to "דף ב.", 4 to "דף ג.", 7 to "דף ד.").forEach { (i, text) -> repo.insertTocEntry(TocEntry(bookId = target, text = text, level = 1, lineId = targetLines[i])) }
        repo.insertLink(Link(sourceBookId = rifId, targetBookId = target, sourceLineId = rifLines[0], targetLineId = targetLines[2], targetLineIndex = 2, connectionType = ConnectionType.COMMENTARY))
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            val snapshot = readInheritChaptersSnapshots(conn).single { it.bookId == target }
            assertEquals(rifId, snapshot.baseId)
            assertEquals(seeded.baseId, snapshot.dafBaseId)
            assertEquals(listOf(1L, 4L, 7L), snapshot.anchors.map { it.lineIndex })
            val state = attachEmptyBuildState(conn)
            synthesizeInheritedChapters(conn, listOf(snapshot), AttachedBuildStateIds(conn))
            assertTrue(Files.exists(state))
        }
        assertEquals(listOf("מאימתי" to 1L, "היה קורא" to 4L, "מי שמתו" to 7L), chapters(target))
    }

    @Test
    fun `Rif links prove Rif page headings and place the chapter they miss`() = runBlocking {
        val seeded = seed()
        val base = repo.getBook(seeded.baseId)!!
        val rifId = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = "רי״ף ברכות", heRef = "רי״ף ברכות"))
        val rifRefs = listOf("א., א", "א., ב", "א:, א", "ב., א", "ב:, א", "ג., א", "ג., ב")
        val rifLines = rifRefs.mapIndexed { i, ref -> repo.insertLine(Line(bookId = rifId, lineIndex = i, content = "רי״ף $i", heRef = "רי״ף ברכות, $ref")) }
        val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = rifId, key = "Chapters"))
        listOf("מאימתי" to 0, "היה קורא" to 3, "מי שמתו" to 5).forEach { (text, line) ->
            repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = text, level = 0, lineId = rifLines[line]))
        }
        // Rif-page headings; only chapters 2 and 3 are linked.
        val target = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = "הגהות על רי״ף ברכות"))
        repo.insertBookBaseText(target, rifId)
        val targetLines = (0 until 9).map { repo.insertLine(Line(bookId = target, lineIndex = it, content = "הגה $it")) }
        listOf(1 to "דף א.", 3 to "דף א:", 5 to "דף ב.", 7 to "דף ג.").forEach { (i, text) ->
            repo.insertTocEntry(TocEntry(bookId = target, text = text, level = 1, lineId = targetLines[i]))
        }
        fun link(rifLine: Int, line: Int) = runBlocking {
            repo.insertLink(Link(sourceBookId = rifId, targetBookId = target, sourceLineId = rifLines[rifLine], targetLineId = targetLines[line], targetLineIndex = line, connectionType = ConnectionType.COMMENTARY))
        }
        link(3, 6)
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            val stats = InheritChaptersStats()
            assertTrue(readInheritChaptersSnapshots(conn, stats).none { it.bookId == target }, "one link proves nothing")
            assertEquals(listOf(target), stats.skippedBooks["unplaced-leading-dafs"]?.toList())
        }
        link(5, 8)
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            val snapshot = readInheritChaptersSnapshots(conn).single { it.bookId == target }
            assertEquals(rifId, snapshot.baseId)
            assertNull(snapshot.dafBaseId)
            assertEquals(listOf("מאימתי" to 1L, "היה קורא" to 5L, "מי שמתו" to 7L), snapshot.anchors.map { it.chapter.text to it.lineIndex })
            assertEquals(
                listOf(listOf("דף א." to 1L, "דף א:" to 3L), listOf("דף ב." to 5L), listOf("דף ג." to 7L)),
                snapshot.dafs.map { dafs -> dafs.map { it.text to it.lineIndex } },
            )
        }
    }

    @Test
    fun `promoted nested amud remains navigable after writing and rebuilding with stable ids`() = runBlocking {
        val seeded = seed()
        // Retain the first daf root but turn the last daf into its descendant;
        // the last chapter starts at this descendant's own line.
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.prepareStatement("UPDATE tocEntry SET parentId = (SELECT id FROM tocEntry WHERE bookId = ? ORDER BY lineId LIMIT 1) WHERE bookId = ? AND lineId = ?").use { st ->
                st.setLong(1, seeded.linkedId)
                st.setLong(2, seeded.linkedId)
                st.setLong(3, repo.getLineByIndex(seeded.linkedId, 10)!!.id)
                assertEquals(1, st.executeUpdate())
            }
        }
        val state = Files.createTempFile("inherit-nested-buildstate", ".db").also {
            Files.delete(it)
            BuildStateWriter().write(BuildStateSnapshot.empty(), it)
            tempFiles.add(it)
        }
        run(state)
        val before = entries(seeded.linkedId)
        val promoted = before.single { it.text == "דף ד." }
        val parent = before.single { it.id == promoted.parentId }
        assertEquals("מי שמתו", parent.text)
        assertEquals(10L, lineIndexOf(promoted))
        assertEquals("דף ד.", lineOwners(seeded.linkedId)[10])
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.createStatement().use { st ->
                val ours = "SELECT id FROM alt_toc_structure WHERE title = '$INHERITED_CHAPTERS_TITLE_EN'"
                st.executeUpdate("DELETE FROM line_alt_toc WHERE structureId IN ($ours)")
                st.executeUpdate("DELETE FROM alt_toc_entry WHERE structureId IN ($ours)")
                st.executeUpdate("DELETE FROM alt_toc_structure WHERE id IN ($ours)")
            }
        }
        run(state)
        assertEquals(before, entries(seeded.linkedId))
    }

    @Test
    fun `every line maps to the nearest preceding anchor`() = runBlocking {
        val seeded = seed()
        run()
        // A daf entry sharing its chapter's line is deeper, so it owns that line.
        val expected = buildMap {
            (1L..3L).forEach { put(it, "דף ב.") }
            (4L..5L).forEach { put(it, "דף ג.") }
            (6L..9L).forEach { put(it, "היה קורא") }
            (10L..12L).forEach { put(it, "דף ד.") }
        }
        assertEquals(expected, lineOwners(seeded.linkedId))
        val bab = "דף ב ע\"ב"
        assertEquals(
            mapOf(1L to bab, 2L to bab, 3L to "דף ג עמוד א", 4L to "דף ג עמוד א", 5L to "דף ג:", 6L to "דף ג:"),
            lineOwners(seeded.dafId),
        )
    }

    @Test
    fun `books with a structure, the base, and books naming their own chapters are untouched`() = runBlocking {
        val seeded = seed()
        run()
        assertEquals(listOf("Topic"), repo.getAltTocStructuresForBook(seeded.ownAltId).map { it.key })
        assertEquals(listOf("Berakhot"), repo.getAltTocStructuresForBook(seeded.baseId).map { it.title })
        assertTrue(repo.getAltTocStructuresForBook(seeded.perekId).isEmpty())
    }

    @Test
    fun `a commentary on a commentary is credited in the second pass`() = runBlocking {
        val seeded = seed()
        val linked = repo.getBook(seeded.linkedId)!!
        val notesId = repo.insertBook(
            Book(categoryId = linked.categoryId, sourceId = linked.sourceId, title = "הערות על ברכות", heRef = "הערות על ברכות"),
        )
        val notesLines = (0 until 6).map { repo.insertLine(Line(bookId = notesId, lineIndex = it, content = "הערה $it")) }
        // Five links from the first-pass commentary, one from the tractate: 1/6 < 1/3.
        val sources = listOf(
            seeded.baseId to 2, seeded.linkedId to 2, seeded.linkedId to 3,
            seeded.linkedId to 6, seeded.linkedId to 9, seeded.linkedId to 11,
        )
        sources.forEachIndexed { i, (book, line) ->
            repo.insertLink(
                Link(
                    sourceBookId = book, targetBookId = notesId,
                    sourceLineId = repo.getLineByIndex(book, line)!!.id, targetLineId = notesLines[i],
                    targetLineIndex = i, connectionType = ConnectionType.COMMENTARY,
                ),
            )
        }
        val stats = InheritChaptersStats()
        val snapshots = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { readInheritChaptersSnapshots(it, stats) }
        val notes = snapshots.single { it.bookId == notesId }
        assertTrue(notes.credited)
        assertEquals(1, stats.recoveredByCredit)
        assertEquals(
            listOf("מאימתי" to 0L, "היה קורא" to 3L, "מי שמתו" to 5L),
            notes.anchors.map { it.chapter.text to it.lineIndex },
        )
    }

    @Test
    fun `a native structure its links contradict is no base, and its own chapters credit the books on it`() = runBlocking {
        val seeded = seed()
        val base = repo.getBook(seeded.baseId)!!
        suspend fun book(title: String) = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = title, heRef = title))
        val amuds = listOf("א.", "א.", "א:", "ב.", "ב.", "ב:", "ג.", "ג.", "ג:")
        // The Rif, and a commentary on it paged by the Rif whose own Chapters carry the
        // names one chapter on (המאור: Bavli chapter starts read as Rif pages).
        val rifId = book("רי״ף ברכות")
        val rifLines = amuds.mapIndexed { i, amud -> repo.insertLine(Line(bookId = rifId, lineIndex = i, content = "רי״ף $i", heRef = "רי״ף ברכות, $amud, ${i + 1}")) }
        val maorId = book("המאור על ברכות")
        val maorLines = amuds.mapIndexed { i, amud -> repo.insertLine(Line(bookId = maorId, lineIndex = i, content = "מאור $i", heRef = "המאור על ברכות, $amud, ${i + 1}")) }
        fun chapters(bookId: Long, lines: List<Long>, starts: List<Pair<String, Int>>) = runBlocking {
            val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = bookId, key = "Chapters"))
            starts.forEach { (text, line) -> repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = text, level = 0, lineId = lines[line])) }
            repo.updateHasAltStructures(bookId, true)
        }
        chapters(rifId, rifLines, listOf("מאימתי" to 0, "היה קורא" to 3, "מי שמתו" to 6))
        chapters(maorId, maorLines, listOf("היה קורא" to 0, "מי שמתו" to 3))
        fun link(source: Long, sourceLine: Long, target: Long, targetLines: List<Long>, line: Int) = runBlocking {
            repo.insertLink(Link(sourceBookId = source, targetBookId = target, sourceLineId = sourceLine, targetLineId = targetLines[line], targetLineIndex = line, connectionType = ConnectionType.COMMENTARY))
        }
        rifLines.indices.forEach { link(rifId, rifLines[it], maorId, maorLines, it) }
        // כתוב שם: glosses on המאור only. הגהות: three glosses on המאור, one on the Rif.
        val ktavShem = book("כתוב שם ברכות")
        repo.insertBookBaseText(ktavShem, maorId)
        val ktavLines = (0 until 6).map { repo.insertLine(Line(bookId = ktavShem, lineIndex = it, content = "השגה $it")) }
        val glosses = book("הגהות על רי״ף ברכות")
        repo.insertBookBaseText(glosses, rifId)
        repo.insertBookBaseText(glosses, maorId)
        val glossLines = (0 until 6).map { repo.insertLine(Line(bookId = glosses, lineIndex = it, content = "הגה $it")) }
        for ((maorLine, line) in listOf(1 to 1, 4 to 3, 7 to 5)) {
            link(maorId, maorLines[maorLine], ktavShem, ktavLines, line)
            link(maorId, maorLines[maorLine], glosses, glossLines, line)
        }
        link(rifId, rifLines[0], glosses, glossLines, 0)

        val stats = InheritChaptersStats()
        val snapshots = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { readInheritChaptersSnapshots(it, stats) }
        assertEquals(listOf(maorId), stats.unreliableBases)
        assertEquals(1, stats.shadowed)
        assertEquals(2, stats.recoveredThroughUnreliableBases)
        val maor = snapshots.single { it.bookId == maorId }
        assertTrue(maor.replacesNative)
        assertEquals(rifId, maor.baseId)
        for (bookId in listOf(ktavShem, glosses)) {
            assertFalse(snapshots.single { it.bookId == bookId }.replacesNative)
        }
        for (bookId in listOf(ktavShem, glosses)) {
            val snapshot = snapshots.single { it.bookId == bookId }
            assertEquals(rifId, snapshot.baseId)
            assertEquals(
                listOf("מאימתי" to (if (bookId == glosses) 0L else 1L), "היה קורא" to 3L, "מי שמתו" to 5L),
                snapshot.anchors.map { it.chapter.text to it.lineIndex },
            )
        }
        run()
        // Its pages are the Rif's: the Rif's chapters replace the shifted native ones.
        assertEquals(listOf("מאימתי" to 0L, "היה קורא" to 3L, "מי שמתו" to 6L), chapters(maorId))
        assertEquals(INHERITED_CHAPTERS_TITLE_EN, repo.getAltTocStructuresForBook(maorId).single().title)
        assertEquals(
            (0L..8L).associateWith { if (it < 3) "מאימתי" else if (it < 6) "היה קורא" else "מי שמתו" },
            lineOwners(maorId),
        )
        val (rerun, _) = run()
        assertEquals(InheritChaptersResult(0, 0), rerun, "a rerun is a no-op")
    }

    @Test
    fun `an unreliable base judges the next one with its worked-out chapters`() = runBlocking {
        val seeded = seed()
        val base = repo.getBook(seeded.baseId)!!
        suspend fun book(title: String) = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = title, heRef = title))
        val amuds = listOf("א.", "א.", "א:", "ב.", "ב.", "ב:", "ג.", "ג.", "ג:")
        fun pagedLines(bookId: Long, title: String) = runBlocking {
            amuds.mapIndexed { i, amud -> repo.insertLine(Line(bookId = bookId, lineIndex = i, content = "$title $i", heRef = "$title, $amud, ${i + 1}")) }
        }
        fun chapters(bookId: Long, lines: List<Long>, starts: List<Pair<String, Int>>) = runBlocking {
            val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = bookId, key = "Chapters"))
            starts.forEach { (text, line) -> repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = text, level = 0, lineId = lines[line])) }
            repo.updateHasAltStructures(bookId, true)
        }
        fun link(source: Long, sourceLine: Long, target: Long, targetLine: Long, line: Int) = runBlocking {
            repo.insertLink(Link(sourceBookId = source, targetBookId = target, sourceLineId = sourceLine, targetLineId = targetLine, targetLineIndex = line, connectionType = ConnectionType.COMMENTARY))
        }
        val rifId = book("רי״ף ברכות")
        val rifLines = pagedLines(rifId, "רי״ף ברכות")
        val maorId = book("המאור על ברכות")
        val maorLines = pagedLines(maorId, "המאור על ברכות")
        // מלחמת השם: the same shifted chapters as המאור, which alone links enough of it.
        val milId = book("מלחמת השם על ברכות")
        val milLines = pagedLines(milId, "מלחמת השם על ברכות")
        chapters(rifId, rifLines, listOf("מאימתי" to 0, "היה קורא" to 3, "מי שמתו" to 6))
        chapters(maorId, maorLines, listOf("היה קורא" to 0, "מי שמתו" to 3))
        chapters(milId, milLines, listOf("היה קורא" to 0, "מי שמתו" to 3))
        rifLines.indices.forEach { link(rifId, rifLines[it], maorId, maorLines[it], it) }
        listOf(0, 1, 3, 4, 6).forEach { link(maorId, maorLines[it], milId, milLines[it], it) }
        listOf(2, 5, 7, 8).forEach { link(rifId, rifLines[it], milId, milLines[it], it) }

        val stats = InheritChaptersStats()
        val snapshots = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { readInheritChaptersSnapshots(it, stats) }
        assertEquals(listOf(maorId, milId), stats.unreliableBases)
        assertTrue(snapshots.single { it.bookId == milId }.replacesNative)
        run()
        assertEquals(listOf("מאימתי", "היה קורא", "מי שמתו"), chapters(milId).map { it.first })
        assertEquals(INHERITED_CHAPTERS_TITLE_EN, repo.getAltTocStructuresForBook(milId).single().title)
    }

    @Test
    fun `successive unreliable native structures are all corrected`() = runBlocking {
        val seeded = seed()
        val base = repo.getBook(seeded.baseId)!!
        suspend fun book(title: String) = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = title, heRef = title))
        val amuds = listOf("א.", "א.", "א:", "ב.", "ב.", "ב:", "ג.", "ג.", "ג:")
        fun pagedLines(bookId: Long, title: String) = runBlocking {
            amuds.mapIndexed { i, amud -> repo.insertLine(Line(bookId = bookId, lineIndex = i, content = "$title $i", heRef = "$title, $amud, ${i + 1}")) }
        }
        fun chapters(bookId: Long, lines: List<Long>, starts: List<Pair<String, Int>>) = runBlocking {
            val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = bookId, key = "Chapters"))
            starts.forEach { (text, line) -> repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = text, level = 0, lineId = lines[line])) }
            repo.updateHasAltStructures(bookId, true)
        }
        fun link(source: Long, sourceLine: Long, target: Long, targetLine: Long, line: Int) = runBlocking {
            repo.insertLink(Link(sourceBookId = source, targetBookId = target, sourceLineId = sourceLine, targetLineId = targetLine, targetLineIndex = line, connectionType = ConnectionType.COMMENTARY))
        }
        val dependentId = book("פירוש השרשרת על ברכות")
        val dependentLines = pagedLines(dependentId, "פירוש השרשרת על ברכות")
        val rifId = book("רי״ף ברכות")
        val rifLines = pagedLines(rifId, "רי״ף ברכות")
        val maorId = book("המאור על ברכות")
        val maorLines = pagedLines(maorId, "המאור על ברכות")
        // מלחמת השם: the same shifted chapters as המאור, which alone links enough of it.
        val milId = book("מלחמת השם על ברכות")
        val milLines = pagedLines(milId, "מלחמת השם על ברכות")
        val fourthId = book("מפרש נוסף על ברכות")
        val fourthLines = pagedLines(fourthId, "מפרש נוסף על ברכות")
        val later = (1..2).map { i -> book("מפרש חוליה $i על ברכות").let { it to pagedLines(it, "מפרש חוליה $i על ברכות") } }
        for ((id, lines) in later) chapters(id, lines, listOf("היה קורא" to 0, "מי שמתו" to 3))
        chapters(fourthId, fourthLines, listOf("היה קורא" to 0, "מי שמתו" to 3))
        chapters(rifId, rifLines, listOf("מאימתי" to 0, "היה קורא" to 3, "מי שמתו" to 6))
        chapters(maorId, maorLines, listOf("היה קורא" to 0, "מי שמתו" to 3))
        chapters(milId, milLines, listOf("היה קורא" to 0, "מי שמתו" to 3))
        rifLines.indices.forEach { link(rifId, rifLines[it], maorId, maorLines[it], it) }
        maorLines.indices.forEach { link(maorId, maorLines[it], milId, milLines[it], it) }
        milLines.indices.forEach { link(milId, milLines[it], fourthId, fourthLines[it], it) }

        var previous = fourthId to fourthLines
        for ((id, lines) in later + listOf(dependentId to dependentLines)) {
            lines.indices.forEach { link(previous.first, previous.second[it], id, lines[it], it) }
            previous = id to lines
        }

        val stats = InheritChaptersStats()
        val snapshots = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { readInheritChaptersSnapshots(it, stats) }
        assertEquals(listOf(maorId, milId, fourthId) + later.map { it.first }, stats.unreliableBases)
        assertTrue(snapshots.single { it.bookId == milId }.replacesNative)
        run()
        assertEquals(listOf("מאימתי", "היה קורא", "מי שמתו"), chapters(milId).map { it.first })
        for (id in listOf(maorId, milId, fourthId, dependentId) + later.map { it.first }) {
            assertEquals(listOf("מאימתי", "היה קורא", "מי שמתו"), chapters(id).map { it.first })
            assertEquals(INHERITED_CHAPTERS_TITLE_EN, repo.getAltTocStructuresForBook(id).single().title)
        }
        val (rerun, _) = run()
        assertEquals(InheritChaptersResult(0, 0), rerun)
    }

    @Test
    fun `rerun preserves a native structure accepted by a corrected shadow`() = runBlocking {
        val seeded = seed()
        val base = repo.getBook(seeded.baseId)!!
        suspend fun book(title: String) = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = title, heRef = title))
        val amuds = List(9) { "א." }
        fun pagedLines(bookId: Long, title: String) = runBlocking {
            amuds.mapIndexed { i, amud -> repo.insertLine(Line(bookId = bookId, lineIndex = i, content = "$title $i", heRef = "$title, $amud, ${i + 1}")) }
        }
        fun chapters(bookId: Long, lines: List<Long>, starts: List<Pair<String, Int>>) = runBlocking {
            val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = bookId, key = "Chapters"))
            starts.forEach { (text, line) -> repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = text, level = 0, lineId = lines[line])) }
            repo.updateHasAltStructures(bookId, true)
        }
        fun link(source: Long, sourceLine: Long, target: Long, targetLine: Long, line: Int) = runBlocking {
            repo.insertLink(Link(sourceBookId = source, targetBookId = target, sourceLineId = sourceLine, targetLineId = targetLine, targetLineIndex = line, connectionType = ConnectionType.COMMENTARY))
        }
        val rifId = book("רי״ף ברכות")
        val rifLines = pagedLines(rifId, "רי״ף ברכות")
        val maorId = book("המאור על ברכות")
        val maorLines = pagedLines(maorId, "המאור על ברכות")
        // מלחמת השם: the same shifted chapters as המאור, which alone links enough of it.
        val milId = book("מלחמת השם על ברכות")
        val milLines = pagedLines(milId, "מלחמת השם על ברכות")
        chapters(rifId, rifLines, listOf("מאימתי" to 0, "היה קורא" to 3, "מי שמתו" to 6))
        chapters(maorId, maorLines, listOf("מאימתי" to 0, "היה קורא" to 1, "מי שמתו" to 2))
        chapters(milId, milLines, listOf("מאימתי" to 0, "היה קורא" to 3, "מי שמתו" to 6))
        rifLines.indices.forEach { link(rifId, rifLines[it], maorId, maorLines[it], it) }
        listOf(0 to 0, 6 to 6, 7 to 7, 8 to 8, 6 to 7).forEach { (a,b) -> link(maorId, maorLines[a], milId, milLines[b], b) }
        listOf(0 to 3, 1 to 4, 2 to 5, 3 to 6, 4 to 7).forEach { (a,b) -> link(rifId, rifLines[a], milId, milLines[b], b) }
        val stats = InheritChaptersStats()
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { readInheritChaptersSnapshots(it, stats) }
        assertEquals(listOf(maorId), stats.unreliableBases)
        run()
        assertEquals(listOf("מאימתי" to 0L, "היה קורא" to 3L, "מי שמתו" to 6L), chapters(milId))
        val before = dump()
        val (rerun, _) = run()
        assertEquals(InheritChaptersResult(0, 0), rerun, "the accepted native structure must survive a rerun")
        assertEquals(before, dump(), "a rerun preserves entries, line owners, numbers and judging metadata")
    }

    @Test
    fun `unreliable judges can inherit through a first-pass ordinary commentary`() = runBlocking {
        val seeded = seed()
        suspend fun book(title: String, count: Int): Pair<Long, List<Long>> {
            val id = bookWithLines(seeded.baseId, title, count)
            DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
                conn.createStatement().use { it.executeUpdate("UPDATE line SET heRef = 'ברכות, א., א' WHERE bookId = $id") }
            }
            val lines = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
                conn.createStatement().use { st -> st.executeQuery("SELECT id FROM line WHERE bookId = $id ORDER BY lineIndex").use { rs ->
                    buildList { while (rs.next()) add(rs.getLong(1)) }
                } }
            }
            return id to lines
        }
        val (rif, rifLines) = book("רי״ף ברכות", 9)
        val (ordinary, ordinaryLines) = book("פירוש ראשון על ברכות", 18)
        val (first, firstLines) = book("המאור על ברכות", 9)
        val (second, secondLines) = book("מלחמת השם על ברכות", 9)
        suspend fun chapters(id: Long, lines: List<Long>, starts: List<Pair<String, Int>>) {
            val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = id, key = "Chapters"))
            for ((text, line) in starts) repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = text, level = 0, lineId = lines[line]))
            repo.updateHasAltStructures(id, true)
        }
        suspend fun link(source: Long, sourceLine: Long, target: Long, targetLine: Long, index: Int) {
            repo.insertLink(Link(sourceBookId = source, sourceLineId = sourceLine, targetBookId = target,
                targetLineId = targetLine, targetLineIndex = index, connectionType = ConnectionType.COMMENTARY))
        }
        chapters(rif, rifLines, listOf("מאימתי" to 0, "היה קורא" to 3, "מי שמתו" to 6))
        for ((id, lines) in listOf(first to firstLines, second to secondLines)) {
            chapters(id, lines, listOf("היה קורא" to 0, "מי שמתו" to 3))
        }
        for (i in ordinaryLines.indices) {
            link(rif, rifLines[i / 2], ordinary, ordinaryLines[i], i)
            link(ordinary, ordinaryLines[i], first, firstLines[i / 2], i / 2)
        }
        // Enough reliable links to disprove the native structure, but fewer
        // than a third of all links: only crediting the ordinary book recovers it.
        for (i in listOf(0, 1, 3, 4, 6)) link(rif, rifLines[i], first, firstLines[i], i)
        for (i in firstLines.indices) link(first, firstLines[i], second, secondLines[i], i)
        val stats = InheritChaptersStats()
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            val snapshots = readInheritChaptersSnapshots(conn, stats)
            assertEquals(listOf(first, second), stats.unreliableBases)
            assertTrue(snapshots.single { it.bookId == second }.replacesNative)
            synthesizeInheritedChapters(conn, snapshots, unreliableBases = stats.unreliableBases)
        }
        for (id in listOf(first, second)) assertEquals(listOf("מאימתי", "היה קורא", "מי שמתו"), chapters(id).map { it.first })
        val before = dump()
        assertEquals(InheritChaptersResult(0, 0), run().first)
        assertEquals(before, dump())
    }

    @Test
    fun `unreliable cycles without a reliable donor terminate without inventing chapters`() = runBlocking {
        val seeded = seed()
        val first = bookWithLines(seeded.baseId, "מחזור אחד", 5)
        val second = bookWithLines(seeded.baseId, "מחזור שני", 5)
        for ((id, text) in listOf(first to "מאימתי", second to "היה קורא")) {
            DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
                conn.createStatement().use { it.executeUpdate("UPDATE line SET heRef = 'ברכות, א., א' WHERE bookId = $id") }
            }
            val lines = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
                conn.createStatement().use { st -> st.executeQuery("SELECT id FROM line WHERE bookId = $id ORDER BY lineIndex").use { rs ->
                    buildList { while (rs.next()) add(rs.getLong(1)) }
                } }
            }
            val other = if (id == first) second else first
            val otherLines = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
                conn.createStatement().use { st -> st.executeQuery("SELECT id FROM line WHERE bookId = $other ORDER BY lineIndex").use { rs ->
                    buildList { while (rs.next()) add(rs.getLong(1)) }
                } }
            }
            val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = id, key = "Chapters"))
            repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = text, level = 0, lineId = lines.first()))
            repo.updateHasAltStructures(id, true)
            lines.indices.forEach { i -> repo.insertLink(Link(
                sourceBookId = id, sourceLineId = lines[i], targetBookId = other, targetLineId = otherLines[i],
                targetLineIndex = i, connectionType = ConnectionType.COMMENTARY,
            )) }
        }
        val stats = InheritChaptersStats()
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            val snapshots = readInheritChaptersSnapshots(conn, stats)
            assertEquals(listOf(first, second), stats.unreliableBases)
            assertTrue(snapshots.none { it.bookId == first || it.bookId == second })
            synthesizeInheritedChapters(conn, snapshots, unreliableBases = stats.unreliableBases)
        }
        for (id in listOf(first, second)) {
            assertTrue(repo.getAltTocStructuresForBook(id).isEmpty())
            assertFalse(repo.getBook(id)!!.hasAltStructures)
        }
    }

    @Test
    fun `replacement judges preserve link anchors separately from the drawn layout`() = runBlocking {
        val seeded = seed()
        val replacement = bookWithLines(seeded.baseId, "תיקון על ברכות", 5)
        val ordinary = bookWithLines(seeded.baseId, "פירוש חדש על ברכות", 5)
        val chapter = BaseChapter("היה קורא", 8, 6, 2)
        val snapshot = InheritChaptersSnapshot(
            bookId = replacement, title = "תיקון על ברכות", baseId = seeded.baseId,
            rule = ChaptersBaseRule.LINKS,
            anchors = listOf(ChapterAnchor(chapter, 0, 0)),
            lineAnchors = listOf(ChapterAnchor(chapter, 2, 0)),
            replacesNative = true,
        )
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            synthesizeInheritedChapters(conn, listOf(snapshot, snapshot.copy(bookId = ordinary, replacesNative = false)))
            val judges = readInheritedChaptersJudges(conn)
            assertEquals(setOf(replacement), judges.keys, "ordinary inherited structures never become judges")
            assertEquals(listOf(BaseChapter("היה קורא", 2, null, 2)), judges.getValue(replacement).chapters)
            assertFalse(replacement in readChaptersBases(conn), "a stored judge is never an ordinary base")
            assertEquals(listOf("היה קורא" to 0L), chapters(replacement), "layout and link anchors deliberately differ")
            conn.createStatement().use { st ->
                st.executeUpdate("UPDATE line SET lineIndex = 1 WHERE id IN (SELECT lineId FROM alt_toc_entry WHERE structureId IN (SELECT id FROM alt_toc_structure WHERE bookId = $replacement))")
            }
            assertFailsWith<IllegalStateException>("a modified structure cannot reuse stale judging anchors") {
                readInheritedChaptersJudges(conn)
            }
            Unit
        }
    }

    @Test
    fun `removed or reimported native structures do not retain inherited judges`() = runBlocking {
        val seeded = seed()
        val book = bookWithLines(seeded.baseId, "תיקון על ברכות", 5)
        val snapshot = InheritChaptersSnapshot(
            bookId = book, title = "תיקון על ברכות", baseId = seeded.baseId,
            rule = ChaptersBaseRule.LINKS,
            anchors = listOf(ChapterAnchor(BaseChapter("היה קורא", 8, 6, 2), 0, 0)),
            replacesNative = true,
        )
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            synthesizeInheritedChapters(conn, listOf(snapshot))
            assertEquals(setOf(book), readInheritedChaptersJudges(conn).keys)
            conn.createStatement().use { it.executeUpdate("UPDATE alt_toc_structure SET title = 'native' WHERE bookId = $book") }
            assertTrue(readInheritedChaptersJudges(conn).isEmpty(), "reimported native data is judged on its own")
            assertTrue(book in readChaptersBases(conn))
            synthesizeInheritedChapters(conn, emptyList(), unreliableBases = listOf(book))
            assertTrue(readInheritedChaptersJudges(conn).isEmpty())
        }
    }

    @Test
    fun `a failed replacement rolls back native chapters numbers and persisted judges`() = runBlocking {
        val seeded = seed()
        val book = seeded.ownAltId
        val lineId = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.createStatement().use { st -> st.executeQuery("SELECT id FROM line WHERE bookId = $book AND lineIndex = 0").use { rs -> rs.next(); rs.getLong(1) } }
        }
        val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = book, key = "Chapters"))
        val original = repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = "ישן", level = 0, lineId = lineId))
        repo.setAltTocEntryNumber(original, 7)
        val snapshot = InheritChaptersSnapshot(
            bookId = book, title = "תיקון על ברכות", baseId = seeded.baseId,
            rule = ChaptersBaseRule.LINKS,
            anchors = listOf(ChapterAnchor(BaseChapter("היה קורא", 8, 6, 2), 0, 0)),
            replacesNative = true,
        )
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            assertFailsWith<NoSuchElementException> {
                synthesizeInheritedChapters(conn, listOf(snapshot, snapshot.copy(
                    bookId = seeded.linkedId,
                    anchors = listOf(ChapterAnchor(BaseChapter("שגוי", 0, null), 999, 0)),
                )))
            }
            assertTrue(conn.autoCommit)
            assertTrue(readInheritedChaptersJudges(conn).isEmpty(), "the first replacement's proof rolled back too")
        }
        assertEquals(listOf("ישן" to 0L), chapters(book))
        assertEquals(7, repo.getAltTocEntryNumber(original))
        assertEquals(listOf("Chapters", "Topic"), repo.getAltTocStructuresForBook(book).map { it.key }.sorted())
    }

    @Test
    fun `an unreliable base with no worked-out chapters loses its native structure`() = runBlocking {
        val seeded = seed()
        val base = repo.getBook(seeded.baseId)!!
        val maorId = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = "המאור על ברכות", heRef = "המאור על ברכות"))
        val lines = (0 until 3).map { repo.insertLine(Line(bookId = maorId, lineIndex = it, content = "מאור $it")) }
        val structure = repo.upsertAltTocStructure(AltTocStructure(bookId = maorId, key = "Chapters"))
        repo.insertAltTocEntry(AltTocEntry(structureId = structure, text = "היה קורא", level = 0, lineId = lines[0]))
        val topic = repo.upsertAltTocStructure(AltTocStructure(bookId = maorId, key = "Topic"))
        repo.insertAltTocEntry(AltTocEntry(structureId = topic, text = "נושא", level = 0, lineId = lines[1]))
        repo.updateHasAltStructures(maorId, true)

        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            synthesizeInheritedChapters(conn, emptyList(), unreliableBases = listOf(maorId, seeded.ownAltId))
        }
        assertEquals(listOf("Topic"), repo.getAltTocStructuresForBook(maorId).map { it.key })
        assertEquals(listOf("Topic"), repo.getAltTocStructuresForBook(seeded.ownAltId).map { it.key }, "only Chapters goes")
        assertTrue(lineOwners(maorId).values.all { it == "נושא" })
        assertTrue(repo.getBook(maorId)!!.hasAltStructures)
    }

    @Test
    fun `a chapter's later run is keyed after every reserved chapter and listed by line`() = runBlocking {
        val seeded = seed()
        val base = repo.getBook(seeded.baseId)!!
        val book = repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = "קרן על ברכות"))
        (0 until 8).forEach { repo.insertLine(Line(bookId = book, lineIndex = it, content = "שורה $it")) }
        val chapters = listOf(BaseChapter("מאימתי", 2, 4, 1), BaseChapter("היה קורא", 8, 6, 2), BaseChapter("מי שמתו", 12, 8, 3))
        val snapshot = InheritChaptersSnapshot(
            bookId = book, title = "קרן על ברכות", baseId = seeded.baseId, rule = ChaptersBaseRule.TITLE,
            anchors = listOf(
                ChapterAnchor(chapters[0], 4, 0),
                ChapterAnchor(chapters[2], 0, 2),
                ChapterAnchor(chapters[2], 6, 2, occurrence = 1),
            ),
            chapterCount = 3,
            dafs = listOf(listOf(DafNode("דף ב.", 4)), listOf(DafNode("דף ד.", 0)), listOf(DafNode("דף ד:", 6))),
        )
        val state = Files.createTempFile("inherit-runs-buildstate", ".db").also {
            Files.delete(it)
            BuildStateWriter().write(BuildStateSnapshot.empty(), it)
            tempFiles.add(it)
        }
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            attachEmptyBuildState(conn, state)
            synthesizeInheritedChapters(conn, listOf(snapshot), AttachedBuildStateIds(conn))
        }
        val roots = entries(book).filter { it.parentId == null }
        // מי שמתו opens the book above מאימתי: the reader lists the chapters by line.
        assertEquals(listOf("מי שמתו" to 0L, "מאימתי" to 4L, "מי שמתו" to 6L), roots.map { it.text to lineIndexOf(it) })
        assertEquals(listOf(3, 1, 3), roots.map { repo.getAltTocEntryNumber(it.id) })
        assertEquals(listOf(false, false, true), roots.map { it.isLastChild })
        assertTrue(roots.last().id > entries(book).filter { it.parentId != null }.minOf { it.id }, "after the reserved chapters")
        assertReaderOrder(book)
        assertEquals(
            mapOf(0L to "דף ד.", 1L to "דף ד.", 2L to "דף ד.", 3L to "דף ד.", 4L to "דף ב.", 5L to "דף ב.", 6L to "דף ד:", 7L to "דף ד:"),
            lineOwners(book),
        )
        // Exercise the release gate against production output, including the
        // same numbered chapter appearing on both sides of another chapter.
        val qaScript = generateSequence(Path.of("").toAbsolutePath()) { it.parent }
            .map { it.resolve("scripts/qa/check10_alt_toc_numbers.py") }
            .first { Files.isRegularFile(it) }
        val qa = ProcessBuilder("python3", qaScript.toString(), "--db", dbFile.toString())
            .redirectErrorStream(true).start()
        val output = qa.inputStream.bufferedReader().use { it.readText() }
        assertEquals(0, qa.waitFor(), output)
    }

    @Test
    fun `chapter ids are keyed by base chapter and reserved in order`() = runBlocking {
        val seeded = seed()
        val state = Files.createTempFile("inherit-chapters-buildstate", ".db").also {
            Files.delete(it)
            BuildStateWriter().write(BuildStateSnapshot.empty(), it)
            tempFiles.add(it)
        }
        run(state)
        val first = entries(seeded.dafId).filter { it.parentId == null }.associate { it.text to it.id }
        assertEquals(listOf("מאימתי", "היה קורא"), first.keys.toList())

        // Next build: the commentary gains a heading on the third chapter's amud.
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.createStatement().use { st ->
                val ours = "SELECT id FROM alt_toc_structure WHERE title = '$INHERITED_CHAPTERS_TITLE_EN'"
                st.executeUpdate("DELETE FROM line_alt_toc WHERE structureId IN ($ours)")
                st.executeUpdate("DELETE FROM alt_toc_entry WHERE structureId IN ($ours)")
                st.executeUpdate("DELETE FROM alt_toc_structure WHERE id IN ($ours)")
            }
        }
        repo.insertTocEntry(
            TocEntry(bookId = seeded.dafId, parentId = null, text = "דף ד.", level = 1, lineId = repo.getLineByIndex(seeded.dafId, 6)!!.id),
        )
        run(state)
        val second = entries(seeded.dafId).filter { it.parentId == null }.associate { it.text to it.id }
        assertEquals(listOf("מאימתי", "היה קורא", "מי שמתו"), second.keys.toList())
        assertEquals(first["מאימתי"], second["מאימתי"])
        assertEquals(first["היה קורא"], second["היה קורא"])
        assertEquals(second.getValue("היה קורא") + 1, second["מי שמתו"], "the new chapter takes its reserved id, in order")
    }

    @Test
    fun `a rerun is a no-op`() = runBlocking {
        seed()
        val state = Files.createTempFile("inherit-chapters-buildstate", ".db").also {
            Files.delete(it)
            BuildStateWriter().write(BuildStateSnapshot.empty(), it)
            tempFiles.add(it)
        }
        run(state)
        val first = dump()
        val (second, _) = run(state)
        assertEquals(InheritChaptersResult(0, 0), second)
        assertEquals(first, dump())
    }

    @Test
    fun `a rebuilt DB gets the same ids from the build state`() = runBlocking {
        val seeded = seed()
        val state = Files.createTempFile("inherit-chapters-buildstate", ".db").also {
            Files.delete(it)
            BuildStateWriter().write(BuildStateSnapshot.empty(), it)
            tempFiles.add(it)
        }
        run(state)
        val first = dump()
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.createStatement().use { st ->
                val ours = "SELECT id FROM alt_toc_structure WHERE title = '$INHERITED_CHAPTERS_TITLE_EN'"
                st.executeUpdate("DELETE FROM line_alt_toc WHERE structureId IN ($ours)")
                st.executeUpdate("DELETE FROM alt_toc_entry WHERE structureId IN ($ours)")
                st.executeUpdate("DELETE FROM alt_toc_structure WHERE id IN ($ours)")
                // A foreign row far above the issued ids must not shift them.
                st.executeUpdate(
                    "INSERT INTO alt_toc_entry (id, structureId, parentId, textId, level, lineId, isLastChild, hasChildren) " +
                        "VALUES (9000, 8888, NULL, 1, 0, 1, 0, 0)",
                )
                st.executeUpdate("UPDATE book SET hasAltStructures = 0 WHERE id IN (${seeded.linkedId}, ${seeded.dafId})")
            }
        }
        run(state)
        val rebuilt = dump().filterNot { it.startsWith("9000|") }
        assertEquals(first, rebuilt)
    }

    private val berakhot = listOf(BaseChapter("מאימתי", 2, 4), BaseChapter("היה קורא", 8, 6), BaseChapter("מי שמתו", 12, 8))

    private fun bookWithLines(baseId: Long, title: String, count: Int): Long = runBlocking {
        val base = repo.getBook(baseId)!!
        repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = title, heRef = title)).also { id ->
            (0 until count).forEach { repo.insertLine(Line(bookId = id, lineIndex = it, content = "שורה $it")) }
        }
    }

    private fun emptyBuildState(): Path = Files.createTempFile("inherit-order-buildstate", ".db").also {
        Files.delete(it)
        BuildStateWriter().write(BuildStateSnapshot.empty(), it)
        tempFiles.add(it)
    }

    private fun write(snapshots: List<InheritChaptersSnapshot>, state: Path?, file: Path = dbFile) =
        DriverManager.getConnection("jdbc:sqlite:$file").use { conn ->
            val ids = state?.let { attachEmptyBuildState(conn, it); AttachedBuildStateIds(conn) }
            synthesizeInheritedChapters(conn, snapshots, ids)
        }

    private fun dropInheritedStructures(file: Path = dbFile) = DriverManager.getConnection("jdbc:sqlite:$file").use { conn ->
        conn.createStatement().use { st ->
            val ours = "SELECT id FROM alt_toc_structure WHERE title = '$INHERITED_CHAPTERS_TITLE_EN'"
            st.executeUpdate("DELETE FROM line_alt_toc WHERE structureId IN ($ours)")
            st.executeUpdate("DELETE FROM alt_toc_entry WHERE structureId IN ($ours)")
            st.executeUpdate("UPDATE book SET hasAltStructures = 0 WHERE id IN (SELECT bookId FROM alt_toc_structure WHERE id IN ($ours))")
            st.executeUpdate("DELETE FROM alt_toc_structure WHERE id IN ($ours)")
        }
    }

    /** Every row of every table of a build state, sorted. */
    private fun dumpState(state: Path): List<String> = DriverManager.getConnection("jdbc:sqlite:$state").use { conn ->
        val tables = conn.createStatement().use { st ->
            st.executeQuery("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").use { rs ->
                buildList { while (rs.next()) add(rs.getString(1)) }
            }
        }
        tables.flatMap { table ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT * FROM \"$table\"").use { rs ->
                    val columns = rs.metaData.columnCount
                    buildList { while (rs.next()) add("$table|" + (1..columns).joinToString("|") { "${rs.getObject(it)}" }) }
                }
            }.sorted()
        }
    }

    /** A consistent copy of the test DB, also of what its open driver holds. */
    private fun copyOfDb(): Path = Files.createTempFile("inherit-order-copy", ".db").also { copy ->
        Files.delete(copy)
        tempFiles.add(copy)
        DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.prepareStatement("VACUUM INTO ?").use { st ->
                st.setString(1, copy.toString())
                st.execute()
            }
        }
    }

    /**
     * What the reader relies on, for every entry of [bookId]'s inherited
     * structure: siblings in id order are in line order, the last of them by id
     * is the one flagged last, and hasChildren and level match the tree.
     */
    private fun assertReaderOrder(bookId: Long) {
        data class Row(val id: Long, val parentId: Long?, val level: Int, val lineIndex: Long, val isLastChild: Boolean, val hasChildren: Boolean)
        val rows = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.prepareStatement(
                """
                SELECT e.id, e.parentId, e.level, l.lineIndex, e.isLastChild, e.hasChildren
                FROM alt_toc_entry e
                JOIN alt_toc_structure s ON s.id = e.structureId
                JOIN line l ON l.id = e.lineId
                WHERE s.bookId = ? AND s.title = ?
                ORDER BY e.id
                """.trimIndent(),
            ).use { st ->
                st.setLong(1, bookId)
                st.setString(2, INHERITED_CHAPTERS_TITLE_EN)
                st.executeQuery().use { rs ->
                    buildList {
                        while (rs.next()) {
                            val parentId = rs.getLong(2).let { if (rs.wasNull()) null else it }
                            add(Row(rs.getLong(1), parentId, rs.getInt(3), rs.getLong(4), rs.getInt(5) == 1, rs.getInt(6) == 1))
                        }
                    }
                }
            }
        }
        assertTrue(rows.isNotEmpty())
        val byId = rows.associateBy { it.id }
        for ((parentId, siblings) in rows.groupBy { it.parentId }) {
            val lines = siblings.map { it.lineIndex }
            assertEquals(lines.sorted(), lines, "siblings of $parentId in id order are in line order")
            assertEquals(siblings.map { it == siblings.last() }, siblings.map { it.isLastChild }, "last sibling of $parentId")
        }
        for (row in rows) {
            assertEquals(rows.any { it.parentId == row.id }, row.hasChildren, "hasChildren of ${row.id}")
            assertEquals(row.parentId?.let { byId.getValue(it).level + 1 } ?: 0, row.level, "level of ${row.id}")
        }
    }

    @Test
    fun `a chapter the commentary comes back to is listed by line and only the last by line is flagged last`() = runBlocking {
        val seeded = seed()
        val book = bookWithLines(seeded.baseId, "קרן על ברכות", 12)
        // The reviewer's repro: line order מאימתי, מאימתי, היה קורא; the
        // reserved ids alone list מאימתי, היה קורא, מאימתי.
        val snapshot = InheritChaptersSnapshot(
            bookId = book, title = "קרן על ברכות", baseId = seeded.baseId, rule = ChaptersBaseRule.TITLE,
            anchors = listOf(
                ChapterAnchor(berakhot[0], 0, 0),
                ChapterAnchor(berakhot[0], 4, 0, occurrence = 1),
                ChapterAnchor(berakhot[1], 8, 1),
            ),
            chapterCount = 3,
            dafs = listOf(listOf(DafNode("דף ב.", 0)), listOf(DafNode("(לעיל) דף ב:", 4)), listOf(DafNode("דף ג.", 8), DafNode("דף ג:", 10))),
        )
        val expectedOwners = buildMap {
            (0L..3L).forEach { put(it, "דף ב.") }
            (4L..7L).forEach { put(it, "(לעיל) דף ב:") }
            (8L..9L).forEach { put(it, "דף ג.") }
            (10L..11L).forEach { put(it, "דף ג:") }
        }
        for (state in listOf(emptyBuildState(), null)) {
            dropInheritedStructures()
            write(listOf(snapshot), state)
            val roots = entries(book).filter { it.parentId == null }
            assertEquals(listOf("מאימתי" to 0L, "מאימתי" to 4L, "היה קורא" to 8L), roots.map { it.text to lineIndexOf(it) })
            assertEquals(listOf(false, false, true), roots.map { it.isLastChild })
            assertEquals(listOf(true, true, true), roots.map { it.hasChildren })
            assertEquals(
                listOf(listOf("דף ב."), listOf("(לעיל) דף ב:"), listOf("דף ג.", "דף ג:")),
                roots.map { root -> entries(book).filter { it.parentId == root.id }.map { it.text } },
            )
            assertReaderOrder(book)
            assertEquals(expectedOwners, lineOwners(book))
        }
    }

    @Test
    fun `the Keren LeDavid on Sukkah shape lists its chapters in reading order with the ids it reserved`() = runBlocking {
        val seeded = seed()
        val sukkah = listOf(
            BaseChapter("סוכה", 1, 4), BaseChapter("הישן", 2, 41), BaseChapter("לולב הגזול", 3, 59), BaseChapter("לולב וערבה", 4, 85),
        )
        // As in the layout test: לח. and "(לעיל) לא." (לולב הגזול), "(לעיל) ט." and יא. (סוכה), then לא: and מב.
        val headings = listOf(
            ChaptersHeading(0, "קרן לדוד על סוכה", id = 1),
            ChaptersHeading(2, "דף לח.", id = 2, parentId = 1),
            ChaptersHeading(4, "(לעיל) דף לא.", id = 3, parentId = 1),
            ChaptersHeading(6, "(לעיל) דף ט.", id = 4, parentId = 1),
            ChaptersHeading(9, "דף יא.", id = 5, parentId = 1),
            ChaptersHeading(12, "דף לא:", id = 6, parentId = 1),
            ChaptersHeading(14, "דף מב.", id = 7, parentId = 1),
        )
        val book = bookWithLines(seeded.baseId, "קרן לדוד על סוכה", 16)
        val anchors = computeChapterAnchors(sukkah, (0L..15L).toList(), headings, emptyMap(), dafChapters = sukkah)
        val layout = layoutChapters(sukkah, anchors, headings, sukkah)!!
        val snapshot = InheritChaptersSnapshot(
            bookId = book, title = "קרן לדוד על סוכה", baseId = seeded.baseId, rule = ChaptersBaseRule.TITLE,
            anchors = layout.anchors, chapterCount = sukkah.size, dafs = layout.dafs, lineAnchors = anchors,
        )
        val state = emptyBuildState()
        write(listOf(snapshot), state)

        val all = entries(book)
        val roots = all.filter { it.parentId == null }
        assertEquals(listOf("לולב הגזול" to 2L, "סוכה" to 6L, "לולב הגזול" to 12L), roots.map { it.text to lineIndexOf(it) })
        assertEquals(listOf(false, false, true), roots.map { it.isLastChild })
        assertEquals(
            listOf(listOf("דף לח.", "(לעיל) דף לא."), listOf("(לעיל) דף ט.", "דף יא."), listOf("דף לא:", "דף מב.")),
            roots.map { root -> all.filter { it.parentId == root.id }.map { it.text } },
        )
        assertReaderOrder(book)
        assertEquals(
            buildMap {
                (2L..3L).forEach { put(it, "דף לח.") }
                (4L..5L).forEach { put(it, "(לעיל) דף לא.") }
                (6L..8L).forEach { put(it, "(לעיל) דף ט.") }
                (9L..11L).forEach { put(it, "דף יא.") }
                (12L..13L).forEach { put(it, "דף לא:") }
                (14L..15L).forEach { put(it, "דף מב.") }
            },
            lineOwners(book),
        )

        // The chapters keep the ids keyed to them — סוכה (1), לולב הגזול (3), its later run (5) — in line
        // order, and every daf keeps the id of its own key.
        val keyed = DriverManager.getConnection("jdbc:sqlite:$state").use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT ancestor_path, id FROM id_alt_toc_entry").use { rs ->
                    buildMap { while (rs.next()) put(rs.getString(1), rs.getLong(2)) }
                }
            }
        }
        assertEquals(listOf("1", "3", "5").map { keyed.getValue(it) }.sorted(), roots.map { it.id })
        val daf = all.associate { it.text to it.id }
        assertEquals(keyed["1/1"], daf["(לעיל) דף ט."])
        assertEquals(keyed["3/2"], daf["(לעיל) דף לא."])
        assertEquals(keyed["5/2"], daf["דף מב."])

        // The next build, from the same state, writes the same rows.
        val first = dump()
        dropInheritedStructures()
        write(listOf(snapshot), state)
        assertEquals(first, dump())
    }

    @Test
    fun `out-of-order chapters opened above the first are listed where they stand`() = runBlocking {
        val seeded = seed()
        // As in the layout test: קרן לדוד על שבת opens with "דף קלה." and "דף קנג:", then כא: and נד:.
        val shabbat = listOf(
            BaseChapter("יציאות השבת", 1, 4), BaseChapter("במה מדליקין", 2, 41), BaseChapter("כירה", 3, 73),
            BaseChapter("רבי אליעזר דמילה", 4, 260), BaseChapter("מי שהחשיך", 5, 300),
        )
        val headings = listOf(
            ChaptersHeading(0, "קרן לדוד על שבת", id = 1),
            ChaptersHeading(2, "דף קלה.", id = 2, parentId = 1),
            ChaptersHeading(3, "הערה", id = 3, parentId = 2),
            ChaptersHeading(4, "דף קנג:", id = 4, parentId = 1),
            ChaptersHeading(8, "דף כא:", id = 5, parentId = 1),
            ChaptersHeading(24, "דף כה.", id = 6, parentId = 1),
            ChaptersHeading(33, "דף נד:", id = 7, parentId = 1),
        )
        val book = bookWithLines(seeded.baseId, "קרן לדוד על שבת", 41)
        val anchors = computeChapterAnchors(shabbat, (0L..40L).toList(), headings, emptyMap(), dafChapters = shabbat)
        val layout = layoutChapters(shabbat, anchors, headings, shabbat)!!
        assertTrue(layout.anchors.all { it.occurrence == 0 }, "no chapter is split")
        write(
            listOf(
                InheritChaptersSnapshot(
                    bookId = book, title = "קרן לדוד על שבת", baseId = seeded.baseId, rule = ChaptersBaseRule.TITLE,
                    anchors = layout.anchors, chapterCount = shabbat.size, dafs = layout.dafs, lineAnchors = anchors,
                ),
            ),
            emptyBuildState(),
        )
        assertEquals(
            listOf("רבי אליעזר דמילה" to 2L, "מי שהחשיך" to 4L, "במה מדליקין" to 8L, "כירה" to 33L),
            chapters(book),
        )
        assertEquals(listOf(false, false, false, true), entries(book).filter { it.parentId == null }.map { it.isLastChild })
        assertReaderOrder(book)
        assertEquals("הערה", lineOwners(book)[3])
        assertEquals("דף כה.", lineOwners(book)[30])
    }

    @Test
    fun `a commentary that comes back to a chapter from the DB is listed by line`() = runBlocking {
        val seeded = seed()
        // אמת ליעקב על ברכות: מאימתי (ב:), היה קורא (ג., ג:), and a "(לעיל) דף ב:" section back in מאימתי.
        val tail = (7 until 9).map { i ->
            repo.insertLine(Line(bookId = seeded.dafId, lineIndex = i, content = if (i == 7) "(לעיל) דף ב:" else "פירוש $i"))
        }
        repo.insertTocEntry(TocEntry(bookId = seeded.dafId, parentId = null, text = "(לעיל) דף ב:", level = 1, lineId = tail[0]))
        run(emptyBuildState())
        assertEquals(listOf("מאימתי" to 1L, "היה קורא" to 3L, "מאימתי" to 7L), chapters(seeded.dafId))
        assertEquals(listOf(false, false, true), entries(seeded.dafId).filter { it.parentId == null }.map { it.isLastChild })
        assertReaderOrder(seeded.dafId)
        assertReaderOrder(seeded.linkedId)
        assertEquals("(לעיל) דף ב:", lineOwners(seeded.dafId)[8])
    }

    @Test
    fun `structures whose chapters are in line order are written exactly as before`() = runBlocking {
        val seeded = seed()
        // Besides the two seeded books: nested dafs, a daf on its chapter's line, chapters
        // without material or without dafs, and a book opening on its second chapter.
        val nested = bookWithLines(seeded.baseId, "נטוע על ברכות", 12)
        val sparse = bookWithLines(seeded.baseId, "דליל על ברכות", 6)
        val synthetic = listOf(
            InheritChaptersSnapshot(
                bookId = nested, title = "נטוע על ברכות", baseId = seeded.baseId, rule = ChaptersBaseRule.TITLE,
                anchors = listOf(ChapterAnchor(berakhot[0], 1, 0), ChapterAnchor(berakhot[1], 5, 1), ChapterAnchor(berakhot[2], 9, 2)),
                chapterCount = 3,
                dafs = listOf(
                    listOf(DafNode("דף ב.", 1, listOf(DafNode("הערה", 2), DafNode("עוד הערה", 3))), DafNode("דף ב:", 4)),
                    listOf(DafNode("דף ג.", 5, listOf(DafNode("סימן", 6, listOf(DafNode("פרט", 7)))))),
                    emptyList(),
                ),
            ),
            InheritChaptersSnapshot(
                bookId = sparse, title = "דליל על ברכות", baseId = seeded.baseId, rule = ChaptersBaseRule.TITLE,
                anchors = listOf(ChapterAnchor(berakhot[1], 0, 1), ChapterAnchor(berakhot[2], 3, 2)),
                chapterCount = 3,
                dafs = listOf(listOf(DafNode("דף ג.", 0)), listOf(DafNode("דף ד.", 3), DafNode("דף ד:", 5))),
            ),
        )
        val seededSnapshots = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { readInheritChaptersSnapshots(it) }
        assertEquals(setOf(seeded.linkedId, seeded.dafId), seededSnapshots.map { it.bookId }.toSet())
        val ordinary = (seededSnapshots + synthetic).sortedBy { it.bookId }
        assertTrue(ordinary.all { s -> s.anchors.all { it.occurrence == 0 } && s.anchors.zipWithNext().all { (a, b) -> a.lineIndex <= b.lineIndex } })

        /** (DB rows, build-state rows) of [build] writing [snapshots] on a fresh copy, then rebuilding from its state. */
        fun outcome(snapshots: List<InheritChaptersSnapshot>, stable: Boolean, build: (Connection, List<InheritChaptersSnapshot>, AttachedBuildStateIds?) -> Unit): List<List<String>> {
            val copy = copyOfDb()
            val state = if (stable) emptyBuildState() else null
            fun once() = DriverManager.getConnection("jdbc:sqlite:$copy").use { conn ->
                val ids = state?.let { attachEmptyBuildState(conn, it); AttachedBuildStateIds(conn) }
                build(conn, snapshots, ids)
            }
            once()
            val first = dump(copy)
            dropInheritedStructures(copy)
            once()
            return listOf(first, dump(copy), state?.let(::dumpState).orEmpty())
        }
        val current: (Connection, List<InheritChaptersSnapshot>, AttachedBuildStateIds?) -> Unit = { conn, s, ids -> synthesizeInheritedChapters(conn, s, ids) }
        val before: (Connection, List<InheritChaptersSnapshot>, AttachedBuildStateIds?) -> Unit = { conn, s, ids -> legacySynthesizeInheritedChapters(conn, s, ids) }

        for (stable in listOf(true, false)) {
            val expected = outcome(ordinary, stable, before)
            assertTrue(expected[0].any { it.contains(INHERITED_CHAPTERS_TITLE_EN) }, "the structures were written")
            assertEquals(expected, outcome(ordinary, stable, current), "stable ids: $stable")
        }

        // The comparison sees the change where there is one: a later run listed before a reserved chapter.
        val split = synthetic[1].copy(
            anchors = listOf(ChapterAnchor(berakhot[0], 0, 0), ChapterAnchor(berakhot[0], 2, 0, occurrence = 1), ChapterAnchor(berakhot[1], 4, 1)),
            dafs = listOf(listOf(DafNode("דף ב.", 0)), listOf(DafNode("(לעיל) דף ב.", 2)), listOf(DafNode("דף ג.", 4))),
        )
        assertNotEquals(outcome(listOf(split), true, before)[0], outcome(listOf(split), true, current)[0])
    }
}

/**
 * The writer as of 0aeb0df4, before a sibling group's ids followed line order:
 * the oracle ordinary structures must still match row for row.
 */
private fun legacySynthesizeInheritedChapters(
    conn: Connection,
    snapshots: List<InheritChaptersSnapshot>,
    stableIds: AttachedBuildStateIds?,
) {
    conn.autoCommit = false
    try {
        for (snapshot in snapshots) legacyWriteInheritedChapters(conn, snapshot, stableIds)
        conn.prepareStatement(
            """
            UPDATE book SET hasAltStructures = 1
            WHERE hasAltStructures = 0
              AND EXISTS (SELECT 1 FROM alt_toc_structure s WHERE s.bookId = book.id AND s.key = ? AND s.title = ?)
            """.trimIndent(),
        ).use { st ->
            st.setString(1, CHAPTERS_STRUCTURE_KEY)
            st.setString(2, INHERITED_CHAPTERS_TITLE_EN)
            st.executeUpdate()
        }
        conn.commit()
    } finally {
        conn.autoCommit = true
    }
}

private fun legacyWriteInheritedChapters(conn: Connection, snapshot: InheritChaptersSnapshot, stableIds: AttachedBuildStateIds?) {
    val structureId = stableIds?.altTocStructureId(snapshot.bookId, CHAPTERS_STRUCTURE_KEY)
        ?: (legacyMaxId(conn, "alt_toc_structure") + 1)
    conn.prepareStatement(
        "INSERT INTO alt_toc_structure (id, bookId, key, title, heTitle) VALUES (?, ?, ?, ?, ?)",
    ).use { st ->
        st.setLong(1, structureId)
        st.setLong(2, snapshot.bookId)
        st.setString(3, CHAPTERS_STRUCTURE_KEY)
        st.setString(4, INHERITED_CHAPTERS_TITLE_EN)
        st.setString(5, SefariaAltStructureNames.forKey(CHAPTERS_STRUCTURE_KEY) ?: snapshot.title)
        st.executeUpdate()
    }

    data class Pending(
        val id: Long,
        val parentId: Long?,
        val text: String,
        val level: Int,
        val lineIndex: Long,
        val hasChildren: Boolean,
        val isLastChild: Boolean,
    )

    var nextEntryId = legacyMaxId(conn, "alt_toc_entry")
    fun entryId(path: String): Long = stableIds?.altTocEntryId(structureId, path) ?: ++nextEntryId

    val chapterIds = (0 until snapshot.chapterCount).map { entryId(altTocChildPath("", it + 1)) }
    var laterRuns = 0
    val pending = mutableListOf<Pending>()
    fun addDafs(nodes: List<DafNode>, parentId: Long, parentPath: String, level: Int) {
        nodes.forEachIndexed { i, node ->
            val path = altTocChildPath(parentPath, i + 1)
            val id = entryId(path)
            pending += Pending(id, parentId, node.text, level, node.lineIndex, node.children.isNotEmpty(), i == nodes.lastIndex)
            addDafs(node.children, id, path, level + 1)
        }
    }
    snapshot.anchors.forEachIndexed { i, anchor ->
        val path = altTocChildPath("", if (anchor.occurrence == 0) anchor.index + 1 else snapshot.chapterCount + ++laterRuns)
        val id = if (anchor.occurrence == 0) chapterIds[anchor.index] else entryId(path)
        val dafs = snapshot.dafs[i]
        pending += Pending(id, null, anchor.chapter.text, 0, anchor.lineIndex, dafs.isNotEmpty(), i == snapshot.anchors.lastIndex)
        addDafs(dafs, id, path, 1)
    }

    val lines = mutableListOf<Pair<Long, Long>>()
    conn.prepareStatement("SELECT id, lineIndex FROM line WHERE bookId = ? ORDER BY lineIndex").use { st ->
        st.setLong(1, snapshot.bookId)
        st.executeQuery().use { rs -> while (rs.next()) lines += rs.getLong(1) to rs.getLong(2) }
    }
    val lineIdByIndex = lines.associate { it.second to it.first }
    conn.prepareStatement(
        """
        INSERT INTO alt_toc_entry
            (id, structureId, parentId, textId, level, lineId, isLastChild, hasChildren)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """.trimIndent(),
    ).use { st ->
        for (entry in pending) {
            st.setLong(1, entry.id)
            st.setLong(2, structureId)
            if (entry.parentId != null) st.setLong(3, entry.parentId) else st.setNull(3, java.sql.Types.INTEGER)
            st.setLong(4, legacyTocTextIdFor(conn, entry.text, stableIds))
            st.setInt(5, entry.level)
            st.setLong(6, lineIdByIndex.getValue(entry.lineIndex))
            st.setInt(7, if (entry.isLastChild) 1 else 0)
            st.setInt(8, if (entry.hasChildren) 1 else 0)
            st.addBatch()
        }
        st.executeBatch()
    }

    val owners = pending.sortedWith(compareBy({ it.lineIndex }, { it.level }))
    conn.prepareStatement(
        "INSERT OR REPLACE INTO line_alt_toc (lineId, structureId, altTocEntryId) VALUES (?, ?, ?)",
    ).use { st ->
        var next = 0
        var owner: Long? = null
        for ((lineId, lineIndex) in lines) {
            while (next < owners.size && owners[next].lineIndex <= lineIndex) owner = owners[next++].id
            val entryId = owner ?: continue
            st.setLong(1, lineId)
            st.setLong(2, structureId)
            st.setLong(3, entryId)
            st.addBatch()
        }
        st.executeBatch()
    }
}

private fun legacyMaxId(conn: Connection, table: String): Long =
    conn.prepareStatement("SELECT COALESCE(MAX(id), 0) FROM $table").use { st ->
        st.executeQuery().use { rs -> rs.next(); rs.getLong(1) }
    }

private fun legacyTocTextIdFor(conn: Connection, text: String, stableIds: AttachedBuildStateIds?): Long {
    conn.prepareStatement("SELECT id FROM tocText WHERE text = ?").use { st ->
        st.setString(1, text)
        st.executeQuery().use { rs -> if (rs.next()) return rs.getLong(1) }
    }
    val id = stableIds?.tocTextId(text) ?: (legacyMaxId(conn, "tocText") + 1)
    conn.prepareStatement("INSERT INTO tocText (id, text) VALUES (?, ?)").use { st ->
        st.setLong(1, id)
        st.setString(2, text)
        st.executeUpdate()
    }
    return id
}
