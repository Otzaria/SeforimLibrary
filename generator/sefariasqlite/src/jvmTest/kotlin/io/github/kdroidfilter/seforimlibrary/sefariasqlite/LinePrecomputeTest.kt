package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.encodeBareAngleBrackets
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.LegacyLineKey
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

/**
 * [precomputeLineData] hoists per-line derivations out of the serial insert loop
 * in [SefariaDirectImporter] onto the parallel parse workers. The loop's id
 * allocation is keyed on those values, so any divergence from the expressions
 * the loop used to evaluate inline would silently renumber lines across builds.
 * These tests pin the hoisted values to the original inline expressions.
 */
class LinePrecomputeTest {

    private val lines = listOf(
        "<h1>בְּרֵאשִׁ֖ית</h1>",                 // heading, nikud + teamim
        "בְּרֵאשִׁית בָּרָא אֱלֹהִים",             // plain, nikud only
        "<p>ויאמר אלהים &nbsp; יהי אור</p>",     // entity + tags
        "<h3>פרק ב</h3>",                        // h3 heading
        "",                                       // empty line
        "<h4>סימן א</h4><b>טקסט</b>",             // h4 heading + markup
    )

    private fun payload(
        lines: List<String> = this.lines,
        refEntries: List<RefEntry> = listOf(
            // lineIndex is 1-based in RefEntry; the loop keyed on lineIndex - 1.
            RefEntry(ref = "Genesis 1:1", heRef = "בראשית א׳:א׳", path = "p", lineIndex = 2),
            RefEntry(ref = "Genesis 1:2", heRef = "בראשית א׳:ב׳", path = "p", lineIndex = 3),
        ),
    ) = BookPayload(
        heTitle = "ספר בדיקה", enTitle = "Test Book", categoriesHe = listOf("תנך"),
        lines = lines, refEntries = refEntries, headings = emptyList(), authors = emptyList(),
        description = null, heShortDesc = null, pubDates = emptyList(), altStructures = emptyList(),
    )

    @Test
    fun hoistedValuesMatchTheInlineExpressions() {
        val p = payload()
        assertSame(p, p.precomputeLineData(), "precomputeLineData must return the same payload instance")
        val pre = requireNotNull(p.precomputed)

        // refsByLineIndex: keyed on lineIndex - 1, exactly as the loop built it.
        assertEquals(p.refEntries.associateBy { it.lineIndex - 1 }, pre.refsByLineIndex)
        assertEquals(setOf(1, 2), pre.refsByLineIndex.keys)

        assertEquals(p.lines.size, pre.lineCount)
        val hashes = requireNotNull(pre.lineKeyHashes)
        val charCounts = requireNotNull(pre.lineCharCounts)
        val isHeading = requireNotNull(pre.lineIsHeading)
        assertEquals(p.lines.size, hashes.size)
        assertEquals(p.lines.size, charCounts.size)
        assertEquals(p.lines.size, isHeading.size)

        p.lines.forEachIndexed { idx, content ->
            val refEntry = pre.refsByLineIndex[idx]
            assertContentEquals(
                IdAllocatorBindings.lineNaturalKeyHash(content),
                hashes[idx],
                "hash mismatch at line $idx",
            )
            assertContentEquals(
                LegacyLineKey.hash(content, refEntry?.heRef),
                requireNotNull(pre.legacyLineKeyHashes)[idx],
                "legacy hash mismatch at line $idx",
            )
            assertEquals(20, hashes[idx].size, "natural key hash must stay 20 bytes at line $idx")
            assertEquals(countVisibleChars(content), charCounts[idx], "charCount mismatch at line $idx")
            assertEquals(
                content.contains("<h1>") || content.contains("<h2>") ||
                    content.contains("<h3>") || content.contains("<h4>"),
                isHeading[idx],
                "heading flag mismatch at line $idx",
            )
        }
        // Sanity: the fixture actually exercises both branches.
        assertTrue(isHeading[0] && isHeading[3] && isHeading[5])
        assertTrue(!isHeading[1] && !isHeading[2] && !isHeading[4])

        val (teamim, nekudot) = detectTeamimAndNekudot(p.lines)
        assertEquals(teamim, pre.hasTeamim)
        assertEquals(nekudot, pre.hasNekudot)
        assertTrue(pre.hasTeamim && pre.hasNekudot, "fixture should carry both teamim and nekudot")
    }

    @Test
    fun storedLinesMatchTheInlineExpressions() {
        val refLink = """<a class="refLink" data-ref="Genesis 1:1" href="/Genesis.1.1">שם</a>"""
        val p = payload(
            lines = listOf(
                "<h1>ברכות</h1>",
                "מאימתי קורין - פירוש הדיבור",
                "(א-ג)",
                "כתב <חסר> כאן",
                "ראה $refLink בפנים",
                "הערה<i data-commentator=\"Notes\" data-order=\"1\"></i>",
                "",
            ),
        ).copy(boldDashDibburim = true, cleanShiftByLineIndex = mapOf(1 to 3, 3 to 7))
        val stored = requireNotNull(p.precomputeLineData().precomputed?.storedLines)

        p.lines.forEachIndexed { idx, content ->
            val visible = encodeBareAngleBrackets(content)
            val bolded = SefariaTalmudDibburBold.bold(visible)
            val refLinks = stripSefariaRefLinks(bolded)
            assertEquals(refLinks.content, stored.contents[idx], "content mismatch at line $idx")
            assertEquals(bolded != visible, stored.boldedLineIndexes[idx], "bold flag mismatch at line $idx")
            assertEquals(
                refLinks.anchors.ifEmpty { null }, stored.refLinkAnchors[idx], "ref link mismatch at line $idx",
            )
            assertEquals(
                SefariaRangeMarkerLines.isRangeMarker(content),
                stored.rangeMarkerLineIndexes[idx],
                "range marker mismatch at line $idx",
            )
        }
        assertEquals(SefariaInlineAnchors.collectInlineLines(p.lines, p.precomputed!!.refsByLineIndex), stored.inlineLines)
        // Encoding and a removed ref link void the source offsets and keep the prefix length; bolding does not.
        assertEquals(
            mapOf(1 to 3, 3 to cleanedLineShift(7), 4 to cleanedLineShift(0)), stored.anchorCleanShifts,
        )
        // Sanity: the fixture actually exercises every branch.
        assertTrue(stored.boldedLineIndexes[1] && stored.rangeMarkerLineIndexes[2])
        assertEquals(setOf(4), stored.refLinkAnchors.keys)
        assertEquals(listOf(5), stored.inlineLines.map { it.index })
        assertSame(p.lines[2], stored.contents[2], "an unchanged line must not be copied")
    }

    @Test
    fun siddurCorrectionsCountVisibleBracketsButKeepBothSourceKeys() {
        val book = "Siddur Edot HaMizrach"
        val source = "(רחיטנו) רַהִיטֵ֖נוּ בְּרוֹתִֽים׃ אֲנִי֙ חֲבַצֶּ֣לֶת הַשָּׁר֔וֹן ... (לכי) לָ֛ךְ רַעְיָתִ֥י"
        val refs = listOf(
            RefEntry("$book, Song of Songs,  5", "שיר השירים ה", "p", 1),
            RefEntry("$book, Kabbalat Shabbat,  5", "קבלת שבת ה", "p", 2),
        )
        val p = payload(listOf(source, source), refs).copy(enTitle = book).precomputeLineData()
        val pre = requireNotNull(p.precomputed)
        val stored = requireNotNull(pre.storedLines)
        val counts = requireNotNull(pre.lineCharCounts)
        assertTrue("׃ <br><br>אֲנִי֙" in stored.contents[0])
        assertEquals(source.length + 4, counts[0])
        assertEquals(countVisibleChars(stored.contents[0]), counts[0])
        assertSame(source, stored.contents[1])
        assertEquals(source.length, counts[1])
        assertEquals(mapOf(0 to cleanedLineShift(0)), stored.anchorCleanShifts)
        for (idx in refs.indices) {
            assertSame(source, p.lines[idx])
            assertContentEquals(IdAllocatorBindings.lineNaturalKeyHash(source), pre.lineKeyHashes!![idx])
            assertContentEquals(LegacyLineKey.hash(source, refs[idx].heRef), pre.legacyLineKeyHashes!![idx])
        }
    }

    @Test
    fun heRefNeverEntersTheNaturalKey() {
        val p = payload().precomputeLineData()
        val pre = requireNotNull(p.precomputed)
        val hashes = pre.lineKeyHashes!!
        // Line 1 has a heRef; line 0 has none — both keyed on content alone.
        assertContentEquals(IdAllocatorBindings.lineNaturalKeyHash(p.lines[1]), hashes[1])
        assertContentEquals(IdAllocatorBindings.lineNaturalKeyHash(p.lines[0]), hashes[0])
        // The legacy array still carries the heRef — it only seeds the shim.
        assertContentEquals(
            LegacyLineKey.hash("anything", "בראשית א׳:א׳"),
            pre.legacyLineKeyHashes!![1],
        )
    }

    @Test
    fun emptyBookProducesEmptyArrays() {
        val p = payload(lines = emptyList(), refEntries = emptyList()).precomputeLineData()
        val pre = requireNotNull(p.precomputed)
        assertEquals(0, pre.lineCount)
        assertEquals(0, pre.lineKeyHashes!!.size)
        assertEquals(0, pre.legacyLineKeyHashes!!.size)
        assertEquals(0, pre.lineCharCounts!!.size)
        assertEquals(0, pre.lineIsHeading!!.size)
    }

    @Test
    fun releaseDropsPerLineArraysButKeepsRefsAndCount() {
        val p = payload().precomputeLineData()
        val pre = requireNotNull(p.precomputed)
        val refs = pre.refsByLineIndex
        val count = pre.lineCount

        pre.release()

        assertNull(pre.lineKeyHashes)
        assertNull(pre.legacyLineKeyHashes)
        assertNull(pre.lineCharCounts)
        assertNull(pre.lineIsHeading)
        assertNull(pre.storedLines)
        // The inline-anchor pass holds refsByLineIndex for the whole build, and
        // the insert loop asserts lineCount against payload.lines.size.
        assertSame(refs, pre.refsByLineIndex)
        assertEquals(count, pre.lineCount)
        assertEquals(p.lines.size, pre.lineCount)
        // Release is idempotent.
        pre.release()
        assertNull(pre.lineKeyHashes)
    }

    @Test
    fun precomputedIsExcludedFromDataClassIdentity() {
        val a = payload()
        val b = payload()
        a.precomputeLineData()
        assertEquals(a, b, "precomputed must not participate in equals")
        assertEquals(a.hashCode(), b.hashCode(), "precomputed must not participate in hashCode")
        // copy() carries constructor properties only — a copied payload has no
        // precompute and would trip the insert loop's guard.
        assertNull(a.copy().precomputed)
    }

    @Test
    fun missingPrecomputeIsDetectable() {
        // The insert loop's guard: a payload that never went through
        // readBooksInParallel has no precompute at all.
        assertNull(payload().precomputed)
        val released = payload().precomputeLineData().precomputed!!
        released.release()
        assertFailsWith<NullPointerException> { released.lineKeyHashes!! }
    }

    @Test
    fun concurrentPrecomputeMatchesSerialPrecompute() = runBlocking {
        // The hoisted helpers (lineNaturalKeyHash / countVisibleChars /
        // detectTeamimAndNekudot) now run on up to FILE_PARALLELISM workers.
        val serial = payload().precomputeLineData().precomputed!!
        val parallel = coroutineScope {
            (0 until 64).map { async(Dispatchers.IO) { payload().precomputeLineData().precomputed!! } }.awaitAll()
        }
        for (pre in parallel) {
            assertEquals(serial.hasTeamim, pre.hasTeamim)
            assertEquals(serial.hasNekudot, pre.hasNekudot)
            assertEquals(serial.refsByLineIndex, pre.refsByLineIndex)
            assertContentEquals(serial.lineCharCounts, pre.lineCharCounts)
            assertContentEquals(serial.lineIsHeading, pre.lineIsHeading)
            serial.lineKeyHashes!!.forEachIndexed { idx, expected ->
                assertContentEquals(expected, pre.lineKeyHashes!![idx], "hash mismatch at line $idx")
            }
            serial.legacyLineKeyHashes!!.forEachIndexed { idx, expected ->
                assertContentEquals(expected, pre.legacyLineKeyHashes!![idx], "legacy hash mismatch at line $idx")
            }
        }
    }
}
