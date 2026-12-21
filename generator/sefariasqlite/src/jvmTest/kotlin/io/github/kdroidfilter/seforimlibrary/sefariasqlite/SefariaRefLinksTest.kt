package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.core.models.LinkSuppressedSide
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** Otzaria/otzaria#7617: Sefaria's `<a data-ref>` links become real links or plain text. */
class SefariaRefLinksTest {

    // ---- stripping -------------------------------------------------------------------------

    @Test
    fun stripsTheWrapperAndAnchorsItsVisibleText() {
        // Real shape: Talmud Eser HaSefirot, Section IV, List of Answers on Topics 51:1.
        val line = """<small>(<a data-ref="Talmud Eser HaSefirot, Section IV, List of Questions on Topics 117" """ +
            """href="/Talmud_Eser_HaSefirot,_Section_IV,_List_of_Questions_on_Topics_117">לשאלה</a>)</small> בהתחשב"""
        val strip = stripSefariaRefLinks(line)
        assertEquals("<small>(לשאלה)</small> בהתחשב", strip.content)
        assertEquals(
            listOf(SefariaRefAnchor("Talmud Eser HaSefirot, Section IV, List of Questions on Topics 117", 1, 6)),
            strip.anchors,
        )
        // Tags are invisible: the visible length, and so every other anchor offset, is unchanged.
        assertEquals(countVisibleChars(line), countVisibleChars(strip.content))
    }

    @Test
    fun unescapesAndDeunderscoresTheRef() {
        val line = """לחץ <a class="refLink" data-ref="Kol Yaakov, Yoreh De&#39;ah 270:1:1" href="/x">כאן.</a> &amp; """ +
            """<a class="refLink" data-ref="Derashat_Shabbat_HaGadol" href="/Derashat_Shabbat_HaGadol">לחצו כאן</a>"""
        val strip = stripSefariaRefLinks(line)
        assertEquals("לחץ כאן. &amp; לחצו כאן", strip.content)
        assertEquals(
            listOf(
                SefariaRefAnchor("Kol Yaakov, Yoreh De'ah 270:1:1", 4, 8),
                // The entity counts as one visible char.
                SefariaRefAnchor("Derashat Shabbat HaGadol", 11, 19),
            ),
            strip.anchors,
        )
    }

    @Test
    fun keepsEveryOtherAnchorAndTag() {
        val line = """<a href="https://example.org">חוץ</a> <a href="#n1"><b>הערה</b></a> <a name="x"></a>"""
        assertSame(line, stripSefariaRefLinks(line).content)
        val noAnchor = "<b>אין כאן</b> קישור"
        assertSame(noAnchor, stripSefariaRefLinks(noAnchor).content)
    }

    @Test
    fun stripsASefariaSitePathWithoutAnchoringIt() {
        val strip = stripSefariaRefLinks("""ראה <a href="/Genesis.1.1"><b>שם</b></a>.""")
        assertEquals("ראה <b>שם</b>.", strip.content)
        assertTrue(strip.anchors.isEmpty())
    }

    @Test
    fun nestedKeptAnchorClosesInOrder() {
        val strip = stripSefariaRefLinks("""<a data-ref="A 1">א<a href="#n">ב</a>ג</a>ד""")
        assertEquals("""א<a href="#n">ב</a>גד""", strip.content)
        assertEquals(listOf(SefariaRefAnchor("A 1", 0, 3)), strip.anchors)
    }

    @Test
    fun anEmptyOrUnclosedWrapperIsHandled() {
        assertEquals(stripSefariaRefLinks("""א<a data-ref="A 1"></a>ב""").let { it.content to it.anchors }, "אב" to emptyList())
        assertEquals(
            listOf(SefariaRefAnchor("A 1", 1, 3)),
            stripSefariaRefLinks("""א<a data-ref="A 1">בג""").anchors,
        )
        // A bare "<" is text, not the start of a tag that could swallow the anchor.
        assertEquals("1 < 2 שם", stripSefariaRefLinks("""1 < 2 <a data-ref="A 1">שם</a>""").content)
        // A self-closing <a/> inside the wrapper opens nothing: the wrapper's </a> still closes it.
        val selfClosing = stripSefariaRefLinks("""<a data-ref="A 1">א<a id="n"/>ב</a>ג""")
        assertEquals("""א<a id="n"/>בג""", selfClosing.content)
        assertEquals(listOf(SefariaRefAnchor("A 1", 0, 2)), selfClosing.anchors)
    }

    // ---- title aliases ---------------------------------------------------------------------

    private val titles = mapOf(
        "kol yaakov on shulchan arukh" to 1L,
        "kol yaakov" to 1L,
        "rashi" to 2L,
        "talmud eser hasefirot" to 3L,
    )
    private val rewrite = sefariaRefTitleRewriter(titles) {
        mapOf(1L to "Kol Yaakov on Shulchan Arukh", 2L to "Rashi", 3L to "Talmud Eser HaSefirot")[it]
    }

    @Test
    fun rewritesAnAliasTitleToThePrimaryOne() {
        assertEquals("Kol Yaakov on Shulchan Arukh, Orach Chayim 32:1:1", rewrite("Kol Yaakov, Orach Chayim 32:1:1"))
        assertEquals("Kol Yaakov on Shulchan Arukh 5", rewrite("Kol Yaakov 5"))
        assertEquals(
            "Talmud Eser HaSefirot, Section IV, List of Questions on Topics 117",
            rewrite("Talmud Eser HaSefirot, Section IV, List of Questions on Topics 117"),
        )
    }

    @Test
    fun neverTakesAShorterTitleInsideAnUnknownOne() {
        assertEquals("Rashi on Unknown Book 1:1", rewrite("Rashi on Unknown Book 1:1"))
        assertEquals("Unknown, Section 1", rewrite("Unknown, Section 1"))
    }

    // ---- resolution ------------------------------------------------------------------------

    private class Fixture {
        val entries = mutableListOf<RefEntry>()
        val lines = mutableListOf<SefariaRefLinkLine>()

        /** A line at 0-based [index]; its ref spelled the way the payload reader writes it. */
        fun line(index: Int, ref: String, vararg targets: String, at: Int = 0) {
            entries += RefEntry(ref, ref, PATH, index + 1)
            if (targets.isNotEmpty()) {
                lines += SefariaRefLinkLine(PATH, index, ref, targets.map { SefariaRefAnchor(it, at, at + 5) })
            }
        }

        fun resolve(rewrite: (String) -> String = { it }): SefariaRefLinkResolution {
            val refsByBase = HashMap<String, RefEntry>()
            for (entry in entries) {
                val base = canonicalBase(entry.ref)
                if (refsByBase[base].let { it == null || entry.lineIndex < it.lineIndex }) refsByBase[base] = entry
            }
            return resolveSefariaRefLinks(lines, entries.groupBy { canonicalCitation(it.ref) }, refsByBase, rewrite)
        }
    }

    /**
     * Five questions and five answers numbered on after three terminology items, as Talmud Eser
     * HaSefirot prints them. The reader applies the schema's `index_offsets_by_depth`, so the
     * stored refs carry the printed numbers 4–8 and an anchor's "answer 4" is the first answer.
     * Answer 5 carries its anchor on its second paragraph; [answerOf] lets a question misname one.
     */
    private fun printedNumberingFixture(answerOf: (Int) -> Int = { it }) = Fixture().apply {
        for (p in 1..5) line(9 + p, "$Q, ${p + 3}", "$A_REF ${answerOf(p + 3)}")
        for (p in 1..5) {
            val first = 18 + 2 * p
            val back = arrayOf("$Q_REF ${p + 3}")
            line(first, "$A, ${p + 3}:1", *(if (p == 4) emptyArray() else back))
            line(first + 1, "$A, ${p + 3}:2", *(if (p == 4) back else emptyArray()))
        }
    }

    @Test
    fun pairsEachQuestionWithItsAnswerByThePrintedNumber() {
        val result = printedNumberingFixture().resolve()
        assertEquals(emptyMap(), result.skipped)
        val pairs = result.links.map { Triple(it.source.second, it.target.second, it.targetAnchors.size) }
        assertEquals(
            listOf(
                Triple(10, 20, 1), // question 4 <-> answer 4, one link anchored on both lines
                Triple(11, 22, 1),
                Triple(12, 24, 1),
                Triple(13, 26, 0), // question 7 -> answer 7's first paragraph
                Triple(14, 28, 1),
                Triple(27, 13, 0), // answer 7's second paragraph -> question 7
            ),
            pairs,
        )
    }

    @Test
    fun anAnswerThatNamesAnotherQuestionIsNeverLinked() {
        // Question 5 misnames answer 6, whose own anchor names question 6: the pair contradicts
        // itself, so neither question 5's anchor nor answer 5's (pointing at a question that names
        // another answer) becomes a link. Every other pair is untouched.
        val result = printedNumberingFixture { if (it == 5) 6 else it }.resolve()
        assertEquals(mapOf("target points elsewhere" to 2), result.skipped)
        assertEquals(
            listOf(10 to 20, 12 to 24, 13 to 26, 14 to 28, 27 to 13),
            result.links.map { it.source.second to it.target.second },
        )
    }

    @Test
    fun theReadersIndexOffsetsCarryThePrintedNumbersEndToEnd() {
        // Shape of Talmud Eser HaSefirot's topic tables: `index_offsets_by_depth: {"1": N}`.
        val schema = Json.parseToJsonElement(
            """
            {
              "nodeType": "SchemaNode", "title": "TES", "heTitle": "תעס",
              "nodes": [
                { "nodeType": "JaggedArrayNode", "depth": 1, "addressTypes": ["Integer"],
                  "sectionNames": ["Paragraph"], "heSectionNames": ["פסקה"], "title": "Questions",
                  "heTitle": "שאלות", "key": "Questions", "index_offsets_by_depth": { "1": 3 } },
                { "nodeType": "JaggedArrayNode", "depth": 2, "addressTypes": ["Integer", "Integer"],
                  "sectionNames": ["Answer", "Paragraph"], "heSectionNames": ["תשובה", "פסקה"],
                  "title": "Answers", "heTitle": "תשובות", "key": "Answers", "index_offsets_by_depth": { "1": 3 } }
              ]
            }
            """.trimIndent()
        ).jsonObject
        fun anchor(ref: String, text: String) = """<small>(<a data-ref=\"TES, $ref\" href=\"/x\">$text</a>)</small>"""
        val text = Json.parseToJsonElement(
            """
            {
              "Questions": ["מה א. ${anchor("Answers 4", "לתשובה")}", "מה ב. ${anchor("Answers 5", "לתשובה")}"],
              "Answers": [["${anchor("Questions 4", "לשאלה")} א."], ["${anchor("Questions 5", "לשאלה")} ב."]]
            }
            """.trimIndent()
        )
        val walk = SefariaBookPayloadReader(Json, Logger.withTag("SefariaRefLinksTest"))
            .walkTextWithSchema(schema, text, "תעס", "TES")
        val refByLine = walk.refs.associateBy { it.lineIndex - 1 }
        val lines = walk.lines.mapIndexedNotNull { index, content ->
            stripSefariaRefLinks(content).anchors.takeIf { it.isNotEmpty() }
                ?.let { SefariaRefLinkLine("", index, refByLine[index]?.ref, it) }
        }
        val refsByBase = HashMap<String, RefEntry>()
        for (entry in walk.refs) {
            val base = canonicalBase(entry.ref)
            if (refsByBase[base].let { it == null || entry.lineIndex < it.lineIndex }) refsByBase[base] = entry
        }
        val result = resolveSefariaRefLinks(lines, walk.refs.groupBy { canonicalCitation(it.ref) }, refsByBase)
        assertEquals(emptyMap(), result.skipped)
        assertEquals(
            listOf("TES, Questions,  4" to "TES, Answers,  4:1", "TES, Questions,  5" to "TES, Answers,  5:1"),
            result.links.map { refByLine[it.source.second]?.ref to refByLine[it.target.second]?.ref },
        )
        assertTrue(result.links.all { it.sourceAnchors.size == 1 && it.targetAnchors.size == 1 })
    }

    @Test
    fun aTablePointingIntoItselfChainsFreely() {
        // "See the next siman": a chain inside one table contradicts nothing.
        val fixture = Fixture().apply {
            for (p in 1..4) line(p, "Book, $p:1", "Book ${p + 1}")
        }
        val result = fixture.resolve()
        assertEquals(listOf(1 to 2, 2 to 3, 3 to 4), result.links.map { it.source.second to it.target.second })
        assertEquals(mapOf("unresolved ref" to 1), result.skipped)
    }

    @Test
    fun aMissingSegmentNeverFallsBackToItsChapter() {
        val fixture = Fixture().apply {
            line(0, "Book 32:1")
            line(1, "Book 32:2")
            line(2, "Book 33:1:1")
            line(5, "Other 1:1", "Book 32:10")
            line(6, "Other 1:2", "Book 33:1")
            line(7, "Other 1:3", "Book 32:2-5")
        }
        val result = fixture.resolve()
        // 33:1 is the address of 33:1:1; a range resolves to its first segment.
        assertEquals(listOf(6 to 2, 7 to 1), result.links.map { it.source.second to it.target.second })
        assertEquals(mapOf("unresolved ref" to 1), result.skipped)
    }

    @Test
    fun aRefNamingLinesOfTwoBooksIsAmbiguous() {
        val fixture = Fixture().apply {
            line(0, "A, B 1:1")
            line(4, "Other 1:1", "A B 1:1")
        }
        fixture.entries += RefEntry("A B 1:1", "A B 1:1", "another-book", 1)
        val result = fixture.resolve()
        assertTrue(result.links.isEmpty())
        assertEquals(mapOf("ambiguous ref" to 1), result.skipped)
    }

    @Test
    fun anUnresolvedRefStaysText() {
        val fixture = Fixture().apply {
            line(0, "Book, 1", "Book, 99")
            line(1, "Book, 2", "Missing Book 1:1")
        }
        val result = fixture.resolve()
        assertTrue(result.links.isEmpty())
        assertEquals(mapOf("unresolved ref" to 2), result.skipped)
    }

    @Test
    fun anAliasRefResolvesToTheSegmentAndAWholeBookRefToItsStart() {
        val fixture = Fixture().apply {
            line(0, "Kol Yaakov on Shulchan Arukh, Orach Chayim, 32:1:1")
            line(1, "Kol Yaakov on Shulchan Arukh, Orach Chayim, 32:10:1")
            line(5, "Kaf HaChayim, 32:2", "Kol Yaakov, Orach Chayim 32:10:1")
            line(2, "Derashat Shabbat HaGadol 1:1")
            line(3, "Derashat Shabbat HaGadol 1:2")
            line(6, "Kaf HaChayim, 32:3", "Derashat Shabbat HaGadol")
        }
        val result = fixture.resolve(rewrite)
        assertEquals(listOf(5 to 1, 6 to 2), result.links.map { it.source.second to it.target.second })
    }

    // ---- storage ---------------------------------------------------------------------------

    @Test
    fun storesReferenceLinksAnchoredOnBothSidesAndReusesACsvLink() = runBlocking {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        val sourceId = repo.insertSource("Sefaria-Test")
        val catId = repo.insertCategory(Category(0, null, "ספרים", level = 0, order = 1))
        repo.insertBook(
            Book(
                id = 1, categoryId = catId, sourceId = sourceId, title = "ספר", heRef = "ספר",
                authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(), heShortDesc = null,
                notesContent = null, order = 1f, topics = emptyList(), isBaseBook = false,
                totalLines = 8, hasAltStructures = false, hasTeamim = false, hasNekudot = false,
            )
        )
        val lineKeyToId = (0 until 8).associate { (PATH to it) to 100L + it }
        repo.insertLinesBatch((0 until 8).map { Line(id = 100L + it, bookId = 1, lineIndex = it, content = "$it", heRef = "$it") })
        val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo)
        // Sefaria's CSV already links line 5 to line 4, and line 7 to line 6 with line 6's side hidden.
        val otherType = bindings.upsertConnectionType(ConnectionType.OTHER.name)
        fun csvLink(source: Long, target: Long) = Link(
            id = bindings.allocator.linkId(source, target, otherType), sourceBookId = 1, targetBookId = 1,
            sourceLineId = source, targetLineId = target, targetLineIndex = (target - 100).toInt(),
            connectionType = ConnectionType.OTHER,
        )
        repo.insertLinksBatch(listOf(csvLink(105, 104), csvLink(107, 106)))
        repo.insertLinkSuppressedSidesBatch(listOf(LinkSuppressedSide(csvLink(107, 106).id, side = 1, reasonMask = 1)))
        val importer = SefariaLinksImporter(repo, bindings, Logger.withTag("ref-links"))
        val links = listOf(
            SefariaRefLink(PATH to 0, PATH to 2, listOf(SefariaRefAnchor("x", 3, 8)), listOf(SefariaRefAnchor("y", 0, 5))),
            SefariaRefLink(PATH to 1, PATH to 3, listOf(SefariaRefAnchor("x", 1, 2)), emptyList()),
            SefariaRefLink(PATH to 4, PATH to 5, listOf(SefariaRefAnchor("x", 7, 9)), emptyList()),
            // A heading line never takes a link.
            SefariaRefLink(PATH to 0, PATH to 3, listOf(SefariaRefAnchor("x", 0, 1)), emptyList()),
            // The CSV link hides line 6: the anchor would be invisible on it, so it gets its own link.
            SefariaRefLink(PATH to 6, PATH to 7, listOf(SefariaRefAnchor("x", 2, 4)), emptyList()),
        )
        val lineIdToBookId = lineKeyToId.values.associateWith { 1L }
        assertEquals(2, importer.insertSefariaRefLinks(links, lineKeyToId, lineIdToBookId, setOf(103L), emptyMap()))

        fun query(sql: String): List<List<Any?>> = driver.getConnection().createStatement().use { st ->
            st.executeQuery(sql).use { rs ->
                buildList { while (rs.next()) add((1..rs.metaData.columnCount).map { rs.getObject(it) }) }
            }
        }
        assertEquals(
            listOf(
                listOf(100, 102, "REFERENCE"), listOf(105, 104, "OTHER"),
                listOf(106, 107, "REFERENCE"), listOf(107, 106, "OTHER"),
            ),
            query(
                "SELECT l.sourceLineId, l.targetLineId, t.name FROM link l JOIN connection_type t ON t.id = l.connectionTypeId " +
                    "ORDER BY l.sourceLineId, l.targetLineId",
            ).map { row -> listOf((row[0] as Number).toInt(), (row[1] as Number).toInt(), row[2]) },
        )
        assertEquals(
            listOf(listOf(100, 0, 3, 8), listOf(100, 1, 0, 5), listOf(105, 1, 7, 9), listOf(106, 0, 2, 4)),
            query(
                "SELECT l.sourceLineId, a.side, a.charStart, a.charEnd FROM link_anchor a JOIN link l ON l.id = a.linkId " +
                    "ORDER BY l.sourceLineId, a.side",
            ).map { row -> row.map { (it as Number).toInt() } },
        )
        assertEquals(2L, importer.metricsSnapshot().insertedByType.getValue("REFERENCE").written)
    }

    @Test
    fun hiddenReferenceContributesVisibilityOnlyOnItsAnchoredSides() = runBlocking {
        for (anchoredSides in listOf(setOf(0), setOf(1), setOf(0, 1))) {
            val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
            SeforimDb.Schema.create(driver)
            val repo = SeforimRepository(":memory:", driver)
            val sourceId = repo.insertSource("Sefaria-Test")
            val catId = repo.insertCategory(Category(0, null, "ספרים", level = 0, order = 1))
            repo.insertBook(
                Book(
                    id = 1, categoryId = catId, sourceId = sourceId, title = "ספר", heRef = "ספר",
                    authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(), heShortDesc = null,
                    notesContent = null, order = 1f, topics = emptyList(), isBaseBook = false,
                    totalLines = 8, hasAltStructures = false, hasTeamim = false, hasNekudot = false,
                )
            )
            val lineKeyToId = (0 until 8).associate { (PATH to it) to 100L + it }
            repo.insertLinesBatch((0 until 8).map { Line(id = 100L + it, bookId = 1, lineIndex = it, content = "$it", heRef = "$it") })
            val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo)
            try {
                val typeId = bindings.upsertConnectionType(ConnectionType.REFERENCE.name)
                val old = Link(
                    id = bindings.allocator.linkId(100, 102, typeId), sourceBookId = 1, targetBookId = 1,
                    sourceLineId = 100, targetLineId = 102, targetLineIndex = 2,
                    connectionType = ConnectionType.REFERENCE,
                )
                repo.insertLinksBatch(listOf(old))
                repo.insertLinkSuppressedSidesBatch((0..1).map { LinkSuppressedSide(old.id, side = it, reasonMask = 1) })
                val importer = SefariaLinksImporter(repo, bindings, Logger.withTag("SefariaRefLinksTest"))
                val refLink = SefariaRefLink(
                    PATH to 0, PATH to 2,
                    if (0 in anchoredSides) listOf(SefariaRefAnchor("Book 2", 0, 1)) else emptyList(),
                    if (1 in anchoredSides) listOf(SefariaRefAnchor("Book 1", 0, 1)) else emptyList(),
                )
                repeat(2) {
                    assertEquals(0, importer.insertSefariaRefLinks(
                        listOf(refLink), lineKeyToId, lineKeyToId.values.associateWith { 1L }, emptySet(), emptyMap(),
                    ))
                }
                val visible = driver.getConnection().createStatement().use { st ->
                    st.executeQuery(
                        "SELECT count(*) FROM link_anchor a LEFT JOIN link_suppressed_side s " +
                            "ON s.linkId=a.linkId AND s.side=a.side WHERE s.linkId IS NULL",
                    ).use { rs -> rs.next(); rs.getInt(1) }
                }
                assertEquals(anchoredSides.size, visible, "Every in-text reference must have a visible anchor")
                assertEquals((setOf(0, 1) - anchoredSides).map { old.id to it }.toSet(), repo.getSuppressedLinkSides(listOf(old.id)))
                assertEquals(listOf(old.id), repo.getLinkIdsBetweenLines(100, 102))
            } finally {
                repo.close()
            }
        }
    }

    @Test
    fun unrelatedCrossReferencesDoNotHaveToBeReciprocal() {
        val a = RefEntry("Book A 1", "א", "a", 1)
        val b = RefEntry("Book B 2", "ב", "b", 1)
        val c = RefEntry("Book A 3", "ג", "a", 2)
        val refs = listOf(a, b, c)
        val result = resolveSefariaRefLinks(
            listOf(
                SefariaRefLinkLine("a", 0, a.ref, listOf(SefariaRefAnchor(b.ref, 0, 1))),
                SefariaRefLinkLine("b", 0, b.ref, listOf(SefariaRefAnchor(c.ref, 0, 1))),
            ),
            refs.groupBy { canonicalCitation(it.ref) }, refs.associateBy { canonicalBase(it.ref) },
        )
        assertEquals(2, result.links.size, "A1 citing B2 and B2 citing A3 are independent legitimate citations")
    }

    @Test
    fun exactHyphenatedTitleStillResolves() {
        val entry = RefEntry("Book-With-Hyphen 1:1", "א", "target", 1)
        val result = resolveSefariaRefLinks(
            listOf(SefariaRefLinkLine("source", 0, "Source 1", listOf(SefariaRefAnchor(entry.ref, 0, 1)))),
            mapOf(canonicalCitation(entry.ref) to listOf(entry)), mapOf(canonicalBase(entry.ref) to entry),
        )
        assertEquals(1, result.links.size)
    }

    @Test
    fun hyphenatedTitlesSupportSectionsRangesAndWholeBookRefs() {
        val fixture = Fixture().apply {
            line(0, "Book-With-Hyphen 1:1:1")
            line(1, "Book-With-Hyphen 1:2:1")
            line(2, "Book-With-Hyphen 1:3:1")
            line(3, "Whole-Book 1:1")
            line(5, "Source 1", "Book-With-Hyphen 1:2")
            line(6, "Source 2", "Book-With-Hyphen 1:2-3")
            line(7, "Source 3", "Whole-Book")
            line(8, "Source 4", "Book-With-Hyphen 1:99")
        }
        val result = fixture.resolve()
        assertEquals(listOf(5 to 1, 6 to 1, 7 to 3), result.links.map { it.source.second to it.target.second })
        assertEquals(mapOf("unresolved ref" to 1), result.skipped)
    }

    @Test
    fun tesCitationsOutsideMatchingQuestionAnswerTablesNeedNotBeReciprocal() {
        val fixture = Fixture().apply {
            line(0, "$Q 1", "$A 2")
            line(1, "$A 2:1", "Talmud Eser HaSefirot, Section III, List of Questions on Topics 3")
            line(2, "Talmud Eser HaSefirot, Section III, List of Questions on Topics 3", "$A 4")
            line(3, "$A 4:1")
        }
        val result = fixture.resolve()
        assertEquals(3, result.links.size)
        assertTrue(result.skipped.isEmpty())
    }

    private companion object {
        const val PATH = "book"
        const val Q = "Talmud Eser HaSefirot, Section II, List of Questions on Topics"
        const val A = "Talmud Eser HaSefirot, Section II, List of Answers on Topics"
        const val Q_REF = Q
        const val A_REF = A
    }
}
