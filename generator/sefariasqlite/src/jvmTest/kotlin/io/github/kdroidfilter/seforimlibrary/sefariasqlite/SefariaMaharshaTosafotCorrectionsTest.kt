package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SefariaMaharshaTosafotCorrectionsTest {
    private val logger = Logger.withTag("MaharshaTest")
    private val tosafot = "Tosafot on Bava Metzia"
    private val maharsha = "Chidushei Halachot on Bava Metzia"
    private val refs = listOf(
        RefEntry("$tosafot 30a:16:1", "", tosafot, 1),
        RefEntry("$tosafot 112a:7:1", "", tosafot, 2),
        RefEntry("$tosafot 112b:3:2", "", tosafot, 3),
        RefEntry("$tosafot 113a:6:1", "", tosafot, 4),
        RefEntry("$maharsha 30b:1", "", maharsha, 1),
        RefEntry("$maharsha 112b:1", "", maharsha, 2),
        RefEntry("$maharsha 113a:3", "", maharsha, 3),
    )
    private val lines = listOf(
        Line(11, 1, 0, "הא אין עשה דוחה לא תעשה ועשה"),
        Line(12, 1, 1, "חוזר עליו או אינו חוזר עליו"),
        Line(13, 1, 2, """<b>שקלוה רבנן לשבועה מבעה"ב ושדיוה אשכיר</b>"""),
        Line(14, 1, 3, "<b>מחזיר את הכר בלילה</b> – בריש תמורה"),
        Line(21, 2, 0, """בא"ד ויש לומר דעשה דמצורע"""),
        Line(22, 2, 1, """<b>בד"ה</b> שקלוה רבנן כו' וא"ת והלא אף בכופר"""),
        Line(23, 2, 2, """בד"ה מחזיר את הכר כו' לשמואל איירי במשכנו"""),
    )
    private val lineIds = refs.zip(lines).associate { (ref, line) -> (ref.path to line.lineIndex) to line.id }

    @Test
    fun importCorrectsBothCsvOrdersWithoutLosingACrossAmudContinuation() = runBlocking {
        val dir = Files.createTempDirectory("maharsha-tosafot")
        val driver = JdbcSqliteDriver("jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        try {
            Files.writeString(
                dir.resolve("links4.csv"),
                """
                Citation 1,Citation 2,Conection Type
                $maharsha 30b:1,$tosafot 30a:16:1,commentary
                $maharsha 112b:1,$tosafot 112a:7:1,commentary
                $tosafot 112a:7:1,$maharsha 113a:3,commentary
                $maharsha 112b:1,$tosafot 112b:3:2,commentary
                """.trimIndent(),
            )
            val source = repo.insertSource("Sefaria")
            val category = repo.insertCategory(Category(0, null, "תלמוד", level = 0, order = 1))
            for ((id, title) in listOf(1L to tosafot, 2L to maharsha)) {
                repo.insertBook(
                    Book(
                        id = id, categoryId = category, sourceId = source, title = title, heRef = title,
                        authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
                        heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
                        isBaseBook = false, totalLines = lines.count { it.bookId == id },
                        hasAltStructures = false, hasTeamim = false, hasNekudot = false,
                    ),
                )
            }
            repo.insertLinesBatch(lines)
            val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo)
            val base = BookMeta(false, 1, null, Dependence.COMMENTARY, setOf(3L))
            val dependent = base.copy(baseTextBookIds = setOf(3L, 1L), sefariaDeclaredBaseTextBookIds = setOf(3L, 1L))
            SefariaLinksImporter(repo, bindings, logger).processLinksInParallel(
                linksDir = dir,
                refsByCanonical = refs.groupBy { canonicalCitation(it.ref) },
                refsByBase = refs.associateBy { canonicalBase(it.ref) },
                lineKeyToId = lineIds,
                lineIdToBookId = lines.associate { it.id to it.bookId },
                bookMetaById = mapOf(1L to base, 2L to dependent),
            )
            val sql = "SELECT sourceLineId, targetLineId, baseProvenance, name FROM link " +
                "JOIN connection_type ON link.connectionTypeId = connection_type.id ORDER BY sourceLineId"
            val stored = driver.getConnection().createStatement().use { statement ->
                statement.executeQuery(sql).use { result ->
                    buildList {
                        while (result.next()) {
                            assertEquals(2, result.getInt(3))
                            assertEquals("COMMENTARY", result.getString(4))
                            add(result.getLong(1) to result.getLong(2))
                        }
                    }
                }
            }
            assertEquals(listOf(11L to 21L, 13L to 22L, 14L to 23L), stored)
        } finally {
            repo.close()
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun changesRequireExactRowsAndCurrentTextAtBothEndpoints() = runBlocking {
        suspend fun prepare(input: List<Line>, addresses: List<RefEntry> = refs) =
            SefariaMaharshaTosafotCorrections.prepare(
                addresses.groupBy { canonicalCitation(it.ref) }, lineIds,
                { ids -> input.filter { it.id in ids } }, logger,
            )
        val comment = "$maharsha 112b:1"
        val stale = "$tosafot 112a:7:1"
        val corrected = "$tosafot 112b:3:2"
        val rules = prepare(lines)
        assertEquals(
            CorrectedSefariaLinkCitations(comment, corrected, discardCharLevelData2 = true),
            rules.correct(comment, stale),
        )
        assertNull(rules.correct(comment, corrected))
        assertNull(rules.correct(comment, "$tosafot 112a:7:2"))
        assertNull(correctKnownSefariaLinkCitations(ConnectionType.REFERENCE, comment, stale, maharsha = rules))
        assertNull(prepare(lines.map { if (it.id == 22L) it.copy(content = "דיבור אחר") else it }).correct(comment, stale))
        assertTrue(prepare(lines.filter { it.id != 13L }).correct(comment, stale)!!.retired)
        assertTrue(prepare(lines, refs + refs[2]).correct(comment, stale)!!.retired)
        assertTrue(prepare(lines.map { if (it.id == 13L) it.copy(content = "אחר") else it }).correct(comment, stale)!!.retired)
    }

    @Test
    fun reviewedUntypedPairsCanShareACommentAndOnlyMatchUntypedRows() = runBlocking {
        val comment = "Chidushei Halachot on Shabbat 26b:4"
        val base = "Tosafot on Shabbat"
        val target = "$base 26b:3:1"
        val segments = listOf(
            RefEntry(comment, "", "maharsha", 1),
            RefEntry(target, "", "tosafot", 1),
        )
        val rules = SefariaMaharshaTosafotCorrections.prepare(
            segments.groupBy { canonicalCitation(it.ref) },
            mapOf(("maharsha" to 0) to 11L, ("tosafot" to 0) to 21L),
            {
                listOf(
                    Line(11, 1, 0, """בד"ה ואימא לרבות כו' שנרבה שלשה"""),
                    Line(21, 2, 0, "ואימא לרבות שלשה על שלשה"),
                )
            },
            logger,
        )
        for (stale in listOf("$base 26b:5:1", "$base 26b:5:2")) {
            assertNull(rules.correct(comment, stale))
            assertEquals(
                CorrectedSefariaLinkCitations(
                    target, comment, discardCharLevelData1 = true, connectionType = ConnectionType.COMMENTARY,
                ),
                correctKnownSefariaLinkCitations(ConnectionType.OTHER, stale, comment, blankType = true, maharsha = rules),
            )
        }
    }

    @Test
    fun malformedAndDuplicateRowsAreRejected() {
        val row = "Bava Metzia\t112b:1\t112a:7:1\t112b:3:2\tשקלוה רבנן\tשקלוה רבנן"
        for (bad in listOf(row.replace("112b:3:2", "112a:7:1"), row.replace("112b:3:2", "112a"), row + "\t")) {
            assertFailsWith<IllegalArgumentException> { SefariaMaharshaTosafotCorrections.parse(sequenceOf(bad)) }
        }
        assertFailsWith<IllegalArgumentException> { SefariaMaharshaTosafotCorrections.parse(sequenceOf(row, row)) }
    }
}
