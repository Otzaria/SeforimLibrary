package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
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
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** ForDB/book_base_texts.csv: base texts declared for books that do not come from Sefaria. */
class BookBaseTextsTest {

    private val dbFile = Files.createTempFile("base-texts-test", ".db")
    private val driver = JdbcSqliteDriver(url = "jdbc:sqlite:$dbFile")
    private lateinit var repo: SeforimRepository
    private val logger = Logger.withTag("test")

    @AfterTest
    fun tearDown() {
        if (::repo.isInitialized) repo.close()
        Files.deleteIfExists(dbFile)
    }

    @Test
    fun `parses the two columns and rejects malformed rows`() {
        assertEquals(
            listOf(BookBaseTextRow("חוות דעת ביאורים", "שולחן ערוך, יורה דעה")),
            parseBookBaseTexts(listOf("bookName,baseBookName", "\"חוות דעת ביאורים\",\"שולחן ערוך, יורה דעה\"")),
        )
        assertEquals(emptyList(), parseBookBaseTexts(listOf("bookName,baseBookName")))
        for (bad in listOf(
            listOf("bookName,base", "\"א\",\"ב\""),
            listOf("bookName,baseBookName", "\"א\""),
            listOf("bookName,baseBookName", "\"א\",\"\""),
            listOf("bookName,baseBookName", "\"א\",\"א\""),
            listOf("bookName,baseBookName", "\"א\",\"ב\"", "\"א\",\"ב\""),
        )) {
            assertFailsWith<IllegalArgumentException>(bad.joinToString(" | ")) { parseBookBaseTexts(bad) }
        }
    }

    /**
     * "שולחן ערוך, יורה דעה" with two se'ifim, and a MoreBooks commentary whose
     * main TOC is siman → ס"ק letters, its ס"ק linked to se'ifim א, א, ב.
     */
    private fun seed(): Triple<Long, Long, Long> = runBlocking {
        SeforimDb.Schema.create(driver)
        repo = SeforimRepository(dbFile.toString(), driver)
        val sefaria = repo.insertSource("Sefaria")
        val moreBooks = repo.insertSource("MoreBooks")
        val catId = repo.insertCategory(Category(0, null, "הלכה", level = 0, order = 1))

        val saId = repo.insertBook(
            Book(categoryId = catId, sourceId = sefaria, title = "שולחן ערוך, יורה דעה", heRef = "שולחן ערוך, יורה דעה"),
        )
        val seifA = repo.insertLine(Line(bookId = saId, lineIndex = 0, content = "א", heRef = "שולחן ערוך, יורה דעה, סט, א"))
        val seifB = repo.insertLine(Line(bookId = saId, lineIndex = 1, content = "ב", heRef = "שולחן ערוך, יורה דעה, סט, ב"))

        val cdId = repo.insertBook(
            Book(categoryId = catId, sourceId = moreBooks, title = "חוות דעת חדושים", heRef = "חוות דעת חדושים"),
        )
        val siman = repo.insertLine(Line(bookId = cdId, lineIndex = 0, content = "<h2>סימן סט</h2>"))
        val simanEntry = repo.insertTocEntry(TocEntry(bookId = cdId, parentId = null, text = "סימן סט", level = 1, lineId = siman))
        val sk = (0 until 3).map { i ->
            val heading = repo.insertLine(Line(bookId = cdId, lineIndex = 1 + 2 * i, content = "<h3>${"אבג"[i]}</h3>"))
            repo.insertTocEntry(TocEntry(bookId = cdId, parentId = simanEntry, text = "${"אבג"[i]}", level = 2, lineId = heading))
            repo.insertLine(Line(bookId = cdId, lineIndex = 2 + 2 * i, content = "ס\"ק ${i + 1}"))
        }
        for ((skLine, saLine) in listOf(sk[0] to seifA, sk[1] to seifA, sk[2] to seifB)) {
            repo.insertLink(
                Link(
                    sourceBookId = saId, targetBookId = cdId, sourceLineId = saLine, targetLineId = skLine,
                    targetLineIndex = 0, connectionType = ConnectionType.COMMENTARY,
                ),
            )
        }

        // A Sefaria commentary that already declares its own base.
        val shachId = repo.insertBook(Book(categoryId = catId, sourceId = sefaria, title = "שפתי כהן", heRef = "שפתי כהן"))
        repo.insertBookBaseText(shachId, saId)
        Triple(saId, cdId, shachId)
    }

    @Test
    fun `declares the base, keeps a Sefaria declaration, and makes the book a Seifim candidate`() = runBlocking {
        val (saId, cdId, shachId) = seed()
        val cd = repo.getBook(cdId)!!
        val otherBase = repo.insertBook(Book(categoryId = cd.categoryId, sourceId = cd.sourceId, title = "טור, יורה דעה"))
        val rows = listOf(
            BookBaseTextRow("חוות דעת חדושים", "שולחן ערוך, יורה דעה"),
            BookBaseTextRow("שפתי כהן", "טור, יורה דעה"),
            BookBaseTextRow("לא קיים", "שולחן ערוך, יורה דעה"),
        )
        assertEquals(BookBaseTextsResult(inserted = 1, skipped = 1, unmatched = 1), applyBookBaseTexts(repo, rows, emptyList(), logger))
        // A rerun changes nothing and reports nothing as skipped for the book it filled.
        assertEquals(BookBaseTextsResult(inserted = 0, skipped = 1, unmatched = 1), applyBookBaseTexts(repo, rows, emptyList(), logger))

        assertEquals(listOf(saId), repo.getBaseBooks(cdId).map { it.id })
        assertEquals(listOf(saId), repo.getBaseBooks(shachId).map { it.id })
        assertTrue(otherBase > 0)

        val snapshot = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            readLinkedSeifimCandidateSnapshots(conn).single { it.bookId == cdId }
        }
        assertEquals(listOf(2L to "סעיף א", 6L to "סעיף ב"), snapshot.markers.map { it.lineIndex to it.label })
        assertEquals(listOf("סימן סט"), snapshot.headings.map { it.text })
    }

    @Test
    fun `multiple bases accumulate on the first run and remain unchanged on a rerun`() = runBlocking {
        val (saId, cdId, _) = seed()
        val cd = repo.getBook(cdId)!!
        val otherBase = repo.insertBook(Book(categoryId = cd.categoryId, sourceId = cd.sourceId, title = "טור, יורה דעה"))
        val rows = listOf(
            BookBaseTextRow(cd.title, "שולחן ערוך, יורה דעה"),
            BookBaseTextRow(cd.title, "טור, יורה דעה"),
        )
        assertEquals(BookBaseTextsResult(2, 0, 0), applyBookBaseTexts(repo, rows, emptyList(), logger))
        assertEquals(setOf(saId, otherBase), repo.getBaseBooks(cdId).map { it.id }.toSet())
        assertEquals(BookBaseTextsResult(0, 0, 0), applyBookBaseTexts(repo, rows, emptyList(), logger))
        assertEquals(setOf(saId, otherBase), repo.getBaseBooks(cdId).map { it.id }.toSet())
    }

    /**
     * The app links a se'if label only through a declared base (`baseProvenance = 2`), as for
     * Sefaria commentaries (Otzaria/otzaria#7850); a base declared in ForDB is declared too.
     */
    @Test
    fun `links from a ForDB-declared base get the declared provenance, other links keep theirs`() = runBlocking {
        val (saId, cdId, _) = seed()
        val cd = repo.getBook(cdId)!!
        val other = repo.insertBook(Book(categoryId = cd.categoryId, sourceId = cd.sourceId, title = "בית יוסף"))
        val otherLine = repo.insertLine(Line(bookId = other, lineIndex = 0, content = "ב\"י"))
        repo.insertLink(
            Link(
                sourceBookId = other, targetBookId = cdId, sourceLineId = otherLine,
                targetLineId = repo.getLineByIndex(cdId, 2)!!.id, targetLineIndex = 2,
                connectionType = ConnectionType.COMMENTARY,
            ),
        )
        fun provenance(): Map<Long, List<Int>> = DriverManager.getConnection("jdbc:sqlite:$dbFile").use { conn ->
            conn.createStatement().executeQuery(
                "SELECT sourceBookId, baseProvenance FROM link WHERE targetBookId = $cdId ORDER BY id",
            ).use { rs ->
                buildList { while (rs.next()) add(rs.getLong(1) to rs.getInt(2)) }
            }.groupBy({ it.first }, { it.second })
        }
        assertEquals(mapOf(saId to listOf(0, 0, 0), other to listOf(0)), provenance())

        val rows = listOf(BookBaseTextRow("חוות דעת חדושים", "שולחן ערוך, יורה דעה"))
        applyBookBaseTexts(repo, rows, emptyList(), logger)
        assertEquals(mapOf(saId to listOf(2, 2, 2), other to listOf(0)), provenance())
        // Idempotent: a rerun (the pair is already declared) leaves the same values.
        applyBookBaseTexts(repo, rows, emptyList(), logger)
        assertEquals(mapOf(saId to listOf(2, 2, 2), other to listOf(0)), provenance())
    }

    @Test
    fun `ambiguous base title is skipped without declaring an arbitrary book`() = runBlocking {
        val (saId, cdId, _) = seed()
        val base = repo.getBook(saId)!!
        repo.insertBook(Book(categoryId = base.categoryId, sourceId = base.sourceId, title = base.title))
        val rows = listOf(BookBaseTextRow("חוות דעת חדושים", base.title))
        assertEquals(BookBaseTextsResult(0, 0, 1), applyBookBaseTexts(repo, rows, emptyList(), logger))
        assertEquals(emptyList(), repo.getBaseBooks(cdId))
    }

    @Test
    fun `a row naming a book by its former title fails before any write`() = runBlocking {
        val (_, cdId, _) = seed()
        driver.execute(null, "UPDATE book SET title = 'חוות דעת חידושים' WHERE id = $cdId", 0)
        val retitled = listOf(RetitledBook(cdId, "חוות דעת חידושים", "חוות דעת חדושים"))
        assertFailsWith<IllegalStateException> {
            applyBookBaseTexts(repo, listOf(BookBaseTextRow("חוות דעת חדושים", "שולחן ערוך, יורה דעה")), retitled, logger)
        }
        assertEquals(emptyList(), repo.getBaseBooks(cdId))
    }
}
