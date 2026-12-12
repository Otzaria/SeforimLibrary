package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.sql.Connection
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Regression: flattenTalmudCategories renamed the corpus root "תלמוד" to
 * "תלמוד בבלי"/"תלמוד ירושלמי", but the demotion whitelist still matched the
 * old "תלמוד" — so every Shas book got a NULL corpus and cross-corpus
 * COMMENTARY links (e.g. חתם סופר → ברכות) were no longer demoted to RELATED.
 */
class CrossCorpusDemotionTest {
    @Test
    fun crossCorpusCommentaryOnFlattenedTalmudIsDemoted_sameCorpusKept() = runBlocking {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo)
        ConnectionType.values().forEach { bindings.upsertConnectionType(it.name) }

        val sourceId = repo.insertSource("Sefaria")

        val talmudRoot = repo.insertCategory(Category(0, null, "תלמוד בבלי", level = 0, order = 1))
        val sederZeraim = repo.insertCategory(Category(0, talmudRoot, "סדר זרעים", level = 1, order = 1))
        val tanachRoot = repo.insertCategory(Category(0, null, "תנ״ך", level = 0, order = 2))
        repo.rebuildCategoryClosure()

        fun book(id: Long, catId: Long, title: String) = Book(
            id = id, categoryId = catId, sourceId = sourceId, title = title, heRef = title,
            authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
            heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
            isBaseBook = false, totalLines = 1, hasAltStructures = false, hasTeamim = false, hasNekudot = false,
        )
        repo.insertBook(book(1, sederZeraim, "ברכות"))
        repo.insertBook(book(2, tanachRoot, "חתם סופר על התורה"))
        repo.insertBook(book(3, sederZeraim, "רש\"י על ברכות"))
        listOf(1L, 2L, 3L).forEach { bid ->
            repo.insertLinesBatch(listOf(Line(id = bid * 10, bookId = bid, lineIndex = 0, content = "c$bid", heRef = "r$bid")))
        }

        fun link(src: Long, tgt: Long) = Link(
            sourceBookId = src, targetBookId = tgt, sourceLineId = src * 10, targetLineId = tgt * 10,
            targetLineIndex = 0, connectionType = ConnectionType.COMMENTARY, baseProvenance = 0,
        )
        repo.insertLink(link(1, 2)) // ברכות → חתם סופר (cross-corpus) — must demote
        repo.insertLink(link(1, 3)) // ברכות → רש"י (same corpus) — must stay

        SefariaLinksImporter(repo, bindings, Logger.withTag("CrossCorpusDemotionTest"))
            .demoteCrossCorpusDependantLinks()

        fun typeOf(src: Long, tgt: Long): String {
            val conn: Connection = driver.getConnection()
            conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT ct.name FROM link l JOIN connection_type ct ON ct.id = l.connectionTypeId " +
                        "WHERE l.sourceBookId = $src AND l.targetBookId = $tgt",
                ).use { rs -> return if (rs.next()) rs.getString(1) else "MISSING" }
            }
        }

        assertEquals("RELATED", typeOf(1, 2), "cross-corpus COMMENTARY on a flattened Talmud book must be demoted")
        assertEquals("COMMENTARY", typeOf(1, 3), "genuine same-corpus Talmud commentary must be kept")
    }

    // Regression: MIN(title) tagged מדרש>הלכה books as הלכה, demoting ויקרא→ספרא.
    @Test
    fun midrashHalakhaSubcategoryIsTaggedByRoot_notByTitle() = runBlocking {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo)
        ConnectionType.values().forEach { bindings.upsertConnectionType(it.name) }

        val sourceId = repo.insertSource("Sefaria")

        val tanachRoot = repo.insertCategory(Category(0, null, "תנ״ך", level = 0, order = 1))
        val midrashRoot = repo.insertCategory(Category(0, null, "מדרש", level = 0, order = 2))
        val midrashHalakha = repo.insertCategory(Category(0, midrashRoot, "הלכה", level = 1, order = 1))
        val halakhaRoot = repo.insertCategory(Category(0, null, "הלכה", level = 0, order = 3))
        repo.rebuildCategoryClosure()

        fun book(id: Long, catId: Long, title: String) = Book(
            id = id, categoryId = catId, sourceId = sourceId, title = title, heRef = title,
            authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
            heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
            isBaseBook = false, totalLines = 1, hasAltStructures = false, hasTeamim = false, hasNekudot = false,
        )
        repo.insertBook(book(1, tanachRoot, "ויקרא"))
        repo.insertBook(book(2, midrashHalakha, "ספרא"))
        repo.insertBook(book(3, halakhaRoot, "שולחן ערוך"))
        listOf(1L, 2L, 3L).forEach { bid ->
            repo.insertLinesBatch(listOf(Line(id = bid * 10, bookId = bid, lineIndex = 0, content = "c$bid", heRef = "r$bid")))
        }

        fun link(src: Long, tgt: Long) = Link(
            sourceBookId = src, targetBookId = tgt, sourceLineId = src * 10, targetLineId = tgt * 10,
            targetLineIndex = 0, connectionType = ConnectionType.MIDRASH, baseProvenance = 0,
        )
        repo.insertLink(link(1, 2)) // ויקרא → ספרא (תנ״ך→מדרש) — must stay
        repo.insertLink(link(1, 3)) // ויקרא → שולחן ערוך (תנ״ך→הלכה) — must demote

        SefariaLinksImporter(repo, bindings, Logger.withTag("CrossCorpusDemotionTest"))
            .demoteCrossCorpusDependantLinks()

        fun typeOf(src: Long, tgt: Long): String {
            val conn: Connection = driver.getConnection()
            conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT ct.name FROM link l JOIN connection_type ct ON ct.id = l.connectionTypeId " +
                        "WHERE l.sourceBookId = $src AND l.targetBookId = $tgt",
                ).use { rs -> return if (rs.next()) rs.getString(1) else "MISSING" }
            }
        }

        assertEquals("MIDRASH", typeOf(1, 2), "מדרש>הלכה book must be tagged מדרש and keep its Tanakh MIDRASH link")
        assertEquals("RELATED", typeOf(1, 3), "a real הלכה-root target must still be demoted")
    }

    // Otzaria/otzaria#6577: Rif Pesachim linked from Bava Batra is a citation, not its commentary.
    @Test
    fun talmudCommentaryLinkedFromAnotherTractateIsDemoted_ownBaseGrandBaseAndUnlinkedBaseKept() = runBlocking {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo)
        ConnectionType.values().forEach { bindings.upsertConnectionType(it.name) }

        val sourceId = repo.insertSource("Sefaria")
        val talmudRoot = repo.insertCategory(Category(0, null, "תלמוד בבלי", level = 0, order = 1))
        repo.rebuildCategoryClosure()

        fun book(id: Long, title: String, base: Boolean) = Book(
            id = id, categoryId = talmudRoot, sourceId = sourceId, title = title, heRef = title,
            authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
            heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
            isBaseBook = base, totalLines = 1, hasAltStructures = false, hasTeamim = false, hasNekudot = false,
        )
        val bavaBatra = 1L
        val pesachim = 2L
        val rifPesachim = 3L
        val rifBavaBatra = 4L
        val ranPesachim = 5L
        val keritot = 6L
        val chullin = 7L
        val maharshaKeritot = 8L
        repo.insertBook(book(bavaBatra, "בבא בתרא", true))
        repo.insertBook(book(pesachim, "פסחים", true))
        repo.insertBook(book(rifPesachim, "רי\"ף פסחים", false))
        repo.insertBook(book(rifBavaBatra, "רי\"ף בבא בתרא", false))
        repo.insertBook(book(ranPesachim, "ר\"ן על פסחים", false))
        repo.insertBook(book(keritot, "כריתות", true))
        repo.insertBook(book(chullin, "חולין", true))
        repo.insertBook(book(maharshaKeritot, "מהרש\"א - חידושי אגדות על כריתות", false))
        (1L..8L).forEach { bid ->
            repo.insertLinesBatch(listOf(Line(id = bid * 10, bookId = bid, lineIndex = 0, content = "c$bid", heRef = "r$bid")))
        }
        repo.insertBookBaseText(rifPesachim, pesachim)
        repo.insertBookBaseText(rifBavaBatra, bavaBatra)
        repo.insertBookBaseText(ranPesachim, rifPesachim)
        repo.insertBookBaseText(maharshaKeritot, chullin)

        fun link(src: Long, tgt: Long) = Link(
            sourceBookId = src, targetBookId = tgt, sourceLineId = src * 10, targetLineId = tgt * 10,
            targetLineIndex = 0, connectionType = ConnectionType.COMMENTARY, baseProvenance = 0,
        )
        repo.insertLink(link(pesachim, rifPesachim)) // its own base
        repo.insertLink(link(bavaBatra, rifBavaBatra)) // its own base
        repo.insertLink(link(bavaBatra, rifPesachim)) // another tractate — must demote
        repo.insertLink(link(pesachim, ranPesachim)) // grand-base of Ran (via Rif) — must stay
        repo.insertLink(link(keritot, maharshaKeritot)) // declared base never linked — must stay

        SefariaLinksImporter(repo, bindings, Logger.withTag("CrossCorpusDemotionTest"))
            .demoteCrossCorpusDependantLinks()

        fun typeOf(src: Long, tgt: Long): String {
            val conn: Connection = driver.getConnection()
            conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT ct.name FROM link l JOIN connection_type ct ON ct.id = l.connectionTypeId " +
                        "WHERE l.sourceBookId = $src AND l.targetBookId = $tgt",
                ).use { rs -> return if (rs.next()) rs.getString(1) else "MISSING" }
            }
        }

        assertEquals("RELATED", typeOf(bavaBatra, rifPesachim), "another tractate is not a base of Rif Pesachim")
        assertEquals("COMMENTARY", typeOf(pesachim, rifPesachim), "the declared base keeps its commentary")
        assertEquals("COMMENTARY", typeOf(bavaBatra, rifBavaBatra), "the declared base keeps its commentary")
        assertEquals("COMMENTARY", typeOf(pesachim, ranPesachim), "a grand-base keeps the chained commentary")
        assertEquals("COMMENTARY", typeOf(keritot, maharshaKeritot), "a commentary never linked to its declared base is kept")
    }

    // Otzaria/otzaria#6577: verses cited inside Lekach Tov are not commentary on those books.
    @Test
    fun tanakhBookCitedInDeclaredOtherBaseIsDemotedOnlyWhenEveryLinkOfThePairIsAnchored() = runBlocking {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo)
        ConnectionType.values().forEach { bindings.upsertConnectionType(it.name) }

        val sourceId = repo.insertSource("Sefaria")
        val tanakhRoot = repo.insertCategory(Category(0, null, "תנ״ך", level = 0, order = 1))
        repo.rebuildCategoryClosure()

        fun book(id: Long, title: String, base: Boolean) = Book(
            id = id, categoryId = tanakhRoot, sourceId = sourceId, title = title, heRef = title,
            authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
            heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
            isBaseBook = base, totalLines = 2, hasAltStructures = false, hasTeamim = false, hasNekudot = false,
        )
        val genesis = 1L
        val exodus = 2L
        val isaiah = 3L
        val psalms = 4L
        val lekachTov = 5L
        val pardesYosef = 6L
        listOf(
            genesis to "בראשית", exodus to "שמות", isaiah to "ישעיהו", psalms to "תהילים",
            lekachTov to "מדרש לקח טוב", pardesYosef to "פרדס יוסף",
        ).forEach { (id, title) -> repo.insertBook(book(id, title, id <= psalms)) }
        // Two lines per book: id = book * 10 + lineIndex.
        (1L..6L).forEach { bid ->
            repo.insertLinesBatch(
                (0..1).map { Line(id = bid * 10 + it, bookId = bid, lineIndex = it, content = "c$bid$it", heRef = "r$bid$it") },
            )
        }
        repo.insertBookBaseText(lekachTov, genesis)
        repo.insertBookBaseText(pardesYosef, genesis)

        fun link(src: Long, srcLine: Int, tgt: Long, tgtLine: Int) = Link(
            sourceBookId = src, targetBookId = tgt, sourceLineId = src * 10 + srcLine, targetLineId = tgt * 10 + tgtLine,
            targetLineIndex = tgtLine, connectionType = ConnectionType.COMMENTARY, baseProvenance = 0,
        )
        // Lekach Tov: both lines are reached by its declared base, so the Isaiah citations are noise.
        repo.insertLink(link(genesis, 0, lekachTov, 0))
        repo.insertLink(link(genesis, 1, lekachTov, 1))
        repo.insertLink(link(isaiah, 0, lekachTov, 0))
        repo.insertLink(link(isaiah, 1, lekachTov, 1))
        // Psalms into Pardes Yosef: one link on an anchored line, one on a line no declared base
        // reaches. The pair is mixed, so both stay.
        repo.insertLink(link(psalms, 0, pardesYosef, 0))
        repo.insertLink(link(psalms, 1, pardesYosef, 1))
        // Pardes Yosef: its Exodus part is reached only by Exodus, so that is its real commentary.
        repo.insertLink(link(genesis, 0, pardesYosef, 0))
        repo.insertLink(link(exodus, 0, pardesYosef, 1))

        SefariaLinksImporter(repo, bindings, Logger.withTag("CrossCorpusDemotionTest"))
            .demoteCrossCorpusDependantLinks()

        fun typeOf(src: Long, srcLine: Int, tgt: Long): String {
            val conn: Connection = driver.getConnection()
            conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT ct.name FROM link l JOIN connection_type ct ON ct.id = l.connectionTypeId " +
                        "WHERE l.sourceLineId = ${src * 10 + srcLine} AND l.targetBookId = $tgt",
                ).use { rs -> return if (rs.next()) rs.getString(1) else "MISSING" }
            }
        }

        assertEquals("RELATED", typeOf(isaiah, 0, lekachTov), "Isaiah only cites Lekach Tov")
        assertEquals("RELATED", typeOf(isaiah, 1, lekachTov), "Isaiah only cites Lekach Tov")
        assertEquals("COMMENTARY", typeOf(genesis, 0, lekachTov), "declared base keeps its commentary")
        assertEquals("COMMENTARY", typeOf(exodus, 0, pardesYosef), "a line only the other base reaches is real commentary")
        assertEquals("COMMENTARY", typeOf(genesis, 0, pardesYosef), "declared base keeps its commentary")
        assertEquals("COMMENTARY", typeOf(psalms, 0, pardesYosef), "a mixed pair is not proven a citation")
        assertEquals("COMMENTARY", typeOf(psalms, 1, pardesYosef), "a mixed pair is not proven a citation")
    }
}
