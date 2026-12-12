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

    // Real v43 regression: Taz CM 10:1 opens "בטור ואל ישים חילוק בין דין קטן וכו׳ יש להקשות".
    // Its 316 Tur links versus 1,751 declared SA links do not make those explanations citations.
    @Test
    fun incompleteBaseMetadataAndUnequalCoverageDoNotDemoteOtherCorpora() = runBlocking {
        Fixture.create().use { f ->
            val halakha = f.root("הלכה")
            val tanakh = f.root("תנ״ך")
            val sa = f.book("שולחן ערוך חושן משפט", halakha, base = true)
            val tur = f.book("טור חושן משפט", halakha, base = true)
            val taz = f.book("טורי זהב על שולחן ערוך חושן משפט", halakha)
            f.repo.insertBookBaseText(taz, sa)
            (0..2).forEach { f.link(sa, taz, it, it) }
            f.link(tur, taz) // One versus three; target line also reached from its declared base.

            // Malbim on Leviticus Behar 13:1 also interprets Exodus 23:11 on the same line.
            val leviticus = f.book("ויקרא", tanakh, base = true)
            val exodus = f.book("שמות", tanakh, base = true)
            val malbim = f.book("מלבי״ם על ויקרא", tanakh)
            f.repo.insertBookBaseText(malbim, leviticus)
            f.link(leviticus, malbim)
            f.link(exodus, malbim)
            f.demote()
            assertEquals("COMMENTARY", f.typeOf(tur, taz))
            assertEquals("COMMENTARY", f.typeOf(exodus, malbim))
        }
    }

    @Test
    fun foreignTractateRulePreservesProtectedLinksAndIsIdempotent() = runBlocking {
        Fixture.create().use { f ->
            val bavli = f.root("תלמוד בבלי")
            val yerushalmi = f.root("תלמוד ירושלמי")
            val own = f.book("פסחים", bavli, base = true)
            val foreign = f.book("בבא בתרא", bavli, base = true)
            val parallel = f.book("ירושלמי פסחים", yerushalmi, base = true)
            val dependant = f.book("רי״ף פסחים", bavli)
            val kept = f.book("פירוש שנשמר לפי צפיפות", bavli)
            val noMetadata = f.book("פירוש ללא בסיס מוצהר", bavli)
            val incorrectMetadata = f.book("פירוש עם בסיס שגוי שמצוטט בלבד", bavli)
            f.repo.insertBookBaseText(incorrectMetadata, own)
            f.link(own, incorrectMetadata, type = ConnectionType.REFERENCE)
            f.link(foreign, incorrectMetadata)
            val nonBase = f.book("פירוש מצטט", bavli)
            val otherSource = f.repo.insertSource("Otzaria")
            val otzaria = f.book("פירוש מאוצריא", bavli, source = otherSource)
            val otzariaBase = f.book("ספר בסיס מאוצריא", bavli, base = true, source = otherSource)
            listOf(dependant, kept, otzaria).forEach {
                f.repo.insertBookBaseText(it, own)
                f.link(own, it)
            }
            f.link(foreign, dependant)
            f.link(foreign, dependant, 1, 1, provenance = 1)
            f.link(foreign, dependant, 2, 2, type = ConnectionType.REFERENCE)
            f.link(foreign, kept)
            f.link(foreign, noMetadata)
            f.link(foreign, otzaria)
            f.link(otzariaBase, dependant)
            f.link(nonBase, dependant)
            f.link(parallel, dependant)
            val keptEdges = setOf(foreign to kept)
            repeat(2) {
                f.demote(keptEdges)
                assertEquals("RELATED", f.typeOf(foreign, dependant))
                assertEquals("COMMENTARY", f.typeOf(foreign, dependant, 1))
                assertEquals("REFERENCE", f.typeOf(foreign, dependant, 2))
                assertEquals("COMMENTARY", f.typeOf(foreign, kept))
                assertEquals("COMMENTARY", f.typeOf(foreign, noMetadata))
                assertEquals("COMMENTARY", f.typeOf(foreign, incorrectMetadata))
                assertEquals("COMMENTARY", f.typeOf(foreign, otzaria))
                assertEquals("COMMENTARY", f.typeOf(otzariaBase, dependant))
                assertEquals("COMMENTARY", f.typeOf(nonBase, dependant))
                assertEquals("COMMENTARY", f.typeOf(parallel, dependant))
                f.driver.getConnection().createStatement().use { st ->
                    st.executeQuery("SELECT count(*) FROM sqlite_master WHERE name IN " +
                        "('_foreign_bavli_pair', '_book_corpus', '_kept_base_edge')").use { rs ->
                        rs.next()
                        assertEquals(0, rs.getInt(1), "staging tables must not remain in the shipped database")
                    }
                }
            }
        }
    }

    private class Fixture private constructor() : AutoCloseable {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        val repo = SeforimRepository(":memory:", driver)
        val bindings = IdAllocatorBindings(InMemoryIdAllocator.load(path = null), repo)
        var source = 0L
            private set
        private var nextBook = 1L

        companion object {
            suspend fun create(): Fixture = Fixture().also { fixture ->
                fixture.source = fixture.repo.insertSource("Sefaria")
                ConnectionType.values().forEach { fixture.bindings.upsertConnectionType(it.name) }
            }
        }

        suspend fun root(title: String): Long {
            val id = repo.insertCategory(Category(0, null, title, level = 0, order = 1))
            repo.rebuildCategoryClosure()
            return id
        }

        suspend fun book(title: String, category: Long, base: Boolean = false, source: Long = this.source): Long {
            val id = nextBook++
            repo.insertBook(Book(
                id = id, categoryId = category, sourceId = source, title = title, heRef = title,
                authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
                heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
                isBaseBook = base, totalLines = 3, hasAltStructures = false, hasTeamim = false, hasNekudot = false,
            ))
            repo.insertLinesBatch((0..2).map {
                Line(id = id * 10 + it, bookId = id, lineIndex = it, content = title, heRef = "$title $it")
            })
            return id
        }

        suspend fun link(
            src: Long,
            tgt: Long,
            srcLine: Int = 0,
            tgtLine: Int = 0,
            provenance: Int = 0,
            type: ConnectionType = ConnectionType.COMMENTARY,
        ) {
            repo.insertLink(Link(
                sourceBookId = src, targetBookId = tgt, sourceLineId = src * 10 + srcLine,
                targetLineId = tgt * 10 + tgtLine, targetLineIndex = tgtLine,
                connectionType = type, baseProvenance = provenance,
            ))
        }

        suspend fun demote(kept: Set<Pair<Long, Long>> = emptySet()) =
            SefariaLinksImporter(repo, bindings, Logger.withTag("CrossCorpusDemotionTest"))
                .demoteCrossCorpusDependantLinks(kept)

        fun typeOf(src: Long, tgt: Long, srcLine: Int = 0): String =
            driver.getConnection().createStatement().use { st ->
                st.executeQuery(
                    "SELECT ct.name FROM link l JOIN connection_type ct ON ct.id = l.connectionTypeId " +
                        "WHERE l.sourceBookId = $src AND l.targetBookId = $tgt AND l.sourceLineId = ${src * 10 + srcLine}"
                ).use { rs -> if (rs.next()) rs.getString(1) else "MISSING" }
            }

        override fun close() = driver.close()
    }
}
