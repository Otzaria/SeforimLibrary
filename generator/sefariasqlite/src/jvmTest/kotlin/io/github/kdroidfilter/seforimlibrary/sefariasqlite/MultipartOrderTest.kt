package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** Shelves of one work split per Tanach book, tractate or Shulchan Aruch part get canonical order. */
class MultipartOrderTest {

    private val conn: Connection = DriverManager.getConnection("jdbc:sqlite::memory:")
    private val logger = Logger.withTag("test")
    private val categoryIds = HashMap<String, Long>()
    private var nextBookId = 1L

    @BeforeTest
    fun schema() {
        conn.createStatement().use { st ->
            st.executeUpdate(
                "CREATE TABLE category (id INTEGER PRIMARY KEY, parentId INTEGER, title TEXT NOT NULL, " +
                    "orderIndex INTEGER NOT NULL DEFAULT 999)",
            )
            st.executeUpdate(
                "CREATE TABLE book (id INTEGER PRIMARY KEY, categoryId INTEGER NOT NULL, title TEXT NOT NULL, " +
                    "orderIndex INTEGER NOT NULL DEFAULT 999)",
            )
        }
    }

    @AfterTest
    fun tearDown() = conn.close()

    private fun category(path: String): Long = categoryIds.getOrPut(path) {
        val parent = path.substringBeforeLast('/', "").takeIf { it.isNotEmpty() }?.let(::category)
        conn.prepareStatement("INSERT INTO category (parentId, title) VALUES (?, ?)").use { stmt ->
            if (parent == null) stmt.setNull(1, java.sql.Types.INTEGER) else stmt.setLong(1, parent)
            stmt.setString(2, path.substringAfterLast('/'))
            stmt.executeUpdate()
        }
        conn.createStatement().use { st ->
            st.executeQuery("SELECT last_insert_rowid()").use { it.next(); it.getLong(1) }
        }
    }

    /** Adds books to the shelf at [path]; a title may end with `=<orderIndex>` (default 999). */
    private fun shelf(path: String, vararg books: String): List<Long> {
        val categoryId = category(path)
        return books.map { spec ->
            val title = spec.substringBefore('=')
            val order = spec.substringAfter('=', "999").toInt()
            val id = nextBookId++
            conn.prepareStatement("INSERT INTO book (id, categoryId, title, orderIndex) VALUES (?, ?, ?, ?)").use {
                it.setLong(1, id)
                it.setLong(2, categoryId)
                it.setString(3, title)
                it.setInt(4, order)
                it.executeUpdate()
            }
            id
        }
    }

    private fun orders(ids: List<Long>): List<Int> = ids.map { id ->
        conn.createStatement().use { st ->
            st.executeQuery("SELECT orderIndex FROM book WHERE id = $id").use { it.next(); it.getInt(1) }
        }
    }

    private fun apply(bookRows: List<BookOrderRow> = emptyList()) =
        applyBookCategoryOrder(conn, bookRows, emptyList(), emptyList(), logger)

    @Test
    fun `orders a Tanach shelf by Sefaria's book order`() {
        val ids = shelf(
            "לימוד יומי/חק לישראל",
            "חק לישראל - במדבר", "חק לישראל - בראשית", "חק לישראל - דברים", "חק לישראל - ויקרא", "חק לישראל - שמות",
        )
        val result = apply()
        assertEquals(listOf(808, 802, 810, 806, 804), orders(ids))
        assertEquals(1 to 5, result.multipartShelves to result.multipartBooks)
    }

    @Test
    fun `orders tractates by the Talmud of the shelf's root`() {
        val titles = arrayOf("מרומי שדה על ראש השנה", "מרומי שדה על יומא", "מרומי שדה על שקלים", "מרומי שדה על ברכות")
        val bavli = shelf("תלמוד בבלי/אחרונים/מרומי שדה", *titles)
        val yerushalmi = shelf("תלמוד ירושלמי/אחרונים/מרומי שדה", *titles)
        val mishna = shelf("משנה/אחרונים/מרומי שדה", *titles)
        apply()
        // Bavli: ראש השנה after פסחים/שקלים; Yerushalmi: יומא, שקלים, סוכה, ראש השנה; Mishna: שקלים, יומא... ר״ה.
        assertEquals(listOf(832, 834, 830, 802), orders(bavli))
        assertEquals(listOf(836, 830, 832, 802), orders(yerushalmi))
        assertEquals(listOf(838, 832, 830, 802), orders(mishna))
    }

    @Test
    fun `the Talmud orders match the DB's Sefaria shelves`() {
        val bavli = "ברכות שבת עירובין פסחים ראש_השנה יומא סוכה ביצה תענית מגילה מועד_קטן חגיגה יבמות כתובות נדרים " +
            "נזיר סוטה גיטין קידושין בבא_קמא בבא_מציעא בבא_בתרא סנהדרין מכות שבועות עבודה_זרה הוריות זבחים מנחות " +
            "חולין בכורות ערכין תמורה כריתות מעילה תמיד נדה"
        val yerushalmi = "ברכות פאה דמאי כלאים שביעית תרומות מעשרות מעשר_שני חלה ערלה בכורים שבת עירובין פסחים יומא " +
            "שקלים סוכה ראש_השנה ביצה תענית מגילה חגיגה מועד_קטן יבמות סוטה כתובות נדרים נזיר גיטין קידושין " +
            "בבא_קמא בבא_מציעא בבא_בתרא סנהדרין שבועות עבודה_זרה מכות הוריות נדה"
        val mishna = MultipartParts.names.getValue(PartSequence.SHAS).map { it.canonical }.distinct()
            .sortedBy { MultipartParts.position(PartSequence.SHAS, it, "משנה") }
        assertEquals(63, mishna.size)
        for ((root, sequence) in listOf("תלמוד בבלי" to bavli, "תלמוד ירושלמי" to yerushalmi)) {
            val names = sequence.split(' ').map { it.replace('_', ' ') }
                .map { name -> findPart("x על $name", PartSequence.SHAS)!!.canonical }
            val positions = names.map { MultipartParts.position(PartSequence.SHAS, it, root) }
            assertEquals(positions.sorted(), positions, root)
        }
    }

    @Test
    fun `orders Shulchan Aruch parts, abbreviations included, and keeps part-less books`() {
        val ids = shelf(
            "שו״ת/אחרונים/אבני האפוד",
            "אבני האפוד על חושן משפט", "אבני האפוד על אה\"ע", "אבני האפוד על אורח חיים", "אבני האפוד יו\"ד",
            "אבני האפוד מפתחות",
        )
        apply()
        assertEquals(listOf(808, 806, 802, 804, 999), orders(ids))
    }

    @Test
    fun `a tractate name after הלכות or סדר is a topic or seder, not a part`() {
        assertNull(findPart("ערוך השולחן הלכות נדה", PartSequence.SHAS))
        assertNull(findPart("חידושי אגדות על משניות סדר טהרות", PartSequence.SHAS))
        assertEquals("טהרות", findPart("חידושי אגדות על משניות טהרות", PartSequence.SHAS)?.canonical)
        assertEquals("נדה", findPart("חידושים על מסכת נדה", PartSequence.SHAS)?.canonical)
        assertEquals("שמואל", findPart("מדרש שמואל על שמואל", PartSequence.TANACH)?.canonical)
        assertEquals("שמואל א", findPart("פירוש על שמואל א'", PartSequence.TANACH)?.canonical)
        val ids = shelf(
            "הלכה/אחרונים/ערוך השולחן",
            "ערוך השולחן הלכות נדה", "ערוך השולחן הלכות כלים", "ערוך השולחן הלכות פרה",
        )
        val sedarim = shelf(
            "משנה/אחרונים/חידושי אגדות",
            "חידושי אגדות על משניות סדר טהרות", "חידושי אגדות על משניות סדר זרעים",
            "חידושי אגדות על משניות ברכות", "חידושי אגדות על משניות פאה", "חידושי אגדות על משניות שבת",
        )
        apply()
        assertEquals(listOf(999, 999, 999), orders(ids))
        assertEquals(listOf(999, 999, 802, 804, 824), orders(sedarim))
    }

    @Test
    fun `a shelf with any value already set is left alone`() {
        val ids = shelf(
            "תלמוד בבלי/ראשונים/מרדכי",
            "מרדכי על ברכות=1", "מרדכי על שבת=2", "מרדכי על פסחים", "מרדכי על יומא",
        )
        val result = apply()
        assertEquals(listOf(1, 2, 999, 999), orders(ids))
        assertEquals(0, result.multipartShelves)
    }

    @Test
    fun `a generic shelf, a minority of part titles or mixed series, is left alone`() {
        val minority = shelf(
            "תנ״ך/אחרונים",
            "אגרת שמואל על רות", "אלון בכות על איכה", "אור החיים", "כלי יקר", "שפתי חכמים",
        )
        val mixedSeries = shelf(
            "תלמוד בבלי/ראשונים",
            "מפרש על תמיד", "חידושי הראבד על עבודה זרה", "מהרם חלאווה על פסחים",
        )
        // Sedarim are not ordered, and win over the three Shulchan Aruch parts here.
        val sedarim = shelf(
            "הלכה/אחרונים/חזון איש",
            "חזון איש, אורח חיים מועד", "חזון איש, זרעים", "חזון איש, חושן משפט נזיקין", "חזון איש, טהרות",
            "חזון איש, יורה דעה",
        )
        assertEquals(0, apply().multipartShelves)
        assertEquals(setOf(999), orders(minority + mixedSeries + sedarim).toSet())
    }

    @Test
    fun `the work name is not a part and half of the whole shelf must share a series`() {
        val volumes = shelf("תלמוד בבלי/אחרונים/אמרי שמואל", "אמרי שמואל א", "אמרי שמואל ב")
        val mixed = shelf(
            "תנ״ך/אחרונים",
            "ביאור חדש על בראשית", "ביאור חדש על שמות", "אור דוד על ויקרא", "מפתח", "כללי המקרא",
        )
        apply()
        assertEquals(setOf(999), orders(volumes + mixed).toSet())
        val commentary = shelf("תנ״ך/מדרש שמואל", "מדרש שמואל על שמואל א", "מדרש שמואל על שמואל ב")
        apply()
        assertEquals(listOf(816, 818), orders(commentary))
    }

    @Test
    fun `notes follow their base and an introduction comes first`() {
        val ids = shelf(
            "הלכה/שולחן ערוך/מפרשים/ברכי יוסף",
            "ברכי יוסף על יורה דעה", "הערות על ברכי יוסף על אורח חיים", "ברכי יוסף על אורח חיים",
            "הקדמה לברכי יוסף", "ברכי יוסף שיורי ברכה",
        )
        apply()
        assertEquals(listOf(804, 803, 802, 800, 999), orders(ids))
    }

    @Test
    fun `a book_order row wins over the rule, which still orders the rest of the shelf`() {
        val ids = shelf(
            "תלמוד בבלי/ראשונים/פסקי רבינו מענדל",
            "פסקי רבינו מענדל על ברכות", "פסקי רבינו מענדל על שבת", "פסקי רבינו מענדל על מסכת עז",
        )
        val row = BookOrderRow(2, "פסקי רבינו מענדל על מסכת עז", "תלמוד בבלי/ראשונים/פסקי רבינו מענדל", 876)
        val result = apply(listOf(row))
        assertEquals(listOf(802, 824, 876), orders(ids))
        assertEquals(1 to 2, result.multipartShelves to result.multipartBooks)
        assertEquals(1, result.booksChanged)
    }

    @Test
    fun `Sefaria's 10000 is unordered too, and a rerun changes nothing`() {
        val ids = shelf(
            "תלמוד בבלי/ראשונים/רי״ף/מפרשים/ר״ן",
            "ר\"ן על נדרים=10000", "ר\"ן על כתובות=10000", "ר\"ן על גיטין",
        )
        assertEquals(3, apply().multipartBooks)
        assertEquals(listOf(852, 850, 858), orders(ids))
        val rerun = apply()
        assertEquals(0 to 0, rerun.multipartShelves to rerun.multipartBooks)
        assertEquals(listOf(852, 850, 858), orders(ids))
    }

    @Test
    fun `applies on the real schema`() = runBlocking {
        val file = Files.createTempFile("multipart-order-test", ".db")
        try {
            val driver = JdbcSqliteDriver(url = "jdbc:sqlite:$file")
            SeforimDb.Schema.create(driver)
            val repo = SeforimRepository(file.toString(), driver)
            val source = repo.insertSource("Otzaria")
            val root = repo.insertCategory(Category(0, null, "מדרש", level = 0))
            val shelf = repo.insertCategory(Category(0, root, "ילקוט מעם לועז", level = 1))
            val ids = listOf("ילקוט מעם לועז - שמות", "ילקוט מעם לועז - בראשית").map {
                repo.insertBook(Book(categoryId = shelf, sourceId = source, title = it))
            }
            repo.close()
            DriverManager.getConnection("jdbc:sqlite:$file").use { real ->
                val result = applyBookCategoryOrder(real, emptyList(), emptyList(), emptyList(), logger)
                assertEquals(1 to 2, result.multipartShelves to result.multipartBooks)
                val values = ids.map { id ->
                    real.createStatement().use { st ->
                        st.executeQuery("SELECT orderIndex FROM book WHERE id = $id").use { it.next(); it.getInt(1) }
                    }
                }
                assertEquals(listOf(804, 802), values)
            }
        } finally {
            Files.deleteIfExists(file)
        }
    }
}
