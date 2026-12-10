package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import io.github.kdroidfilter.seforimlibrary.otzariasqlite.DibburHamatchilLinks.BookLine
import io.github.kdroidfilter.seforimlibrary.otzariasqlite.DibburHamatchilLinks.Commentary.RASHI
import io.github.kdroidfilter.seforimlibrary.otzariasqlite.DibburHamatchilLinks.Commentary.TOSAFOT
import io.github.kdroidfilter.seforimlibrary.otzariasqlite.DibburHamatchilLinks.CommentaryLine
import io.github.kdroidfilter.seforimlibrary.otzariasqlite.DibburHamatchilLinks.Match
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Otzaria link reports v42, A.9/B.5: קרן אורה על יבמות and the Acharonim on Tosafot/Rashi. */
class DibburHamatchilLinksTest {
    // תוספות על יבמות ה. as in Sefaria (lines 46-51 of the v42 DB).
    private val tosafot = listOf(
        CommentaryLine(45, "תוספות על יבמות, ד:, יח, א", "דאפילו צמר לפשתים - פירש בקונטרס"),
        CommentaryLine(46, "תוספות על יבמות, ה., א, א", "לרבנן מנא להו - המ\"ל דלא סברי כר' יהודה"),
        CommentaryLine(47, "תוספות על יבמות, ה., ד, א", "מה ללאו דהקפה שכן אינו שוה בכל - בפ' שני נזירין"),
        CommentaryLine(49, "תוספות על יבמות, ה., ז, א", "ואכתי איצטריך סד״א שאני כהנים כו' - הוה מצי למימר"),
        CommentaryLine(50, "תוספות על יבמות, ה., י, א", "ליגמר מנזיר - דדחי וא\"ת אדרבה"),
        CommentaryLine(51, "תוספות על יבמות, ה., י, ב", "שכן ישנו בשאלה - וא\"ת וניגמר במה הצד"),
        CommentaryLine(53, "תוספות על יבמות, ה:, א, א", "כולה משעטנז נפקא - וא\"ת היכי ילפינן"),
    )
    private val rashi = listOf(
        CommentaryLine(300, "רש\"י על יבמות, ה., ב, א", "לרבנן מנא להו – דעשה דוחה"),
        CommentaryLine(301, "רש\"י על יבמות, ה:, ג, א", "כולה משעטנז נפקא – כולה מילתא"),
    )

    // קרן אורה על יבמות 15-23 (v42), shortened.
    private val kerenOrah = listOf(
        BookLine(15, "<b>תוס' בד\"ה דאפילו</b> צמר לפשתים כו'. וצריך להבין"),
        BookLine(16, "<h2>דף ה.</h2>"),
        BookLine(17, "<b>בד\"ה לרבנן</b> מנ\"ל כו' ואומר ר\"י"),
        BookLine(18, "<b>בא\"ד</b> המ\"ל דלא סברי כר\"י. והרשב\"א"),
        BookLine(19, "<b>בד\"ה ואכתי</b> איצטריך קרא כו' וא\"ת אכתי לילף"),
        BookLine(20, "<b>בד\"ה שכן</b> ישנו בשאלה וא\"ת ונגמר במה הצד כו'"),
        BookLine(21, "ונראה עוד דהא דאמרינן בגמרא"),
        BookLine(22, "<h2>דף ה:</h2>"),
        BookLine(23, "<b>תוס' בד\"ה כולה</b> משעטנז נפקא כו' וא\"ת"),
    )

    @Test
    fun reportedKerenOrahParagraphsReachTheirTosafot() {
        val matches = DibburHamatchilLinks.align(kerenOrah, tosafot, rashi)
        assertEquals(
            listOf(
                // 17 abbreviates (מנ"ל for מנא להו): no exact opening, so neither it nor its בא"ד.
                Match(19, TOSAFOT, 49), // B.5: 3 words differ (קרא / סד"א), 2 are unique
                Match(20, TOSAFOT, 51), // B.5; the תוס' context carries over the daf heading
                Match(23, TOSAFOT, 53),
            ),
            matches,
        )
    }

    @Test
    fun aRashiMarkerSendsTheFollowingDibburimToRashi() {
        val book = listOf(
            BookLine(0, "דף ה."),
            BookLine(1, "רש\"י ד\"ה לרבנן מנא להו כו' צ\"ע"),
            BookLine(2, "דף ה:"),
            BookLine(3, "בד\"ה כולה משעטנז כו'"),
        )
        assertEquals(
            listOf(Match(1, RASHI, 300), Match(3, RASHI, 301)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun noCommentaryContextOrNoAmudMeansNoLink() {
        // A Gemara marker resets the context: בד"ה may then name the Gemara itself.
        val afterGemara = listOf(
            BookLine(0, "דף ה."),
            BookLine(1, "גמ' לרבנן מנא להו"),
            BookLine(2, "בד\"ה ליגמר מנזיר כו'"),
        )
        assertTrue(DibburHamatchilLinks.align(afterGemara, tosafot, rashi).isEmpty())
        // Before any daf heading the amud is unknown.
        val noDaf = listOf(BookLine(0, "תוס' ד\"ה ליגמר מנזיר כו'"))
        assertTrue(DibburHamatchilLinks.align(noDaf, tosafot, rashi).isEmpty())
        // The dibbur is looked for in its own amud only.
        val otherAmud = listOf(BookLine(0, "דף ה:"), BookLine(1, "תוס' ד\"ה ליגמר מנזיר כו'"))
        assertTrue(DibburHamatchilLinks.align(otherAmud, tosafot, rashi).isEmpty())
    }

    @Test
    fun ambiguousOrShortDibburimAreLeftAlone() {
        val twoAlike = listOf(
            CommentaryLine(0, "תוספות על שבת, ב., א, א", "אמר רבא - חד"),
            CommentaryLine(1, "תוספות על שבת, ב., ב, א", "אמר רבא - תרי"),
            CommentaryLine(2, "תוספות על שבת, ב., ג, א", "מה - תלת"),
        )
        val book = listOf(
            BookLine(0, "דף ב."),
            BookLine(1, "תוס' ד\"ה אמר רבא כו'"), // two comments open with these words
            BookLine(2, "בא\"ד ועוד"), // follows an unmatched paragraph
            BookLine(3, "תוס' ד\"ה מה כו'"), // one short word
        )
        assertTrue(DibburHamatchilLinks.align(book, twoAlike, emptyList()).isEmpty())
    }

    @Test
    fun anOrdinaryParagraphBreaksTheSameDibburChain() {
        val book = listOf(
            BookLine(0, "דף ה."),
            BookLine(1, "תוס' ד\"ה ליגמר מנזיר כו'"),
            BookLine(2, "ועוד יש לומר"),
            BookLine(3, "בא\"ד וא\"ת"),
        )
        assertEquals(listOf(Match(1, TOSAFOT, 50)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aSameDibburAfterAParagraphWithASecondDibburFollowsTheLastOne() {
        // צאן קדשים: "ד"ה X כו' הס"ד ואח"כ ד"ה Y כו' כצ"ל", then בא"ד lines that belong to Y.
        val book = listOf(
            BookLine(0, "דף ה."),
            BookLine(1, "ד\"ה ליגמר מנזיר כו' דדחי הס\"ד ואח\"כ ד\"ה שכן ישנו בשאלה כו' כצ\"ל:"),
            BookLine(2, "בא\"ד וניגמר במה הצד כו' כצ\"ל:"),
            BookLine(3, "בא\"ד ועוד כו'"),
        )
        val withContext = listOf(BookLine(-1, "תוס' ד\"ה לרבנן מנא להו כו'")) + book
        assertEquals(
            listOf(Match(1, TOSAFOT, 50), Match(2, TOSAFOT, 51), Match(3, TOSAFOT, 51)),
            DibburHamatchilLinks.align(withContext, tosafot, rashi).filter { it.bookLineIndex >= 0 },
        )
        // When the second dibbur cannot be found, the chain stops instead of keeping the first.
        val unknownSecond = listOf(
            BookLine(0, "דף ה."),
            BookLine(1, "תוס' ד\"ה ליגמר מנזיר כו' הס\"ד ואח\"כ ד\"ה דבר שאינו כאן כו'"),
            BookLine(2, "בא\"ד ועוד"),
        )
        assertEquals(listOf(Match(1, TOSAFOT, 50)), DibburHamatchilLinks.align(unknownSecond, tosafot, rashi))
    }

    @Test
    fun aSectionHeadingOfAnotherWorkEndsTheContext() {
        // קובץ שיטות קמאי: "<h2>תוספות רי"ד</h2>" is not the printed Tosafot.
        val otherWork = listOf(
            BookLine(0, "דף ה."),
            BookLine(1, "תוס' ד\"ה לרבנן מנא להו כו'"),
            BookLine(2, "<h3>תוספות רי\"ד</h3>"),
            BookLine(3, "ד\"ה ליגמר מנזיר כו'"),
        )
        assertEquals(listOf(Match(1, TOSAFOT, 46)), DibburHamatchilLinks.align(otherWork, tosafot, rashi))
        // A bare "תוספות" heading names the commentary for the paragraphs under it.
        val bare = listOf(BookLine(0, "דף ה."), BookLine(1, "<h3>תוספות</h3>"), BookLine(2, "ד\"ה ליגמר מנזיר כו'"))
        assertEquals(listOf(Match(2, TOSAFOT, 50)), DibburHamatchilLinks.align(bare, tosafot, rashi))
        // The book's own parts ("חדושים", "הגהות", "פרק …") keep the commentary (ברכת הזבח).
        for (part in listOf("חדושים", "הגהות", "פרק שני")) {
            val book = listOf(
                BookLine(0, "דף ה."),
                BookLine(1, "תוס' ד\"ה לרבנן מנא להו כו'"),
                BookLine(2, "<h3>$part</h3>"),
                BookLine(3, "ד\"ה ליגמר מנזיר כו'"),
            )
            assertEquals(listOf(Match(1, TOSAFOT, 46), Match(3, TOSAFOT, 50)), DibburHamatchilLinks.align(book, tosafot, rashi), part)
        }
    }

    @Test
    fun anUnreadableAmudHeadingDoesNotKeepThePreviousAmud() {
        val unreadable = listOf(
            BookLine(0, "דף ה."),
            BookLine(1, "<h2>דף ו</h2>"), // no side
            BookLine(2, "תוס' ד\"ה ליגמר מנזיר כו'"),
        )
        assertTrue(DibburHamatchilLinks.align(unreadable, tosafot, rashi).isEmpty())
        // "דף ה ע\"ב" and "(דף ה:)" are read.
        for (heading in listOf("דף ה ע\"ב", "(דף ה:)")) {
            val book = listOf(BookLine(0, heading), BookLine(1, "תוס' ד\"ה כולה משעטנז כו'"))
            assertEquals(listOf(Match(1, TOSAFOT, 53)), DibburHamatchilLinks.align(book, tosafot, rashi), heading)
        }
    }

    /** The generator adds the link and keeps an authored link to the same commentary. */
    @Test
    fun generatorAddsOnlyLinksTheBookDoesNotHave() = runBlocking {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        val sefaria = repo.insertSource("Sefaria")
        val dicta = repo.insertSource("DictaToOtzaria")
        val cat = repo.insertCategory(Category(0, null, "תלמוד", level = 0, order = 1))
        fun book(id: Long, title: String, source: Long, lines: Int) = Book(
            id = id, categoryId = cat, sourceId = source, title = title, heRef = title,
            authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(),
            heShortDesc = null, notesContent = null, order = id.toFloat(), topics = emptyList(),
            isBaseBook = false, totalLines = lines, hasAltStructures = false,
            hasTeamim = false, hasNekudot = false,
        )
        repo.insertBook(book(1, "תוספות על יבמות", sefaria, tosafot.size))
        repo.insertBook(book(2, "קרן אורה על יבמות", dicta, 4))
        repo.insertLinesBatch(
            tosafot.mapIndexed { i, l -> Line(id = 100L + i, bookId = 1, lineIndex = i, content = l.content, heRef = l.heRef) } +
                listOf(
                    Line(id = 200, bookId = 2, lineIndex = 0, content = "דף ה.", heRef = "קרן אורה 1"),
                    Line(id = 201, bookId = 2, lineIndex = 1, content = "תוס' בד\"ה מה ללאו כו'", heRef = "קרן אורה 2"),
                    Line(id = 202, bookId = 2, lineIndex = 2, content = "בד\"ה ואכתי איצטריך קרא כו'", heRef = "קרן אורה 3"),
                    Line(id = 203, bookId = 2, lineIndex = 3, content = "בד\"ה שכן ישנו בשאלה כו'", heRef = "קרן אורה 4"),
                ),
        )
        val sourceDir = Files.createTempDirectory("dibbur-links")
        val linksDir = Files.createDirectories(sourceDir.resolve("links"))
        // Dicta authored line 2 (book line 1) to another comment of the amud: kept, nothing added.
        Files.writeString(
            linksDir.resolve("קרן אורה על יבמות_links.json"),
            """[{"line_index_1": 2, "heRef_2": "x", "path_2": "תוספות על יבמות.txt", "line_index_2": 2, "Conection Type": "source"}]""",
        )

        DatabaseGenerator(sourceDirectory = sourceDir, repository = repo).generateLinksOnly()

        // Authored link (Tosafot line 1 → book line 1) stays the only one for that paragraph.
        assertEquals(1, repo.getLinkIdsBetweenLines(101, 201).size)
        assertTrue(repo.getLinkIdsBetweenLines(102, 201).isEmpty())
        // New: ואכתי איצטריך → Tosafot index 3 (id 103), שכן ישנו → index 5 (id 105).
        val added = repo.getLinkIdsBetweenLines(103, 202) + repo.getLinkIdsBetweenLines(105, 203)
        assertEquals(2, added.size)
        for (id in added) {
            val link = repo.getLink(id)!!
            assertEquals(1, link.sourceBookId)
            assertEquals(2, link.targetBookId)
            assertEquals(ConnectionType.COMMENTARY, link.connectionType)
        }
    }
}
