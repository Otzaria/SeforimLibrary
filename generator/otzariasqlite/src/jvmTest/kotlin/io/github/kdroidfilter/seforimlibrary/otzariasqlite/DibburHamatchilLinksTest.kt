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

    @Test
    fun aLabelledCommentIsReadPastItsLabelBeforeTwoWordsAreEnough() {
        // אור הישר על בבא קמא 813 (v42): "אין מגדלין בהמה דקה" is Rashi's "מתני' אין מגדלין בהמה
        // דקה" (3227); read as written only its first two words met "אין מגדלין תרנגולין" (3229).
        val book = listOf(
            BookLine(807, "<h2>דף עט:</h2>"),
            BookLine(812, "<b>רש\"י</b> ד\"ה מה שהרכיבו הגנב על כתיפו וזלזל א\"ע בו כו', ע' בס' קול יהודא חידושים מלוקטים על סדר הש\"ס, מש\"כ בזה בשם הגאון מהרא\"ל ז\"ל אבד\"ק קראקא."),
            BookLine(813, "<b>רש\"י</b> ד\"ה אין מגדלין בהמה דקה. וכל שדות א\"י סתמן דישראל, ע' העמק שאלה לשאילתות ס\"פ ויגש."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf<CommentaryLine>(
            CommentaryLine(3226, "רש\"י על בבא קמא, עט:, יא, א", "<b><b></b><i></i>שה שהרכיבו</b> - הגנב על כתיפו וזלזל את עצמו בו לפיכך היקל הקב\"ה עליו בתשלומין:"),
            CommentaryLine(3227, "רש\"י על בבא קמא, עט:, יב, א", "<b><b></b><i></i>מתני' אין מגדלין בהמה דקה בארץ ישראל</b> - משום ישוב א\"י שמבעיר את השדות וכל שדות א\"י סתמן דישראל:"),
            CommentaryLine(3228, "רש\"י על בבא קמא, עט:, יב, ב", "<b><b></b><i></i>אבל מגדלין בסוריא</b> - ארם צובה דדוד כיבשה וקסבר דלא שמיה כיבוש והויא כחוצה לארץ ובחוצה לארץ מותר לגדל דלא חיישינן לישוב ואם יפסידו שדות אחרים ישלמנה:"),
            CommentaryLine(3229, "רש\"י על בבא קמא, עט:, יג, א", "<b><b></b><i></i>אין מגדלין תרנגולין בירושלים</b> - אפי' ישראל:"),
            CommentaryLine(3230, "רש\"י על בבא קמא, עט:, יג, ב", "<b><b></b><i></i>מפני הקדשים</b> - שישראל אוכלים שם בשר שלמים ותודה ומעשר בהמה ודרך תרנגולים לנקר באשפה שמא יביאו עצם כעדשה מן השרץ ויטמאו את הקדשים:"),
        )
        assertEquals(listOf(Match(813, RASHI, 3227)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aDibburWrittenWithItsLabelMatchesAsWritten() {
        // ברכת הזבח על כריתות 284-285 (v42): "מתני' שבועת" is 473 as written; read past the label,
        // "שבועת" alone would open both 473 and 474.
        val book = listOf(
            BookLine(0, "<h2>דף ט.</h2>"),
            BookLine(283, "<b>רש\"י</b> ד\"ה וכי יגור כו' דליכא מקדש. הס\"ד:"),
            BookLine(284, "<b>ד\"ה</b> מתני' שבועת כו':"),
            BookLine(285, "<b>ד\"ה</b> שבועת כו' אשם:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf<CommentaryLine>(
            CommentaryLine(473, "רש\"י על כריתות, ט., יד, א", "<b><b></b><i></i>מתני' שבועת העדות</b> - קרבן עולה ויורד:"),
            CommentaryLine(474, "רש\"י על כריתות, ט., יד, ב", "<b><b></b><i></i>שבועת הפקדון</b> - אשם: "),
        )
        assertEquals(
            listOf(Match(284, RASHI, 473), Match(285, RASHI, 474)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun hgAndHachiGarsinanAreTheSameLabel() {
        // אור הישר על בבא בתרא 1129 (v42) writes ה"ג; Tosafot writes הכי גרסינן.
        val book = listOf(
            BookLine(1121, "<h2>דף קכח.</h2>"),
            BookLine(1129, "<b>תוד\"ה</b> ה\"ג ונשבע אינו יכול לחזור בו פי' אם נשבע כבר אינו יכול לחזור בו אבל אם לא נשבע יכול לחזור בו כו', ע' תשובות הרשב\"א ח\"ד סי' ח' ובת' הריב\"ש סי' רכ\"ז."),
        )
        val tosafot = listOf<CommentaryLine>(
            CommentaryLine(1257, "תוספות על בבא בתרא, קכח., א, א", "<b><b></b><i></i>הכי גרסינן ונשבע אינו יכול לחזור בו</b> – פירוש אם נשבע כבר אינו יכול לחזור בו אבל אם לא נשבע יכול לחזור בו כדאמרי' בזה בורר (סנהדרין דף כד: ושם) מחלוקת לאחר גמר דין אבל לפני גמר דין דברי הכל היה יכול לחזור בו והכא אע\"ג דאמר השבע וטול יכול לחזור כיון שעדיין לא נשבע הוי קודם גמר דין וכן משמע בריש המפקיד (ב\"מ דף לד: ושם) אמר הריני משלם וחזר ואמר איני משלם מהו מי אמר מיהדר ביה אלמא דיכול לחזור בו דהוי כמו קודם גמר דין והא דאמר בריש שבועת הדיינין (שבועות דף לט. ושם) ואם אמר איני נשבע פוטרין אותו מיד אומר רבינו תם היינו שמסלקין אותו כדי שיתבייש מלחזור בו אבל אם רוצה לחזור ולבא לב\"ד ולישבע הרשות בידו אבל קצת קשה מנא ליה הא דקאמר הכא דקסבר הלכה כחכמים דלמא סבר דלפני גמר דין מחלוקת אבל אחר גמר דין דברי הכל אינו יכול לחזור בו אבל רש\"י פירש אם אמר איני נשבע פוטרין אותו מיד דשוב אינו יכול לחזור בו והכא גרס נשבע בלא וי\"ו שישבע בעל כרחו וההוא דריש המפקיד (ב\"מ דף לד: ושם) דקאמר מי אמרי' מיהדר קא הדר ביה אע\"ג דאינו יכול לחזור בו מ\"מ כיון דדעתו לחזור ובעי לאטרוחי בי דינא לא מקני ליה כפילא דכה\"ג אמר התם אבל לפירוש זה לא אתי שפיר דפסיק בשמעתין ככל הני דשלח ר' אבא וא\"כ אפי' קודם גמר דין אינו יכול לחזור ובזה בורר מסקינן דלפני גמר דין יכול לחזור בו אם לא שנאמר הכא אפי' קודם שבועה חשיב גמר דין כי אמר רצונך השבע וטול:"),
            CommentaryLine(1258, "תוספות על בבא בתרא, קכח., ו, א", "<b><b></b><i></i>מר בר רב אשי מכשר באבא דאבא</b> – וא\"ת והלא אפי' שני בשני אמר בפרק זה בורר (סנהדרין דף כח. ושם ד\"ה רב) דפסול וכ\"ש זקנו ויש לומר דאבא דאבא כשר טפי דאיתפלג דרא:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(1129, TOSAFOT, 1257)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun twoWordsAreNotEnoughWhenTheThreeQuotedWordsStandInsideAnotherDibbur() {
        val book = listOf(BookLine(0, "<h2>דף עט:</h2>"), BookLine(1, "רש\"י ד\"ה אין מגדלין בהמה דקה כו'"))
        val rashi = listOf(
            CommentaryLine(10, "רש\"י על בבא קמא, עט:, יב, א", "<b>שנינו אין מגדלין בהמה דקה</b> - משום ישוב"),
            CommentaryLine(11, "רש\"י על בבא קמא, עט:, יג, א", "<b>אין מגדלין תרנגולין בירושלים</b> - אפי' ישראל:"),
        )
        assertTrue(DibburHamatchilLinks.align(book, emptyList(), rashi).isEmpty())
    }

    @Test
    fun anInheritedContextYieldsToTheCommentTheDibburQuotes() {
        // אבן העוזר על עירובין 15 (v42): after "ברש"י ד"ה" on ה., "בד"ה תאמר במבוי וא"ת היא גופא כו'"
        // quotes Tosafot's question (49); Rashi's dibbur is the two words "תאמר במבוי" (188).
        val book = listOf(
            BookLine(10, "<h2>דף ה.</h2>"),
            BookLine(11, "ברש\"י ד\"ה משכו של חקק שייך לומר לשון משך וכו' עכ\"ל"),
            BookLine(13, "<h2>דף ה:</h2>"),
            BookLine(15, "<b>שם</b> בד\"ה תאמר במבוי וא\"ת היא גופא כו' עכ\"ל, לפי מה שכתבו התוס' לקמן דף ו' בד\"ה א' זה כו', דמחיצה רביעית אף ר\"ה מודה דמהני בו פרצת י' י\"ל קושית התוס' כאן, דאמרינן דיו לבא כו' דומיא דלחי דמהני במחיצות ד' דוקא כמ\"ש התוס' לעיל:"),
        )
        val tosafot = listOf<CommentaryLine>(
            CommentaryLine(49, "תוספות על עירובין, ה:, ו, א", "<b><b></b><i></i>תאמר במבוי שפירצתו בארבע</b> - וא\"ת והיא גופיה נילף מק\"ו מחצר שיהא פרצתו בעשר ומאי טעמא דרב הונא דאמר בארבע וי\"ל דלא שייך ק\"ו אפרצת עשר משום דהיא הנותנת דבשביל שמבוי ניתר אפי' בלחי משהו הוי פרצתו בד' ואפילו לאידך לישנא דאמר לקמן (ד' י.) גבי פסי ביראות כיון דאקילו בהו חד קולא אקילו בהו קולא אחריתי התם משום עולי רגלים הקילו קולא יתירא מפני דוחקן וא\"ת א\"כ מאי פריך מה לחצר שכן פרצתו בי' מה פירכא היא זו נימא היא הנותנת משום דלא התרתיו אלא בעומד מרובה שרי עד עשר וי\"ל דהיא הנותנת לא אמרי' אלא לסתור הק\"ו אבל לסתור הפירכא כדי לקיים הק\"ו לא אמר:"),
            CommentaryLine(50, "תוספות על עירובין, ה:, ז, א", "<b><b></b><i></i>שפרצתו בד'</b> - וא\"ת ונעשה ק\"ו מלחי וקורה שאין מועיל בחצר מהני במבוי עומד מרובה כו' וי\"ל דאיכא למימר פירצ' עשר תוכיח וליכא למימר דנילף שלא יועיל לחי וקורה למבוי ועומד מרובה לחצר דגמירי לה מסיני דמהני וכן שיועיל לחי וקורה לחצר ליכא למילף דגמירי דבעי פס ארבעה ועוד דמעומד מרובה ליכא למילף דמה לעומד מרובה דמהני בכל ד' דפנות וממבוי נמי ליכא למילף דמה למבוי שכן פרצתו בארבעה לרב הונא:"),
        )
        val rashi = listOf<CommentaryLine>(
            CommentaryLine(188, "רש\"י על עירובין, ה:, ו, א", "<b><b></b><i></i>תאמר במבוי</b> - דאמר רב הונא בארבע לקמן (ד' ו.):"),
            CommentaryLine(189, "רש\"י על עירובין, ה:, ז, א", "<b><b></b><i></i>למאן קאמרינן לרב הונא</b> - האי ק\"ו אליבא דמאן קאמר ליה רב הונא בריה דרב יהושע אליבא דרב הונא רביה תלמידיה דרב דהא הך שמעתין דלחי הבולט רב הונא אמרה ומילתיה דרב הונא קא מפרש רב הונא בריה דרב יהושע:"),
        )
        assertTrue(DibburHamatchilLinks.align(book, tosafot, rashi).none { it.bookLineIndex == 15 })
    }

    @Test
    fun quotedDibburWordsThatFitBothCommentsKeepTheContext() {
        // איזהו מקומן על מנחות 9765 (v42), under "תוס'": "מפגלין ומתפגלין" is in Rashi's opening and
        // "מפגלין" in Tosafot's, so the Tosafot link stays.
        val book = listOf(
            BookLine(9743, "<h3>דף פג.</h3>"),
            BookLine(9759, "<h4>תוס'</h4>"),
            BookLine(9765, "<b><big>ד\"ה</big> מה שלמים - מפגלין ומתפגלין וכו' -</b> מפגלין ומתפגלין הוא דיבור חדש - טה\"ק."),
        )
        val tosafot = listOf<CommentaryLine>(
            CommentaryLine(986, "תוספות על מנחות, פג., ז, א", "<b><b></b><i></i>מה שלמים מפגלין כו'</b> – בסוף פרק שני דזבחים (דף כח:) איכא תנא דדריש לה מדכתיב ואם האכל יאכל מבשר זבח שלמיו מה שלמים מפגלין ומתפגלין כו' וכן בפרק ב\"ש (זבחים דף מד.) דריש לה נמי מהאי קרא מה שלמים מיוחדין שיש להן מתירין בין לאדם בין למזבח מפגלין ומתפגלין כו' פירש בקונטרס מפגלין את הנסכים אם חישב בזבח ובחנם דחק דהוה מצי למימר שהדם מפגל את הבשר ובשר עצמו מתפגל:"),
        )
        val rashi = listOf<CommentaryLine>(
            CommentaryLine(3931, "רש\"י על מנחות, פג., ז, א", "<b><b></b><i></i>מה שלמים מפגלים</b> - שהתודה מפגלת את הלחם ומתפגלין עצמן אם חישב בהן דעיקר פיגול בשלמים כתיב אף כל מפגלין כגון זבחי שלמי ציבור מפגלין את שתי הלחם:"),
        )
        assertEquals(listOf(Match(9765, TOSAFOT, 986)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aDibburMatchedWithItsLabelHasNoRivalWithoutIt() {
        // איזהו מקומן על זבחים 4650 (v42), under "רש"י": "ה"ג כלי שרת" is Rashi's ה"ג comment; Tosafot's
        // "כלי שרת מהו שיקדשו" opens alike only once the ה"ג is read past, and is no rival.
        val book = listOf(
            BookLine(4618, "<h3>דף פז.</h3>"),
            BookLine(4646, "<h4>רש\"י</h4>"),
            BookLine(4648, "<b><big>ד\"ה</big> אילימא - בראש המזבח שלא במערכה -</b> מוכח דבמערכה לכו\"ע אין לינה מועלת וכ\"כ קר\"א, ועי' מנח\"א עמ' עד'."),
            BookLine(4650, "<b><big>ד\"ה</big> ה\"ג כלי שרת - מנחה טמאה שקדשה בכל\"ש מי קדשה קדוה\"ג -</b> צ\"ב האיכא ריצוי ציץ על הטומאה וכתב בתוס' ריש פרק דם חטאת דמדאוריתא זורק לכתחילה משום ריצוי ציץ, וא\"כ אמאי לא יחול קדוה\"ג - עי' מנח\"א עמ' פט'."),
        )
        val tosafot = listOf<CommentaryLine>(
            CommentaryLine(952, "תוספות על זבחים, פז., יב, א", "<b><b></b><i></i>כלי שרת מהו שיקדשו את הפסולין</b> - פי' בקונטרס דלענין פדיון בעי א\"ל תניתוה כו' א\"ל לכתחלה ליקרב קמיבעיא לי ופשיט דמקדש מקבלו פסולין וזרקו את דמו מאי לאו שקבלו פסולין וזרקו פסולין דמשום וזרקו פסולין אם עלו לא ירדו הא אם זרקוהו כשרים לכתחלה יעלו איברים דזריקה מעלייתא היא אף על גב דקבלוהו פסולין דכלי שרת שקבלו בו הדם מקדשת פסולין לכתחלה ליקרב וליזרק כך פירש בקונטרס ותימה לפי' דא\"כ תיקשי ליה מתני' הלן והיוצא והטמא שנשחט חוץ לזמנו וחוץ למקומו כו' אם עלו לא ירדו משמע הא לכתחלה לא יעלו ואע\"ג דנתקבל הדם בכשרות בכלי שרת דהא לא איירי מידי בנתקבל בפסול ונזרק בפסול ועוד לן דמה ויצא דמה ונטמא דמה אמאי לא יעלו לר\"ש כיון דכלי שרת מקדשין את הפסולין לכתחלה ליקרב וצריך לדחות כל הני כגון שישנן עתה בכלי חול דהוה ליה כירדו וכן נתערב בדם הפסולין דאמר ישפך לאמה ולא אמרינן דיקרב מיירי בהכי וכן הא דתנן (מנחות דף ק:) המנחות והנסכים שנטמאו משקדשו בכלי אין להם פדיון דמשמע מקרב לא קרבו בעורכו לכלי חול איירי וכן היה מקריב מנחת העומר ונטמאת בידו אומר לו הבא אחרת תחתיה בהכי מוקמינן לה מיהו אכתי קשה לפי' דאי מעיקרא ס\"ד דלענין פדיון קבעי אם כן לא הוה ליה למימר לכתחלה ליקרב מיבעיא לי אלא ליקרב מיבעיא לי ומדקאמר לכתחלה ליקרב מיבעיא לי משמע דמעיקרא נמי הוה ידע דליקרב קמיבעיא ליה אלא דמיבעיא ליה בדיעבד ועוד הקשה ה\"ר פטר לפרש\"י שהשיב ר\"י דדוקא משום דזרקוהו פסולין אחרי שקבלו פסולין אבל קבלו פסולין וזרקוהו כשרים יעלו תחילה ליקרב איברים דכלי שרת מקדשין לכתחלה ליקרב דבהדיא אמרינן בפ\"ק דמנחות (דף ז.) והא בעי מיניה ריש לקיש מרבי יוחנן כלי שרת מהו שיקדשו פסולין לכתחלה ליקרב וא\"ל אין מקדשין ומשני אין מקדשין ליקרב אבל מקדשין ליפסל ש\"מ דאין מקדשין ליקרב פשיטא ליה הילכך נראה פר\"ת שפירש דמעיקרא ס\"ד דר' יוחנן דקבעי מיניה אם העלה פסולין לגבי מזבח בכלי שרת ומפסיק הכלי שרת וקמיבעי ליה נהי דאין לומר דלא ירדו מטעם דאויר מזבח כמזבח דמי שהרי תחתית הכלי מפסיק מיהו כלי שרת שמא מתוך קדושתו לא הוי חציצה והוי כאילו הפסולים ע\"ג המזבח ממש דלא ירדו או הויא חציצה וירדו אמר ליה תניתוה כשם שהמזבח כו' לענין דאם עלו לא ירדו כך הכלים מקדשין לענין זה (מכאן ואילך לשון ר\"ת) א\"ל לכתחלה ליקרב קמבעיא לי דסבר ריש לקיש דאיכא לאוקומה מתני' דקתני הך כלים מקדשים שאם עלו בכלי ע\"ג המזבח לא ירד דאין כאן לא קדושת המזבח ולא קדושת אויר הואיל והם בכלי וקבעי שאם לא העלה הקמצין הפסולין בכלי אלא קדשו בכלי מהו שיעלו לכתחלה דכי היכי דמזבח מקדש מה שנגע בו ולא ירדו כך כלי מקדש מה שנגע בו ולא ירדו או לא אא\"כ העלהו אמר ליה תניתוה שקבלו פסולין וזרקו את דמו מאי לאו שקבלו פסולין וזרקו פסולין כלומר שקבלו פסולין וזרקו בדיעבד הא אם לא זרקוהו לכתחלה לא יזרוק דהכי מיפרשא מתני' הלן והיוצא כו' שזרקו את הדם בדיעבד לא ירד הא אם לא זרקוהו לא יעלה והא דקאמר וזרקו פסולין פי' דמתני' [כך] הוא ואינו אלא מסיים לשון המשנה ולאו מפסולא קדייק תדע שלא היה לו לומר רק לא שקבלו אי נמי זרקו אלמא דריש לקיש דדחי ליה בפסולין מוקי לה והיינו דאמר בפ\"ק דמנחות (ג\"ז שם) והא בעי מיניה ריש לקיש (כו') מר' יוחנן כלי שרת מהו שיקדשו פסולין [כו'] ואמר ליה אין מקדשין עד לא קבלו פסולין ואי נמי זרקו פסולין כלומר שקבלו פסולין אם עלה הבשר לא ירד והדם יעלה ויזרק דכלי שרת מקדשין לכתחלה ליקרב אי נמי אם זרקו פסולין הבשר אם עלה לא ירד והדם לא יתקנח דהא המשנה בכל עניינים אם עלה לא ירד קתני בין חומרא בין קולא כדמוכח לשון ר\"ת וכל מה שפירשתי לפירוש הקונטרס שהעמדתי. בעודן בכלי חול צריך לפרש גם לפי' ר\"ת למאי דבעי למימר ר\"ל דמקדשין לכתחלה ומה שפי' הדם לא יתקנח אין שייך להזכיר כאן דלאו היינו אם עלו לא ירדו דאפילו מאן דאית ליה גבי דם אם עלו ירדו מודה בדם הנזרק דקלטו מזבח דאי לא הוי אלא לר\"ג דוקא א\"כ בסמוך דפריך חטאת העוף דפסולה היכי מזה מדמה פירוש לר\"ג דאמר אם עלה לא ירד כיון דאויר מזבח לאו כמזבח דמי לעולם הוי ירוד ומאי קושיא אימא הא דקתני אם עלה לא ירד היינו אם זרק לא יקנחנו אבל אם עלה בכלי ירד אלא ודאי לא יקנחנו הוי לכולי עלמא ואם עלה לא ירד דקאמר היינו אם עלה בכלי לא ירד אלא יזרקנו בעל כרחו ובההיא דמנחות (ג\"ז שם) דקדק רבינו חיים דקאמר התם אין מקדשין ליקרב אבל מקדשין ליפסל וכי לא היה יודע דמקדשין ליפסל הא מתני' היא בין לפי' הקונטרס בין לפי' ר\"ת דתנן כך הכלים מקדשין:"),
        )
        val rashi = listOf<CommentaryLine>(
            CommentaryLine(4013, "רש\"י על זבחים, פז., יא, ב", "ה\"ג כלי שרת מניין כל הנוגע בהן יקדש:"),
            CommentaryLine(4014, "רש\"י על זבחים, פז., יב, א", "<b><b></b><i></i>מהו שיקדשו פסולין</b> - הוא סבור לענין פדיון קמיבעיא ליה כגון מנחה טמאה שקדשה בכלי שרת מי קדשה קדושת הגוף ולא נפקא להו לחולין דקדשה כלי אע\"פ שהיא טמאה או לא קדשה ותנן המנחות והנסכים שנטמאו יש [להם] פדיון ואם משקדש בכלי נטמאו אין להם פדיון:"),
        )
        assertEquals(listOf(Match(4650, RASHI, 4013)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }


    @Test
    fun aMishnahLabelWithoutItsGereshIsReadPastToo() {
        // קובץ שיטות קמאי על נזיר 536 (v42): "רש"י בד"ה אמר הריני וכו' מכאן ועד סוף העולם … גדולה"
        // is Rashi on the Mishnah "אחת גדולה" (ז., ב, א, written "מתני אמר הריני", no geresh). With
        // only "מתני'" read past, "אמר הריני" opened the other Mishnah alone (ז., יג, א); read past
        // in both, the two words open two comments, and the words the paragraph quotes after them
        // ("מכאן ועד סוף העולם") stand only in the first.
        val book = listOf(
            BookLine(500, "<h2>דף ז.</h2>"),
            BookLine(536, "רש\"י בד\"ה אמר הריני וכו' מכאן ועד סוף העולם וה\"ה כי אמר גדולה משמע דאמר אריכא לי הדא מילתיה בגדולה. ובד\"ה והתניא דמסייעא וכו' כל ימי חייו ה\"ז נזיר עולם דלית ביה קיצותא אבל אמר הריני נזיר אפי' ק' שנה או אפי' אלף שנים דהוי כל ימיו לא הוי נזיר עולם וכו'. ובד\"ה אלא נזיר וכו' בתגלחת כל ימיו משום דק' שנים או אלף שנים אית בה קיצותא אבל היכא וכו'. ובד\"ה דקי\"ל וכו' אחר היום דהא דכתיב ויהי ערב ויהי בקר יום א' דהיום הולך אחר הלילה ולעולם וכו'. ובד\"ה רבה וכו' טעמא מאי אמר הכי משמע כמ\"ד וכו' דהא דקאמר אחת דהריני נזיר אחת אסיפא נמי קאי דהכי משמע אם אמר הריני נזיר אחת מכאן וע\"ס העולם דמשמע וכו'. ובד\"ה אמר הריני וכו' חיילא עליה נזירות ראשונה כי הדר ואמר יום א' משמע דאמר ועד יום א' וחלה עליה נזירות דהאומר הריני נזיר יום א' ה\"ז נזיר ל' יום או שאמר הריני נזיר ושעה אחת ה\"ז נזיר שתים דמשמע דאמר ועוד שעה אחת וחל עליו נזירות שעה דהאומר הריני נזיר שעה אחת ה\"ז נזיר ל' או שאמר הריני נזיר ומחצה הוי נזיר שתים דמשמע ועוד ומחצה וכו' אבל אמר הריני נזיר ל\"א או ל\"ב כיון דפירש אינו נזיר שתים אלא כמנין הימים שפירש. רש\"י כ\"י."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(169, "רש\"י על נזיר, ז., ב, א", "<b><b></b><i></i>מתני אמר הריני נזיר אחת קטנה</b> - לא תהא פחותה משלשי' יום ואפילו אמר הריני נזיר יום אחד הרי זה נזיר ל' יום לפי שאין נזירות פחותה משלשים או שאמר הריני נזיר אחת גדולה אפילו אמר שתהא גדולה מכאן ועד סוף העולם הרי זה אינו נזיר אלא שלשים יום כדאמר בגמ' דאי אמר הכי משמע דאמר אריכא עליה הדא נזירות דשלשים כמכאן עד סוף העולם:"),
            CommentaryLine(183, "רש\"י על נזיר, ז., יג, א", "<b><b></b><i></i>מתני' אמר הריני נזיר ויום אחד</b> - נזיר שתי נזירות דכיון דאמר הריני נזיר חיילא עליה נזירות ראשונה וכי הדר ואמר יום אחד או שעה אחת או אחת ומחצה שבנזירות חיילא עליה נזירות שניה וחייב שתים דקאמר ועוד מחצה דכי אמר הריני נזיר אחת חל עליו נזירות אחת וכי חזר ואמר ומחצה חל עליו נזירות שניה אבל אם אמר הריני נזיר שלשים ואחד או שלשים ושתים כיון שפירש אינו נזיר שתים אלא כמנין הימים שקבל עליו:"),
        )
        assertEquals(listOf(Match(536, RASHI, 169)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aHeadingLineIsNeverATarget() {
        // איזהו מקומן על חולין 22837 (v42): "ד"ה שילוח הקן - וה"ה לבד ממתנות" quotes Tosafot's "לבד
        // מראשית הגז" (קלח:, ה, א); "מתני' שילוח הקן:" (קלח:, ג, א) only heads the Mishnah's comments.
        val book = listOf(
            BookLine(22800, "<h3>דף קלח:</h3>"),
            BookLine(22836, "<h4>תוס'</h4>"),
            BookLine(22837, "<b><big>ד\"ה</big> שילוח הקן - וה\"ה לבד ממתנות וחדא מינייהו נקט -</b> רש\"י כתב דהא דנקט 'ראשית הגז' משום דעלה אמר ר' אלעאי בהדיא, ופירשו מהרש\"א ומהר\"ם שרש\"י לשיטתו לעיל קלו. דלא גרס התם בדברי ר' אלעאי 'מתנות' אלא 'ראשית הגז' בלבד, אבל תוס' גרסי התם גם 'מתנות', לכך הוצרכו לפרש דחדא מינייהו נקט. ועי' מהרש\"א לעיל קלו. בהרחבה, ובדברינו שם ד\"ה אי מה תרומה. וראה עוד תפארת יעקב כאן (ד\"ה בגמ' כל היכא)."),
        )
        val tosafot = listOf(
            CommentaryLine(1564, "תוספות על חולין, קלח:, ג, א", "מתני' שילוח הקן: "),
            CommentaryLine(1565, "תוספות על חולין, קלח:, ה, א", "<b><b></b><i></i>לבד מראשית הגז</b> - וה\"ה לבד ממתנות וחדא מינייהו נקט:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertTrue(DibburHamatchilLinks.align(book, tosafot, rashi).isEmpty())
    }

    @Test
    fun shortCommentsThatAreNotHeadingsStayTargets() {
        // איזהו מקומן על עירובין 14352 (v42): "מתני לה" is Gemara wording, matched as written.
        val book = listOf(
            BookLine(14300, "<h3>דף צ:</h3>"),
            BookLine(14301, "<h4>רש\"י</h4>"),
            BookLine(14352, "<b><big>ד\"ה</big> מתני לה - להא דרב חייא בר יוסף -</b> עי' בדברינו בגמ' ד\"ה רב אשי."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(4290, "רש\"י על עירובין, צ:, ה, א", "<b><b></b><i></i>מתני לה</b> - להא דרב חייא בר יוסף אאכסדרה:"),
        )
        assertEquals(listOf(Match(14352, RASHI, 4290)), DibburHamatchilLinks.align(book, tosafot, rashi))
        // A version note under a label is a comment, even short and without a body.
        val note = listOf(CommentaryLine(7, "רש\"י על שבת, ב., ג, א", "גמ' לעשות חריץ גרסינן:"))
        val paragraph = listOf(BookLine(0, "<h2>דף ב.</h2>"), BookLine(1, "רש\"י ד\"ה לעשות חריץ כו'"))
        assertEquals(listOf(Match(1, RASHI, 7)), DibburHamatchilLinks.align(paragraph, emptyList(), note))
    }

    @Test
    fun aCommentOpeningAlikeWithoutTheLabelIsNoReasonToPassOverTheLabelledOne() {
        // אור הישר על עבודה זרה 6 (v42, review R2): "לפני אידיהן" opens Tosafot 4 as written and
        // Tosafot 3 past its "מתני'"; the words quoted, "תני נמי להא מסכת … בסדר ישועות", are 3's.
        val book = listOf(
            BookLine(2, "<h2>דף ב.</h2>"),
            BookLine(6, "<b>תוד\"ה</b> לפני אידיהן. תני נמי להא מסכת דעכו\"ם בסדר ישועות, ע' נובי\"ת חי\"ד סי' ע\"ט בהגה\"ה."),
        )
        val tosafot = listOf(
            CommentaryLine(3, "תוספות על עבודה זרה, ב., א, א", "<b><b></b><i></i>מתני' לפני אידיהן</b> -  בתר דתני סנהדרין דאיירי בעובד כוכבים ומזלות תנא נמי להא מסכת דע\"ז בסדר ישועות ומיהו מכות ושבועות דשייכי בסנהדרין להכי תני להו בתר סנהדרין ואחרי כן חוזר לסדרו ושונה מס' ע\"ז והוריות:"),
            CommentaryLine(4, "תוספות על עבודה זרה, ב., א, ב", "<b><b></b><i></i>לפני אידיהן ג' ימים</b> -  זימנין דתני מנינא בסוף כי הכא וכן (קדושין ב.) האשה נקנית בג' דרכים (בכורים פ\"ב מ\"ו) ואתרוג שוה לאילן בג' דרכים וזמנין דתני מנינא ברישא (נזיר סה:) בשבעה דרכים בודקין את הזב (יומא ב.) שבעת ימים קודם יוה\"כ (גיטין ט.) בג' דרכים שוו גיטי נשים וכו':"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(6, TOSAFOT, 3)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun theQuotedWordsChooseTheGemaraRashiOverTheLaterDibbur() {
        // בית אהרן על גיטין 1056: "והא לא מינטר" opens 4215 and, past "גמ'", 4213, which alone holds
        // "ואירע לו דבר אחר".
        val book = listOf(
            BookLine(1054, "<h2>דף עט.</h2>"),
            BookLine(1056, "<b>ברש\"י</b> ד\"ה והא לא מינטר. פרש\"י ואתי זיקא כו' ואירע לו דבר אחר כו'. והא דלא פי' דבאחת אתי זיקא ושדי ליה, ומנ\"ל דסבה אחרת היתה בזה. וצריך לומר מדמתרץ דבגג שיש לו מעקה עסקינן, וא\"כ אי אפשר לומר דמיירי דהסבה היתה שהרוח שדי ליה. דהא כשיש מעקה אי אפשר לרוח למישדי, ואי יכול לשדות גם חן המעקה, א\"כ מאי מתרץ כשיש לו מעקה, הא אכתי אינו משתמר, ומשו\"ה פי' דבאמת מסבה אחרת נפסל:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(4213, "רש\"י על גיטין, עט., ב, א", "<b><b></b><i></i>גמ' והא לא מינטר</b> - אויר הגג דאתי זיקא ושדי ליה מקמי דלינח וכי לא שדיה זיקא ואירע לו דבר אחר שבא כלב וקלטו או גשמים מחקוהו אמאי קתני מגורשת מן האויר הא בעינן אויר שסופו לנוח:"),
            CommentaryLine(4214, "רש\"י על גיטין, עט., ג, א", "<b><b></b><i></i>בפחות מג' כו'</b> - אויר דמתני' בהכי עסקינן דהוי כמאן דנח והלכך קנאתו בהנחתו דכיון דהגג גבוה י' הוא הויא לה חצר המשתמרת לכל דנייח בגויה:"),
            CommentaryLine(4215, "רש\"י על גיטין, עט., ד, א", "<b><b></b><i></i>והא לא מינטר</b> - דקס\"ד שהגג גבוה מחומת החצר והיכי קתני כיון שיצא מרשות הגג מגורשת הא אין סופו לנוח אפילו לא באת דליקה דאתי זיקא ודחי ליה חוץ למחיצות:"),
        )
        assertEquals(listOf(Match(1056, RASHI, 4213)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun commentsOpeningAlikeWithoutEvidenceLeaveTheParagraphUnlinked() {
        // המקנה על קידושין 1241: "בשעת קידושין" opens 2944 and, past "גמ'", 2943; the paragraph's
        // "בשביל שתתרצה" is in neither as written, so neither is guessed (2944 was wrong).
        val book = listOf(
            BookLine(1232, "<h3>דף סד.</h3>"),
            BookLine(1241, "<b>ברש\"י</b> <b>ד\"ה</b> בשעת קידושין וכו' בשביל שתתרצה וכו' משמע מדברי רש\"י ז\"ל דהא דבעינן מיגו היינו משום דחיישינן שמא אומר כן בשביל שתתרצה לו אבל אם אומר כן לאחר הקידושין כיון דליכא חשש נגיעה באמן בלא מיגו כמו שהביא מהרש\"א ז\"ל ונתקשה בזה בלשון התוספת בד\"ה ר' סבר וכו' ולענ\"ד א\"א לומר כן דהא איתא בב\"ב דף קל\"ד דאמר זה בני אינו נאמן אפילו שלא בשעה קידושין אלא מטעם מיגו והטעם משום דאין ע\"א נאמן במקום דאתחזק איסורא אע\"פ שאינו נוגע אלא דס\"ל לרש\"י ז\"ל דשעת קדושין עדיף טפי דכיון דאמר דבר זה קודם הקידושין שעדיין הי' בחזקת היתר לכ\"ע וראוי' להאמינו אפי' אם נתחזק אח\"כ איסורא דכיון דהעיד קודם לכן אלא דלא נימא דכיון שהוא נוגע בדבר כדי שתתקדש לו לא נאמין לו קודם הקידושין ע\"ז קאמר אינו נוגע דהרי יכול לרצות אותה ולומר שיתן לה גט קודם מיתתו וכן כתב הרשב\"א בשמעתין דקודם הקידושין ה\"ל כלא איתחזק איסורא ע\"ש אבל לאחר הקידושין היכא דל\"ל מיגו פשיטא דאין ע\"א נאמן באיסורין כיון דכבר אתחזק איסורא ושפיר כתבו תוספת דצריך לאוקמי מתני' בלא אתחזק ועיין מ\"ש לקמן עוד ביישוב לשון רש\"י וק\"ל."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(2943, "רש\"י על קידושין, סד., טו, א", "<b><b></b><i></i>גמ' בשעת קידושין אמר יש לי בנים</b> - כדי שלא תדאג מן הייבום ותתרצה לו ומיהו כשקידשה לא אמר על מנת:"),
            CommentaryLine(2944, "רש\"י על קידושין, סד., טו, ב", "<b><b></b><i></i>בשעת קידושין אמר שאין לו אחים</b> - ואין לדאג מן הייבום:"),
        )
        assertEquals(emptyList<Match>(), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aMishnahDibburQuotedWithItsBodyIsTheMishnahRashi() {
        // עולת שלמה על מנחות 170: "לא יצק. היינו יציקה אחרונה" is Rashi's "מתני' לא יצק" (798), not
        // "(לא יצק) לא בלל כשר" (799). (The Rashi heading is added for context.)
        val book = listOf(
            BookLine(166, "<h3>דף יח.</h3>"),
            BookLine(167, "<h3>רש\"י</h3>"),
            BookLine(170, "<b><big>שם</big></b> <b>ד\"ה לא יצק. היינו יציקה אחרונה וכו'.</b> פירוש דכן מצינו לקמן דיציקה היא הפעם האחרון שנותן שמן על המנחה דלנתינת שמן בפעם הראשון לא קרי יציקה אלא מתן שמן בכלי. אבל אה\"נ דבמתן שמן הראשון כי נתן זר נמי כשר דמקמיצה ואילך מצות כהונה:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(798, "רש\"י על מנחות, יח., יא, א", "<b><b></b><i></i>מתני' לא יצק</b> - היינו יציקה אחרונה דבתחילה נותן שמן בכלי ואח\"כ סולת ובולל וחוזר ויוצק שמן והכי מפרש בפ' אלו מנחות נקמצות (דף עד:):"),
            CommentaryLine(799, "רש\"י על מנחות, יח., יא, ב", "<b><b></b><i></i>(לא יצק) לא בלל כשר</b> - וכגון שנתן כל הלוג במתן הראשון שהוא קודם לעשייתה דאי חיסר שמנה אמרו בפ' קמא (לעיל דף יא.) פסולה:"),
        )
        assertEquals(listOf(Match(170, RASHI, 798)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun anInheritedDibburQuotingTheMishnahRashiLinksToIt() {
        // איזהו מקומן על יומא 8901: "חטאת ואשם ודאי - הם אשם גזילות ומעילות" quotes "מתני' חטאת ואשם
        // ודאי" (3328), not "חטאת ואשם ודאי מכפרין" (3329).
        val book = listOf(
            BookLine(8824, "<h3>דף פה:</h3>"),
            BookLine(8899, "<h4>רש\"י</h4>"),
            BookLine(8901, "<b><big>ד\"ה</big> חטאת ואשם ודאי - הם אשם גזילות ומעילות -</b> צ\"ב אמאי נקט רק הני, והאיכא ה' אשמות - עי' תוס' יוהכ\"פ."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(3328, "רש\"י על יומא, פה:, ז, א", "<b><b></b><i></i>מתני' חטאת ואשם ודאי</b> - הם אשם גזילות ומעילות ויש אשם שהוא תלוי הבא על שגגת ספק כרת ובגמ' פריך והא ביה נמי כפרה כתיבא:"),
            CommentaryLine(3329, "רש\"י על יומא, פה:, ז, ב", "<b><b></b><i></i>חטאת ואשם ודאי מכפרין</b> - ומסתמא תשובה איכא שאם לא היה מתחרט לא היה מביא קרבן:"),
        )
        assertEquals(listOf(Match(8901, RASHI, 3328)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aShortDibburWhoseBodyGoesOnWithTheQuoteIsTheOneQuoted() {
        // ראש יוסף על ביצה 353: "לוקה משום לא תעשה כל מלאכה" is Rashi's "לוקה - משום (לא תעשה כל
        // מלאכה)" (509); two words alone led to "לוקה משום מבשל גיד" (519). (Rashi heading added.)
        val book = listOf(
            BookLine(344, "<h3>דף יב.</h3>"),
            BookLine(345, "<h3>רש\"י</h3>"),
            BookLine(353, "<b>ד\"ה</b> לוקה משום לא תעשה כל מלאכה (שמות כ\"ף) סבור הייתי לומר דמלאכת עבודה רק שאר דברים אבל מלאכות העשויות באוכל נפש כמו שחיטה אין בכלל מלאכת עבודה ואין בו לאו אף בעולת נדבה כ\"א בפסח לא כתיב עבודה כ\"א לא תעשה כל מלאכה הכל בכלל ואוכל נפש הותר מאך כו' ועולה צורך גבוה לא הותר ובאיסורו עומד ומה אעשה שסתם אמר לוקה משמע בכל י\"ט (עמ\"ש בפתיחה בזה): "),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(509, "רש\"י על ביצה, יב., ג, ב", "<b><b></b><i></i>לוקה</b> - משום (לא תעשה כל מלאכה) (שמות כ):"),
            CommentaryLine(519, "רש\"י על ביצה, יב., יא, א", "<b><b></b><i></i>לוקה משום מבשל גיד</b> - שהבשול אב מלאכה הוא ובשול גיד דבר האסור ואינו ראוי לאכילה ועומד באסור לא תעשה כל מלאכה דלא הותר אלא לצורך:"),
        )
        assertEquals(listOf(Match(353, RASHI, 509)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aQuoteStandingInTheNextCommentMovesTheLinkThere() {
        // איזהו מקומן על יומא 2759: the dibbur "תמיד קרב" opens 947, but the words it quotes, "והא
        // כראב"י היא דלית ליה חד להעלות מכבש למזבח", stand only in the next Rashi, "עצמו" (948).
        val book = listOf(
            BookLine(2710, "<h3>דף כו:</h3>"),
            BookLine(2758, "<h4>רש\"י</h4>"),
            BookLine(2759, "<b><big>ד\"ה</big> תמיד קרב - והא כראב\"י היא דלית ליה חד להעלות מכבש למזבח -</b> תוס' לעיל ע\"א (ד\"ה דתנן) פליג, וכן הריטב\"א כאן."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(947, "רש\"י על יומא, כו:, ב, א", "<b><b></b><i></i>מתני' תמיד קרב</b> - משעת הולכת איברים ואילך קא חשיב:"),
            CommentaryLine(948, "רש\"י על יומא, כו:, ב, ב", "<b><b></b><i></i>עצמו</b> - בכל יום בתשעה חמשה לאיברים ואחד לקרבים ואחד לסולת ואחד לחביתין ואחד ליין והא כר\"א בן יעקב היא דלית ליה חד להעלות מכבש למזבח:"),
        )
        assertEquals(listOf(Match(2759, RASHI, 948)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aWrittenLabelAndAClosingQuoteStillDecide() {
        // ברכת הזבח על זבחים 2546/2550: "מתני' והמעשר" is the labelled 2735 as written; "והמעשר כו'
        // לכהן הס"ד" is 2740, the comment ending with "לכהן". (The Rashi heading is added for context.)
        val book = listOf(
            BookLine(2533, "<h2>דף נו:</h2>"),
            BookLine(2534, "<h3>רש\"י</h3>"),
            BookLine(2546, "<b>ד\"ה</b> מתני' והמעשר כו' בהמה הס\"ד:"),
            BookLine(2550, "<b>ד\"ה</b> והמעשר כו' לכהן והס\"ד:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(2735, "רש\"י על זבחים, נו:, י, א", "<b><b></b><i></i>מתני' והמעשר</b> - מעשר בהמה:"),
            CommentaryLine(2740, "רש\"י על זבחים, נו:, יא, ג", "<b><b></b><i></i>והמעשר לכל אדם</b> - שלא מצינו לו בתורה שינתן לכהן:"),
        )
        assertEquals(listOf(Match(2546, RASHI, 2735), Match(2550, RASHI, 2740)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aTwoWordDibburHoldingTheQuoteStillLinks() {
        // אור הישר על בבא בתרא 149: "פ"ה דיחזקאל, וקשה …" opens Tosafot 184 with two words only; its
        // quote, "וקשה דהא ירמיה נמי בחוץ לארץ", is 184's own, so it stays there.
        val book = listOf(
            BookLine(147, "<h2>דף טו.</h2>"),
            BookLine(149, "<b>תוד\"ה</b> פ\"ה דיחזקאל, וקשה דהא ירמיה נמי בחוץ לארץ היה כו', ע' נובי\"ת חא\"ח סי' ק\"ו."),
        )
        val tosafot = listOf(
            CommentaryLine(183, "תוספות על בבא בתרא, טו., ב, ב", "<b><b></b><i></i>חזקיה וסיעתו כתבו ישעיה</b> – לפי שחזקיה גרם להם לעסוק בתורה נקרא הדבר על שמו אבל הוא לא כתבו שהרי מת קודם לישעיה דמנשה. בן בתו הרג לישעיה:"),
            CommentaryLine(184, "תוספות על בבא בתרא, טו., ב, ג", "<b><b></b><i></i>פ\"ה דיחזקאל לא כתב ספרו לפי שהיה בחוצה לארץ</b> – וקשה דהא ירמיה נמי בחוצה לארץ היה שהלך למצרים ונתנבא שם כמה נבואות ולא מצינו שחזר יותר לארץ ישראל:"),
            CommentaryLine(185, "תוספות על בבא בתרא, טו., ב, ד", "<b><b></b><i></i>עד לו</b> – פירש ר\"ח עד פסוק ולו אחים בני יהושפט (דברי הימים ב כא) ומסייע לרב שייחס עצמו ועלה שייחוס עצמו כתב לפני זה הפסוק וקשה לפירושו דהל\"ל עד ולו בוי\"ו:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(149, TOSAFOT, 184)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aUniqueOpeningHoldingItsQuoteStays() {
        // איזהו מקומן על חולין 17709: "מצוה לשמוע דברי חכמים - שתקנוה" is 5708 between its neighbours.
        val book = listOf(
            BookLine(17592, "<h3>דף קו.</h3>"),
            BookLine(17697, "<h4>רש\"י</h4>"),
            BookLine(17709, "<b><big>ד\"ה</big> מצוה לשמוע דברי חכמים - שתקנוה -</b> עי' בדברינו בגמ' ד\"ה ועוד משום מצוה."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(5707, "רש\"י על חולין, קו., יא, א", "<b><b></b><i></i>נט\"י לחולין מפני סרך תרומה</b> - הוצרכה שהידים שניות ופוסלות את התרומה אבל חולין לא מהני בהו שני ומפני סרך תרומה שירגילו אוכלי תרומה ליטול ידיהם הנוהגת בחולין:"),
            CommentaryLine(5708, "רש\"י על חולין, קו., יב, א", "<b><b></b><i></i>מצוה לשמוע דברי חכמים</b> - שתקנוה:"),
            CommentaryLine(5709, "רש\"י על חולין, קו., יב, ב", "<b><b></b><i></i>רבא אמר</b> - דאורייתא היא מצוה כרבי אלעזר בן ערך:"),
        )
        assertEquals(listOf(Match(17709, RASHI, 5708)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aSameDibburQuotingTheCommentReadWithItsHeadMovesThere() {
        // צאן קדשים על תמורה 727-730: the head reads "ובשר בחלב" on with the next Rashi ("הד"א"); the
        // בא"ד paragraphs quote "תערובות דחולין", "ואסורין בהנאה יין נסך", "דדמיין ליה": Rashi 1196.
        // (The Rashi heading is added for context.)
        val book = listOf(
            BookLine(716, "<h2>דף כח.</h2>"),
            BookLine(717, "<h3>רש\"י</h3>"),
            BookLine(727, "<b>ד\"ה</b> ובשר בחלב כו' כל הבשר ואי קשיא מ\"ש התם כו' הד\"א:"),
            BookLine(728, "<b>בא\"ד</b> בהדי הדדי ובתערובות דחולין דבמס' ע\"א הוי תערובות דחולין כו' הד\"א:"),
            BookLine(729, "<b>בא\"ד</b> ואסורין בהנאה יין נסך כו' הד\"א:"),
            BookLine(730, "<b>בא\"ד</b> דיין נסך תני דדמיין ליה דהם נמי אסורים בהנאה ה\"נ גבי זבחים דדמיין ליה תני דכולהו אסורים לגבוה הס\"ד וכצ\"ל ומ\"ו הב\"ז כתב דגירסא אחריתא היה לרש\"י בפנים ואינו מן הצורך לזה:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(1194, "רש\"י על תמורה, כח., יא, ב", "<b><b></b><i></i>ובשר בחלב</b> - חתיכת בשר שנתבשלה בחלב ושוב נתערבה באלף חתיכות כולן אסורות ואליבא דמאן דאמר בשר בחלב אסור בהנאה בשחיטת חולין בפרק כל הבשר (חולין דף קיד:):"),
            CommentaryLine(1195, "רש\"י על תמורה, כח., יב, א", "<b><b></b><i></i>מאי שנא התם</b> - בקדשים דתני איסורי הנאה כגון חטאות המתות ושור הנסקל ואיסורי אכילה כגון טרפה בהדי הדדי:"),
            CommentaryLine(1196, "רש\"י על תמורה, כח., יב, ב", "<b><b></b><i></i>תערובת דחולין כו'</b> - כלומר דגבי מסכת עבודת כוכבים הוי תערובת דחולין איפסיק ותני איסורי הנאה לחוד דקתני ואלו אסורין ואוסרין בכל שהן ואוסרין בהנאה יין נסך והדר תני בשיטה אחריתי ואלו דברים שאינן אסורין איסור הנאה חלב שחלבו עובד כוכבים ואין ישראל רואהו כו' מיסתברא קאי גבי מסכת עבודת כוכבים משום דבעי לפרושי איסורי דיין נסך דדמיין ליה דהם נמי אסורין בהנאה: <br>הכא נמי גבי זבחים דדמיין ליה דכולהו אסורין לגבוה:"),
            CommentaryLine(1197, "רש\"י על תמורה, כח., יד, א", "<b><b></b><i></i>מן הבהמה</b> - משמע ולא כל הבהמה:"),
        )
        assertEquals(listOf(Match(727, RASHI, 1194), Match(728, RASHI, 1196), Match(729, RASHI, 1196), Match(730, RASHI, 1196)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aDibburReadWithTheNextIsToldApartByTheCommentItRunsInto() {
        // ברכת הזבח על זבחים 605: two Rashi comments open `אין מחשבה מועלת`. The Acharon reads the first with
        // the next one (`הד"א`) and quotes it: `אלא מפתח האולם … יכול לבטלה דהא חטאת … בעולה כתיב` is Rashi 611.
        // The later `אין מחשבה מועלת - לר' שמעון … אלא מפתח היכל` shares only `אלא מפתח`. (Rashi heading added.)
        val book = listOf(
            BookLine(587, "<h2>דף יד.</h2>"),
            BookLine(600, "<h3>רש\"י</h3>"),
            BookLine(605, "<b>ד\"ה</b> אין מחשבה כו' אלא מפתח האולם כו' יכול לבטלה דהא חטאת כו' (הד\"א) בעולה כתיב הס\"ד. וכצ\"ל:"),
        )
        val rashi = listOf(
            CommentaryLine(610, "רש\"י על זבחים, יד., יד, ג", "<b><b></b><i></i>אין מחשבה מועלת בחטאות הפנימיות</b> - אפילו לפסול:"),
            CommentaryLine(611, "רש\"י על זבחים, יד., יד, ד", "<b><b></b><i></i>אלא מפתח האולם ולפנים</b> - שאם חישב בהולכת הדם ממקום שחיטתו עד האולם אינה מחשבה שהרי אפשר לבטל הולכה זו לשחוט אצל פתח האולם אבל אי סבר כרבי יוסי דפליג אדרבי אלעזר בר' שמעון ואומר אין צפון אלא כנגד המזבח מקיר המזבח צפוני עד כותל העזרה צפונית הויא לה עבודה שאין יכול לבטלה דהא חטאת טעונה צפון לשחיטתה דכתיב במקום אשר תשחט העולה וגו' וצפון בעולה כתיב:"),
            CommentaryLine(612, "רש\"י על זבחים, יד., טו, א", "<b><b></b><i></i>ואת\"ל</b> - ר' שמעון סבר לה כר' יהודה דאמר לקמן בפ' קדשי קדשים (דף נט.) תוך עזרה מקדש כל רצפת העזרה בין האולם ולמזבח מקודשת להקטיר חלבים כמזבח עצמו דכתיב ביום ההוא קדש המלך את תוך החצר ותניא לקמן דברים ככתבן דברי ר' יהודה:"),
            CommentaryLine(613, "רש\"י על זבחים, יד., טו, ב", "<b><b></b><i></i>אין מחשבה מועלת</b> - לר' שמעון בהולכת בזיכי לחם הפנים שהן מתירין את הלחם כדם המתיר את הבשר וכקומץ המתיר את השיריים והלחם מתפגל במחשבת עבודת הבזיכים הואיל והן מתירין רבי שמעון אי כרבי יהודה סבר לה אין מחשבת הולכה מועלת בה לפסול אלא מפתח היכל ולחוץ משהגיע לפתח היכל עד שמגיע ליציאת אולם לרצפת העזרה שלפניו דבכל ההיכל לא מהניא מחשבה שהרי כל ההיכל כשר להושיב שם שלחן לסדר עליו עד הפתח ואולם כי עזרה סבירא לן ומן האולם ולחוץ נמי לא מהניא מחשבה בהולכה שהרי אפשר להקטירו על רצפת העזרה מיד אם ירצה נמצאת הולכתו עד המזבח שלא לצורך: "),
            CommentaryLine(614, "רש\"י על זבחים, יד., טז, א", "<b><b></b><i></i>ה\"ג ואת\"ל סבר רבי שמעון קדושת אולם והיכל חדא היא אין מחשבה מועלת אלא מפתח אולם ולחוץ</b> - כלומר ה' אמות של עובי כותל פתחו של אולם דבכל חללו של אולם לא מהניא דכפנים דמי וחוץ לפתח לא מהניא דאפשר להקטיר שם:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(605, RASHI, 610)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aSameDibburQuotingWordsTheCommentLacksIsNotLinked() {
        // צאן קדשים על מנחות 1002-1005: the dibbur `היינו - דאיצטריך …` and its first בא"ד are Rashi 1262; the
        // next two quote `ככר שאינה באה`, `אלא לדידך מאי אינו באה זהב …`, which no line here holds: his edition
        // has more of Rashi than Sefaria. They are left unlinked, not sent to the dibbur. (Rashi heading added.)
        val book = listOf(
            BookLine(994, "<h2>דף כח.</h2>"),
            BookLine(1001, "<h3>רש\"י</h3>"),
            BookLine(1002, "<b>ד\"ה</b> היינו דאיצטריך כו' תרומה ומקשה מקשה כו' הד\"א:"),
            BookLine(1003, "<b>בא\"ד</b> כדדרשינן לקמן בא זהב כו' הד\"א:"),
            BookLine(1004, "<b>בא\"ד</b> ככר שאינה באה כו' הד\"א:"),
            BookLine(1005, "<b>בא\"ד</b> אלא לדידך מאי אינו באה זהב הא לא צריכה לבוא הס\"ד וכצ\"ל בס\"י:"),
        )
        val rashi = listOf(
            CommentaryLine(1260, "רש\"י על מנחות, כח., יב, א", "<b><b></b><i></i>וקפריך זהב זהב נמי תרי זימני כתיב</b> - ואימא לעכב:"),
            CommentaryLine(1261, "רש\"י על מנחות, כח., יג, א", "<b><b></b><i></i>ומשני האי מאי אי אמרת בשלמא דגרוטאות פסולות ושאר מתכות כשרות</b> - דאמרינן מקשה מקשה דויקחו לי תרומה לעכב:"),
            CommentaryLine(1262, "רש\"י על מנחות, כח., יג, ב", "<b><b></b><i></i>היינו</b> - דאיצטריך זהב זהב דויקחו לי תרומה ומקשה מקשה דבהעלותך לדרשה אחריתי דשמעינן מינה נמי דמשאר מיני מתכות נמי כשירה כדדרשינן לקמן:"),
            CommentaryLine(1263, "רש\"י על מנחות, כח., יד, א", "<b><b></b><i></i>אינה באה גביעין</b> - אינה צריכה לבא גביעים כפתורים ופרחים:"),
            CommentaryLine(1264, "רש\"י על מנחות, כח., טו, א", "<b><b></b><i></i>פמוט</b> - מנורה קטנה:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(1002, RASHI, 1262), Match(1003, RASHI, 1262)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aSameDibburQuoteEndsAtItsFirstEtc() {
        // צאן קדשים על זבחים 413-416: `ד"ה והקריבו … או אינו כו' הד"א` reads Rashi 538 with 539, and the בא"ד
        // paragraphs quote 539 (`לזריקה דהא לשון הקרבה`, `מאהל מועד`). In `בא"ד מאהל מועד כו'. פי' אלא מסיני …` the
        // quote is `מאהל מועד`; `אלא מסיני … ויקח חצי הדם` is his own. (Rashi heading added.)
        val book = listOf(
            BookLine(410, "<h2>דף יג.</h2>"),
            BookLine(412, "<h3>רש\"י</h3>"),
            BookLine(413, "<b>ד\"ה</b> והקריבו דכתיב כו' אומר כו' או אינו כו' הד\"א:"),
            BookLine(414, "<b>בא\"ד</b> לזריקה דהאי ל' הקרבה כו' כצ\"ל וכ\"ה בס\"י:"),
            BookLine(415, "<b>בא\"ד</b> משמע דהיינו כו' הד\"א:"),
            BookLine(416, "<b>בא\"ד</b> מאהל מועד כו'. פי' אלא מסיני כמ\"ש ויקח חצי הדם וגו':"),
        )
        val rashi = listOf(
            CommentaryLine(536, "רש\"י על זבחים, יג., ח, א", "<b><b></b><i></i>אבל אפשר בלא הילוך</b> - הלכך לא חשיבא למיפסל:"),
            CommentaryLine(537, "רש\"י על זבחים, יג., ט, א", "<b><b></b><i></i>המהלך במקום שהוא צריך להוליך</b> - הולכה זו מחשבה פוסלת בה אם חישב בה שלא לשמה ובגמ' מפרש למילתי' מאי צריך ומאי אין צריך:"),
            CommentaryLine(538, "רש\"י על זבחים, יג., יא, א", "<b><b></b><i></i>גמ' והקריבו</b> - דכתיב בעולה ושחט את בן הבקר והקריבו בני אהרן את הדם זו קבלת הדם וללמד שצריך לקבלו בכלי:"),
            CommentaryLine(539, "רש\"י על זבחים, יג., יא, ב", "<b><b></b><i></i>אתה אומר כו' או אינו אלא לזריקה</b> - דהא לשון הקרבה למזבח הוא כדכתיב לכהן המקריב אותה וגו' והאי נמי בהקרבה למזבח משתעי דהיינו זריקה אבל קבלה לא צריך [כלי] מאהל מועד ואילך:"),
            CommentaryLine(540, "רש\"י על זבחים, יג., יא, ג", "<b><b></b><i></i>כשהוא אומר כו' זו קבלת הדם</b> - כדאשכחן קבלה בעולת סיני (שמות כ״ד:ו׳) ויקח משה חצי הדם וישם באגנות ואע\"ג דהקרבה לשון הולכה היא כדאמרן לעיל (דף ד.) והקריב הכהן את הכל זו הולכת אברים לכבש הכא כיון דזימנין הולכה ליתיה כלל כמו השוחט בצד המזבח לא כתב לה קרא ואקבלה הוא דאכתביה והיכא דאיצטריכא הולכה נפקא לן דהויא עבודה מדאפקא רחמנא לקבלה בלשון הולכה:"),
            CommentaryLine(541, "רש\"י על זבחים, יג., יא, ד", "<b><b></b><i></i>בכהן כשר</b> - לאפוקי חללים ובעלי מומין:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(413, RASHI, 538), Match(414, RASHI, 539), Match(415, RASHI, 539), Match(416, RASHI, 539)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aSameDibburQuotingTheNextLineOfItsDibburKeepsItsLink() {
        // צאן קדשים על זבחים 3147-3148: `ד"ה מפני שהוא מין כו'` is Rashi 4118; its בא"ד `ויש בו ק"ק לחלק גבוה שני
        // דברים` quotes Rashi's next line `ויש בו קדשי קדשים - לחלק גבוה ב' דברים`, which Sefaria parts from it.
        // The paragraph links there instead of being dropped. (Rashi heading added.)
        val book = listOf(
            BookLine(3140, "<h2>דף פט.</h2>"),
            BookLine(3146, "<h3>רש\"י</h3>"),
            BookLine(3147, "<b>ד\"ה</b> מפני שהוא מין כו' כצ\"ל:"),
            BookLine(3148, "<b>בא\"ד</b> ויש בו ק\"ק לחלק גבוה שני דברים יותר רמז כו' כצ\"ל. וכ\"ה בס\"י ובדפוס חדש נדפס נ\"א:"),
        )
        val rashi = listOf(
            CommentaryLine(4117, "רש\"י על זבחים, פט., ט, ג", "<b><b></b><i></i>מתן ארבע</b> - ב' מתנות שהן ד' ובכור אינו אלא מתנה אחת ואינו טעון סמיכה ונסכים כדאמרינן במנחות בפ' שתי מדות (מנחות דף צ:) כל הקרבנות כו':"),
            CommentaryLine(4118, "רש\"י על זבחים, פט., יא, א", "<b><b></b><i></i>מפני שהוא מין זבח</b> - זביחת סכין ועוף במליקה וזבחים חשיבי מפני שמצותן מרובה שכל הקרבנות באין מהן:"),
            CommentaryLine(4119, "רש\"י על זבחים, פט., יא, ב", "<b><b></b><i></i>ויש בו קדשי קדשים</b> - לחלק גבוה ב' דברים דמו (ואיבריו) ואימוריו מה שאין כן בחטאת העוף שאין למזבח אלא דמה וכיון דקדמה לחטאת העוף כל שכן לעולת העוף דהא חטאת העוף קודמת לעולת העוף כדקתני ואזיל:"),
            CommentaryLine(4120, "רש\"י על זבחים, פט., יא, ג", "<b><b></b><i></i>שהן מיני דמים</b> - כפרתן מרובה:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(3147, RASHI, 4118), Match(3148, RASHI, 4119)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aClosingQuoteMayEndInTheDibburReadWithIt() {
        // ברכת הזבח על מנחות 4103-4105: `ד"ה מתנדבין כו' ואין מתנדבין כו' בלא סלת ויין` ends Rashi's `מתני'
        // מתנדבין יין`; `ד"ה מתנדבין כו' ולא שמן הס"ד והד"א` is `מתנדבין שמן` read with `מה מצינו … ולא שמן`.
        val book = listOf(
            BookLine(4094, "<h2>דף קד:</h2>"),
            BookLine(4103, "<b>רש\"י</b> ד\"ה אחד עשר מיבעיא כו' איכוון ועד כו' הד\"א:"),
            BookLine(4104, "<b>ד\"ה</b> מתנדבין כו' ואין מתנדבין כו' בלא סלת ויין הס\"ד:"),
            BookLine(4105, "<b>ד\"ה</b> מתנדבין כו' ולא שמן הס\"ד והד\"א:"),
        )
        val rashi = listOf(
            CommentaryLine(4946, "רש\"י על מנחות, קד:, א, א", "<b><b></b><i></i>אחד עשר מיבעיא לי מאי גברא לשני פרים איכוין ועד דממלי להו</b> - לי\"ב לוגין לא קרבי דהא יש קבע לנסכים ולא אמרינן ליקרבו שמנה לוגין לשני אילים ושלשה לוגין לכבש אחד או דלמא למנחה הראויה לשני אילים וכבש איכוין:"),
            CommentaryLine(4947, "רש\"י על מנחות, קד:, א, ב", "<b><b></b><i></i>ה\"ג תרי מחד מינא וחד מחד מינא אמרינן או לא</b> - כלומר מי הוי אורחא לאינדובי או לא:"),
            CommentaryLine(4948, "רש\"י על מנחות, קד:, ב, א", "<b><b></b><i></i>מתני' מתנדבין יין</b> - בלא שמן וסלת ומנסכו לשיתין בפני עצמו ואין מתנדבין שמן בלא סלת ויין:"),
            CommentaryLine(4949, "רש\"י על מנחות, קד:, ב, ב", "<b><b></b><i></i>מתנדבין שמן</b> - וקומצו ומקטיר הקומץ ושיריו נאכלין:"),
            CommentaryLine(4950, "רש\"י על מנחות, קד:, ג, א", "<b><b></b><i></i>מה מצינו כו'</b> - דאמרן לעיל אזרח מלמד שמתנדבין נסכין ורבי עקיבא מוקי לה ביין (כדחזינן) כדקתני מתנדבין יין ולא שמן:"),
            CommentaryLine(4951, "רש\"י על מנחות, קד:, ג, ב", "<b><b></b><i></i>אף שמן שהוא בא חובה</b> - במנחת נסכים בא נדבה בפני עצמה:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(4103, RASHI, 4946), Match(4104, RASHI, 4948), Match(4105, RASHI, 4949)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aClosingWordCutShortEndsTheWordItBegins() {
        // ברכת הזבח על מנחות 3074: `ד"ה מן המחובר כו' בשעת תרומ' הס"ד` is Rashi's `גמ' מן המחובר - … בשעת
        // תרומה`, not the later `מן המחובר - … בשעת שנוטל החלב`. (Rashi heading added.)
        val book = listOf(
            BookLine(3064, "<h2>דף עז:</h2>"),
            BookLine(3073, "<h3>רש\"י</h3>"),
            BookLine(3074, "<b>ד\"ה</b> מן המחובר כו' בשעת תרומ' הס\"ד:"),
        )
        val rashi = listOf(
            CommentaryLine(3630, "רש\"י על מנחות, עז:, א, ג", "<b><b></b><i></i>שלא יטול מקרבן</b> - זה תרומה על חבירו שלא יטול מזה שנים ומזה לא כלום משום דבעינן שלא יטול מקרבן על חבירו:"),
            CommentaryLine(3631, "רש\"י על מנחות, עז:, ב, א", "<b><b></b><i></i>גמ' מן המחובר</b> - דבעינן שיהו כל החלות ביחד בשעת תרומה:"),
            CommentaryLine(3632, "רש\"י על מנחות, עז:, ב, ב", "<b><b></b><i></i>איני יודע מכמה</b> - חלות הוא נוטל אחת:"),
            CommentaryLine(3648, "רש\"י על מנחות, עז:, טז, א", "<b><b></b><i></i>תלמוד לומר אם על תודה וגו'</b> - בהאי קרא כתיב ג' מיני מצה:"),
            CommentaryLine(3649, "רש\"י על מנחות, עז:, יז, א", "<b><b></b><i></i>מן המחובר</b> - משמע שיהא הכל שלם המ' חלות שלם והתרומה דבשעת תרומה יהא הכל שלם והיינו דפריך אלא מעתה וכו' הכא (נמי) מאי מחובר איכא דקס\"ד שהוא מנותח בשעת שנוטל החלב:"),
            CommentaryLine(3650, "רש\"י על מנחות, עז:, יח, א", "<b><b></b><i></i>שלא ינתח בשר קודם כו'</b> - וכה\"ג הוי מחובר בשעת הפרשה:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(3074, RASHI, 3631)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aSameDibburYieldsToTheCommentHoldingItsQuoteNotTwoSharedWords() {
        // אור הישר על גיטין 160-161: `תוד"ה גופא` is Tosafot 193; its `בא"ד וי"ל דלא תקינו מעמד שלשתן בכתובה דאפשר …`
        // is Tosafot 194 (`… וי"ל דלא תקינו מעמד ג' בכתובה דאפשר שלא תבא לידי גבייה לעולם`), not 193, which
        // holds `מעמד שלשתן` only, nor 195, which says `דלא תקינו מעמד שלשתן` about a gentile.
        val book = listOf(
            BookLine(156, "<h2>דף יג:</h2>"),
            BookLine(160, "תוד\"ה גופא. אוריב\"א וכן ר\"ת שבמעמד שלשתן קנה בע\"כ של לוה או של נפקד כו'. ע' בת' מהר\"ם ב\"ר ברוך סי' קצ\"ב ובקצוה\"ח סי' קצ\"ד סק\"ד."),
            BookLine(161, "בא\"ד וי\"ל דלא תקינו מעמד שלשתן בכתובה דאפשר שלא תבא לידי גוביינא לעולם. ע' בת' מהר\"ם אלשיך סי' ד'."),
        )
        val tosafot = listOf(
            CommentaryLine(192, "תוספות על גיטין, יג:, ב, א", "<b><b></b><i></i>ממאי מדקתני תנו ולא קתני כתבו</b> - וא\"ת הא דקתני תנו אשמעי' דאפי' הכי אין כופין את היורשים לשחרר כרבי דפליג בירושלמי אדרבנן ואמר דתנו לא הוי כשיחררו אלא ככתבו ואין כופין וי\"ל דמתני' לא אתא לאשמועינן בדין מצוה לקיים דברי המת אם כופין היורשים לקיים אם לאו אלא לאשמועי' דאין גט לאחר מיתה ועוד דמסתמא כרבנן אתיא:"),
            CommentaryLine(193, "תוספות על גיטין, יג:, ז, א", "<b><b></b><i></i>גופא אמר רב הונא אמר רב כו' תנהו לפלוני במעמד שלשתן קנה</b> - אוריב\"א וכן ר\"ת דבמעמד ג' קנה בעל כרחו של לוה או של נפקד דאי לא קני אלא מרצונו למאן דאמר דוקא בפקדון קנה למה הוצרכו לתקן מעמד ג' יאמר לו זכי ואין נראה לומר דהוצרכו לתקן למקום שאין הפקדון ביד הנפקד אלא ביד אחרים דלא יועיל אם יאמר זכי ועוד אף כשאין הפקדון ביד הנפקד יקנה באודיתא כדאמר התם (ב\"ב דף קמט.) אדהכי נפקא אודיתא מבי איסור גיורא אלא:"),
            CommentaryLine(194, "תוספות על גיטין, יג:, ז, ב", "<b><b></b><i></i>תנהו לפלוני במעמד ג' קנה</b> - אומר ר\"ת דאע\"ג דהמוכר שטר חוב לחבירו וחזר ומחלו מחול מכר או נתן במתנה … וי\"ל דלא תקינו מעמד ג' בכתובה דאפשר שלא תבא לידי גבייה לעולם ועי\"ל דהתם גבי שובר אין לחוש כלל דשמא מכרה במעמד שלשתן דאם אין עדים שמכרה א\"כ ה:"),
            CommentaryLine(195, "תוספות על גיטין, יג:, ז, ג", "<b><b></b><i></i>במעמד שלשתן קנה</b> - אומר ר\"ת דלא תקינו מעמד שלשתן בעובד כוכבים אם הנפקד או הלוה עובד כוכבים ואמר ליה … דלא תקינו מעמד שלשתן בעובד כוכבים אם הנפקד או הלוה עובד כוכבים ואמר ליה ישראל תנ:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(160, TOSAFOT, 193), Match(161, TOSAFOT, 194)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aSameDibburTwoCommentsHoldAlikeIsNotLinkedAndStopsTheChain() {
        // אור הישר על גיטין 160-162, adapted: were `וי"ל דלא תקינו מעמד … בכתובה דאפשר …` in two Tosafot alike,
        // the בא"ד is told apart by neither, so it is not linked; and `גופא` (193), which it contradicts, is no
        // longer the comment of the chain, so `בא"ד דאי לא קני אלא מרצונו` is not linked to it either.
        val book = listOf(
            BookLine(156, "<h2>דף יג:</h2>"),
            BookLine(160, "תוד\"ה גופא. אוריב\"א וכן ר\"ת שבמעמד שלשתן קנה בע\"כ של לוה או של נפקד כו'."),
            BookLine(161, "בא\"ד וי\"ל דלא תקינו מעמד שלשתן בכתובה דאפשר שלא תבא לידי גוביינא לעולם."),
            BookLine(162, "בא\"ד דאי לא קני אלא מרצונו כו'."),
        )
        val tosafot = listOf(
            CommentaryLine(193, "תוספות על גיטין, יג:, ז, א", "<b>גופא אמר רב הונא אמר רב כו' תנהו לפלוני במעמד שלשתן קנה</b> - אוריב\"א וכן ר\"ת דבמעמד ג' קנה בעל כרחו של לוה או של נפקד דאי לא קני אלא מרצונו למאן דאמר דוקא בפקדון קנה למה הוצרכו לתקן מעמד ג':"),
            CommentaryLine(194, "תוספות על גיטין, יג:, ז, ב", "<b>תנהו לפלוני במעמד ג' קנה</b> - אומר ר\"ת … וי\"ל דלא תקינו מעמד ג' בכתובה דאפשר שלא תבא לידי גבייה לעולם:"),
            CommentaryLine(195, "תוספות על גיטין, יג:, ז, ג", "<b>במעמד שלשתן קנה</b> - אומר ר\"ת … וי\"ל דלא תקינו מעמד ג' בכתובה דאפשר שלא תבא לידי גבייה לעולם:"),
        )
        assertEquals(listOf(Match(160, TOSAFOT, 193)), DibburHamatchilLinks.align(book, tosafot, emptyList()))
    }

    @Test
    fun aSameDibburChainMovesToTheCommentItsQuotesProve() {
        // צאן קדשים על מעילה 371-378: after `ד"ה מנורה מנלן` (Tosafot 168) the בא"ד paragraphs correct Tosafot 172,
        // `וכי קדושה שבהן להיכן הלכה`: `קדושה ביונים קודם שעבר זמנו …` moves the chain there, and `כלומר מיהו כך
        // היה קשיא לי` (which 168 matched by `כלומר` and `היה`) and the rest follow it.
        val book = listOf(
            BookLine(365, "<h2>דף יב.</h2>"),
            BookLine(371, "<b>תוס'</b> ד\"ה ואימא אידי כו' ורוצה שישליך מוראה ונוצה במקום ת\"ה כו' כצ\"ל:"),
            BookLine(372, "<b>ד\"ה</b> מנורה מנלן כו' המזבח ומשני דשן הדשן כלומר כו' כצ\"ל ודלא כפרש\"י ד\"ה וכי קדושה כו' מעילה מן התורה כו' כצ\"ל:"),
            BookLine(373, "<b>בא\"ד</b> קדושה ביונים קודם שעבר זמנו למעול בהו וה\"ה דהוי מצי למיפרך ה\"ה חטאת כו' כצ\"ל:"),
            BookLine(374, "<b>בא\"ד</b> אלא מדרבנן גבי קדשים שמתו והא דהוה קשה לי וכי קדושה שבהן להיכן הלכה לאו קושיא היא כו' כצ\"ל:"),
            BookLine(375, "<b>בא\"ד</b> ע\"ב דמייתי ליה עלה כו' כצ\"ל:"),
            BookLine(376, "<b>בא\"ד</b> כלומר מיהו כך היה קשיא לי כו' כצ\"ל:"),
            BookLine(377, "<b>בא\"ד</b> אין בהו מעילה משמע אפי' בק\"ק כו' כצ\"ל:"),
            BookLine(378, "<b>בא\"ד</b> ואמאי הא ליתא בהו כו' כצ\"ל:"),
        )
        val tosafot = listOf(
            CommentaryLine(167, "תוספות על מעילה, יב., ג, א", "<b><b></b><i></i>ואימא אידי ואידי למזבח החיצון ולקבוע לו מקום</b> -  פי' לקבוע מקום למוראה ונוצה (שיש לו שתהא) במקום תרומת הדשן של מזבח וקשה דמשמע דקאי לקבוע מקום אתרומת הדשן של מזבח החיצון גופייהו ועוד קשיא מאי משני א\"כ לימא קרא אצל המזבח ה\"ל למימר אם כן לא לכתוב אל מקום הדשן אלא והשליך אותה אצל:"),
            CommentaryLine(168, "תוספות על מעילה, יב., ה, א", "<b><b></b><i></i>מנורה מנלן</b> -  דדישונה היה שם אצל המזבח דשן הדשן כלומר בג\"ש דשן דשן נפקא לן ממזבח:"),
            CommentaryLine(169, "תוספות על מעילה, יב., ו, א", "<b><b></b><i></i>רבי שמעון אומר תורים שלא הגיע זמנן מועלין בהן</b> - כדמפרש בגמ' ובני יונה שעבר זמנן לא נהנין ולא מועלין ולא דמי לחטאת שעברה שנתה דאמר לעיל דמועלין בה קודם כפרה דהתם משום דאזיל לרעיה ואית לה פדיון אבל הכא אין לעופות פדיון ולא איקרו קדשי ה':"),
            CommentaryLine(170, "תוספות על מעילה, יב., ז, א", "<b><b></b><i></i>בשלמא לר\"ש</b> -  לכן מועלין בתורין שלא הגיע זמנן כדקתני טעמא בפ' השוחט (זבחים דף קיב:) גבי אותו ואת בנו ומחוסר זמן הרי הוא בלא תעשה אם שחט בחוץ וכיון דאם שחטה בחוץ עובר בלא תעשה א\"כ חשיבי לענין שמועל בהם אלא לרבנן דאמרי דליכא לאו אם שחט בחוץ מ\"ש ממחוסר זמן דמועלין בו קודם שיגיע:"),
            CommentaryLine(171, "תוספות על מעילה, יב., ט, א", "<b><b></b><i></i>אבל גבי עופות כיון דאין המום פוסל בעופות אין לעוף פדיון</b> -  לאו דוקא משום דאין פוסל דהא אפילו מחוסר אבר שפוסל בעופות לית ביה פדיון כדמשמע במס' מנחות (דף ק:) שאין פדיון אלא לבהמה:"),
            CommentaryLine(172, "תוספות על מעילה, יב., יא, א", "<b><b></b><i></i>וכי קדושה שבהן להיכן הלכה</b> -  כלומר קדושה שהיה להם קודם שמתו שהיה בהם מעילה מן התורה אמר עולא ותיקשי לך מתני' תורין שלא הגיע זמנן ובני יונה שעבר זמנן לא נהנין ולא מועלין ומיירי אף בשהקדישן קודם שעבר זמנן ואמאי לימא קדושה שבה להיכן הלכה שהיה בהן קדושה ביונים קודם שעבר זמנו למעילה בהו וה\"ה דהוה מצי פריך מחמש חטאות המתות אמר ליה מודינא לך דאיכא מעילה דרבנן רב חסדא הדר ביה מקושייתו והכי קאמר מודינא לך דוודאי ליכא מעילה אלא מדרבנן כמו בקדשים שמתו והא דהוה (קהדר) קשה לי וכי קדושה שבהן להיכן הלכה לאו קושיא היא דהא גבי יונים אפילו מעילה מדרבנן ליכא וקשיא לי מי איכא מידי כלומר ומ\"מ קשיא לי גבי מתניתין דתורין שלא הגיע זמנן דמשמע ליה לכי שיגיע זמנן מועלין בהם ומי איכא מידי דמעיקרא לית בהו מעילה קודם שיגיע זמנו ולכשיגיע זמנו אית בהו מעילה וקשיא לפירוש זה חדא דמאי מייתי ראיה בסמוך מדם דכי יצא לנחל קדרון מועלין בו והלא לא הוי מעילה בדם אלא מדרבנן וגבי תורים לכשיגיע זמנו מועל בהם מה\"ת ועוד קשיא דמשמע שבא לישב קושיתו דלעיל ולא משמע דקאי אההיא דתורין דאייתי ליה עלה לכך נראה דהכי פירושו מודינא לך דאיכא מעילה מדרבנן כלומר לא כמו שאתה סובר מתוך קושיתו דאיכא מעילה מה\"ת מודינא לך דאיכא מעילה מדרבנן דוקא ולא מה\"ת וקשיא לי מי איכא מידי כו' כלומר מיהו הייתי מקשינן כך והיה קשיא לי על דבריך מי איכא מידי כו' משום דקאמר פסיקתא ואמרת דכל קדשים שמתו יצאו מידי מעילה דבר תורה אבל מדרבנן אית בהו מעילה אפילו בקדשים קלים ואמאי הא לית בהו מעילה בקדשים קלים קודם שמתו ולבסוף לאחר שמתו איכא מעילה מדרבנן והיינו הא דקאמר לעיל וכי קדושה שבהן להיכן הלכה כלומר קדושה שבהם שלא היה בה מעילה כלל להיכן הלכה שתחול עליה קדושה חמורה והשתא ניחא דמייתי שפיר מדם דאיכא מעילה לבסוף מדרבנן דהוא הדין גבי קדשים שמתו שהיה בהם מעילה מדרבנן ואע\"ג דמעיקרא ליכא בהן מעילה כלל והדר דחי התם איכא מעילה במקיז דם אפילו מה\"ת ואם כן הויא דכי נמי נשחטה יש בהן מעילה מדרבנן:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(371, TOSAFOT, 167), Match(372, TOSAFOT, 168), Match(373, TOSAFOT, 172), Match(374, TOSAFOT, 172), Match(375, TOSAFOT, 172), Match(376, TOSAFOT, 172), Match(377, TOSAFOT, 172), Match(378, TOSAFOT, 172)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aSameDibburQuotingTheNextTosafotMovesThereAndTakesTheChain() {
        // אור הישר על כתובות 553-555: `תוד"ה כגון מילה` is Tosafot 557; `בא"ד הקשה הר"ר עזרא …` and `בא"ד דהכא גבי
        // דידה ליכא עשה` quote 558 (`[אי אמרה לא בעינא …`), which 557 matched by `עשה`, `דוחה`.
        val book = listOf(
            BookLine(547, "<h2>דף מ.</h2>"),
            BookLine(553, "תוד\"ה כגון מילה. ואור\"י דבטלית של פשתן א\"א לקיים שניהם דלא אפשר לקיים מצות תכלת אלא ע\"י כלאים דתכלת עמרא הוא, ע' בס' עמק יהושע סי' א' ובת' באר יצחק חא\"ח סי' כ\"ח ועין יצחק חא\"ח סי' ט\"ו."),
            BookLine(554, "בא\"ד הקשה הר\"ר עזרא אמאי איצטריך קרא בפ\"ק דיבמות דאין עשה דכיבוד דוחה שבת הא ליכא עשה דאי אמר לא בעינא לכיבוד מי איתא לעשה כלל, עמש\"כ לעיל בסמוך וע\"ע בהעמק שאלה לשאילתות ס\"פ תולדות ובת' אגודת אזוב חי\"ד דף כ\"א ע\"ב."),
            BookLine(555, "בא\"ד דהכא גבי דידה ליכא עשה כו', ע' מנחת חינוך מצוה א' אות ב' ובס' עולת שמואל ח\"א סי' ע\"ו."),
        )
        val tosafot = listOf(
            CommentaryLine(556, "תוספות על כתובות, מ., ב, א", "<b><b></b><i></i>ניתי עשה ונדחה לא תעשה</b> - לאו אנמצא בה דבר ערוה פריך דהא אית בה לאו ועשה כדאמרי' בפ\"ק דיבמות (דף יא: ושם) לא יוכל בעלה וגו' לרבות סוטה שנסתרה והיינו לאו ודרשינן (סוטה דף כז:) ונטמאה ונטמאה חד לבעל וחד לבועל אלא אשאינה ראויה לקהל פריך וא\"ת ומאי פריך וליתי עשה ולידחי ל\"ת הא דריש מקרא בהדיא במשנה דבעינן אשה הראויה לו ולמאי דמשני דלא חשיב עשה קשה דמאי איצטריך קרא למעוטי שאינה ראויה לו וי\"ל דלאו מיתורא דקרא מפיק ליה במתניתין אלא דולו תהיה לאשה משמע מדעתה ולהכי ממעט אשה שאינה ראויה לו דהא אי אמרה לא בעינא ליה מי איתא לעשה כלל הלכך לא חשיב עשה ולא דחי לא תעשה ומ\"מ ס\"ד דפריך השתא היכא דאמרה בעינא ליה ליתי עשה ולידחי ל\"ת ומסיק דאפילו אמרה בעינא ליה לא חשיב עשה דלא דמי למילה בצרעת:"),
            CommentaryLine(557, "תוספות על כתובות, מ., ג, א", "<b><b></b><i></i>כגון מילה בצרעת</b> - אומר ר\"ת דלסימנא בעלמא נקטיה דהא בקוצץ בהרתו איכא עשה ולא תעשה כדאמרינן בפרק ר' אליעזר דמילה (שבת דף קלב:) ללשון אחד הכתוב בספרים ומהתם לא ילפינן בעלמא דליתי עשה ודחי לא תעשה ועשה דמה למילה שכן נכרתו עליה י\"ג בריתות אלא עיקר מילתא מכלאים בציצית וא\"ת והא כלאים בציצית אפשר לקיים שניהם שיעשה בטלית צמר חוטין של צמר ואומר ר\"י דבטלית של פשתן אי אפשר לקיים שניהם דלא אפשר לקיים מצות תכלת אלא ע\"י כלאים דתכלת עמרא הוא וזה אין לנו לומר שיהא אסור ללבוש טלית של פשתן משום דאפשר בשל צמר דאין זה חשוב אפשר והא דאמרי' בפ' התכלת (מנחות דף מ. ושם) כל המטיל תכלת בסדין בירושלים אינו אלא מן המתמיהין ומפרש בגמרא גזירה משום קלא אילן ופריך לא יהיה אלא לבן ומשני אפשר במינו כדריש:"),
            CommentaryLine(558, "תוספות על כתובות, מ., ג, ב", "<b><b></b><i></i>[אי אמרה לא בעינא מי איתיה לעשה כלל</b> - הקשה הר\"ר עזרא אמאי איצטריך קרא בפ\"ק דיבמות (דף ה:) דאין עשה דכיבוד דוחה שבת הא ליכא עשה דאי אמר לא בעינא לכיבוד מי איתא לעשה כלל וי\"ל דהתם מ\"מ מיד כשצוה אב הוי עשה לעשות מצותו ול\"נ דהכא גבי דידה ליכא עשה דהא אי בעיא אמרה לא בעינא ליה הלכך אין לה לעבור בלאו משום עשה דידיה דהיא מוזהרת כמותו והשוה הכתוב אשה לאיש כדאמרינן ביש מותרות (יבמות דף פד:). ת\"י כ\"י]:"),
            CommentaryLine(559, "תוספות על כתובות, מ., ה, א", "<b><b></b><i></i>הכי גרסינן ממאי מדקתני האונס חייב והמפתה פטור יתומה פשיטא אלא הא קמ\"ל כו'</b> – כלומר מדקתני האונס חייב והמפתה פטור ש\"מ דיש לה קנס וקנסה לעצמה דאי משום יתומה נקט מפתה פטור פשיטא דפטור דהא מחלה אלא ע\"כ לא נקט מפתה פטור אלא משום נערה שנתארסה ונתגרשה ולא נקט יתומה במתני' אלא ליתן טעם אמאי מפתה פטור והלא קנסה לאביה ואשמעי' דהרי היא כיתומה שקנסה לעצמה וא\"ת ומנלן הא אדרבה אימא דנקט יתומה למידק טעמא דהויא נמי יתומה הא אינה יתומה אפילו מפתה חייב דקנסה לאביה וי\"ל דלית לן למימר דלדיוקא אתא כל זמן דנוכל לומר דלגופיה אתא:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(553, TOSAFOT, 557), Match(554, TOSAFOT, 558), Match(555, TOSAFOT, 558)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aSameDibburQuotingACommentTwoLinesOnMovesThere() {
        // ברכת הזבח על ערכין 18-19: `תוספות ד"ה הכל מעריכין` is Tosafot 3; `בא"ד או אם אמר אחר עליו ערך פלוני
        // עלי. הס"ד` is Tosafot 5, `נערכין`, two lines on; 3 has `ערך` and `עלי` only.
        val book = listOf(
            BookLine(2, "<h2>דף ב.</h2>"),
            BookLine(18, "<b>תוספות</b> ד\"ה הכל מעריכין כו' בשוק ערך פלוני עלי נותן לפי השנים כו' כצ\"ל והשאר נמחק ע\"ש:"),
            BookLine(19, "<b>בא\"ד</b> או אם אמר אחר עליו ערך פלוני עלי. הס\"ד וכצ\"ל:"),
        )
        val tosafot = listOf(
            CommentaryLine(3, "תוספות על ערכין, ב., א, א", "<b><b></b><i></i>מתני' הכל מעריכין</b> - בנזיר (דף ב.) ובנדרים (דף ב.) הזכיר כינויים שלא להזכיר שם שמים לבטלה כדאיתא התם ובכאן לא חשש להזכיר שלא היו מזכירין שם שמים על הערכין ערך כתוב בפרשה נדרים דמי עלי ושמין אותו כעבד הנמכר בשוק:"),
            CommentaryLine(4, "תוספות על ערכין, ב., א, ב", "<b><b></b><i></i>מעריכין</b> - אם אמר על אחד בשוק ערך פלוני עלי (או אם אמר ערך אותו פלוני עלי) נותן לפי השנים הכתובים בפרשת שקלים ולפי שנותיו הולכים:"),
            CommentaryLine(5, "תוספות על ערכין, ב., א, ג", "<b><b></b><i></i>נערכין</b> - אם אמר ערכי עלי או אם אמר אחר [עליו] ערך פלוני עלי:"),
            CommentaryLine(6, "תוספות על ערכין, ב., א, ד", "<b><b></b><i></i>נשים ועבדים</b> - משלמין לאחר זמן כשנתגרשה האשה או נשתחרר העבד כן פ\"ה אי נמי כגון שנתנו להם ע\"מ שאין לרב או לבעל רשות בהם ואפילו אין להם נותנין עליהם מיד כדתניא בתוספתא נשים ועבדים נודרים ונידרים אם יש להם בזמן הזה גובין מהם ואם לאו [כותבין] עליהם וגובין לאחר זמן ועבד אע\"ג דגבי מצות יש לו דין אשה לפי ערך זכר הוא נערך דלא אישתמיט תנא דלימא אם היה נערך כאשה:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(18, TOSAFOT, 3), Match(19, TOSAFOT, 5)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aSameDibburTheChainCouldNotPlaceIsPlacedByItsQuote() {
        // חק נתן על זבחים 1210-1213: `תוס' ד"ה ניתי עשה` is Tosafot 1047; `בא"ד ואחד עצים וכו' במקדש שאני ונ"ל
        // דהכי פריך` and `בא"ד ומיהו קשה היכי אתי האי עשה ודחי ל"ת …` are 1048, `ואחד עצם שאין בו מוח`.
        val book = listOf(
            BookLine(1209, "<h2>דף צז:</h2>"),
            BookLine(1210, "<b>תוס'</b> ד\"ה ניתי עשה וכו' ומאי קושיא וכו' וי\"ל דקרא איכא לאוקומיה בכשרה שתאכל כחומר שבה עד הלילה כצ\"ל וגרסי כדגריס ר\"מ שם בחולין דף צ\"ט ומשמע דאיכא חומרא בשלמים דליכא בחטאת כגון דבישל שלמים דאתמול בקדירה דחטאת היום דרמינן עלייהו חומרא דחטאת לאסור לזרים לנשים ולעבדים וחומרא דשלמים שאין נאכלין אלא עד הלילה וחטאת של היום זמן אכילתה עד למחר כן פי' שם התוס' וק\"ל:"),
            BookLine(1211, "<b>בא\"ד</b> ומיהו קשה דכי הוי לילה ניתי עשה ונדחה לכאורה נראה דה\"פ דמקשו אפילו אי אוקמת קרא בכשרה ותאכל כחמור שבהן עד הלילה אכתי קשה ניתי עשה דואכלו אותם ונדחה לא תעשה ויאכל בלילה וע\"כ צ\"ל דגזרת הכתוב היא א\"כ לפ\"ז כיון דגלי קרא בכשרה ה\"ה בפסולה נמי דמאי שנא וא\"כ מאי פריך ניתי עשה ונידחי ל\"ת דילמא גזרת הכתוב הוא אבל לא יתיישב פי' זה דמאי מקשו דכי הוי לילה ניתי עשה ונידחי הא איכא כרת דנותר כדאיתא לעיל בפ' איזהו מקומן:"),
            BookLine(1212, "<b>בא\"ד</b> ואחד עצים וכו' במקדש שאני ונ\"ל דהכי פריך וכו' מונ\"ל וכו' עד קדשים מחולין ברוך אין כאן מקומם ושייכי לסוף דיבור דלעיל מיניה ודוק:"),
            BookLine(1213, "<b>בא\"ד</b> ומיהו קשה היכי אתי האי עשה ודחי ל\"ת הא בעידנא דמיתעקר לאו דשבירת עצם לא מקיים עשה דאכילה ר\"ל היכי ס\"ד דאי לא הוה כתיב ועצם לא תשברו בו ה\"א דאתי האי עשה ודחי ל\"ת הא בעידנא וכו' וא\"כ אמאי איצטריך ועצם לא תשברו ללמד דלא אתי עשה ודחי ל\"ת בלאו האי קרא נמי ידענא דלא אתי עשה ודחי ל\"ת משום דבעידנא דמיתעקר לאו לא מקיים עשה ולכך לא דחי ל\"ת כדקי\"ל בחולין ונ\"ל ליישב קצת דאין ה\"נ דלא איצטריך קרא לגופיה דהא בעידנא:"),
        )
        val tosafot = listOf(
            CommentaryLine(1046, null, "<h2>דף צז:</h2>"),
            CommentaryLine(1047, "תוספות על זבחים, צז:, ד, א", "<b><b></b><i></i>ניתי עשה ולידחי את לא תעשה</b> - לאו אתאכל כחמור שבה פריך שתיאכל בלילה ולמחר כשלמים דהאידנא דה\"ל נותר ואין עשה דוחה את ל\"ת שיש בו כרת (יבמות ח.) אלא אאם פסולה היא תיפסל קאי דניתי עשה דאכילת קדשים ולידחי לאו דכל שבקדשים פסול בא הכתוב ליתן ל\"ת על אכילתו [דקאי] (אי) נמי אשאר פסולין דליכא כרת כגון דנשחטה בלילה ולן דמה וחוץ למקומו (וחוץ לזמנו) וא\"ת ומאי קושיא דלמא גזירת הכתוב הוא דאמר קרא יקדש להיות כמוה ויש לומר דקרא איכא לאוקומי בכשרה שתיאכל כחומר שבה עד הלילה ומיהו קשה דכי הוי:"),
            CommentaryLine(1048, "תוספות על זבחים, צז:, ה, א", "<b><b></b><i></i>ואחד עצם שאין בו מוח ואמאי ניתי עשה כו'</b> - בסוף כיצד צולין (פסחים פה.) דריש מדכתיב ועצם לא ישברו בו בפסח שני שאין ת\"ל שהרי כבר נאמר ככל חוקת הפסח יעשו אותו אבל אי לאו קרא דפסח שני ה\"א ואכלו את הבשר בלילה הזה בבשר שבתוך העצם ומה אני מקיים ועצם לא תשברו בו בעצם שאין בו מוח אבל עצם שיש בו מוח שובר ואוכל דיבא עשה וידחה לא תעשה והא דפריך הכא ואמאי ניתי עשה כו' הכי פריך כלומר מהכא נגמר דאין עשה דוחה לא תעשה בעלמא כי הכא אלא ודאי במקדש שאני ונ\"ל דהכי פריך ניתי עשה כו' כמו בחולין ונוקי קרא דיקדש אם כשרה תיאכל כחומר שבה דשייך בה כרת אם היא נותר וקמ\"ל דהיתר מצטרף לאיסור כדאיתא פרק אלו עוברין (פסחים מה.) ובפרק ג' מינין (נזיר לז:) ולא נוקים קרא לאם פסולה תיפסל דליכא אלא לאו ומשני גלי קרא גבי קדשים בעצם שיש בו מוח דלא דחי ולכך נילף קדשים מקדשים ולא נילף קדשים מחולין ברו\"ך. וא\"ת שאני הכא משום דאפשר לקיים שניהם דמנח גומרתא עילוייה ושקיל ליה מוח וי\"ל. דרבא הכא לטעמיה דמפרש בסוף כיצד צולין (פסחים פד:) גבי אין נימנין על מוח שבקולית דלא אפשר בגומרתא משום פסידא דקדשים א\"כ לא מקיים עשה דואכלו את הבשר בלילה הזה דא\"א שלא ישרוף הגומרתא מעט מן המוח שבפנים ואפי' אביי שמפרש התם משום פקע לאו משום דס\"ל דגומרתא אפשר בלא שריפת מוח אלא קסבר דמשום הפסד קדשים מועט כזה לא חיישינן מיהא אכתי קשה היכי אתי האי עשה ודחי לא תעשה הא בעידנא דמתעקר לאו דשבירת עצם לא מיקיים עשה דאכילה:"),
            CommentaryLine(1049, "תוספות על זבחים, צז:, ט, א", "<b><b></b><i></i>והתם עולה הוא כדכתיב ויעלהו לעולה תחת בנו</b> - תימה דהאי קרא דרשי' ליה לענין חולין בפ\"ק דחולין (דף טז.) דאמרינן מנין לשחיטה שהיא בתלוש שנאמר ויקח את המאכלת ואומר ר\"ת דגמרי ' נמי חולין מדכתיב לשחוט את בנו ולא כתיב לשחוט את העולה אבל כלי לא שייך למילף בחולין אלא בקדשים כשאר עבודות דבעו כלי שרת ומדכתיב ויקח דמשמע דבר תלוש ולא כתיב סכין דרשינן תלוש בחולין וכלי בקדשים מדהזכיר מאכלת דהוה מצי למכתב ויקח המחתך ואע\"ג דהתם בחולין (ג\"ז שם) דחי רבי חייא זריזותיה דאברהם קמ\"ל הכא לא שייך:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(1210, TOSAFOT, 1047), Match(1211, TOSAFOT, 1047), Match(1212, TOSAFOT, 1048), Match(1213, TOSAFOT, 1048)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aSameDibburOpeningInItsCommentStaysThoughItReadsOnAsCorrected() {
        // צאן קדשים על מעילה 676-678: `בא"ד משתכר עתה ותימא לימא גבי קטנית נמי אי לא שני ליה …` ends Tosafot 331
        // (`… משתכר עתה`) and adds what he reads there; 332 holds `אי לא שני ליה גבי קטנית` later in the quote.
        val book = listOf(
            BookLine(666, "<h2>דף כא:</h2>"),
            BookLine(676, "<b>תוס'</b> ד\"ה כגון דאייתי כו'. פי' שש סלעים בשלש ונמצא כו' כצ\"ל:"),
            BookLine(677, "<b>בא\"ד</b> דינר כוליה. פי' כו' כצ\"ל:"),
            BookLine(678, "<b>בא\"ד</b> משתכר עתה ותימא לימא גבי קטנית נמי אי לא שני ליה הוי מוזלי גבי' טפי הס\"ד ואח\"כ ד\"ה אי באתרא דזבני בשומ' גרסי' בכתובות פ' אלמנה כו' כצ\"ל ועיין בתוספת בכתובות (דצ\"ט ע\"א) ד\"ה כ\"ש וכו' ותמצא שגירסא נכונה היא:"),
        )
        val tosafot = listOf(
            CommentaryLine(330, null, "<h2>דף כא:</h2>"),
            CommentaryLine(331, "תוספות על מעילה, כא:, ג, א", "<b><b></b><i></i>כגון דאייתי ליה שוה שש</b> -  פירוש סלעים בשלש ונמצא שהרויח לו שליח ג' סלעים אימא סיפא ור' יהודה אומר כו' ואתה הבאת לי חלוק קטן ורע השתא פריך מאי רע שהרי לפי מה שתירץ דאייתי שוה שש בג' גדול הוא ומשני דאמר ליה אי יהבת ליה דינר כו' פירוש כל דינר זהב אייתית לי שוה שני שני דינרין פירוש כ\"ש שהייתי מרויח יותר שהיו נותנין לך לפי חשבון שהבאת שוה י\"ב בששה ונמצא שהייתי משתכר כפלים ממה שאני משתכר עתה:"),
            CommentaryLine(332, "תוספות על מעילה, כא:, ז, א", "<b><b></b><i></i>ואמאי לימא אי לא שני ליה גבי קטנית דיהיב ליה טפי</b> - גרסי' בכתובות פ' אלמנה ניזונית (כתובות דף צט:) אי באתרא דמזבני בשומא פירוש הרבה ביחד מי לא שויא טפי והיא היא וה\"ק קס\"ד השתא דמיירי באתרא דמזבני בשומא פירוש הרבה ביחד ולהכי פריך אמאי מודה ר' יהודה דהתם נמי דרך הוא של מוכרים לפי מה שהלוקח קונה הרבה מוזיל מוכר גביה ומשני א\"ר פפא באתרא דמזבני כני כני פירוש מדה מדה כלומר לא בשומא כמו שהיית סבור אלא מעט מעט דפסיקא מילתא לא מוזיל מוכר גביה דלוקח:"),
            CommentaryLine(333, "תוספות על מעילה, כא:, ח, א", "<b><b></b><i></i>המפקיד מעות אצל השולחני צרורין לא ישתמש בהם כו'</b> -  צ\"ע בב\"מ פ' המפקיד (בבא מציעא דף מג.) דמייתי לה לההיא דהכא ולא מייתי לה כלישנא דתנינן לה הכא: "),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(676, TOSAFOT, 331), Match(677, TOSAFOT, 331), Match(678, TOSAFOT, 331)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aSameDibburClosedOnTheLastWordOfItsCommentStays() {
        // צאן קדשים על זבחים 610-611: `בא"ד למילף שתויי יין ממחוסר בגדים הס"ד וכצ"ל` corrects the end of Rashi 774
        // (`… למילף משתויי יין מחוסר בגדים`), though 776 has `למילף שתויי יין ממחוסר בגדים` inside. (Rashi heading added.)
        val book = listOf(
            BookLine(606, "<h2>דף יח.</h2>"),
            BookLine(609, "<h3>רש\"י</h3>"),
            BookLine(610, "<b>ד\"ה</b> הני מילי כו' אלא מלהבדיל כו' כצ\"ל:"),
            BookLine(611, "<b>בא\"ד</b> למילף שתויי יין ממחוסר בגדים הס\"ד וכצ\"ל:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(773, "רש\"י על זבחים, יח., ד, א", "<b><b></b><i></i>והא תנא מלהבדיל קנסיב לה</b> - לשתויי יין ולא גמר מגזירה שוה ואנן ניקו וניפלוג עלה למילף מקרא אחרינא:"),
            CommentaryLine(774, "רש\"י על זבחים, יח., ד, ב", "<b><b></b><i></i>הני מילי מקמי דתיקו ליה גזירה שוה</b> - לא הוה ליה למילף שתויי יין אלא מלהבדיל ובמסקנא אידכר ליה גזירה שוה ותנא (ליה) שבקיה לאורחיה קמייתא ונקט גזירה שוה למילף משתויי יין מחוסר בגדים:"),
            CommentaryLine(775, "רש\"י על זבחים, יח., ה, א", "<b><b></b><i></i>והא תנא</b> - נקטיה לגזירה שוה מחוסר בגדים הוא דיליף בה משתויי יין ולא שבקיה לאורחיה:"),
            CommentaryLine(776, "רש\"י על זבחים, יח., ה, ב", "<b><b></b><i></i>והכי קאמר מנין שלא נחלקו כו'</b> - לעולם לא למילף מחוסר בגדים משתויי יין אתא אלא למילף שתויי יין ממחוסר בגדים והכי קאמר למדנו לעבודות של מיתה שמתחללות בשיכרות מנין שלא נחלוק בין מחוסר בגדים לשתויי יין דכי היכי דמחוסר בגדים כל עבודותיו פסולות אף שתויי יין ושלא רחץ כן תלמוד לומר חוקה חוקה:"),
        )
        assertEquals(
            listOf(Match(610, RASHI, 774), Match(611, RASHI, 774)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aGenericPairInTheChainsCommentDoesNotHoldTheQuote() {
        // צאן קדשים על מעילה 623-625: `בא"ד הוי מחובר ומעל כיון כו'` corrects Tosafot 309 (`הוי מחובר (ולא) מעל
        // כיון שהקדישו`); 308, the chain's comment, has `הוי מחובר` too, but not the rest. (Tosafot heading added.)
        val book = listOf(
            BookLine(609, "<h2>דף כ.</h2>"),
            BookLine(622, "<h3>תוספות</h3>"),
            BookLine(623, "<b>ד\"ה</b> לימא מסייע כו' הוי תלוש וה\"ה דהוה מצי לשנויי דהתם מיירי שעבדן אבני בית כשהן תלושי' ודחי לי' כו' כצ\"ל. ומ\"ו הב\"ז מ\"ז ואינו מן הצורך:"),
            BookLine(624, "<b>בא\"ד</b> הוי מחובר ומעל כיון כו' כצ\"ל:"),
            BookLine(625, "<b>בא\"ד</b> ולבסוף בנאו וי\"ל דהא דמשני הנאה הנראית לעינים היינו כשהקדישו ולבסוף בנאו (צאן קדשים: וי\"ל דהא דמשני הנאה הנראית לעינים היינו כשהקדישו ולבסוף בנאו) אבל בנאו ולבסוף הקדישו לא אהני האי טעמא והשתא אתי שפיר כו' כצ\"ל. ומ\"ו הב\"ז גורס תירוץ אחר ודבריו אינו למבין חדא מאי אף (דבלאו) [צאן קדשים: דבנאו] דכתב ועוד דהדר קושי':"),
        )
        val tosafot = listOf(
            CommentaryLine(307, "תוספות על מעילה, כ., ה, א", "<b><b></b><i></i>למה לי עד שידור</b> -  כיון דבנה מעל קס\"ד השתא דבנאה מיירי שסתתה ותיקנה הרי לך שעשה בה שינוי וקנאה ומשני אמר רב כשהניחה על פי ארובה פירוש כשהיתה מתוקנת מקודם לכן ולא עשה בה שום שינוי רק הניחה על פי ארובה ומטיחה בטיט עד שנתחברה יפה וכיון דבני ליה מיהא מעל בניחותא כלומר לאחר שבנאה מועל בה אם דר תחתיה שוה פרוטה אע\"ג דאין מעילה במחובר לקרקע היינו תלוש ולבסוף חיברו וקסבר הוי תלוש: "),
            CommentaryLine(308, "תוספות על מעילה, כ., ו, א", "<b><b></b><i></i>לימא מסייע לרב דאמר המשתחוה לבית אסרו</b> - דקא סבר תלוש ולבסוף חיברו הוי תלוש (וה\"ה דהוה מצי לשנויי) ודחי ליה הנאה הנראת לעינים אסרה תורה כלומר לעולם תלוש ולבסוף חיברו הוי מחובר ושאני הכא משום דהוה ליה הנאה הנראת לעינים שהארובה נכרת היא מבחוץ:"),
            CommentaryLine(309, "תוספות על מעילה, כ., ח, א", "<b><b></b><i></i>הדר בבית של הקדש כיון שנהנה מעל</b> -  אלמא תלוש ולבסוף חיברו הוי תלוש וה\"ה דהוה מצי לשנויי הנאה הנראת לעינים שאני ומשני אמר ריש לקיש התם כשהקדישו ולבסוף בנאו דהתם אפילו למ\"ד הוי מחובר (ולא) מעל כיון שהקדישו קודם ותימה ע\"כ לעיל דקאמר וכיון דבני מעל לימא מסייע ליה לרב אמאי לא דחי ליה ולאוקמא למתני' כשהקדישו ולבסוף בנאו אבל בנאו ולבסוף הקדישו לא אהני האי טעמא [וי\"ל דאף דבנאו ואח\"כ הקדישו ס\"ל דלא מהני אלא משום הנאה הנראה לעינים הוא דאסור] והשתא אתי שפיר דמייתי סייעתא מהדר בבית של הקדש ולא מצי לדחויי הנאה הנראת לעינים שאני דקא סלקא דעתך השתא דמיירי בבנאו ולבסוף הקדישו דלא מהני ליה ההוא טעמא וכי דחי ריש לקיש כשהקדישו ולבסוף בנאו מטעם הנאה הנראה לעינים הוא:"),
            CommentaryLine(310, "תוספות על מעילה, כ., יב, א", "<b><b></b><i></i>מתני' השליח שעשה שליחותו בעל הבית מעל</b> -  כדאמרינן לעיל באידך פירקין (דף יח:) דילפינן חטא חטא מתרומה: "),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(623, TOSAFOT, 308), Match(624, TOSAFOT, 309), Match(625, TOSAFOT, 309)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun twoWordsGiveWayToTheDibburSpelledALetterApart() {
        // אור הישר על נדה 215-216: `תוד"ה למעוטי רוב דאיכא חזקה. וא"ת הלא גם בהני ג' דברים …` is Tosafot 231,
        // `למעוטי רובא דאיכא חזקה בהדיה`, not the two words of `למעוטי רוב דרבי יהודה` (236); its בא"ד follows it.
        val book = listOf(
            BookLine(212, "<h2>דף יח:</h2>"),
            BookLine(215, "<b>תוד\"ה</b> למעוטי רוב דאיכא חזקה. וא\"ת הלא גם בהני ג' דברים איכא חזקה דטהרה כו', ע' נובי\"ת חי\"ד סי' קכ\"א."),
            BookLine(216, "<b>בא\"ד</b> ואשמעינן ר' יוחנן דאפ\"ה שורפין כיון דהריעותא באה מגופה. ע' ח\"ס חי\"ד סי' קס\"ז."),
        )
        val tosafot = listOf(
            CommentaryLine(230, "תוספות על נדה, יח:, ה, א", "<b><b></b><i></i>אלא סייעתא</b> – דקתני התם כשהביאה ג' שבועות טהורים ועשרה שבועות אחד טמא ואחד טהור וקאמר דלא משמשת עד אור ל\"ה ואי ליתא לדרבי יהושע אמאי והא ספק ספיקא הוא אימר רוח הפילה ואת\"ל נפל הפילה אימא הרחיקה לידתה ואע\"ג דבלאו הכי איכא כמה ספקות אימא זכר ואת\"ל נקבה אימא לא ילדה בזוב ואפילו יולדת נקבה בזוב אימא הרחיקה לידתה מ\"מ אי ליתא לדרבי יהושע איכא ספק אחר יותר דאימא לא ילדה כלל והוה לן למישרי ומשני לא דלמא לא תיובתא ולא סייעתא דבלאו הכי איכא ספיקי טובא ואסרינן ה\"ה אי ליתא דר' יהושע נמי:"),
            CommentaryLine(231, "תוספות על נדה, יח:, ח, א", "<b><b></b><i></i>למעוטי רובא דאיכא חזקה בהדיה</b> – פירוש כנגד הרוב ואם תאמר הלא גם בהני שלשה דברים איכא חזקה דטהרה ושורפין משום רוב ויש לומר דרוב תינוקות מטפחין אינו רוב גמור כמו שאפרש ובהני ג' דברים הוי רוב גמור אי נמי בהני שלשה נמי לא הוי רוב גמור ואשמועינן רבי יוחנן דאפילו הכי שורפין כיון דהריעותא באה מגופה ושליא נמי קרי לה טומאת אשה משום שע\"י אשה טומאה באה לבית ולפי זה אפי' אשכחנא גבי אשה שום מתני' דשורפין על הרוב את התרומה הא דלא חשיב לה רבי יוחנן משום דהתם שמא הוא רוב חשוב ולא הוי שום:"),
            CommentaryLine(232, "תוספות על נדה, יח:, ח, ב", "<b><b></b><i></i>האמר ר' יוחנן חדא זימנא</b> – תימה אפי' לא אמר היכי מצינן למעוטי הא טומאת אשה דוקא קאמר ומיהו לר\"ת דמפרש דהא דתינוק טמא משום דנשים נדות מגפפות אותו ניחא קצת דגם תינוק הוי טומאת אשה: "),
            CommentaryLine(236, "תוספות על נדה, יח:, יג, א", "<b><b></b><i></i>למעוטי רוב דרבי יהודה</b> – הוי מצי למיפרך הניחא ללישנא דמפרש רבי יוחנן טעמא דרבי יהודה משום דרוב חתיכות של ד' מיני דמים הן אלא ללישנא אחרינא דהמפלת (לקמן דף כא:) דאמר רבי יוחנן טעמא דרבי יהודה דאי אפשר לפתיחת הקבר בלא דם ולא משום רוב למעוטי מאי דכעין זה פריך לקמן (כב:) בגמ' דהמפלת מין דגים דליכא למימר דה\"ק רוב פתיחת הקבר אינו בלא דם ולא שורפין עליה תרומה דהא קאמר התם לרבי יהושע דאמר אי אפשר לפתיחת קבר בלא דם דמביאה קרבן ונאכל אם כן טמא ודאי הוא ושורפין עליו את התרומה:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(215, TOSAFOT, 231), Match(216, TOSAFOT, 231)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun anAbbreviationReadOutContestsTheCommentWrittenAlike() {
        // איזהו מקומן על מנחות 10956: `ד"ה אלא למ"ד כספינה רוקדת - ואין יכול לישב שם …` is Rashi 4476, `אלא למאן
        // דאמר כספינה רוקדת`, not `אלא למ"ד כמין תיבה פרוצה` (4486), which spells `למ"ד` alike.
        val book = listOf(
            BookLine(10949, "<h3>דף צד:</h3>"),
            BookLine(10953, "<h4>רש\"י</h4>"),
            BookLine(10956, "<b><big>ד\"ה</big> אלא למ\"ד כספינה רוקדת - ואין יכול לישב שם אלא קנה אחד באמצעיתו -</b> בביאור הדבר עי' מה שכתבנו על תוד\"ה כמין."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(4472, "רש\"י על מנחות, צד:, ב, ב", "<b><b></b><i></i>אלא למאן דאמר כמין ספינה רוקדת היכי יתבי בזיכין</b> - הא אין לו שוליים:"),
            CommentaryLine(4476, "רש\"י על מנחות, צד:, ג, ג", "<b><b></b><i></i>אלא למאן דאמר כספינה רוקדת היכי יתבי קנים</b> - והלא ראשן חדים ואין יכול לישב שם אלא קנה אחד באמצעיתו:"),
            CommentaryLine(4480, "רש\"י על מנחות, צד:, ד, ג", "<b><b></b><i></i>אלא למאן דאמר כמין ספינה רוקדת</b> - עשויין הדפנות בשיפוע היכי סמכי סניפין ללחם והלא אין הסניפין נוגעין אלא מעט בראשו של לחם ואין יכול לסמוך שאר דופנותיו שלא ישבר:"),
            CommentaryLine(4486, "רש\"י על מנחות, צד:, ו, ב", "<b><b></b><i></i>אלא למ\"ד כמין תיבה פרוצה</b> - והוו הדפנות שוות וזקופות תו לא מצו סניפין למיתב על השלחן:"),
        )
        assertEquals(
            listOf(Match(10956, RASHI, 4476)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun commentsOpeningAlikeOnceAnAbbreviationIsReadOutAreToldApartByTheQuote() {
        // ברכת הזבח על מנחות 3739, 3742: `ד"ה אלא למ"ד כו' לו שולים הס"ד` and `ד"ה אלא למ"ד כו' ואין יכול לסמוך
        // דופנותיו כו' כצ"ל` are Rashi 4472 and 4480 (`אלא למאן דאמר כמין ספינה רוקדת`), not 4486.
        val book = listOf(
            BookLine(3732, "<h2>דף צד:</h2>"),
            BookLine(3739, "<b>רש\"י</b> ד\"ה אלא למ\"ד כו' לו שולים הס\"ד:"),
            BookLine(3742, "<b>ד\"ה</b> אלא למ\"ד כו' ואין יכול לסמוך דופנותיו כו' כצ\"ל:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(4472, "רש\"י על מנחות, צד:, ב, ב", "<b><b></b><i></i>אלא למאן דאמר כמין ספינה רוקדת היכי יתבי בזיכין</b> - הא אין לו שוליים:"),
            CommentaryLine(4476, "רש\"י על מנחות, צד:, ג, ג", "<b><b></b><i></i>אלא למאן דאמר כספינה רוקדת היכי יתבי קנים</b> - והלא ראשן חדים ואין יכול לישב שם אלא קנה אחד באמצעיתו:"),
            CommentaryLine(4480, "רש\"י על מנחות, צד:, ד, ג", "<b><b></b><i></i>אלא למאן דאמר כמין ספינה רוקדת</b> - עשויין הדפנות בשיפוע היכי סמכי סניפין ללחם והלא אין הסניפין נוגעין אלא מעט בראשו של לחם ואין יכול לסמוך שאר דופנותיו שלא ישבר:"),
            CommentaryLine(4486, "רש\"י על מנחות, צד:, ו, ב", "<b><b></b><i></i>אלא למ\"ד כמין תיבה פרוצה</b> - והוו הדפנות שוות וזקופות תו לא מצו סניפין למיתב על השלחן:"),
        )
        assertEquals(
            listOf(Match(3739, RASHI, 4472), Match(3742, RASHI, 4480)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aCommentALetterApartNeedsMoreThanOnePairToTakeAMatch() {
        // קרן אורה על נזיר 287: `תוס' בד"ה נטמא בימי כו' אמר הריני נזיר מאה יום והתחיל כו' כצ"ל` corrects
        // Tosafot 261, `נטמא בימי צרעתו`; 263, `נטמא ביום גידול שיער`, shares only `יום והתחיל`.
        val book = listOf(
            BookLine(277, "<h3>דף יד:</h3>"),
            BookLine(287, "<b>תוס'</b> בד\"ה נטמא בימי כו' אמר הריני נזיר מאה יום והתחיל כו' כצ\"ל."),
        )
        val tosafot = listOf(
            CommentaryLine(261, "תוספות על נזיר, יד:, א, א", "<b><b></b><i></i>נטמא בימי צרעתו</b> - אמר הריני נזיר מהיום והתחיל למנות נזירות [שימי] חלוטו אינו עולה לנזירות וגם אינו סותר כדלקמן בפרק מי שאמר (דף יז:) ונטמא במת בימי חלוטו לר\"ל אינו סותר הימים הראשונים שמנה לנזירותו קודם ימי צרעתו וכשיטהר מצרעתו יגלח ויביא קרבנות מצורע ויחזור וישלים מנין נזירות כמו שפסק ור' יוחנן אומר סותר דהא בנזירות קאי ועדיין לא מנה המאה ולכשיטהר מצרעתו צריך למנות כל ימי נזירותו:"),
            CommentaryLine(262, "תוספות על נזיר, יד:, ג, א", "<b><b></b><i></i>וצריכא</b> - לאשמועינן פלוגתייהו בבנו ובצרעתו:"),
            CommentaryLine(263, "תוספות על נזיר, יד:, ה, א", "<b><b></b><i></i>נטמא ביום גידול שיער</b> - פי' אמר הריני נזיר שלשים יום וכשמנה כ' מנזירותו גילחוהו ליסטים על כרחו דהשתא לא יוכל לגלח ביום שלשים לנזירות ולהביא קרבנותיו עד אחר שלשים יום מיום שגילחוהו הליסטים דאין גידול פחות משלשים יום והתחיל הל' וכשמנה עשרה סיים נזירותו שהרי תחילה מנה עשרים טרם שגילחוהו הליסטים ואלו העשרים יום האחרונים אינם רק לגדל שיער שיוכל לגלח אחר נזירותו ולהביא קרבנותיו ובהם נטמא והאי דנקט ביום גידול שיער ולא נקט בימי כדנקט לעיל בימי צרעתו לפי [שאי] אפשר שלא יהו נמשכים ימי:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(287, TOSAFOT, 261)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aQuoteOpeningWithTheNamedCommentKeepsItAgainstOneSpelledOtherwise() {
        // צאן קדשים על מנחות 3418: `רש"י ד"ה ופטר חמור כו' טומאת נבילת ל"א …` ends Rashi 4816 and moves the `ל"א`
        // of 4817 (`פטר חמור - …`) into it: it stays on 4816.
        val book = listOf(
            BookLine(3416, "<h2>דף קא:</h2>"),
            BookLine(3418, "<b>רש\"י</b> ד\"ה ופטר חמור כו' טומאת נבילת ל\"א אפילו הי' נבילה מטמא טומאת אוכלין וכגון דאיכא פחות מכזית דלא חזי לטומאת נבילות ומצטרף לפחות מכביצה אוכלין להשלימו לכביצה הס\"ד וכצ\"ל. ואח\"כ ד\"ה כולן אין מטמאין הואיל ואסורין בהנאה ופטר חמור אסור בהנאה כו' בבכורה הוא הס\"ד וכצ\"ל. וכן מצאתי גירס' זו ברש\"י במס' בכורות ד\"ט ע\"ב:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(4815, "רש\"י על מנחות, קא:, א, ג", "<b><b></b><i></i>וצפורי מצורע</b> - ששחטן:"),
            CommentaryLine(4816, "רש\"י על מנחות, קא:, א, ד", "<b><b></b><i></i>ופטר חמור</b> - ששחטו לעובד כוכבים ולא בא עדיין לטומאת נבילות כגון בעודו מפרכס דאמרינן בהעור והרוטב (חולין דף קיז:) השוחט בהמה טמאה לעובד כוכבים ומפרכסת מטמאה טומאת אוכלין אבל לא טומאת נבילות:"),
            CommentaryLine(4817, "רש\"י על מנחות, קא:, א, ה", "<b><b></b><i></i>פטר חמור</b> - אסור בהנאה כל זמן שלא נפדה דקדוש בבכורה הוא ל\"א ואפי' היו נבילות מטמא טומאת אוכלין וכגון דאיכא פחות מכזית דלא חזי לטומאת נבילות מצטרף לפחות מכביצה אוכלין להשלימו לכביצה:"),
            CommentaryLine(4818, "רש\"י על מנחות, קא:, א, ו", "<b><b></b><i></i>בשר בחלב</b> - איכא תנא דאסר ליה בהנאה בפרק כל הבשר (חולין דף קיד:):"),
        )
        assertEquals(
            listOf(Match(3418, RASHI, 4816)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun hisOwnDiscussionIsNoEvidenceForACommentSpelledOtherwise() {
        // תפארת יעקב על גיטין 2329: `בד"ה אין נפרעין מנכסי יתומים, בבע"ח ניחא …` is Tosafot 640; what he says
        // after `עד סוף הדיבור` of `הדיבור שלפני זה` (639, `אין נפרעין מנכסים משועבדין`) does not move it. (Tosafot heading added.)
        val book = listOf(
            BookLine(2306, "<h2>דף מח:</h2>"),
            BookLine(2328, "<h3>תוספות</h3>"),
            BookLine(2329, "<b>בד\"ה</b> אין נפרעין מנכסי יתומים, בבע\"ח ניחא לא חיישינן . לנ\"ד וכו' עד סוף הדיבור. צ\"ע דהא בדיבור שלפני זה קשיא להו מאי מפני תיקון העולם הא אפילו למאן דאמר שיעבודא לאו דאורייתא בע\"ח בזיבורית מדאורייתא והוי ניחא להו דמ\"מ אי לאו ת\"ה הי' גובה משעבדי בינונית משום נ\"ד קמש\"ל ת\"ה, והשתא כיון דביתמי ליכא נ\"ד מאי מפני ת\"ה הא מדאורייתא לא גבי רק זיבורית וכמו כן קשה לקמן דבעי אי יתומים אפי' גדולים דלאו תקנתא דעביד רבנן ליתמי רק דליכא נ\"ד, א\"כ מאי מפני ת\"ה כיון דליכא נ\"ד, וצריך לומר דאף דת\"ה דמתניתין ודאי אכלהו קאי היינו בעיקר דין הגבי' זיבורית ובינונית ועידית, אבל הך דאין נפרעין שפיר מצי קאי מדינא דקאמר דת\"ה לא הוי רק מיני' אבל ביתמי לא וכן בלקוחות היכא דאיכא בנ\"ח, וגדולה מזו פירשו לעיל פרק השולח גבי מוציא משום נדר דקתני בהדיא מפני ת\"ה דהכוונה אין בזו מת\"ה וכ\"ש דיש לפרש כן כאן, ולפי זה גם בקושית התוס' בדיבור לפני זה יש לומר כן, גם עיקר קושיתם לא הבנתי מאחר דהסכימו רוב המפורשים דהך דאינו גובה מיתמי בניזקין רק זיבורית היינו בקטנים דוקא ולא בגדולים א\"כ מאי קושיא כמו דהי' כח בחכמים להעדיף כח הניזק לגבות עידית דמזיק אף דמדאורייתא אין לו רק זבורית דמזיק כשהם כעידית דניזק והפקיעו דין המזיק להוציא ממנו עידית כ\"ש שהי' כח בידם לגרוע כח הניזק משום תקנתא דיתומים קטנים להפקיע דינו מעידית לזיבורית:"),
        )
        val tosafot = listOf(
            CommentaryLine(638, "תוספות על גיטין, מח:, ו, ב", "<b><b></b><i></i>וכתובת אשה בזיבורית</b> - בגמ' מפרש טעמא משום דיותר ממה שהאיש רוצה לישא האשה רוצה להנשא וקשה דלמאן דאמר כתובה דאורייתא דיליף לה בפ' קמא דכתובות (דף י.) מכמוהר הבתולות שיהא זה כמוהר הבתולות ומוהר הבתולות כזה מדאורייתא דינה בעידית ואמאי הפקיעו חכמים דינה מהאי טעמא ור\"מ נמי דאמר דינה בבינונית קסבר כתובה דאורייתא בפ' אע\"פ (כתובות דף נו.) וי\"ל דטעמא דהפקיעו חכמים דינה כדאמר בגמ' (לקמן מט.) גבי בעל חוב שלא יראה אדם לחבירו שדה נאה ויאמר אקפוץ ואלוונו הכי נמי חשו חכמים באשה שמא תקניטנו כדי שיגרשנה ותגבה כתובה וטעמא דיותר משהאיש רוצה לישא אשה רוצה להנשא לא הוי אלא משום דלא תימא כמו שבעל חוב בבינונית משום נעילת דלת אשה נמי משום חינא תהא בבינונית:"),
            CommentaryLine(639, "תוספות על גיטין, מח:, ז, א", "<b><b></b><i></i>אין נפרעין מנכסים משועבדין כו'</b> - ואע\"ג דלמאן דאמר שעבודא לאו דאורייתא מדאורייתא נמי בלא תיקון העולם לא גבי ממשעבדי ואפילו למ\"ד שעבודא דאורייתא מכל מקום בע\"ח דינו בזיבורית מן התורה מ\"מ אי לאו משום תיקון העולם היה גובה אפילו ממשעבדי בבינונית משום נעילת דלת להכי קאמר שפיר משום תיקון העולם:"),
            CommentaryLine(640, "תוספות על גיטין, מח:, ח, א", "<b><b></b><i></i>אין נפרעין מנכסי יתומים כו'</b> - בבעל חוב ניחא דלא חיישינן לנעילת דלת כדאמרינן בגמרא (לקמן דף נ.) דלא מסיק מלוה אדעתיה דמית לוה אבל ניזקין דדינן מדאורייתא בעידית איך הפקיעו חכמים דינן משום יתומים ובגמרא אמר דמיתמי בזיבורית אפילו הן ניזקין ולרבא ניחא דמוקי לה כגון שהיתה עידית דניזק כזיבורית דמזיק כו' ולאביי ולמר זוטרא דפליגי עליה איכא למימר דסברי שעבודא לאו דאורייתא אי נמי לא פלוג רבנן בין בעל חוב לנזקין:"),
            CommentaryLine(641, "תוספות על גיטין, מח:, יג, א", "<b><b></b><i></i>אמר אביי לא צריכא אלא לר' ישמעאל דאמר מדאורייתא בדניזק כו'</b> - הקשה ר\"ת דהכא משמע לאביי דפליגי ר' ישמעאל ור' עקיבא אי שיימינן בדניזק או בדמזיק וכן תנא בהדיא לקמן ובפ' הכונס (ב\"ק דף נט.) מוקי אביי פלוגתייהו בנידון במשוייר שבו ונראה לפרש דאע\"ג דפליגי אי שיימינן בדניזק או בדמזיק מ\"מ משמע ליה לאביי דבנידון במשוייר שבו נמי פליגי מדקאמר ר\"ע לא בא הכתוב משמע מתוך תשובתו שכך ר\"ל לא בא הכתוב להחמיר על המזיק כמו שאמרת אלא לענין עידית לבד בא הכתוב ואי לא פליגי בנידון במשוייר שבו אלא בעידית לחודיה לא היה מחמיר ר' ישמעאל על המזיק בשום דבר טפי מר' עקיבא אלא אדרבה ר\"ע דאמר בדמזיק שיימינן מחמיר טפי כמו שאפרש בסמוך ולהכי טעי טפי במילתיה דר' ישמעאל מדברי רבי עקיבא דקאמר ולר' ישמעאל אכל:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(2329, TOSAFOT, 640)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aDibburQuotedInAnotherCommentsBodyIsPlacedThere() {
        // צאן קדשים על מנחות 1772-1774: `רש"י ד"ה סימנא בעלמא כו' דביום חינוך הוו בה ששה מבוקרים` is Rashi 2313,
        // `ה"ג תנא בעלמא קאי - סימנא בעלמא נקט … כגון דביום חינוך הוו בה (י"ב) ששה מבוקרים`, not `סימנא בעלמא - שלא
        // תטעה בגירסא` (2315); its בא"ד paragraphs follow it.
        val book = listOf(
            BookLine(1771, "<h2>דף נ.</h2>"),
            BookLine(1772, "<b>רש\"י</b> ד\"ה סימנא בעלמא כו' דביום חינוך הוו בה ששה מבוקרים כו' כצ\"ל. פי' מלבד השנים שהי' צריך ביום החינוך דהוו שמונה וכפרש\"י במס' עירובין די\"ג ע\"ב:"),
            BookLine(1773, "<b>בא\"ד</b> נשארו שם שנים מן הראשוני' כו' כצ\"ל:"),
            BookLine(1774, "<b>בא\"ד</b> בראשון יהיו ראוין לחמשה ושנים של שני יהין ראוין לששה ושנים של שלישי יהיו ראוין לשבעה וכן כולם כו' כצ\"ל:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(2313, "רש\"י על מנחות, נ., א, א", "<b><b></b><i></i>ה\"ג תנא בעלמא קאי</b> - סימנא בעלמא נקט כלומר האי דנקט ששה לאו לשבת וב' ימים דוקא קאמר אלא אפי' כל ימות החול בע' בלשכה ו' טלאים כולן מבוקרין ד' ימים קודם שחיטה לבד יום השחיטה שהיו שם בכל יום ששה ראויין ליטול איזו שנים מהן שירצה כגון דביום חינוך הוו בה (י\"ב) ששה מבוקרים ד' ימים קודם ונטלו ב' ביום ראשון ובקרו שנים והכניסן תחתיהן ליום ב' נטלו ב' מן הראשונים ובקרו ב' מן השוק ונתנו שנים תחתיהן לשלישי נטלו ב' מן הראשונים ובקרו שנים תחתיהם אחרים והכניסו תחתיהן נשארו שם ששה מן הראשונים ליום רביעי יטלו עוד ב' מן הראשונים והשנים שנתבקרו בראשון יהיו ראויין שנים של ראשון ושנים של שני ושנים של שלישי וכן כולם לעולם יהיו שם ששה ראויין לישחט ולא פי' טעם הדבר ולי נראה דקבעו חכמים מנין קבוע לדבר דאי מתרמין (לא) משכחי טלאים מבוקרין זה ד' ימים:"),
            CommentaryLine(2314, "רש\"י על מנחות, נ., א, ב", "<b><b></b><i></i>כדי לשבת ולב' ימים</b> - משמע סימן כלומר שראוי לג' ימים:"),
            CommentaryLine(2315, "רש\"י על מנחות, נ., א, ג", "<b><b></b><i></i>סימנא בעלמא</b> - שלא תטעה בגירסא אם ו' או ה' או ד':"),
            CommentaryLine(2316, "רש\"י על מנחות, נ., ב, א", "<b><b></b><i></i>ולא תני לשבת ולב' ימים טובים</b> - דליהוי משמע לצורך שבת וב' ימים טובים של ר\"ה:"),
        )
        assertEquals(
            listOf(Match(1772, RASHI, 2313), Match(1773, RASHI, 2313), Match(1774, RASHI, 2313)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
    }

    @Test
    fun aTosafotOnTheAmudBeforeHoldingTheQuoteIsTheOneMeant() {
        // ברכת הזבח על זבחים 3650, under `דף צ:`: `תוס' ד"ה חטאת העוף כו' הא לא משמע מבנין אב כו' לכל החטאת הס"ד` is
        // Tosafot צ. `חטאת העוף לעולת בהמה` (984), not צ: `חטאת העוף ועולת בהמה` (988).
        val book = listOf(
            BookLine(3627, "<h2>דף צ:</h2>"),
            BookLine(3650, "<b>תוס'</b> ד\"ה חטאת העוף כו' הא לא משמע מבנין אב כו' לכל החטאת הס\"ד:"),
        )
        val tosafot = listOf(
            CommentaryLine(983, "תוספות על זבחים, צ., טו, א", "<b><b></b><i></i>חטאת בהמה קודמת לעולת בהמה</b> - וא\"ת הא תנא ליה רישא דם חטאת קודם לדם עולה וי\"ל דאיצטריך לאשמועי' אפי' בעולה הבאה לשם חטאת כדקתני וכן בהקדישה:"),
            CommentaryLine(984, "תוספות על זבחים, צ., טו, ב", "<b><b></b><i></i>חטאת העוף לעולת בהמה מזה בנה אב</b> - והא דאמרי' בפ' תמיד נשחט (פסחים נט.) זה בנה אב לכל החטאות שיקדמו לעולות וקיימא לן דאפילו חטאת העוף לעולת בהמה קשה קצת הלשון דמאי קאמר וקיימא לן כו' הא לא משמע מבנין אב טפי אלא הך מילתא לחודה ועוד קשה הא דקאמר לכל החטאות:"),
            CommentaryLine(987, "תוספות על זבחים, צ:, א, א", "<b><b></b><i></i>מאי לאו דחג</b> - תימה מאי קשיא דלמא לא מיירי בדם אלא באברי עולה דקודמין לאימורי חטאת כדתנן:"),
            CommentaryLine(988, "תוספות על זבחים, צ:, ח, א", "<b><b></b><i></i>חטאת העוף ועולת בהמה ומעשר איזה מהן קודם</b> - וכעין בעיא זו איכא למיבעי אבדתו ואבדת חבירו וכיבוד אב ואם למ\"ד משל בן בפ\"ק דקדושין (דף לב.) איזה מהן קודם תקדום אבדתו איכא כיבוד אב ואם [דקודם] למ\"ד דמשל בן תקדום אב ואם איכא אבדת חבירו דאמר באלו מציאות (ב\"מ דף לב.) אפילו אמר ליה אביו אל תחזיר לא ישמע לו כו' תקדום אבידת חבירו איכא אבידתו דקודמת לאבידת חבירו:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(
            listOf(Match(3650, TOSAFOT, 984)),
            DibburHamatchilLinks.align(book, tosafot, rashi),
        )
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
