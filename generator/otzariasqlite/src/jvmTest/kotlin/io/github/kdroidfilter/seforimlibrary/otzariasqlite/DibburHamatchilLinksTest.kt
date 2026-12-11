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
        // in both, the two words open two comments and the paragraph is left unlinked.
        val book = listOf(
            BookLine(500, "<h2>דף ז.</h2>"),
            BookLine(536, "רש\"י בד\"ה אמר הריני וכו' מכאן ועד סוף העולם וה\"ה כי אמר גדולה משמע דאמר אריכא לי הדא מילתיה בגדולה. ובד\"ה והתניא דמסייעא וכו' כל ימי חייו ה\"ז נזיר עולם דלית ביה קיצותא אבל אמר הריני נזיר אפי' ק' שנה או אפי' אלף שנים דהוי כל ימיו לא הוי נזיר עולם וכו'. ובד\"ה אלא נזיר וכו' בתגלחת כל ימיו משום דק' שנים או אלף שנים אית בה קיצותא אבל היכא וכו'. ובד\"ה דקי\"ל וכו' אחר היום דהא דכתיב ויהי ערב ויהי בקר יום א' דהיום הולך אחר הלילה ולעולם וכו'. ובד\"ה רבה וכו' טעמא מאי אמר הכי משמע כמ\"ד וכו' דהא דקאמר אחת דהריני נזיר אחת אסיפא נמי קאי דהכי משמע אם אמר הריני נזיר אחת מכאן וע\"ס העולם דמשמע וכו'. ובד\"ה אמר הריני וכו' חיילא עליה נזירות ראשונה כי הדר ואמר יום א' משמע דאמר ועד יום א' וחלה עליה נזירות דהאומר הריני נזיר יום א' ה\"ז נזיר ל' יום או שאמר הריני נזיר ושעה אחת ה\"ז נזיר שתים דמשמע דאמר ועוד שעה אחת וחל עליו נזירות שעה דהאומר הריני נזיר שעה אחת ה\"ז נזיר ל' או שאמר הריני נזיר ומחצה הוי נזיר שתים דמשמע ועוד ומחצה וכו' אבל אמר הריני נזיר ל\"א או ל\"ב כיון דפירש אינו נזיר שתים אלא כמנין הימים שפירש. רש\"י כ\"י."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(169, "רש\"י על נזיר, ז., ב, א", "<b><b></b><i></i>מתני אמר הריני נזיר אחת קטנה</b> - לא תהא פחותה משלשי' יום ואפילו אמר הריני נזיר יום אחד הרי זה נזיר ל' יום לפי שאין נזירות פחותה משלשים או שאמר הריני נזיר אחת גדולה אפילו אמר שתהא גדולה מכאן ועד סוף העולם הרי זה אינו נזיר אלא שלשים יום כדאמר בגמ' דאי אמר הכי משמע דאמר אריכא עליה הדא נזירות דשלשים כמכאן עד סוף העולם:"),
            CommentaryLine(183, "רש\"י על נזיר, ז., יג, א", "<b><b></b><i></i>מתני' אמר הריני נזיר ויום אחד</b> - נזיר שתי נזירות דכיון דאמר הריני נזיר חיילא עליה נזירות ראשונה וכי הדר ואמר יום אחד או שעה אחת או אחת ומחצה שבנזירות חיילא עליה נזירות שניה וחייב שתים דקאמר ועוד מחצה דכי אמר הריני נזיר אחת חל עליו נזירות אחת וכי חזר ואמר ומחצה חל עליו נזירות שניה אבל אם אמר הריני נזיר שלשים ואחד או שלשים ושתים כיון שפירש אינו נזיר שתים אלא כמנין הימים שקבל עליו:"),
        )
        assertTrue(DibburHamatchilLinks.align(book, tosafot, rashi).isEmpty())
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
