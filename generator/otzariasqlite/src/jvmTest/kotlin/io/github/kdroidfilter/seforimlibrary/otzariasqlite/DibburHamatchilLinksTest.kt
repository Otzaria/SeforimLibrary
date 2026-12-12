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
    fun aCorrectionQuotingACommentALetterApartShortOfProofIsNotLinkedToTheOneNamed() {
        // צאן קדשים על זבחים 1152: `רש"י ד"ה יחזור הכשר כו' ובפרק ראשון שנינו כו' כצ"ל. פי' למ"ד הולכה שלא ברגל …`
        // quotes Rashi 1538, `יחזיר לכשר - … ובפרק [ראשון] (דף יד:) שנינן לה … הולכה שלא ברגל`, not 1540,
        // `יחזור הכשר ויקבל - … פסול עושה שיריים`; one quoted pair is too little to move it to 1538.
        val book = listOf(
            BookLine(1150, "<h2>דף לב.</h2>"),
            BookLine(1152, "<b>רש\"י</b> ד\"ה יחזור הכשר כו' ובפרק ראשון שנינו כו' כצ\"ל. פי' למ\"ד הולכה שלא ברגל לאו שמה הולכה הגירס' יחזור לכשר:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(1534, null, "<h2>דף לב.</h2>"),
            CommentaryLine(1535, "רש\"י על זבחים, לב., א, א", "<b><b></b><i></i>וכולן</b> - הפסולין:"),
            CommentaryLine(1536, "רש\"י על זבחים, לב., א, ב", "<b><b></b><i></i>שקיבלו הדם</b> - על מנת לאכול ולהקטיר חוץ לזמנו או חוץ למקומו:"),
            CommentaryLine(1537, "רש\"י על זבחים, לב., א, ג", "<b><b></b><i></i>אם יש דם הנפש</b> - עוד בבהמה יחזור הכשר ויקבל ויזרוק הכשר שאין מחשבתן של אלו פוסלתן בקבלה לפי שאין ראויין לה ואין מחשבה פוסלת אלא במי שראוי לעבודה דכתיב המקריב אותו לא יחשב (ויקרא ז׳:י״ח) בראוי להקרבה הכתוב מדבר:"),
            CommentaryLine(1538, "רש\"י על זבחים, לב., ב, א", "<b><b></b><i></i>יחזיר לכשר</b> - דלא מיפסיל בהכי ובפרק [ראשון] (דף יד:) שנינן לה למאן דאית ליה הולכה שלא ברגל שמה הולכה למר כדאית ליה ולאידך כדאית ליה:"),
            CommentaryLine(1539, "רש\"י על זבחים, לב., ג, א", "<b><b></b><i></i>נתנו</b> - הפסול על גבי הכבש או שלא כנגד היסוד כו':"),
            CommentaryLine(1540, "רש\"י על זבחים, לב., ג, ב", "<b><b></b><i></i>יחזור הכשר ויקבל</b> - אי סבירא לן דפסול עושה שיריים אשמעינן האי תנא דשלא במקומו לאו כמקומו דמי לפיכך לא עשאן שיריים ואי סבירא ליה דשלא במקומו כמקומו דמי והויא לה זריקה גמורה באדם פסול אשמעינן דאין פסול עושה שיריים:"),
            CommentaryLine(1541, "רש\"י על זבחים, לב., ה, א", "<b><b></b><i></i>גמ' ה\"ג ורמינהו ושחט שחיטה בזר כשרה</b> - מדלא כתיב ושחט הכהן:"),
            CommentaryLine(1542, "רש\"י על זבחים, לב., ו, א", "<b><b></b><i></i>וכי מאין באת</b> - לומר שצריכה כהונה והלא לא נאמר בה כהן:"),
        )
        assertEquals(
            emptyList(),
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
    fun aQuoteAnotherRashiOfTheAmudHoldsMovesTheLinkPastTheNeighbour() {
        // בית אהרן על גיטין 425: "לשום עבד ישתעבד לרבו ראשון דשני לא קנה דמידע ידע" opens Rashi 1706 with two
        // words, and 1706 has "לרבו ראשון"; the quote is Rashi 1708, `ישתעבד לרבו ראשון`, two lines on.
        val book = listOf(
            BookLine(414, "<h2>דף לז:</h2>"),
            BookLine(425, "<b>ברש\"י</b> ד\"ה לשום עבד ישתעבד לרבו ראשון דשני לא קנה דמידע ידע וכו' ולכאורה הלשון דמידע ידע תמוה טובא, דמה לנו לידיעתו, ותיפוק ליה דאפילו אי לא ידע, דסבור דלאחר יאוש הוא, אפ\"ה לא קנה כיון דקושטא דמילתא לפני יאוש הוא, ושוב ראיתי שהפנ\"י עמד בזה, ונראה עפ\"י מ\"ש האחרונים דרבו ראשון אין צריך גם להחזיר לו דמי הפדיון כיון דלפני יאוש הוא, ולא נתייאש הימנו וסבור היה להוציאו מיד השבאי א\"כ אין צריך להחזיר הדמים. ועמ\"ש בס' גרש ירחים מזה, ואמנם נהי דמצד הדין אין צריך להחזיר הדמים, אבל אמאי אין מחזיר מפני התקנה, כמו שצריך להחזיר ללוקח מן הגנב. ואף שכתב הרשד\"ם דבעבדים לא עשו תקנת השוק. אכן בש\"ך חו\"מ (סי' שנ\"ו) דחה זה, וזה רצה רש\"י ליישב, דודאי היכי דהפודה לא ידע שלפני יאוש הוא איה\"נ שרבו הראשון צריך להחזיר מיהא הדמים ורק הכא מיירי שידע דלפני יאוש הוא, וסבורים היו הבעלים להוציא מיד השבאי בחנם, א\"כ מי ביקש זאת ממנו לשלם לו דמים, ומשו\"ה איבד זה גם את מעותיו שהוציא:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(1702, "רש\"י על גיטין, לז:, ט, א", "<b><b></b><i></i>מתני' עבד</b> - כנעני:"),
            CommentaryLine(1703, "רש\"י על גיטין, לז:, ט, ב", "<b><b></b><i></i>שנשבה ופדאוהו</b> - ישראלים אחרים:"),
            CommentaryLine(1704, "רש\"י על גיטין, לז:, ט, ג", "<b><b></b><i></i>ישתעבד</b> - בגמ' מפרש:"),
            CommentaryLine(1705, "רש\"י על גיטין, לז:, י, א", "<b><b></b><i></i>גמ' אי לפני יאוש</b> - של בעלים הראשונים פדאוהו מן העובד כוכבים:"),
            CommentaryLine(1706, "רש\"י על גיטין, לז:, י, ב", "<b><b></b><i></i>לשום עבד אמאי ישתעבד</b> - וקס\"ד לרבו ראשון ואמאי הרי נתייאש:"),
            CommentaryLine(1707, "רש\"י על גיטין, לז:, יא, א", "<b><b></b><i></i>ולשום עבד</b> - על מנת להחזירו לרבו ראשון או אפי' על מנת להשתעבד בו:"),
            CommentaryLine(1708, "רש\"י על גיטין, לז:, יא, ב", "<b><b></b><i></i>ישתעבד לרבו ראשון</b> - דשני לא קנה דמידע ידע דלא פקע שם מריה מיניה לפני יאוש והרי הוא כגוזלו ממנו:"),
            CommentaryLine(1709, "רש\"י על גיטין, לז:, יב, א", "<b><b></b><i></i>כך מצוה לפדות את העבדים</b> - וליכא למיחש למימנעי ולא פרקי:"),
            CommentaryLine(1710, "רש\"י על גיטין, לז:, יג, א", "<b><b></b><i></i>לרבו שני</b> - ולקמן פריך ממאן קנייה:"),
            CommentaryLine(1711, "רש\"י על גיטין, לז:, יד, א", "<b><b></b><i></i>בין כך ובין כך ישתעבד</b> - לרבו ראשון כדחזקיה:"),
        )
        assertEquals(listOf(Match(425, RASHI, 1708)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun wordsShortenedAlikeDoNotKeepACommentTheQuoteRefutes() {
        // איזהו מקומן על שבת 9923: `דרוק לאו בר אכילה הוא אלא בליעה` is Rashi 3793, `ואביי`; 3792 has `לא`
        // and `הא` only once `לאו` and `הוא` are written defectively.
        val book = listOf(
            BookLine(9884, "<h3>דף עג.</h3>"),
            BookLine(9922, "<h4>רש\"י</h4>"),
            BookLine(9923, "<b><big>ד\"ה</big> דסבור שומן - דרוק לאו בר אכילה הוא אלא בליעה -</b> עי' בדברינו בגמ' ד\"ה ואביי, אות א'."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(3792, "רש\"י על שבת, עג., א, א", "<b><b></b><i></i>דסבור שומן הוא ואכלו</b> - והיינו דשגג דסבור שומן הוא ולא נתכוין לאכול חלב וחייב ואף על פי דמתעסק הוא לרבא דהא לא מתכוין לאכילת איסור חייב דאמר שמואל בכריתות (פ\"ד דף יט:) בחלבי' ועריות מתעסק חייב שכן נהנה אבל בשבת פטור דלא נהנה והיינו סייעתא לדידיה דאמר נתכוין לחתוך את התלוש וחתך את המחובר פטור:"),
            CommentaryLine(3793, "רש\"י על שבת, עג., א, ב", "<b><b></b><i></i>ואביי</b> - אמר לך לעולם כי האי גוונא אף בשבת חייב דלאו מתעסק הוא והיכי דמי מתעסק דשאר מצות חייב קסבר רוק הוא שהיה חלב נימוח ובלעו דלא איכוין לאכילה דרוק לאו בר אכילה הוא אלא בליעה דכתיב (איוב ז׳:י״ט) עד בלעי רוקי ועלתה בידו אכילה דהא לא איכוין לאכילה ודכוותייהו דשבת דפטור נתכוין להגביה ועלתה בידו חתיכה:"),
            CommentaryLine(3794, "רש\"י על שבת, עג., ב, א", "<b><b></b><i></i>דהא לא איכוין לזריקה דאיסור</b> - ויהא שוגג בשבת או במלאכה אבל זה אינו שוגג לא בשבת ולא במלאכות אלא מתעסק בדבר אחד של היתר ועלתה בידו איסור:"),
            CommentaryLine(3795, "רש\"י על שבת, עג., ג, א", "<b><b></b><i></i>וצריכא</b> - לאיפלוגי בכולהו אף על גב דדמי להדדי:"),
        )
        assertEquals(listOf(Match(9923, RASHI, 3793)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aQuoteTheAmudRefutesWithoutOneCommentToMoveToIsNotLinked() {
        // ברכת הזבח על מנחות 2032: `ד"ה מתיב ר' זירא כו' ל"א פי' הקונטרס כו' ומיהו קשיא הכא אמאי לא מייתי
        // מתני'` names Tosafot 608, but quotes 610 after words he does not quote from it: not linked.
        val book = listOf(
            BookLine(2028, "<h2>דף מט.</h2>"),
            BookLine(2031, "<b>תוספות</b> ד\"ה עקירה בטעות כו' הא דתני' בתוספת' בפ\"ק כו' לצבור לשם אילים אילים של צבור כו' הוי עקירה ושמא משום שלמים קאמר כו' (כצ\"ל נ\"ל) ור\"ל עלו לשם כבשי שלמי נדבה ולא משום כבשי עצרת ק\"ל נ\"ל:"),
            BookLine(2032, "<b>ד\"ה</b> מתיב ר' זירא כו' ל\"א פי' הקונטרס כו' ומיהו קשיא הכא אמאי לא מייתי מתני' כו' (ר\"פ כל התדיר דלעיל) דהתם נמי איירי דאית לי' כו' דתנן התם"),
        )
        val tosafot = listOf(
            CommentaryLine(606, "תוספות על מנחות, מט., ד, א", "<b><b></b><i></i>עקירה בטעות הויא עקירה</b> – צ\"ע הא דתניא בתוספתא בפרק קמא דזבחים כבשי ציבור ששחטן לשם כבשים ונמצאו אילים עלו לציבור לשם אילים אילים של ציבור ששחטן לשם אילים ונמצאו כבשים עלו לשם כבשים אלמא עקירה בטעות לא הויא עקירה ושמא משום שלמי נדבה קאמר ותנא הוא דלא מפרש:"),
            CommentaryLine(607, "תוספות על מנחות, מט., ו, א", "<b><b></b><i></i>וקא מפרש בה לשלמים</b> – כלומר לאוכלן שני ימים וכפירוש הקונטרס:"),
            CommentaryLine(608, "תוספות על מנחות, מט., ט, א", "<b><b></b><i></i>מתיב ר' זירא ר' שמעון אומר</b> – נראה דר' זירא לית ליה לא כרבה ולא כרב אשי דריש מכילתין (דף ב.) אלא טעמא דנפשיה קאמר כדמשמע ולא מסיק אדעתא קושיא דר\"ש אדר\"ש וצריך עיון:"),
            CommentaryLine(609, "תוספות על מנחות, מט., כא, א", "<b><b></b><i></i>תדיר ומקודש</b> – לשון א' פירש הקונט' ביום קדוש וכן משמע בסוף כל התדיר (זבחים דף צא.) אטו שבת למוסף אהני לתמיד לא אהני וקצת קשה דהתם לא מייתי הא והכא לא מייתי ההיא דהתם ולשון אחר פירש בקונטר' אותו שזמנו עכשיו מיקרי מקודש והא דנקט תמידין דלמחר ומוספין דהאידנא דמשמע דתמיד של בין הערבים קודם למוסף והא לא מקודש הוא התם מטעמא אחרינא דהכי קאמר רחמנא כל היכא דאיכא אחד בבוקר עשה שני בין הערבים:"),
            CommentaryLine(610, "תוספות על מנחות, מט., כד, א", "<b><b></b><i></i>תלמוד לומר וערך עליה העולה</b> – תימה דבפרק כל התדיר (זבחים דף פט.) נפקא ליה מדכתיב מלבד עולת הבוקר תעשו את אלה מכלל דתמיד קרב ברישא וי\"ל דקרא דהכא איצטריך למנחת חביתין דאע\"ג דתדיר וכן משמע בפרק אמר להם הממונה (יומא דף לד.) איברין קודמין למנחה דכתיב וערך עליה העולה ועל כרחך מנחת חביתין קאמר דמנחת נסכים נפקא לן מדכתיב עולה ומנחה כדאיתא לעיל בפירקין (דף מד:) ופר' קמא דתמיד (דף כח:) נמי אמרינן למימרא דחביתין קדמי והתניא וערך וכו' ומהכא גמרינן לכל מיני דמים דקדמי לחביתין דתנן בפ' כל התדיר (זבחים ד' פט.) העופות קודמין למנחות שהללו מיני דמים ואי לא מהכא מנא ליה הא ומיהו קשיא הכא אמאי לא מייתי מתניתין דלענין מוספין איירי דאין לומר דהכא מיירי דאית ליה ולקדם והתם איירי דלית ליה דהתם נמי איירי דאית ליה דומיא דדם חטאת קודם לדם עולה דתנן התם וי\"ל משום דלא יהא דבר קודם משמע טפי עיכובא אייתיה מיהו תימה דבהגוזל קמא (ב\"ק דף קיא.) תנן הביא אשמו עד שלא הביא גזילו לא יצא ומפרש בגמרא משום דכתיב מלבד איל הכפורים מכלל דכסף ברישא ופריך אלא מעתה מלבד עולת הבוקר הכי נמי דמוספין קרבי ברישא והתניא וערך עליה העולה והשתא ליפרוך ממתניתין דדרשא מהא איפכא דעולת הבקר קדמה ברישא לכך נראה לפרש דמהכא לא נפקא לן אלא הקטרה דכולי קרא בהקטרה איירי ומהתם נפקא לן עבודת דם דכתיב תעשו משמע עשיית הדם ופ' הגוזל [קמא] (ב\"ק קיא.) איצטריך לאיתויי האי קרא דהא לא כתיב אלא הקטרה אשה ריח ניחוח קמי תמיד ודלמא הקטרת מוסף קדמה ועשיות בתר הכי (מלבד איכתיבו) כדכתיב (במדבר כח) מלבד עולת התמיד תעשו את אלה תימה למה לי קרא דתמיד קודם למוסף תיפוק לי' דתדיר קודם דאע\"ג דקדמי בקרא אמרינן בזבחים (ד' פט.) דמוספי חודש קדמי למוספי ראש השנה אע\"ג דכתי' מלבד עולת החדש לבסוף ואי מיפסיל ביוצא ניחא ובסמוך נפקא דלא מיפסיל וי\"ל דהיא גופא שמעינן מה עולה שאין לאחר אף על גב דכתיב מלבד לבסוף והא דאמרינן בריש כל התדיר (זבחים דף פט:) יכול יהא חטאת קודמת למעשה עולה משום דכתיב ועשה את האחד חטאת ואת האחד עולה ת\"ל ופר שני בן בקר תקח לחטאת יכול תהא עולה קודמת לכל מעשיה ת\"ל ועשה וגו' הא כיצד דם חטאת קודם לדם עולה מפני שמרצים אברי עולה קודמין לחטאת מפני שכולה כליל אלמא בעי לאקדומי אפי' מהקטרה אע\"ג דכתיב ועשה דלא משמע אלא עשיית הדם לאו מילתא היא דכיון דגלי גבי תמידין הוא הדין נמי התם אי נמי מוהקריב את אשר לחטאת ראשונה הוה קא דריש דמיניה דרשינן (זבחים דף צ.) זה בנה אב כל החטאות קודמות לעולה אי נמי אי לאו קרא ה\"א מאי דבעי בהקטרה מקדים ברישא ותימה למה לי קרא דהעולה בלא האי קרא נמי תיפוק לי מיוקדם דבר שנאמר בו בבקר מדבר שלא נאמר בו אלא ביום דמשמע בעיצומו של יום דמיניה שמעינן בפרק תמיד נשחט (פסחים נח.) דמוספין קרבי עד שש והכי אמרינן פרק אמר להם הממונה (יומא דף לג:) קטורת קודם לאברים יוקדם דבר שנאמר בו בבקר בבקר לדבר שלא נאמר בו אלא בבקר וי\"ל אהא לא קשיא מידי דאי לאו העולה הוה דרשינן מלבד כדבעי למדרשי' בהגוזל קמא (ב\"ק דף קיא.) אלא אי קשיא לישתוק ממלבד ואי מיפסיל בכך נראה שפיר דמההוא לא שמעינן פסול אי נמי מיוקדם לא שמעי' אלא שמצוה להקדים אבל אם הקדים ושחט יגמור ומהכא שמעינן דלא ותימה הא דאמרינן ריש עירובין (דף ב.) שלמים ששחטן קודם פתיחת דלתות ההיכל פסולין ותיפוק לי דא\"כ אקדמינהו קודם תמיד דפשטא דמילתא משמע קודם שנפתחו באותו יום וכן נמי לקמן פרק שתי מדות (דף פט:) עולת תמיד ששחטה שלא לשמה כשרה ואמאי הא קודם תמיד איתעביד מיהו מהתם לא קשיא מידי דשחיטה לאו עבודה היא דלא הויא בכלל עשיה מיהו תימה דאמרינן פ' אמר להן הממונה (יומא דף כט.) ופרק שתי הלחם (לקמן דף ק.) לא זו בלבד אמרו אלא אפי' עולת העוף שנמלקה ומנחה שנקמצה תצא לבית השריפה ואלילה קאי ותיפוק לי' דקמי תמיד עבדינהו אבל משום קודם פתיחת דלתות ההיכל לא מיפסלי דלא כתיב בהו פתח ושמא כיון דאכתי לא מטא זמן תמיד קרא לא איירי בהכי אי נמי לא מיפסיל בשביל כך כדמסקינן הכא למצוה בעלמא וכן משמע פ' תמיד נשחט (פסחים דף נט:) דעשה דפסח ועשה דאכילת קדשים דחי לעשה דהשלמה דדרשינן עליה השלם כל הקרבנות כולם ואי הוה מיפסל לא שייך ביה דחייה ועליה השלם מהאי קרא (זיקרא ו) דוערך עליה העולה הוא דדרשינן וכיון דהתם לא מיפסל הוא הדין הכא וכן משמע נמי שלהי מי שהיה טמא (פסחים דף צח.) בכור שנתערב בפסח אם חבורת כהנים יאכלו ונתערבו מחיים קאמר מדפריך בגמ' והא אין מביאין קדשים לבית הפסול [ופי' רש\"י] והוה ליה למימר ירעו עד שיסתאבו וזמן שחיטת פסח אחר תמיד הוא ואפי' הכי לא מיפסיל הבכור וכן משמע נמי בהאשה (שם דף פח:) חמשה שנתערבו עורות פסחיהן [זה בזה] ונמצאת יבלת באחד מהן [כו'] ופטורין מלעשות (פסח ראשון ו)פסח שני ופריך טובא ונייתי פסח שני וניתני במותר פסח ודחיק טובא לשנויי והשתא אי מפסיל מאי קשיא ליה הא פסח שני זמנו נמי אחר תמיד דלא חשיב ליה בין דברים שבין פסח ראשון לפסח שני ואם כן אי שלמים הוי דמותר הפסח קרב שלמים הא מיפסלי ואין לומר דעשה דפסח דחי לעשה דהשלמה דהא לא הוי אלא ספיקא בעלמא ומיהו קשיא בהכי כיון דאיכא איסורא דאורייתא היכי מקריבין לכתחלה ואין לומר דמשום ספיקת פסח דחי ליה איסורא דאורייתא ותו דמסקינן התם דמשום סמיכה שבקינן ליה דליכא נמי אלא מצוה בעלמא וגבי בכור דוחה נמי (דבמותר הפסח איירי) לכך נראה דודאי בתמיד של שחר דכתיב תעשו הוא דמעכבי עשיות דדם אבל בתמיד של ערב לא מעכבא אלא הקטרה דכולי קרא בהקטרה איירי וכן משמע בריש תמיד נשחט (פסחים דף נט.) דמוקי לה בחטאת העוף שאין למזבח אלא דמה אי נמי בבהמה ומעלה ומלינה בראשו של מזבח ואי קרא לא איירי אלא בהקטרה ניחא דלא מעכבא אלא הקטרה דעליה השלם כל ההקטרות כולן משמע אבל אי מתעשו נפיק דמסתבר לאשוויי תמיד של שחר לתמיד של ערב מאי טעמא לא מעכבא נמי עשייה והשתא ניחא דהני איירי בשלא הקטיר התמיד דהקטרת אימורים כל הלילה כדדרשי' לעיל (דף כו:) וההוא דריש תמיד נשחט דמוקי לה בחטאת העוף לא בעי לאוקומה כי האי גוונא דאם כן מאי דחייה איכא אבל השתא איכא דחייה מדרבנן מיהא גזירה אטו הקטרה מיהו בשמעתין מוכח דלא הוי אלא למצוה ותימה דבפ' אלו דברים (פסחים עג:) אמרינן שחטו ונודע שמשכו ידיהם קודם או שנטמאו ישרף מיד ופריך ואי אמרת לא בעי עקירה פסולו מחמת מאי הוי ששחטו אחר תמיד של בין הערבים אלמא בהכי מיפסיל וי\"ל דהאי דנשרף לפי שלכתחילה אסור להקטירו וממילא יפסל והא דאין מעלה ומלינה דקסבר לינה מועלת בראשו של מזבח ואע\"ג דהקטרת אימורים לא מעכב כי אבדו כשר באכילה הני מילי כי איחזו להקטרה אבל הכא הא לא איחזו אי נמי מדרבנן אסור ליזרק ולפירוש זה לא קשיא מידי מה שמביא ריב\"א דתניא בתוספתא דפסחים כל הקדשים שהקריבן קודם תמיד של שחר או שעיכבן אחר תמיד הערב פסולין והשתא אי אמרת דמדרבנן פסילי שלא ליזרק ניחא מיהו הקריבו משמע שהקריב כולו ואדרבה אי בשחטן איירי קשיא קודם תמיד של שחר אפי' אסרינן ליזרק אמאי פסלינן ליה הלא יזרוק היטב אחר התמיד לכך נראה דמדרבנן מיפסיל אפילו הקטיר ועשה הכל ולא העמידו דבריהם היכא דלא אפשר:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(emptyList<Match>(), DibburHamatchilLinks.align(book, tosafot, rashi).filter { it.bookLineIndex == 2032 })
    }

    @Test
    fun aQuoteTheFirstTosafotOfTheNextAmudHoldsMovesThere() {
        // ברכת הזבח על מעילה 253 (under `דף ח:`): `ד"ה אלא מעתה כו' וא"כ דקרא יתירא הוא לא אית לן` is
        // Tosafot 117, `והא תניא מסלתה`, the first on ט., not 115, `אלא מעתה`.
        val book = listOf(
            BookLine(235, "<h2>דף ח:</h2>"),
            BookLine(248, "<b>תוספות</b> ד\"ה תחילה כו' ושלישי רביעי. הס\"ד:"),
            BookLine(253, "<b>ד\"ה</b> אלא מעתה כו' וא\"כ דקרא יתירא הוא לא אית לן (כצ\"ל או דצ\"ל לית לן נ\"ל) כו' כלומר שיהא מיצוי מעכב. הס\"ד:"),
        )
        val tosafot = listOf(
            CommentaryLine(113, "תוספות על מעילה, ח:, י, א", "<b><b></b><i></i>כדתניא דבי רבי ישמעאל שאם נשאר</b> -  פי' אם נשאר ימצה ואם לאו לא ימצה וליכא עיכובא:"),
            CommentaryLine(114, "תוספות על מעילה, ח:, י, ב", "<b><b></b><i></i>ומאי חטאת היא ארישא</b> -  כלומר לא קאי חטאת היא אמיצוי אלא קאי ארישא דקרא דהיינו הזאה ושאר ענייני מליקה שכתובים קודם והנשאר:"),
            CommentaryLine(115, "תוספות על מעילה, ח:, יא, א", "<b><b></b><i></i>אלא מעתה גבי מנחה דכתיב והנותרת ה\"נ שאם ניתותר</b> - כלומר גבי מנחה דכתיב והנותרת מן המנחה יאכלו אהרן ובניו ה\"נ שאם ניתותר יאכלו ואם לא ניתותרו השיריים בין קמיצה להקטרה אין בכך כלום וכ\"ת ה\"נ והא תניא מסלתה וכו' משמע הכא דפשיטא ליה להש\"ס שיריים שחסרו בין קמיצה להקטרה פסול וקשיא דפ\"ק דמנחות (דף ט.) פליגי רבי יוחנן ור\"ל וקסבר חד מינייהו דמקטיר קומץ עליה וי\"ל דנהי דמקטיר קומץ עליה מ\"מ מודה שאותן השיריים אסורין באכילה כדמשמע לישנא דוהנותרת מן המנחה יאכלו וכו' דכי לא ניתותר (כלום) [כלומר] שחסרו השיריים לא אכלו כהנים:"),
            CommentaryLine(117, "תוספות על מעילה, ט., א, א", "<b><b></b><i></i>והא תניא מסלתה כו'</b> -  וא\"ת מ\"מ לישני דשאני הכא דגלי קרא מסלתה ומשמנה וי\"ל דאית לן לאחשובי קרא דחטאת היא כמו מסלתה ומשמנה ועוד נראה למורי רבי כיון דחזינן דוהנותרת משמע דצריך שיהא ניתותר כמו כן אית לן למימר דוהנשאר רוצה לומר שצריך שיהא נשאר דאין לחלק ביניהן כי הלשון שוה וא\"ת מאי האי דמייתי האי קרא דמסלתה ומשמנה איבעי ליה לאיתויי קרא דמן המנחה דדרשינן פרט למנחה שחסרה ובפ\"ק דמנחות (דף ט:) מצריך לתרוייהו חד למנחה שחסרה קודם קמיצה וחד לשיריים שחסרו בין קמיצה להקטרה ומשמע התם דממן המנחה נפקא לן שיריים שחסרו וא\"כ איבעי ליה לאיתויי מן המנחה דהא הכא מיירי בכי האי גוונא וי\"ל דלא דק הש\"ס כולי האי לאיתויי מן המנחה וחדא מתרי נקט וכמו ועוד הוא ועוד נראה למורי שיחיה דאי לא האי קרא מסלתה ומשמנה דנפקא לן מיניה מנחה שחסרה קודם קמיצה לא הוה דרשינן ממן המנחה לשיריים שחסרו בין קמיצה להקטרה אלא בתר דכתיב מסלתה דמשמע דבעינן בשעת קמיצה שתהא המנחה שלימה אז דרשינן מן המנחה לשיריים דמשמע מן המנחה שהיתה כבר כלומר שהיתה שלימה בשעת קמיצה ולכך מייתי קרא דמסלתה אף לשיריים שחסרו בין קמיצה להקטרה ומשני התם כתיב והנותר קרא יתירא הוא דהא ודאי דאיכא שיריים שהרי כתיב וקמץ מלא קומצו והקטיר (אינה כל המנחה קיימא) רק הקומץ שהוא מקטיר וא\"כ דקרא יתירא הוא לית לן למימר שאם ניתותר הכא כתיב והנשאר ולא מייתר דצריך לומר שיש שיריים בדם ולא היזה מכולו ולא אתא לומר דהזיית חטאת תלוי במיצוי כלומר שיהא מיצוי מעכב:"),
            CommentaryLine(118, "תוספות על מעילה, ט., ד, א", "<b><b></b><i></i>לצדדין קתני</b> -  פירוש מלק קאי אתרוייהו אבל מיצה לא קאי אלא אעולת העוף ואם תאמר אמאי לא מייתי מרישא דהך דתנן התם בפרק חטאת העוף (זבחים דף סד:) קדשי קדשים שמלק ושמיצה דמה לשמה ושלא לשמה פסול י\"ל דמההיא לא הויא קשיא כלל דאטו מי אלימא ממתני' דקתני מיצה ורב תני הוזה כמו כן נמי נימא התם דמאי מיצה הוזה אבל בהך דמייתי הכא לא מצי למימר הכי דהא קתני ואחד עולת העוף דלא שייכא בה הזאה ועל כרחך מיצה דוקא:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(253, TOSAFOT, 117)), DibburHamatchilLinks.align(book, tosafot, rashi).filter { it.bookLineIndex == 253 })
    }

    @Test
    fun aQuoteOpeningInTheNamedCommentAndGoingOnInTheNextStays() {
        // אור הישר על יבמות 928: `ד"ה והא רבה הוא דאמר בפ' בתרא כל בדאורייתא ל"ש איסור לאו …` reads Rashi
        // 3657, `והא רבה הוא דאמר - בפרק בתרא`, on into 3658: it stays.
        val book = listOf(
            BookLine(925, "<h2>דף פב.</h2>"),
            BookLine(928, "רש\"י ד\"ה והא רבה הוא דאמר בפ' בתרא כל בדאורייתא ל\"ש איסור לאו ל\"ש איסור כרת כו', ע' תרומת הדשן סי. ר\"נ ובמהרי\"ק ס\"ס ע\"ב ובתשב\"ץ ח\"א סי' א'."),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(3656, "רש\"י על יבמות, פב., ז, ג", "<b><b></b><i></i>ל\"א לעולם בשלא נימוחה</b> -  ועיגול היינו טעמא דר\"ל דבדאורייתא לא בטיל דכיון דתרומה לזר במיתה ככרת דמיא:"),
            CommentaryLine(3657, "רש\"י על יבמות, פב., ח, א", "<b><b></b><i></i>והא רבה הוא דאמר</b> - בפרק בתרא (דף קיט.):"),
            CommentaryLine(3658, "רש\"י על יבמות, פב., ח, ב", "<b><b></b><i></i>כל בדאורייתא (לא בטיל) ל\"ש איסור לאו ל\"ש איסור כרת</b> - אם חשו רבנן לכרת חשו נמי ללאו ועבוד תקנתא:"),
            CommentaryLine(3659, "רש\"י על יבמות, פב., ט, א", "<b><b></b><i></i>רב אשי אמר</b> - בנימוחה וסיפא הוי דבר שיש לו מתירין דמותרין לכהן:"),
        )
        assertEquals(listOf(Match(928, RASHI, 3657)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun wordsCommonInTheCommentaryDoNotRefuteTheCommentNamed() {
        // קובץ שיטות קמאי על מנחות 5889: `תוד"ה אימא עון יוצא. תימה אמאי לא פריך מעון זר שהותר בבמה` (תוס'
        // חיצוניות) is Tosafot 287; 290, `וא"ת ואמאי לא פריך מעון טריפה`, holds only words 281 and 288 have too.
        val book = listOf(
            BookLine(5823, "<h2>דף כה.</h2>"),
            BookLine(5889, "תוס' ד\"ה אימא עון יוצא. תימה אמאי לא פריך מעון זר שהותר בבמה. וי\"ל דכי היכי דדרשינן עון דלפני השם מרצה כמו כן בעינן שיש לו ריצוי לפני השם לאפוקי עון זר דאין לו ריצוי לפני השם אלא בבמה. (תוס' חיצוניות)."),
        )
        val tosafot = listOf(
            CommentaryLine(281, "תוספות על מנחות, כד:, ג, א", "<b><b></b><i></i>כי נגע בו הזב מיהא טמא ואפילו לבסוף כו'</b> – לפי מה דס\"ל לאביי שאין חילוק בין בת אחת לזה אחר זה כדמוכח בסמוך כשבא לדקדק מסיפא יש לתמוה דמתנא קמא היה לו לדקדק דלא אמרינן שבע ליה טומאה דקאמר אבל טמא מגע מדרס ופירושו בבת אחת באתה לו טומאת מדרס וטומאת מגע לפי שנוגע בעצמו דת\"ק דרבי יוסי הוא ר\"מ דקסבר טומאת בית הסתרים מטמא כדאשכחן בפ' בהמה המקשה (חולין דף עב:) דפליגי כי האי גוונא בשלשה על שלשה שנחלק וי\"ל דלכך דייק מר' יוסי שלא תאמר הא דפליג עליה ר' יוסי וקאמר באיזה מדרס נגע זה היינו משום דס\"ל דאמרינן שבע ליה טומאה וא\"ת בס\"פ העור והרוטב (חולין דף קכח:) גבי (חתיכת כזית אבר) מן החי דאמר חישב עליו ואח\"כ חתכו טמא לפי שירד עליו תורת טומאת אוכלין כשחישב עליו ואמאי נימא שבע ליה טומאה שהוא טמא טומאת אבר מן החי החמורה וי\"ל דאיכא נמי חומרא בטומאת אוכלין שמועיל לטמא טומאה בפחות מכביצה אוכלין וזה משלימו לכביצה ואין לתרץ דהאי דחישב עליו ואח\"כ חתכו טמא משום דטומאת בית הסתרים [לא] מטמיא [דהתם אמרי' דמטמיא] דמוקי לה כר\"מ ומיהו היא גופא תימה ואמאי לא אתיא כרבי יוסי ונימא דטמא משום דמקבל טומאה משעת פרישתו כדאמרינן בפרק בהמה המקשה (חולין דף עב:) ב על שלש (הבגד) הבאות מבגד גדול דבשעת פרישתן מאביהן מקבלות טומאה מאביהן וי\"ל דבהעור והרוטב (שם דף קכח:) מיירי אפילו אין נשאר באבר כדי להעלות ארוכה כשחותכו דלא מטמיא ומיהו קשה בסוף כיצד צולין (פסחים דף פה:) גבי יוצא גזרו ביה טומאה או לא גזרו דקאמר ת\"ש אבר שיצא מקצתו חותך כו' ואי אמרת גזרו ביה רבנן טומאה כי חתיך ליה מאי הוי הא קא מטמא ליה ומשני טומאת בית הסתרים היא ולא מטמא ואכתי הא קא מטמא בשעת פרישתו ואין לומר דליכא כשיעור במה שבחוץ דא\"כ לא הוה צריך לטעמא בית הסתרים ואליבא דרבינא הוא דמשני הכי אחר כך ויש לומר דמיירי בפסחים (דף פה.) ובהעור והרוטב (חולין דף קכח:) בניתזים בעל כרחו דהא בכריתות בפרק אמרו לו (כריתות דף טו:) מוכח דלא מקבל טומאה בשעת פרישתו גבי אבר המדולדל באדם ומיהו לא מסתברא דמיתוקם ההיא דפסחים בניתזין בעל כרחו דהא קתני חותך עד שמגיע לעצם וקולף עד שמגיע לפרק וחותך ושמא כשחותך בסכין לא מקבל טומאה בשעת פרישתו לפי שהסכין מפריש בין זה לזה א\"נ מחתך בסכין מעט ומשליך וחוזר ומחתך מעט [ומשליך] עד שמחתך את כולו שאינו נוגע עכשיו בבת אחת וכן מפרש בהדיא בירושלמי במחתך כל שהוא ומשליך ואם תאמר אמאי איצטריך לשנויי בהעור והרוטב (שם דף קכט.) דאתיא כר\"מ לימא דחיבורי אוכלין כמאן דמיפרתי דמו כדקאמר רבינא בפרק בהמה המקשה (חולין דף עב:) ובפרק כיצד צולין (פסחים דף פה.) ויש לומר דההיא סוגיא דלא כרבינא א\"נ לא אמרינן חיבורי אוכלין כמאן דמיפרתי דמו אלא בדבר העומד ליחתך כי ההיא דבשר שיצא והוציא עובר את ידו ודומיא דידות הכלים שעתיד לקצצן ואם תאמר בפרק ואלו קשרים (שבת דף קיב:) ובפרק ב' דעירובין (דף כד.) דאמרינן סנדל שנפסקה אחת מאזניו ותיקנה טמא מדרס נפסקה שניה ותיקנה טהור מן המדרס אבל טמא מגע מדרס ופריך מאי שנא ראשונה דהא קיימא שניה שניה נמי הא מיתקנא ראשונה ומשני פנים חדשות באו והשתא אימת אתא ליה אי קודם שנפסקה ראשונה אם כן כמו שטיהר מן המדרס יטהר ממגע דהא שבע ליה טומאה ויש לומר דכשתיקן אוזן ראשונה חל על אוזן מגע ומדרס בבת אחת ובבת אחת לא אמרינן שבע ליה טומאה כדמסקינן ומגו דחייל מגע אאוזן חייל נמי אכוליה סנדל כיון דהכל כלי א' והר\"ש מפרש דלא שייך שבע ליה טומאה בטומאה הבאה מעצמו כגון ההיא דסנדל ודחישב עליו ואחר כך חתכו ומדרס מגע דת\"ק דר' יוסי דבאה מעצמו שנוגע בעצמו אבל סדינים המקופלים טמא על מה שנגע בחבירו:"),
            CommentaryLine(282, "תוספות על מנחות, כד:, ו, א", "<b><b></b><i></i>בשני סדינים המקופלים כו'</b> – בשניתלה למעלה מזה ויש אויר קצת ביניהם איירי דאי בזה על גב זה ממש אי כשישב הכביד עליהם שניהם בבת אחת א\"כ עליון ליטמא מגע כמו תחתון ואם הכביד על העליון תחילה א\"כ קודם לתחתון מגע למדרס כשנגע בעליון וטומאת מדרס לא מטמא תחתון עד שיכביד עליו אבל כשיש אויר ביניהם כי אתי זב ויתיב בעליון מיד כשנוגע עליון בתחתון אתי לתחתון מדרס ומגע בבת אחת ולעליון קדם לה מדרס למגע וא\"ת אמאי איצטריך לשנויי שיש חילוק בין בת אחת לזה אחר זה לימא דקא מיירי במקופלים זה על גב זה דקדם התחתון מגע למדרס ושמא קסבר דמכביד על שניהם בבת אחת ועוד א\"כ מאי מודה היינו שאם נגע בהם הזב דאוקימנא מקמי מדרס וא\"ת ותיקשי ליה לאביי היא גופא מאי שנא תחתון מעליון שאין אביי מחלק בבת אחת וא\"כ עליון נמי ליטמא מדרס ומגע דהא קנגע בתחתון וי\"ל דיודע היה אביי שיש חילוק אלא לרבא הוה מקשה משום דאית ליה שבע טומאה אפי' היכי דמהני מגעו לטמא החצי עשרון אחר דא\"כ אפילו בבת אחת נמי נימא שבע ליה טומאה ולא ליחול עליה טומאת מגע אי נמי משווה בת אחת לזה אחר זה דלעיל דהוי קלה על קלה:"),
            CommentaryLine(286, "תוספות על מנחות, כה., ג, א", "<b><b></b><i></i>הא אינו נושא אלא עון טומאה שהותרה מכללה בציבור</b> – וא\"ת תיפוק ליה דלא משכחת לה מידי דמתוקם ביה קרא אלא בטומאה ואומר ר\"ת משום דכתיב לרצון להם משמע דבר שהוא לרצון במקום אחר ולהכי דחיק לאשכוחי הותר מכללו בכל הני דפריך וא\"ת ונותר ופיגול היכן הותרו מכללן דאיצטריך ליה לא ירצה ולא יחשב ואומר ר\"ת דפיגול הותר מכללו בבמה דלא שייך שם מחשבת חוץ למקומו ונותר כדי נסבה ואגב פיגול נקט נותר הואיל ואשכח ביה קרא אע\"ג דלא צריך אי נמי הותר מכללו בראשו של מזבח דאיכא למ\"ד אין לינה מועלת שם בריש תמיד נשחט (פסחים דף נט.) ובפרק המזבח מקדש (זבחים דף פז:) ומיהו פלוגתא דאמוראי היא וקשיא למ\"ד לינה מועלת שם בראשו מהך ברייתא ונראה דנותר יש ללמדו עון עון מריצוי ציץ ופיגול נמי מצי למילף הכי ועוד יש לפרש דנותר הותר מכללו במנחת כהנים ומנחת כהן משיח וקומץ וכל דבר שאין לו מתירין דאין חייבין עליו משום פיגול כדתנן בזבחים בפרק בית שמאי (זבחים דף מג.) ואפי' פסולא נמי נראה דליכא כדאמרינן בסוף פ\"ק דזבחים (דף יד.) מודה רבי שמעון בהולכת חטאות הפנימיות ופריך והאמר רבי (ישמעאל) כל שאינו על מזבח החיצון כשלמים אין חייבין עליו משום פיגול ושני מודה ר\"ש לפסול מקל וחומר ומה שלא לשמן הכשר בשלמים פסול בחטאת חוץ לזמנו הפסול בשלמים אינו דין שפסול בחטאת משמע דאי לאו קל וחומר הוה אמינא דאפי' פסולא ליכא א\"כ במנחת כהנים ומנחת נסכים דליכא קל וחומר דלא איפסלי שלא לשמן ליכא פסול כלל אלמא אשכחן נותר דהותר מכללו לגמרי:"),
            CommentaryLine(287, "תוספות על מנחות, כה., ד, א", "<b><b></b><i></i>אימא עון יוצא כו'</b> – מעון דזרות שהותר מכללו בבמה הוה מצי לאקשויי ולשנויי כגון מעון יוצא:"),
            CommentaryLine(288, "תוספות על מנחות, כה., ו, א", "<b><b></b><i></i>ואימא עון שמאל שהותר מכללו ביוה\"כ</b> – הא דלא קאמר בהולכת אברים לכבש כדאמר בסוף פ\"ק דזבחים (דף יד) הרגל של ימין בשמאלו משום דאין זו עבודה המעכבת כפרה ומהאי טעמא נמי לא פריך מעון לילה שהותר לאיברים ופדרים:"),
            CommentaryLine(289, "תוספות על מנחות, כה., ח, א", "<b><b></b><i></i>עון קדשים ולא עון המקדישים</b> – תימה הא למ\"ד טומאה דחויה היא בצבור ובעיא ציץ לרצויי דאמרינן בפ\"ק דיומא (דף ז:) דמרצה על הכהנים העושים בטומאה ולעיל בהקומץ זוטא פירשתי:"),
            CommentaryLine(290, "תוספות על מנחות, כה., ט, א", "<b><b></b><i></i>ואימא עון בעל מום שהותר מכללו בעופות</b> – וא\"ת ואמאי לא פריך מעון טריפה שהותר במליקה דהא חשיב הותר מכללו בפרק קמא (לעיל דף ו.) דאמר טריפה שהותרה מכללה מאי היא אילימא בעולת העוף כו' ובטריפה לא כתיב לא ירצה ולאביי דמשני עון שהיה בו ודחיתיו ניחא דלאפוקי טריפת מליקה שהוכשרה בכך אבל לרב אשי קשיא ויש לומר דאמרינן עון קדשים ולא עון חולין לאפוקי טריפות דשייך בחולין וא\"ת עון אונן שהותר מכללו אצל כהן גדול ולרב אשי דמשני לעיל עון קדשים ולא עון מקדישין ניחא אלא לאביי קשיא ושמא אית להו דהדדי וא\"ת ואימא עון דמחוסר זמן כגון תוך ח' שהותר מכללו בעופות כדאמר בפ\"ק דחולין (דף כב:) דבני יונה כשירין משיעלעו דם ויש לומר דכתיב ביה לא ירצה דהא מיום השמיני והלאה ירצה כתיב הא קודם לא ירצה ומיהו קשה מעון אותו ואת בנו דהותר מכללו בעופות ולפי מה שפי' עון קדשים ולא עון חולין ניחא ועוד אמרינן בפ' אותו ואת בנו (חולין דף פ:) דכל הפסולין שבשור ושה הרי הם בלא ירצה:"),
            CommentaryLine(291, "תוספות על מנחות, כה., יא, א", "<b><b></b><i></i>אבל בצבור בין בשוגג בין במזיד הורצה</b> – תימה דבהאשה רבה (יבמות דף צ.) מייתי רישא דהך ברייתא ודייק עלה והא הכא דרצויי מרצי ציץ דתניא על מה הציץ מרצה כו' והשתא מסיפא גופא הוה ליה לאיתויי כדקתני בסיפא הכא דבצבור בין בשוגג בין במזיד הורצה ומשמע הוא הדין יחיד אי לא משום דביחיד קנסינן מזיד ויש לומר דאי מסיפא הוה אמינא דטעמא לא משום ציץ אלא משום דטומאה הותרה בצבור אף על גב דלשון הורצה משמע ציץ:"),
        )
        val rashi = emptyList<CommentaryLine>()
        assertEquals(listOf(Match(5889, TOSAFOT, 287)), DibburHamatchilLinks.align(book, tosafot, rashi))
    }

    @Test
    fun aDibburReadWithTheNextKeepsItsLinkThoughTheNextHoldsTheQuote() {
        // ברכת הזבח על זבחים 3054: `ד"ה נתערבו כו' הללו נמצאו חולין כו' לא מזלזלינן הס"ד והד"א` reads Rashi
        // 3384, `נתערבו`, with 3385, which holds the quote: it stays with 3384.
        val book = listOf(
            BookLine(3045, "<h2>דף עא:</h2>"),
            BookLine(3052, "<b>רש\"י</b> ד\"ה ירעו עד שיסתאבו כו' ואם שלמים שלמים הס\"ד: ואח\"כ ד\"ה נתערבו כו' מין אותו הקרבן ונמצאו הרי כולם קדשים של מין א' כו' מי הוא ויקרבו כו' לשם מי שהוא (שהרי זבח א' שם בעליו עליו ל' רע\"ב) כצ\"ל והד\"א והס\"ד:"),
            BookLine(3054, "<b>ד\"ה</b> נתערבו כו' הללו נמצאו חולין כו' לא מזלזלינן הס\"ד והד\"א:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(3383, "רש\"י על זבחים, עא:, ד, ב", "<b><b></b><i></i>וימכרו</b> - נמצאו דמי עולה עולה דמי שלמים שלמים ואינו יודע איזו עולה ואיזו שלמים הילכך יטול מעות [מביתו] כנגד דמי היפה ויאמר כל מקום שהן ממעות עולה יתחללו על אלו (ואלו מעות כיוצא בהן) לפי שאינו יודע איזו מין היה יפה [ויביא מעות כיוצא בהן] ויאמר כל מקום שהן מעות שלמים יהו מחוללין על אלו ונמצא מפסיד אותו עודף מביתו ול\"נ דלא גרסינן וימכרו אלא ירעו עד שיסתאבו ויביא בדמי היפה כו' ובתחילת חילולן יאמר כל מקום שהיא עולה תהא מחוללת על אלו וכל מקום שהן שלמים יהיו מחוללין על אלו ויביא מאלו עולה ומאלו שלמים ותדע דלא גרסינן ליה דהא נתערבו בבכור ומעשר דקתני נמי וימכרו אי איפשר דהא תנן במעשר נאמר לא יגאל ואינו נמכר לא חי ולא שחוט לא תם ולא בעל מום וילפינן לה בבכורות (דף לב:) דהאי לא יגאל לא ימכר הוא אלא הכי גרסינן ירעו עד שיסתאבו ויאכלו כמעשר וכבכור:"),
            CommentaryLine(3384, "רש\"י על זבחים, עא:, ה, א", "<b><b></b><i></i>נתערבו</b> - זבחים כגון עולה בבכור או במעשר בהמה שאין תופסין דמיהן בקדושה ולהקריבן אי איפשר שזה כליל וזה נאכל או אפילו הוא שלמים זה טעון מתן ארבע וזה מתן אחת וכן סמיכה ונסכים:"),
            CommentaryLine(3385, "רש\"י על זבחים, עא:, ה, ב", "<b><b></b><i></i>ירעו עד שיסתאבו</b> - ויביא מעות בדמי היפה ויאמר כל מקום שהוא הזבח התופס את דמיו יהא מחולל על מעות הללו נמצא חולין מעורב בבכור ומעשר בעלי מומין ויאכלו מעורבים כולן בתורת בכור ומעשר בעלי מומין שלא ישחטו באיטליז ולא ימכרו באיטליז ולא ישקלו בליטרא כדתנן (מנחות דף עא) כל פסולי מוקדשים הנאתן להקדש לפיכך נשחטין באיטליז לאחר שנפדו ונמכרים באיטליז ונשקלים בליטרא דכמה דמשכיר במכירתן טפי ופריק להו מעיקרא חוץ מן הבכור והמעשר שהנאתן לבעלים שאין מביאין בדמיהן קרבן וא\"ת השתא איכא בהאי זבח המעורב פסידא דהקדש דכיון דאין נשקל בליטרא לא טפי ופריק ליה אין ה\"נ אי משום פסידא דידיה לא מזלזלינן בבכור ומעשר נהי דאי לא הוה מערב דליכא זילותא אלא בדידיה מזלזלינן ביה משום דרווחא נמי דידיה הוא אבל באחריני משום איהו לא מזלזלינן:"),
            CommentaryLine(3386, "רש\"י על זבחים, עא:, ו, א", "<b><b></b><i></i>הכל יכולין להתערב</b> - בכל שני מיני קדשים אפשר להו שיהו מעורבין:"),
        )
        assertEquals(listOf(Match(3054, RASHI, 3384)), DibburHamatchilLinks.align(book, tosafot, rashi).filter { it.bookLineIndex == 3054 })
    }

    @Test
    fun aQuoteOpeningInTheNamedCommentStaysThoughAnotherHoldsMoreOfIt() {
        // ברכת הזבח על מנחות 2132: `ד"ה ודן דינא כו' מין יג"ל מיג"ל דלר' ישמעאל איכא למיפרך כו' שפיר נילף
        // ממנחת …` opens with Rashi 2380's `יג"ל מיג"ל` and goes on with words 2375 has: it corrects 2380.
        val book = listOf(
            BookLine(2113, "<h2>דף נא.</h2>"),
            BookLine(2122, "<b>רש\"י</b> ד\"ה רבא אמר כו' שאינו נמשח ע\"כ כו' הוא ואפי' מנחות כו' בכלי נפסלו כו' כצ\"ל והד\"א:"),
            BookLine(2132, "<b>ד\"ה</b> ודן דינא כו' מין יג\"ל מיג\"ל דלר' ישמעאל איכא למיפרך כו' שפיר נילף ממנחת כו' כאן שמן ולר' שמעון ליכא כו' כנ\"ל דצ\"ל. וכן מוכח בס' קרבן אהרן ע\"ש:"),
        )
        val tosafot = emptyList<CommentaryLine>()
        val rashi = listOf(
            CommentaryLine(2373, "רש\"י על מנחות, נא., טו, א", "<b><b></b><i></i>[מאן תנא בשמן להוסיף ר\"ש היא</b> - דאמר בסיפא ריבה כאן שמן כו' וילפינן לטעמיה מדינא דריבה כאן שמן ולר' שמעון ליכא למיפרך נילף ממנחת נדבה משום דהאי להוסיף ונדבה לקבוע והא דלא סיימא ברישא משום דרבי ישמעאל אפסקיה ממאי דאמר להוסיף הוא:"),
            CommentaryLine(2374, "רש\"י על מנחות, נא., טו, ב", "<b><b></b><i></i>ובדינא דמנחת נדבה מאן קמהדר</b> - דהא ר' שמעון נפקא ליה שפיר מדינא בתרא:"),
            CommentaryLine(2375, "רש\"י על מנחות, נא., טו, ג", "<b><b></b><i></i>ר' ישמעאל</b> - ואיהו קאמר או כלך דלרבי ישמעאל איכא למיפרך שפיר נילף ממנחת נדבה דהא לדידיה תרוייהו לקבוע ולא להוסיף ואיצטריך קרא:"),
            CommentaryLine(2376, "רש\"י על מנחות, נא., טז, א", "(כולה רישא ר\"י אמר והכי קאמר רישא בשמן להוסיף לה שמן ור\"י קאמר ליה:"),
            CommentaryLine(2377, "רש\"י על מנחות, נא., יז, א", "דאי לקבוע לה לוג שמן. כשאר מנחות לא צריך דכיון דכתיב על מחבת ממילא ידענא דצריכה שמן כמנחת מחבת):"),
            CommentaryLine(2378, "רש\"י על מנחות, נא., יח, א", "<b><b></b><i></i>תהא כמנחת חוטא</b> - והאי דכתיב מחבת שיביאנה באותו כלי:"),
            CommentaryLine(2379, "רש\"י על מנחות, נא., יט, א", "<b><b></b><i></i>הדר אמר ר\"י וליהוי נמי לקבוע</b> - כדאמרת אכתי נפקא ליה מדינא נאמר כאן שמן כו':"),
            CommentaryLine(2380, "רש\"י על מנחות, נא., יט, ב", "<b><b></b><i></i>ודן דינא ולא אתיא ליה</b> - משום דפרכינן כלך לדרך זו דנין יג\"ל מיג\"ל כו':"),
            CommentaryLine(2381, "רש\"י על מנחות, נא., יט, ג", "<b><b></b><i></i>ואצרכא קרא סלת מנחה תמיד</b> - ואתא ר\"ש למימר דל\"צ קרא כיון דמוקמת לה להוסיף:"),
        )
        assertEquals(listOf(Match(2132, RASHI, 2380)), DibburHamatchilLinks.align(book, tosafot, rashi).filter { it.bookLineIndex == 2132 })
    }


    // תוספות על זבחים עח:-עט. as in Sefaria (v42): `דלי שהוא מלא רוקין`, the last comment of עח:, goes on in
    // print over the page; Sefaria gives its rest as `הא דרביה` and `הג"ה`, the first comments of עט..
    private val zevachimTosafot78 = listOf(
            CommentaryLine(849, "תוספות על זבחים, עח:, ב, א", "<b><b></b><i></i>ונשער מין במינו כמין בשאינו מינו</b> - פי' בקונטרס כיון דהיכא דקיימינן אטעמא כל כמה דיהיב טעמא לא בטל כי ליכא למיקם נמי אמאי מזלזלי באיסורא למיהדר לבטלן נימא רואין אילו היה מין ושאינו מינו הא יש בו היכר טעמא השתא נמי לא בטיל ואת אמרת מין במינו בטל מן התורה אע\"ג דאילו היה אינו מינו היה נותן טעם:"),
            CommentaryLine(850, "תוספות על זבחים, עח:, ב, ב", "<b><b></b><i></i>לא רואין לדם כאילו הוא מים</b> - כלומר הדם פסול דמין במינו בטיל ברובא כגון שהמים פסולין לזריקה:"),
            CommentaryLine(851, "תוספות על זבחים, עח:, ו, א", "<b><b></b><i></i>ה\"ג דלי שיש בו יין לבן וחלב והטבילו הולכין אחר הרוב</b> - לא דמי להא דתנן (שבת דף קכ:) הדיו והחלב לחין אין חוצצין דהכא כיון דהאי דלי יש בו חלב עד רובו לא מחלחלי מיא ולא דמי לחלב דמנח אגבא דמנא או אגבא דגברא ונחית וטביל הולכין אחר הרוב ואם לא היה חציו כיון שהטבילו ונתמלא ממי מקוה ורבו המים על היין טהור ואם תאמר והא אמרינן (שם דף עז.) כל חמרא דלא דרי על חד תלתא מיא לאו חמרא הוא וכ\"ש הכא דאיכא חמרא טובא לא בטל ממנו שם יין ולא מהני ליה השקה דחמרא מזיגא מיקרי כדאמרינן בפ\"ק דמכות (דף ג.) וי\"ל דהכא מיירי בחמרא מזיגא אי נמי בחמרא דרפי ואין יכול לקבל רוב מים שאין כל היינות שוין כדאמרינן בפרק המוציא יין (שבת דף עז.) יין השרון לחוד דרפי וכן יש לפרש בסוף הערל (יבמות דף פב:) דאמר נתן סאה ונטל סאה כשר עד רובו ופי' בקונטרס דמיירי במי פירות והשתא אי ביין מיירי אמאי כשר והלא יין גמור הוא לברך בורא פרי הגפן ולכל דבר וביין הוא טובל אלא מיירי בחמרא דרפי ומיהו איכא למימר בשאר מי פירות בר מיין ובפ\"ז דמס' מקואות תנינן לה וקאי אשאר משקין ומי פירות והציר והמורייס והתמד משום דחמיץ:"),
            CommentaryLine(852, "תוספות על זבחים, עח:, ז, א", "<b><b></b><i></i>דלי שהוא מלא רוקין גרסינן כאילו לא טבל</b> - שהרוק עב הוא וחוצץ בפני המים ואינו בטל במים ומלא לאו דוקא אלא איידי דבעי למיתני מלא מי רגלים דדוקא הוא לאשמועינן רבותא דלא בעי לבטולינהו דכיון שעברו מי המקוה על פיו ונשקו לאותן שבתוכו נעשו חבור להן וטהר דמי רגלים מים הוא תנא נמי מלא רוקין רואין אותו כאילו הם מים כלומר אע\"פ שמראיהן חלוק במקצת ממראה שאר מים אפ\"ה כיון דמין מים הם לא בעי רובא לבטולי אלא רואין אותן כו' מלא מי חטאת הואיל והן אב הטומאה וחשיבי משום קדושתייהו לא בטלי אלא ברובא מאן שמעת ליה דאית ליה רואין ר' יהודה וקאמר דהיכא דשוה מראה הבטל למראה המבטל כגון מי חטאת שאין מראיהן חלוק דסגי למיבטל ברובא ולא אמר רואין אותן כאילו הן יין אדום להחמיר:"),
            CommentaryLine(854, "תוספות על זבחים, עט., א, א", "<b><b></b><i></i>הא דרביה</b> - הא דתנן לעיל רואין אותן כאילו הן יין אדום דרביה הוא דמחמיר בבטול כי היכי דמחמיר במין במינו כך פירש בקונטרס וקשה לפירושו חדא דמה ענין האי רואין דמי רגלים ליין וחלב דלעיל שאינו מינו לא שייך בהו השקה אבל מי רגלים לדברי רש\"י שהם מים גמורים וסלקא להו השקה אם כן מאי רואין שייך בהו וכי משום דנשתנו קצת לא יהא שם מים עליהם ולא תועיל להם השקה דלא דמו למי צבע שבטל מהם תורת מים בפרק קמא דמכות (דף ג:) ועוד בלאו סוגיא דלעיל תקשי ליה רישא לסיפא ועוד מאי קא משני הא דידיה הא דרביה אכתי הך דמי חטאת קשיא רישא לסיפא לסברת הש\"ס דאמר דתנא דהנך מי רגלים רואין כאילו הן מים סובר נמי ביין וחלב רואין כאילו הן יין אדום ועל זה פריך אמאי מכשרינן במי חטאת על ידי רוב מי מקוה דבמיעוט מי חטאת נמי הוה לן למימר רואין כאילו הן יין אדום ע\"ז לא תירץ כלום דאכתי מי רגלים למי חטאת קשו אהדדי:"),
            CommentaryLine(855, "תוספות על זבחים, עט., א, ב", "הג\"ה - ועוד אי ההיא דיין לבן וחלב הויא דרביה כי דיהה מראיהן אמאי כשר הא מין במינו לא בטל ומין במינו חשיב ליה כיון דשוין בחזותא ועוד דבהדיא הוה ליה לאקשויי מהך ברייתא אמתניתין דקאמר רבי יהודה אין דם מבטל דם דמין במינו לא בטל והא בטלי מי חטאת במים ועוד דמי רגלים מיקרו אינו מינו לגבי מים כדאמרינן בסמוך גבי חרסן של זב: הג\"ה ונראה דגרסינן מי רגלים רואין אותן כאילו הן יין וכי האי גוונא תניא בתוספתא דמסכת טהרות בפרק שמתחיל דם טמא מי רגלים שנתערבו ביין רואין אותן כאילו הן מים נתערבו במים רואין אותן כאילו הן יין במים אם בטל מראיהן טהורים ואם לאו טמאים והאי ורמינהו דהכא אמתניתין קאי דקאמר רבי יהודה אין דם מבטל דם והכי פירושו דלי שהוא מלא רוקין והטבילו כאילו לא טבל מלא מי רגלים רואין אותן כאילו הן יין ולא בטלי ברובא מלא מי חטאת עד שירבו המים על מי חטאת שישפוך רובו ולכשיתמלא טהור דלא מהניא להו השקה לטהרם כמו שפירש בקונטרס ואי נמי חומרא בעלמא משום דאין זריעה להקדש כדאמרי' בפרק כל שעה (פסחים דף לד:) וכ\"ש למי חטאת דאפילו בגדי אוכלי תרומה מדרס לחטאת (חגיגה דף כ.) אבל היכא דרבו בטלי מהם תורת מי חטאת ונעשו מי מקוה מאן שמעת ליה דאית ליה רואין במין שאינו מינו השוין בחזותא רבי יהודה דקתני בההיא דיין לבן רואין אותו כאילו הוא יין אדום והכי מי רגלים נמי הוי מין בשאינו מינו כדמוכח בסמוך גבי חרסן של זב וגבי שוין בחזותא וקתני דסגי להו ברובא במי חטאת אלמא דמין במינו בטל לרבי יהודה ומשני הא דידיה הא דרביה מתניתין דרביה דמין במינו לא בטל וברייתא דידיה ומברייתא דלעיל רואין אותן כאילו הן יין אדום אם דיהה מראהו כשר לא הוה מצי לאקשויי אמתניתין אלמאדמין במינו בטל לרבי יהודה דהתם מין בשאינו מינו הוא אע\"ג דחשיבי ליה קצת מין במינו לומר דבטל ברוב אי לאו טעמא דרואין כמו מין במינו מ\"מ מין במינו גמור לא הוי ומיהו לגירסא זו לא יתכן ליישב הא דנקט מלא רוקין כמו לפירוש הקונטרס דהוה מצי למימר דלי שיש בו רוקין וא\"ת ואמאי דוחקיה לשנויי הא דידיה הא דרביה לימא דברייתא כרבנן דמתני' דאית להו רואין ומין במינו בטל ויש לומר דאי כרבנן דמתני' א\"כ היה צריך כל כך מי המקוה שאם היו מי חטאת יין אדום הוה דיהה וברייתא קתני דסגיא ברובא וא\"ת ולר' יהודה אמאי סגי ליה ברובא נימא רואין וי\"ל דלא שמעינן לר' יהודה רואין אלא במין שאינו מינו כגון יין לבן וחלב אבל מין במינו גמור לא שמעינן ליה דאית ליה רואין וצריך לדקדק מ\"ש גבי קדשים וטומאה ומקוה אמרינן רואין הכא ובמכות (דף ג:) וגבי איסורא לא אמרינן רואין אלא מין במינו מדאורייתא ברובא וגבי טומאה נמי איכא דוכתא דלא אמרינן רואין וגבי ציר בבכורות בפרק הלוקח בהמה (בכורות ד' כג:) ושיליא דלא מטמאה לא במגע ולא במשא ואמר רבי יוחנן משום ביטול ברוב נגעי בה ואי אפשר לברר טעם אלא היכא דאיתמר איתמר היכא דלא איתמר לא איתמר ועוד צריך לדקדק דפעמים דאמר רואין מן המבטל כגון במתני' דם שנתערב בדם הבהמה נתערב ביין ופעמים מן הבטל גבי דלי יין לבן וחלב פעמים דאמר רואין להחמיר כי ההיא דדלי ופעמים להקל כגון במתני' דמכשרי ליה לזריקה וי\"ל דבשביל המיעוט שלא יתבטל רואין המיעוט (או) הרוב בין להקל בין להחמיר:"),
            CommentaryLine(856, "תוספות על זבחים, עט., א, ג", "<b><b></b><i></i>ה\"ג הא דידיה הא דרביה</b> - בכוליה הש\"ס דקים לן דר' יהודה ס\"ל מין במינו לא בטל היינו משום דסמכינן אשינויא דרבא:"),
            CommentaryLine(857, "תוספות על זבחים, עט., ב, א", "<b><b></b><i></i>רבא אמר בדלי שתוכו טהור כו'</b> - תימה אם כן מלא רוקין אמאי כאילו לא טבל ומלא מי רגלים אמאי רואין כאילו הוא יין ושמא לא קאי רבא אלא אמי חטאת:"),
    )

    @Test
    fun aBaadChainFollowsTheQuoteOverThePageAndOnFromThere() {
        // חק נתן על זבחים 951-957: after `ד"ה דלי שהוא מלא רוקין` (852, the end of עח:), 952 quotes `ועוד בלאו
        // סוגיא דלעיל תיקשי ליה רישא לסיפא` of 854 (עט.), and 953-957 `הג"ה ועוד אי ההיא דיין לבן …`, `ועוד
        // דבהדיא …`, `ורמינהו דהכא אמתני' קאי …`, `וי"ל דלא שמעינן לר"י רואין …` of 855. The chain is weighed
        // where its comment stands: once on 854, the next paragraph reaches 855.
        val book = listOf(
            BookLine(947, "<h2>דף עח:</h2>"),
            BookLine(948, "<b>גמרא</b> תנאי היא וכו' פרש\"י דרבנן פליגי עליה דר\"י וכו' היינו דוקא רבנן דברייתא אבל רבנן דמתני' אית להו רואין כר\"י דהא דקתני רואין אותו הוא ליין דלא ניחא ליה להש\"ס לפרש דקאי לדם כדפריך א\"ה בטל מיבעי ליה וכן הא דקתני נתערב בדם בהמה או בדם חיה רואין אותו וכו' קאי נמי לדם בהמה וחיה ולא קאי לדם קדשים ור\"י דפליג ואמר אין דם מבטל דם לא קאי אלא אסיפא דקתני נתערב בדם בהמה וכו' רואין אותו וכו' דר\"י סבר כיון דהוי מין במינו ממש לא בטיל ואע\"ג שאילו היה הדם מים לא היה דם הכשר ניכר בהם אפ\"ה כשר לזריקה דמין במינו לא בטל ודוק:"),
            BookLine(949, "<b>תוס'</b> ד\"ה ונשער וכו' היה נותן טעם הגה\"ה ואע\"פ שהזכיר בק\"ו זלזול איסור אינו רוצה לפרש וכו' כצ\"ל וכ\"ה בד\"ח וכ\"מ הגה\"ה זו בגליון גש\"ק ועיקר:"),
            BookLine(950, "<b>ד\"ה</b> לא רואין לדם וכו' כלומר הדם פסול כמו שהמים פסולין לזריקה דמין במינו בטל ברובא כצ\"ל נ\"ל והס\"ד:"),
            BookLine(951, "<b>ד\"ה</b> דלי שהוא מלא רוקין גרסי' בא לשלול דלא גרסי' דלי שהוא מלא משקין כמו שהיא הגירסא שם בסוף מסכת מקואות וטעמו דלא ניחא ליה בהאי גירסא משום דקשיא ליה אמאי כאילו לא טבל הו\"ל למימר אם נשתנו מראיהן עלתה לו טבילה לכך גריס מלא רוקין כיון דהרוק עב הוא וחוצץ בפני המים ואינו בטל במים וק\"ל:"),
            BookLine(952, "<b>בא\"ד</b> ועוד בלאו סוגיא דלעיל תיקשי ליה רישא לסיפא ר\"ל דלפרש\"י דמדמה רואין דהכא דלא איצטריך אלא משום שמראיהן חלוק ממקצת מראה שאר מים אף ע\"פ שהן מין מים לרואין דלעיל דיין לבן וחלב שאינו מינו וס\"ל דמאן דאית ליה רואין דהכא אית ליה נמי רואין דלעיל א\"כ בלאו ההיא דלעיל תיקשי ליה נמי ברייתא מינה ובה דברישא אית ליה רואין ובסיפא לית ליה רואין דסגי ליה ברובא וק\"ל:"),
            BookLine(953, "<b>בא\"ד</b> הג\"ה ועוד אי ההיא דיין לבן וחלב הויא דרביה וכו' ומין במינו חשיב ליה כיון דשוין בחזותא תימא מאי קשיא ליה הא לא אמר דמין במינו לא בטל אלא אי הוי מין ומינו גמור כגון דם ודם כדקאמר הכא בברייתא ר\"י משום ר\"נ אין דם מבטל דם אין רוק מבטל רוק וכו' דהוי מין ומינו גמור וכן במתני' לא פליג ר' יהודה אלא בסיפא בנתערב בדם בהמה וכו' אבל בנתערב ביין ל\"פ אע\"ג דשוין בחזותא דאי אהא נמי פליגי לא הו\"ל למיתני אין דם מבטל דם אלא הו\"ל למתני' מין ומינו לא בטל ומהתימא דהתוס' עצמם חילקו זה לקמן כי היכי דלא תיקשי להו אמאי לא הקשה מברייתא דלעיל אמתניתין ודוק:"),
            BookLine(954, "<b>בא\"ד</b> ועוד דבהדיא הו\"ל לאקשויי מהך ברייתא וכו' והא בטלי מי חטאת במים גם בזה יש ליישב משום דאיכא למדחי דמי חטאת שאני דאין נעשין אב הטומאה ומתקדשין אלא בנתינת האפר עליהן וכיון שכן לא הוי מין ומינו גמור ודוק:"),
            BookLine(955, "<b>בא\"ד</b> ועוד דמי רגלים מיקרו אינו מינו לגבי מים כדאמרינן בסמוך גבי חרסו של זב גם לזה אפשר ליישב דשאני מי רגלים של זב דטעמא דהן אב הטומאה הוא משום דאי אפשר שלא יהיה בהן ציחצוחי זיבה כל שהוא כמ\"ש הרמב\"ם ז\"ל בפ\"א מהל' משכב ומושב דין י\"ד ולכך לא הוי מינו לגבי מים אבל שאר מי רגלים לעולם אימא לך דהוי מין מים ודוק הנה הרמב\"ם ז\"ל שם בפ\"ג מהל' מקואות דין י\"ח גריס כגירסת רש\"י שכתב היה הכלי מלא מי רגלים רואין אותו כאילו הוא מים וגבי היה מלא מי חטאת פסק עד שירבו המים פסקה להאי מתני' כולה כצורתה אלא גבי הא דקתני היה מלא רוקין והטבילו וכו' גריס היה מלא משקין וכו' כמו שהיא הגירסא שם בסוף מקואות והנה קשה כיון דפסק בפ\"ב מהל' פסולי המוקדשין דין כ\"ב כרבנן דמתני' דבין במינו גמור בין במינו בחזותא בכולהו אמרי' רואין אותו וכו' א\"כ איך פסק גבי מי חטאת דברובא סגי ואמאי לא אמרי' רואין וליכא למימר דאיירי בכלי שתוכו טהור וגבו טמא דאינו אלא מדבריהם כדאוקי רבא דלא משמע הכי מדבריו שכתב אח\"כ כלי שתוכו טהור וגבו טמא וכו' משמע דעד השתא לא איירי בטומאה מדבריהם אלא מן התורה וכן קשה נמי הא דכתב כלי שהוא מלא משקין והטבילו כאילו לא טבל אמאי לא כתב דוקא שלא נשתנו מראיהן אבל אם נשתנו מראיהן עלתה לו טבילה בשלמא אי גריס מלא רוקין ניחא משום דהרוק עב הוא וחוצץ בפני המים ואינו בטל במים כפרש\"י והנה לזה י\"ל כיון שכתב שהיה מלא משקין שמעי' ממילא דאיירי בלא נשתנו כיון שהיה מלא וכן הא דכתב שם כלי שתוכו טהור וגבו טמא וכו' אבל אם היה בו יין אדום או שאר משקין לא עלתה טבילה איירי נמי שלא נשתנו מראיהן וע\"ק על מה שחילק שם בכלי שתוכו טהור וגבו טמא שאם היה מלא יין לבן וחלב הולכין אחר הרוב אבל אם היה בו יין אדום או שאר משקין לא עלתה לו טבילה מהיכא מצא חילוק זה בטומאה מדבריהן והנה מצאתי בתוספתא והביאה הר\"ש בסוף מסכת מקואות והכי איתא כלי שהוא מלא יין והטבילו אם בטל מראיו טהור ואם לאו טמא מלא יין לבן וחלב אם רבו עליו טהור ואם לאו טמא ר' יהודה אומר רואין אותו כאילו הוא יין אדום במים אם בטלו מראיו טהור ואם לאו טמא ע\"כ ונראה דהאי ברייתא היא דמייתי הש\"ס לעיל דלי שיש בו יין לבן וכו' אלא דהש\"ס לא מייתי לה לרישא דברייתא משום דברישא לא פליגי הרי מבואר מהאי ברייתא דלרבנן יש חילוק בין יין אדום שאין מראהו שוה למים בין יין לבן שמראהו שוה למים דביין אדום אפילו רבנן מודו דבעינן עד שיבטל מראיו אבל ביין לבן פליגי אר' יהודה וסברי ברובא סגי והנה לפי מ\"ש מרן הכ\"מ שם דרבינו גריס אמר רבא בדלי שתוכו טהור וגבו טמא וכו' ורבא לא אתא לשנויי אדר' יהודה אלא מילתא באפי נפשא היא ואתא לפרושי ברייתא דדלי שיש בו יין לבן ויש לי להכריח גירסא זו דאי רבא אתא לשנויי אדר' יהודה כפרש\"י א\"כ מלא משקין אמאי כאלו לא טבל מאי שנא ממי חטאת דסגי ברובא כיון דאיירי בטומאה מדבריהן וכבר תמהו בזה התוס' וכתבו דוחק הרבה ליישב זה אבל לגירסא זו דרבא מילתא באפי נפשא היא וקאי לפרושי ברייתא דלעיל דלי שיש בו יין לבן וכו' ניחא מעתה הרי מבואר חילוק רבינו דעד כאן לא פליגי רבנן אר' יהודה וסברי ברובא סגי אלא דוקא ביין לבן וחלב דחד חזותא הוא עם המים אבל ביין אדום או בשאר משקין אדומים מודו דבעינן עד שיבטל מראיהן וזה החילוק הוא בטומאה מדבריהן כדמוקי רבא לפי גירסת רבינו שכתב הכ\"מ והנה לקושיא א' שהקשיתי י\"ל שלא פסק הרמב\"ם ז\"ל בפ\"ב מהל' פסולי המוקדשין דאמרי' רואין אלא אי הוי לקולא אבל אי אמרי' רואין הוי לחומרא כי הכא במי חטאת לא אמרינן רואין דסגי ברובא וכן משמע לפרש\"י לפי האי דמשני הא דידיה הא דרביה דלא אמרינן רואין להחמיר אלא למאן דאית ליה מין במינו לא בטיל ואע\"ג דבכלי שהוא מלא משקין והטבילו לא סגי ברובא התם משום דלא שוה בחזותא ולכך לא מהני ליה רובא כיון דאכתי חזינן ביה מראה אדמימות ולכך לא מהני עד שידהה מראהו ואף ע\"ג דאפילו היה משקה לבן משמע מדברי רבינו דלא סגי ברובא מדלא חילק חילוק זה אלא בטומאה מדבריהן משמע דבטומאה מן התורה אין חילוק דבכולהו לא סגי ברובא מ\"מ מי חטאת אית בהו תרתי למעליותא חדא דשוין בחזותא ועוד שהן מים ממש והמשך הסוגיא לשיטה זו כן הוא דמעקרא פריך ונשער מין במינו במין בשאינו מינו דתנן נתערב ביין רואין אותו כאילו הוא מים והשתא אכתי לא אסיק אדעתיה לחלק בין לקולא בין לחומרא דאדרבא קשיא ליה מכל שכן ועוד פריך ועוד תניא ר\"י אומר רואין אותו כאילו הוא יין אדום וכו' ומשני ליה תנאי היא דתניא דלי שיש בו יין לבן וחלב והטבילו הולכין אחר הרוב ר\"י אומד רואין אותו וכו' והשתא כי היכי דלא תקשי דרבנן אדרבנן דרבנן דברייתא לית להו רואין ורבנן דמתני' אית להו רואין צריך לחלק בין לקולא בין לחומרא דאי רואין היא לקולא כמתני' אמרי' ואי רואין היא לחומרא כברייתא לא אמרי' דכך קים להו לרבנן דלא ניחא ליה לרבינו לומר דרבנן דמתני' לאו היינו רבנן דברייתא ובתר הכי פריך ור' יהודה מי אית ליה רואין לחומרא הכא גבי דלי טמא ורמינהי דלי שהוא מלא רוקין וכו' מלא מי רגלים רואין אותו כאילו מלא מים וכו' מאן שמעית ליה דאית ליה רואין ר' יהודה ר\"ל מאן שמעת ליה דאית ליה רואין גבי טומאה ר\"י דאי בעלמא הא איכא רבנן דמתני' דאית להו רואין ואע\"ג דרבנן נמי אית להו רואין גבי טומאה לפי מאי דמפרש רבא ברייתא דלעיל לפי גירסת רבינו שכתב הכ\"מ וכדמשמע מפירושינו לעיל מ\"מ לא קאמרי בהדיא אי נמי אכתי לא ידעינן הא דמפרש רבא דפלוגתא דרבנן ור' יהודה הוא בטומאה מדבריהן אבל בטומאה מן התורה מודו לר' יהודה דבעינן רואין אע\"ג דהוי לחומרא דזהו החידוש שחדש לנו רבא אע\"ג דבעלמא לא אמרינן רואין להחמיר דהשתא ס\"ד דרבנן פליגי אפילו בטומאה מן התורה לא בעי' רואין ולפי המסקנא דרבא אה\"נ דאתיא האי ברייתא כרבנן ולכך פריך מאן שמעת ליה רואין ר\"י ואע\"ג דהאי רואין לא דמי לרואין דלעיל כמו שהקשו התוס' מ\"מ פריך שפיר דהאי לישנא דרואין גבי טומאה לא אשכחן דרגיל לאומרה אלא ר' יהודה ואגב שיטפיה אמרה נמי כאן אע\"ג דאין צריך דמי רגלים הוי מין מים והשתא ל\"ק מכל מה שהקשו התוס' ולהכי פריך מאן שמעת ליה דרגיל לומר האי לישנא דרואין גבי טומאה ר\"י אפ\"ה קתני סיפא גבי מי חטאת דסגי ברובא ולא אמרי' רואין ומשני הא דידיה הא דרביה וכו' כפרש\"י דרביה דמחמיר במין במינו אית ליה רואין אבל ר' יהודה לית ליה רואין והאי ברייתא של מי חטאת דקתני דסגי ברובא דידיה היא דמיקל כיון דאית ליה מין במינו בטל ומודה לסברת רבנן דברייתא דלעיל דלא אמרינן גבי טומאה רואין דר' יהודה דפליג התם היא לסברת רביה דאית ליה מין ומינו לא בטל והא דנקט גבי מי רגלים לישנא דרביה נקט אע\"פ שאין צריך דמי רגלים הן מין מים ובתר הכי קאמר אמר רבא בדלי שתוכו טהור וגבו טמא וכו' כך היא גירסת רבינו כמ\"ש הכ\"מ וקאי אברייתא דלעיל דלי שיש בו יין לבן וחלב דפליגי רבנן ור\"י כמ\"ש לעיל ודוק נ\"ל והנה מ\"ש הכ\"מ שם בתחילת דבריו וז\"ל פרק התערובת עלה ע\"ח אמרינן נותן טעם ברוב אי הוי דאורייתא תנאי היא דתניא דלי שיש בו יין לבן וכו' במחילה מכבודו לא דק בזה אדרבא מהאי סוגיא משמע דלכ\"ע נותן טעם ברוב דאורייתא ולא קאמר תנאי היא אלא אהא מילתא אי אמרינן רואין ודוק:"),
            BookLine(956, "<b>בא\"ד</b> ורמינהו דהכא אמתני' קאי דקאמר ר\"י אין דם מבטל דם וכו' יש מקשים לפי מ\"ש התוס' לעיל כיון דהאי דלי יש בו חלב עד רובו לא מחלחלי מיא מאי קושיא דילמא אף דלא בטלי מי חטאת משום דמין במינו לא בטל מ\"מ כיון דלא הוי רובא בדלי לא חצצי דמחלחלי מיא בשלמא לפרש\"י דקושיא היא דנימא רואין א\"כ אי אמרי' רואין אפשר אי הוי יין היה מהפך מראית המים (והנה) [לוח הטעיות חק נתן: והוה] כאילו כולו יין וחייצי אבל לפי' התוס' קשה מאי מקשה ונ\"ל הא דכתבו התוס' עד רובו לא מחלחלי מיא לאו דוקא רובו ה\"ה אפי' פחות מחציו לא מחלחלי מיא ולא אתו לאפוקי אלא אם הוא דבר מועט מחלחלי מיא א\"נ דשאני מי חטאת כיון שיש בו אפר חטאת לא מחלחלי מיא ודוק:"),
            BookLine(957, "<b>בא\"ד</b> וי\"ל דלא שמעינן לר\"י רואין אלא במין בשאינו מינו וכו' אבל במין במינו גמור לא שמעינן ליה דאית ליה רואין יש מקשים דא\"כ מאי פריך המקשה לעיל ועוד תניא ר\"י אומר רואין אותו כאילו הוא יין אדום מאי קושיא דילמא כי אית ליה לר\"י רואין במין בשאינו מינו אבל במין ומינו אף לר\"י לית ליה רואין ואנן קיימי' במין ומינו גמור דברובא וי\"ל שלא כתבו התוס' דלר\"י במין ומינו גמור לית ליה רואין אלא לבתר דידעי' האי ברייתא דקתני מי חטאת סגי ברובא ולא מצי לאוקמא כרבנן דמתני' משום דאית להו רואין אפילו במין ומינו גמור כדקתני במתני' נתערב בדם בהמה וכו' רואין אותו וכו' וא\"כ מי חטאת אמאי לא אמרי' רואין אבל לר\"י מצי לאוקמא משום דלא שמעינן ליה דאמר רואין אלא במין בשאינו מינו אבל מקמי דלא ידעינן האי ברייתא לא הוה ידעינן לחלק דמאי שנא כדאשכחן לרבנן דמתני' ודוק:"),
            BookLine(958, "<h2>דף עט.</h2>"),
        )
        assertEquals(
            listOf(
                Match(949, TOSAFOT, 849),
                Match(950, TOSAFOT, 850),
                Match(951, TOSAFOT, 852),
                Match(952, TOSAFOT, 854),
                Match(953, TOSAFOT, 855),
                Match(954, TOSAFOT, 855),
                Match(955, TOSAFOT, 855),
                Match(956, TOSAFOT, 855),
                Match(957, TOSAFOT, 855),
            ),
            DibburHamatchilLinks.align(book, zevachimTosafot78, emptyList()),
        )
    }

    @Test
    fun aBaadQuotingTheNextAmudMovesStraightToTheCommentHoldingIt() {
        // צאן קדשים על זבחים 2775-2777, after `ד"ה דלי שהוא מלא כו'` (852): `אע"ג דחשיבי ליה קצת מין במינו`,
        // `לא יתכן ליישב הא דנקט מלא`, `וי"ל בשביל המיעוט שלא יתבטל …` are Tosafot 855, the second comment of
        // עט.; 2774, `וגם שווין בחזותא וקתני`, holds too few of its words in a row to move and is not linked.
        val book = listOf(
            BookLine(2759, "<h2>דף עח:</h2>"),
            BookLine(2765, "<b>תוס'</b> ד\"ה ונשער כו' ושאינו מינו היה כו' כצ\"ל:"),
            BookLine(2773, "<b>ד\"ה</b> דלי שהוא מלא כו' נתערבו במים רואין אותן כאלו הן יין נתערבו במי רגלים אחרים רואין אותן כאלו הן יין במים אם בטל כו' כצ\"ל: ועיין בר\"ש מס' טהרות פ\"ד שמביא תוס':"),
            BookLine(2774, "<b>בא\"ד</b> וגם שווין בחזותא וקתני כו' כצ\"ל:"),
            BookLine(2775, "<b>בא\"ד</b> אע\"ג דחשיבי ליה קצת מין במינו כו'. פי' דקשה לתוספת השתא דכתבו דהתם מין בשאינו מינו הוא לפ\"ז מאי פריך לעיל מר\"י ועוד תניא ר\"י אומר כו' דלמא כי אית ליה לר\"י רואין במין בשאינו מינו אבל מין במינו ברובא מ\"ה כתבו דחשיבי ליה קצת מין במינו כיון דשוין בחזותא:"),
            BookLine(2776, "<b>בא\"ד</b> לא יתכן ליישב הא דנקט מלא כו'. פי' בשלמא לפרש\"י נקט מלא איידי דנקט גבי מי רגלים מלא אבל לפירוש התוספות דגורסים כאלו הן יין ואם בטל מראיהן טהורים ולא משום השקה לפ\"ז אין נפקותא במי רגלים במלא ולמה נקט מלא במי רוקין:"),
            BookLine(2777, "<b>בא\"ד</b> וי\"ל בשביל המיעוט שלא יתבטל אמרינן רואין המיעוט או הרוב בין להקל כו' וכצ\"ל. פירוש דמ\"ה אמרינן במתני' רואין מן המבטל ולקולא דאי אמרינן רואין בבטל דהיינו הדם לחומרא נתבטל המיעוט הדם ובדלי אמרינן רואין מן הבטל ולחומרא דאי אמרינן רואין במבטל ולקולא נתבטל המיעוט היינו היין והחלב מ\"ה אמרינן רואין מן המבטל היינו הרוב ולקולא ובדלי אמרינן רואין מן הבטל המיעוט היין והחלב ולחומרא:"),
            BookLine(2778, "<h2>דף עט.</h2>"),
        )
        assertEquals(
            listOf(Match(2773, TOSAFOT, 852), Match(2775, TOSAFOT, 855), Match(2776, TOSAFOT, 855), Match(2777, TOSAFOT, 855)),
            DibburHamatchilLinks.align(book, zevachimTosafot78, emptyList()).filter { it.bookLineIndex >= 2773 },
        )
    }

    @Test
    fun aRefutedDibburGoesToTheRivalTheQuoteOpensInWhenNoneOfTheOthersHoldsItsStart() {
        // ברכת הזבח על זבחים 1348: `ד"ה והרי שחיטה כו' בה וחד דיבורא הוא כו' ור"מ דתמורה` is not Rashi 1452 (`והרי
        // שחיטה - דקתני מתני' …`). 1453 and 1454 hold its words nearly alike (`וחד דיבורא הוא`), but only 1453
        // holds where the quote begins, `יש בה וחד דיבורא הוא`: it is taken on that, not for being next to 1452.
        val book = listOf(
            BookLine(1340, "<h2>דף ל.</h2>"),
            BookLine(1345, "<b>רש\"י</b> ד\"ה אין רישא כו' דבתרווייהו פליגי כו' הס\"ד:"),
            BookLine(1346, "<b>ד\"ה</b> הרי זו כו' תמורת עולה תמורת שלמים ה\"ז כו' על הקדושה כצ\"ל והד\"א והס\"ד:"),
            BookLine(1347, "<b>ד\"ה</b> ה\"ג איבעי' להו ושלמים מהו מיהו כו' ותרווייהו חיילא או דלמא כו' שלמים וחיילי הד\"א והס\"ד:"),
            BookLine(1348, "<b>ד\"ה</b> והרי שחיטה כו' בה וחד דיבורא הוא כו' ור\"מ דתמורה כו' ר' יודא אמר הס\"ד וכצ\"ל:"),
        )
        val rashi = listOf(
            CommentaryLine(1440, "רש\"י על זבחים, כט:, יז, א", "<b><b></b><i></i>מדרישא בשתי עבודות</b> - דקתני בהדיא כיצד לא קרב המתיר כמצותו שחט חוץ לזמנו וקבל והלך חוץ למקומו:"),
            CommentaryLine(1441, "רש\"י על זבחים, כט:, יז, ב", "<b><b></b><i></i>סיפא נמי</b> - כזית למחר כזית בחוץ דפליגי בה ר' יהודה ורבנן:"),
            CommentaryLine(1442, "רש\"י על זבחים, כט:, יז, ג", "<b><b></b><i></i>בשתי עבודות</b> - קא מיירי והאי דהדר נקיט ליה לאשמועינן צירוף כחצי זית דלא אשמועינן ברישא:"),
            CommentaryLine(1444, "רש\"י על זבחים, ל., א, א", "<b><b></b><i></i>אין רישא בשתי עבודות</b> - דהא מפרש בהדיא סיפא איכא לאוקמא דבתרוייהו פליגי:"),
            CommentaryLine(1445, "רש\"י על זבחים, ל., ב, א", "<b><b></b><i></i>היינו דקתני זה הכלל</b> - לאיתויי עבודה אחת:"),
            CommentaryLine(1446, "רש\"י על זבחים, ל., ג, א", "<b><b></b><i></i>תנן התם</b> - במסכת תמורה:"),
            CommentaryLine(1447, "רש\"י על זבחים, ל., ג, ב", "<b><b></b><i></i>הרי זו תמורת עולה תמורת שלמים</b> - שהעמיד בהמת חולין אצל שתים אחת עולה ואחת שלמים ואמר הרי זו תמורת עולה תמורת שלמים הרי זו תמורת עולה תפוס לשון ראשון ואין קדושה חלה על קדושה:"),
            CommentaryLine(1448, "רש\"י על זבחים, ל., ד, א", "<b><b></b><i></i>הואיל ואי אפשר לקרות שתי שמות כאחת</b> - והוצרך להקדים זה אחר זה:"),
            CommentaryLine(1449, "רש\"י על זבחים, ל., ד, ב", "<b><b></b><i></i>דבריו קיימין</b> - ותרעה ותימכר ויביא בדמי חציה עולה ובדמי חציה שלמים וכן מפרש בתמורה:"),
            CommentaryLine(1450, "רש\"י על זבחים, ל., ה, א", "<b><b></b><i></i>ה\"ג איבעיא להו הרי זו תמורת עולה ושלמים מהו</b> - מי אמרי' הא דפליג ר' מאיר ואמר תפוס לשון ראשון משום דאמר תמורת תמורת תרי זימני והוה ליה כנמלך אבל הכא דאמר תמורת עולה ושלמים חד דיבורא הוא ותרוייהו חיילי או דלמא תפוס לשון ראשון לעולם ופשטה קדושת עולה בכולה ותו לא אתו שלמים וחיילי:"),
            CommentaryLine(1451, "רש\"י על זבחים, ל., ה, ב", "<b><b></b><i></i>לחצות מהו</b> - את\"ל פשטה קדושת עולה בכולה אמר הרי (זו) בהמה זו לחצות לעולה ושלמים מאי האי חד דיבורא הוא ואין זה חל בלא זה או דלמא כיון דפשטה בפלגא פשטה בכולה ולא אתו שלמים וחיילי:"),
            CommentaryLine(1452, "רש\"י על זבחים, ל., ז, א", "<b><b></b><i></i>והרי שחיטה</b> - דקתני מתני' לאכול כזית למחר כזית בחוץ:"),
            CommentaryLine(1453, "רש\"י על זבחים, ל., ז, ב", "<b><b></b><i></i>דכי לחצות דמי</b> - דלאו מיהדר אימלוכי שהרי כמה זיתים יש בה וחד דיבורא הוא ופליגי וקא\"ר יהודה תפוס לשון ראשון ור' מאיר דתמורה בשיטת רבי יהודה דמתניתין קאי דאמרינן בשמעתין ר\"מ בשיטת רבי יהודה אמרה:"),
            CommentaryLine(1454, "רש\"י על זבחים, ל., ח, א", "<b><b></b><i></i>אמר ליה מי סברת אינה לשחיטה אלא לבסוף</b> - דלהוי הך תרתי מחשבות בסוף שחיטה וחד דיבורא הוא ואפי' הכי נימא ר' יהודה תפוס לשון ראשון:"),
            CommentaryLine(1455, "רש\"י על זבחים, ל., ח, ב", "<b><b></b><i></i>ישנה לשחיטה מתחילה ועד סוף</b> - וכי היכי דמהניא מחשבה בסוף מהניא בתחילתה ומתוקמא מתני' כגון דאמר שחיטת סימן ראשון חוץ לזמנו ובשחיטת סימן שני חוץ למקומו ואית ליה לרבי יהודה מפגלים בחצי מתיר דהיינו חד סימן ותרי דבורי נינהו ואיפגל ליה מדבורא קדמאה אבל לחצות דחד דבור הוא מודי (ומהכא שמעינן דרבא אליבא דר\"מ סבירא ליה אינה לשחיטה אלא בסוף מדיליף עדיין היא מחלוקת ממתני' והיינו דאמר בתמיד נשחט (פסחים דף סג.) נימא קסברי אחרים אין לשחיטה אלא לבסוף וכדרבא דאמר רבא עדיין היא מחלוקת ממתני' דתמורת עולה ושלמים כלחצות דאחרים היינו רבי מאיר ורבא מוקי דלרבי מאיר אינה לשחיטה אלא לבסוף):"),
            CommentaryLine(1456, "רש\"י על זבחים, ל., ט, א", "<b><b></b><i></i>הרי קמיצה</b> - דפליגי רבי יהודה ורבנן בה בפרק קמא דמנחות (דף יב.) כי מחשב לאכול כזית למחר כזית בחוץ כו':"),
        )
        assertEquals(listOf(Match(1348, RASHI, 1453)), DibburHamatchilLinks.align(book, emptyList(), rashi).filter { it.bookLineIndex == 1348 })
    }

    @Test
    fun aRefutedDibburIsNotLinkedToTheNeighbourOfRivalsHoldingTheQuoteAlike() {
        // Two comments hold the quote alike: eight of its twelve words in pairs, its first four words in a
        // row, a pair no other has. The one next to the comment named is no more the one meant than the other.
        val book = listOf(
            BookLine(0, "<h2>דף ב.</h2>"),
            BookLine(1, "תוס' ד\"ה הלכה. אמירת תפילה בכוונה מועילה לקבלת בקשה ושמירת מצוה בשמחה מביאה ברכה תמיד."),
        )
        val tosafot = listOf(
            CommentaryLine(1, "תוספות על ברכות, ב., א, א", "הלכה - כמה מילים אחרות בלבד"),
            CommentaryLine(2, "תוספות על ברכות, ב., א, ב", "ראשון - אמירת תפילה בכוונה מועילה הערה נוספת לקבלת בקשה ושמירת מצוה"),
            CommentaryLine(3, "תוספות על ברכות, ב., א, ג", "אחר - כאן מילים זרות"),
            CommentaryLine(4, "תוספות על ברכות, ב., א, ד", "שלישי - אמירת תפילה בכוונה מועילה הערה נוספת בשמחה מביאה ברכה תמיד"),
        )
        assertEquals(emptyList(), DibburHamatchilLinks.align(book, tosafot, emptyList()))
    }

    @Test
    fun twoWordsOfTheDibburAreNoProofWhileACommentOfTheAmudBeforeOpensWithThree() {
        // שפת אמת על פסחים 108 under `דף טו.`: `בתוס' ד"ה ולד טומאה דרבנן פי' הקונט' כו' והקשה ר"י דאורליניש` is
        // Tosafot 160, `ולד טומאה דרבנן`, on יד:; טו.'s `ולד טומאה דאורייתא` opens with two of its words only. It is
        // not linked, nor its בא"ד (`ולפירש"י אינה מן המדה`, 160 too).
        val book = listOf(
            BookLine(107, "<h3>דף טו.</h3>"),
            BookLine(108, "<b>בתוס' ד\"ה</b>, ולד טומאה דרבנן פי' הקונט' כו' והקשה ר\"י דאורליניש א\"כ היכי יליף כו' מכלי שנטמא במשקין דטעון עיבור צורה כ\"ש. ואפ\"ל קצת שיטת רש\"י ולומר דבאמת צ\"ע למה עשו קולא בטומאת משקין לכלי יותר מכל טומאות דרבנן דשורפין עליהם. (כנראה מדברי התוס' בנדה (ל\"ד.) ד\"ה וזובו דדוקא היכא דליכא דררא דטומאה דאורייתא אין שורפין. ועי' בר\"ש (פ\"ב דזבים מ\"א) שהאריך בזה]. ואדרבה כיון דכל הגזירה במשקין לטמא כלי הוא אטו משקין דזב וזבה כדאי' בשבת (י\"ד:) דבדידהו מה\"ת טעון שריפה ובכ\"מ כעין דאורייתא תיקון. ע\"כ י\"ל דדוקא לדידן דקיי\"ל טומאת משקין לטמא אחרים דרבנן א\"כ הוי טומאת משקין לכלי כמו גזירה לגזירה דמה\"ת גם אוכל אינו מטמא לכן הקילו שלא לשרוף עליהן תרומה. משא\"כ למתני' דהכא דקאי בשיטת מ\"ד דמשקין מטמא אחרים מה\"ת כדאמר רבא ש\"מ מדרע\"ק כו' ומסתמא גם ר\"ח לא פליג אהא לכך ס\"ל לרש\"י דלדידהו שורפין תרומה וקדשים בטומאת משקין לכלי. מיהו עיקר הדין לא נתברר לי בכל טומאות דרבנן דלשון רש\"י (פ\"ק דשבת ט\"ו.) ד\"ה עבדו משמע דבכל טומאות דרבנן אין שורפין תרומה וקדשים [וכ\"מ ברש\"י במנחות (ק\"ב:) ד\"ה כי קאמרי' ע\"ש] ולפ\"ז קושית התוס' קאי גם אליבא דמסקנא דמתני' מיירי בבשר שנטמא במשקין דמ\"מ למ\"ד טומאת משקין מדרבנן א\"כ צריכין עיבור צורה. ע\"כ אפשר דמכח זה הוכרח רש\"י לומר דס\"ל להגמ' כיון דשם טומאה דרבנן עליו נהי דאין לשורפו בלי עיבור צורה מ\"מ רשאין להוסיף טומאה אף שבהוספה זו יצטרך לשורפו מיד. כמו דאמרינן דתעובר צורתו אף דג\"כ אסור להביא קדשים לידי פסול מ\"מ כיון דרבנן טמאוהו התירו לעבר צורתו כן יכולין לטמאותו ג\"כ. ומ\"מ אכתי קשה לשיטת רש\"י הנ\"ל דכל טומאות דרבנן צריכין עיבור צורה כיון דגם אחר שנטמא מזה הבשר שנטמא באב הטומאה ג\"כ אין רשאין לשורפו אלא בעיבור צורה כיון דאין אוכל מטמא אוכל אלא מדרבנן כמ\"ש רש\"י בעצמו. א\"כ אי אפשר לשרוף שניהם ביום א' דזה שנטמא באב צריכין לשורפו מיד וזה טעון עיבור צורה. [ואין לומר דמיירי כשכבר עברה צורתו דא\"כ כבר הוא נותר ופשיטא דנשרפין ביחד לב\"ה לקמן דנותר וטמא נשרפין כאחת] וצ\"ע. ומ\"ש התוס' די\"ל דעיבור צורה היינו לינה בעלמא כו' פי' דאף בשלמים דנאכלין לב' ימים מ\"מ כל דלנו לילה א' מותר לשרפן. לא ידעתי מה טעם לסברא זו שיצטרך לינה ומה תועלת בלינה זו כיון דאינו נותר. וגם לא מצאתי בשום מקום שנסתפקו התוס' בפי' עיבור צורה:"),
            BookLine(109, "<b>בא\"ד</b> ולפירש\"י אינה מן המדה דר\"י כו' עי' מ\"ש המהרש\"א דלפ\"ז צ\"ל דגם בשבע פליגי. ובזה י\"ל קצת לשון רש\"י במתני' ד\"ה מדבריהן מ\"ש דאסורה מדאורייתא דמשמע דאיירי בשבע והיינו לרבותא דר\"י דגם בשבע פליגי. אבל לולי דברי התוס' הי' נראה לפרש לשיטת רש\"י דפליגי ר\"מ ור\"י בפי' ולד הטומאה דר\"ח דכן משמע לשון הגמ' נימא קסבר ר\"מ כו' ור\"י פליג ע\"ז [וסובר דר\"ח סגה\"כ מיירי בוולד הטומאה דאורייתא ומשו\"ה אמר אינה היא המדה]:"),
        )
        val tosafot = listOf(
            CommentaryLine(158, "תוספות על פסחים, יד:, יא, א", "<b><b></b><i></i>התם פסול וטמא והכא טהור וטמא</b> - וקשה לר\"י בשלמא למ\"ד אוכל מטמא אוכל א\"ש דלא יליף איסורא דרבנן בשעה ששית מפסול דאורייתא אבל למ\"ד אין אוכל מטמא אוכל מדאורייתא אמאי לא יליף שפיר כמו שמותר לעשות מפסול דאורייתא ראשון דאורייתא ה\"נ מותר לעשות מאיסורא דרבנן שני דרבנן כדקמדמי בסמוך דקאמר נימא דקסבר ר\"מ כו' ואור\"י דלא דמי דמקלקול דאורייתא שיכול לקלקלו עוד יותר אין ללמוד שיוכל לקלקל קלקול דרבנן יותר אפי' בקלקול דרבנן אבל בסמוך מדמי שפיר קלקול איסור דרבנן לקלקול שלישי דרבנן תדע דהא ר' יוסי דס\"ל לקמן (טז.) טומאת משקין לטמא אחרים דאורייתא וה\"ל וולד טומאה דר' חנינא דאורייתא לא יליף מיניה איסורא דרבנן שיהא מותר לעשותו שני דרבנן דלמ\"ד אין אוכל מטמא אוכל כששורפו עם טמאה לא הוי אלא שני דרבנן וא\"ת למאי דמוקים לה בולד טומאה דרבנן ר' חנינא נמי מוסיף אדר' עקיבא דמר\"ע דאמר פסול מדאורייתא מותר לעשותו ראשון לא שמעינן שיהא שלישי דרבנן מותר לעשותו שני ובירושלמי פריך לה וקאמר למ\"ד בולד טומאה דרבנן לא בא ר\"ע אלא לפחות תיפתר בטבול יום דבית הפרס שהוא מדבריהם אך שמחליף דברי רבי יוחנן לבר קפרא:"),
            CommentaryLine(159, "תוספות על פסחים, יד:, יב, א", "<b><b></b><i></i>באב הטומאה דאורייתא</b> - נראה לר\"י דלהכי נקט דאורייתא משום דאיכא אב הטומאה דרבנן כגון מעת לעת שבנדה ובית הפרס וארץ העמים והרבה כיוצא בהן והא דנקט דאורייתא לא נפקא מינה מידי למ\"ד אין אוכל מטמא אוכל דמ\"מ לא מטמא אלא מדרבנן ולא נקט דאורייתא אלא משום דבעי למימר ולד טומאה דרבנן דהוי דווקא דרבנן:"),
            CommentaryLine(160, "תוספות על פסחים, יד:, יב, ב", "<b><b></b><i></i>ולד טומאה דרבנן</b> - פ\"ה כגון כלי שנטמא במשקין והק' ה\"ר יעקב דאורלינ\"ש א\"כ היכי יליף רבי מאיר מדברי ר' חנינא הא בשר קודש שנטמא מכלי שנטמא במשקין אינו נשרף אלא בעיבור צורה כדמוכח במס' חגיגה (דף כב. ושם) ובפ' על אלו מומין (בכורות דף לח. ושם) דקאמר כלי שנטמא במשקין מאחוריו תוכו ואזנו ואוגנו וידיו טהורין דעבוד בהו רבנן היכרא דלא לישרוף עליה תרומה וקדשים ומאחר שנעש' נותר אפי' היה טהור לגמרי מותר לשורפו עם הטמא' כדמוכח לקמן (טו ע\"ב) מיהו אי עיבור צורה היינו לינה בעלמא אע\"ג דלא הוי נותר לא קשה מידי ולפרש\"י אינה היא מן המדה דר' יוסי היינו דלא מדמינן איסור דרבנן לטומאה דרבנן ונראה לר\"י דוולד טומאה דרבנן היינו כדמפרש ר' ירמיה הכא בבשר שנטמא במשקין ור' מאיר לטעמיה וכו' ור' יוסי לטעמיה דאמר טומאת משקים לטמא אחרים דאורייתא אע\"ג דבכלי שנטמא במשקין אין שורפין קדשים אלא בעיבור צורה בשאר טומאה דרבנן שורפין דלא כל הטומאות שוות ואור\"י דלמ\"ד אוכל מטמא אוכל לא איצטריך לאוקמא לעיל בולד ולד אלא לרבי יוסי דאמר משקין לטמא אחרים דאורייתא והוי ולד טומאה דאורייתא אבל לרבי מאיר דהוי ולד טומאה דרבנן בלא ולד ולד איכא תוספת טומאה דמעיקרא טמא דרבנן והשתא כששורפין טמא דאורייתא הקשה ר\"י למ\"ד אין אוכל מטמא אוכל מדאוריי' א\"כ לר' יוסי לא משכחת שלישי דאורייתא אלא שנגע שלישי במשקין שנגעו באוכל ראשון א\"כ מאי תוספת טומאה איכא כששורפו עם הבשר שנטמא באב הטומאה דכיון דאין אוכל מטמא אוכל לא הוי שני אלא מדרבנן ובלאו הכי הוי שני דרבנן כיון שנטמא מן המשקין דהוי תחלה ואור\"י דאכתי לא נגזרה גזירה דכל הפוסל התרומה מטמא משקין להיות תחלה כדפי' לעיל א\"נ דהאי שלישי נטמא בעצים ולבונה כדפירש ר\"ת לקמן גבי רביעי בקדש וסבירא ליה השתא דחיבת הקודש מהני למימני ביה ראשון ושני אע\"ג דר\"ל בעי לה (לקמן דף כ.) ולא איפשיט:"),
            CommentaryLine(161, "תוספות על פסחים, יד:, יב, ג", "<b><b></b><i></i>דמדאורייתא טהור מעליא הוא</b> - הקשה ר\"י הניחא למ\"ד אוכל מטמא אוכל יליף שפיר איסור דרבנן לעשותו שני משלישי מדרבנן אע\"ג דאיסור הוי כמו פסול ולעיל משמע דטמא ופסול אינם שוין דחשיב ליה הוסיף מ\"מ בטומאה דרבנן לא משמע ליה לחלק אלא למאן דסבר אין אוכל מטמא אוכל מדאורייתא מאי קסבר אי קסבר דיש להשוותם א\"כ בלא שום ראיה יהא איסור דרבנן מותר לעשותו שני דרבנן ואי קסבר דאין להשוותם אם כן היכי יליף משלישי וי\"ל דלא יליף טפי אלא מכיון דחזינא דשלישי שהוא מקולקל דרבנן מותר לעשותו שני א\"כ אין לחלק בין דרבנן לדאורייתא וילפינן איסורא דרבנן מפסול דאורייתא לרבי עקיבא דמותר לעשותו טמא ואור\"י דהא דשרי ר' יהושע במתני' לשרוף תלויה עם הטמאה לר' יוסי היינו תלויה דאורייתא דלדידיה שלישי דרבנן אסור לעשות שני:"),
            CommentaryLine(163, "תוספות על פסחים, טו., ב, א", "<b><b></b><i></i>ולד טומאה דאורייתא</b> - הכא דקיימינן אליבא דר\"ל לא אשכחן שלישי דאורייתא למ\"ד אין אוכל מטמא אוכל אלא ע\"י משקין ואז הוי שני דרבנן ומאי תוספת איכא וצ\"ל דלא נגזרה גזרה עדיין דכל הפוסל וכו' כדפי' וע\"י עצים ולבונה ליכא לאוקמא דר\"ל הוא דבעי בפ\"ב דחולין (דף לו.) אי מהני חיבת הקודש למימני ביה ראשון ושני והא דנקט ר\"ל ולד טומאה דאורייתא כלומר אפי' אם נאמר בולד טומאה דאורייתא איכא לפרושי מדבריהם דר' אליעזר ור' יהושע א\"נ נקט דאורייתא לאוקמא אפי' לר\"א אבל לר' יהושע אפי' שלישי דרבנן מותר לעשותו שני וכן חמץ בשש שעות שהוא איסור דרבנן יליף ר\"מ מדבריו של רבי יהושע: "),
            CommentaryLine(164, "תוספות על פסחים, טו., ב, ב", "<b><b></b><i></i>מדברי ר\"א ור' יהושע</b> -  והא דתני במתני' מילתיה דר' חנינא ור\"ע משום דר' יוסי קטעי וסבר דר\"מ מר' חנינא סגן הכהנים קאמר כדקאמר בסמוך:"),
            CommentaryLine(165, "תוספות על פסחים, טו., ג, א", "<b><b></b><i></i>חבית שנולד לה ספק טומאה</b> - פירש הקונטרס כגון שנכנס שם אדם טמא ולא ידעינן אי נגע אי לא נגע וקשה לריב\"א אי ברה\"י ספיקו טמא ואי ברה\"ר ספיקו טהור ונראה לר\"י לפרש כגון שתי חביות ברה\"י ונגע באחת מהן ואינו יודע באיזה מהן נגע דהשתא שתיהן תלויות דבר תורה דלא ילפינן מסוטה דברשות היחיד ספקו טמא אלא דבר שיכול להיות אמת כעין סוטה אבל הכא דודאי אחת מהן טהורה אין לטמאות שתיהן מספק כדתנן בפרק שני נזירים (נזיר ד' נז.) ב' נזירים שאמר להם אחד ראיתי אחד מכם שנטמא מביאין קרבן טומאה וטהרה ומפרש בגמ' דהוי ספק טומאה ברה\"י ואפ\"ה לא אמרי' דכל אחד יביא קרבן טומאה משום דודאי לא נטמא רק אחד מהן:"),
        )
        assertEquals(emptyList(), DibburHamatchilLinks.align(book, tosafot, emptyList()))
    }

    // חמדת שלמה על יבמות 35-36, under `דף ו:`, and Tosafot's comments on ה: to ו: (lines 58-69 of the v42 DB).
    private val chemdatShlomoTosafot = listOf(
            CommentaryLine(58, "תוספות על יבמות, ה:, יג, א", "כולכם חייבין בכבודי - מאני ה' דסיפא דקרא קדריש וא\"ת ומנלן דקאי טפי אשבתות מכבוד אב ואם וכן בסמוך גבי מקדש וי\"ל דכבוד הקב"),
            CommentaryLine(59, "תוספות על יבמות, ה:, יד, א", "טעמא דכתב רחמנא את שבתותי תשמורו הא לאו הכי דחי - פירוש דמהכא ילפינן דבעלמא דחי דלא איצטריך הכא למכתב דלא דחי דמהיכא תיתי דמפסח ומילה ותמיד לא אתי דמה לכבוד אב ואם שכן הכשר מצוה וא\"ת אי בעלמא דחי א\"כ קרא דכלאים בציצית למה לי ויש לומר דאיצטריך לכדרבא ולתנא דבי רבי ישמעאל נמי איצטריך דלא נדרוש הכנף מין כנף דוקא צמר לצמר ופשתים לפשתים ועוד ס\"ד דלא לידחי עשה דציצית לאו דכלאים שאין שוה בנשים למ\"ד נשים פטורות מציצית ולעיל דהוה בעי למילף מעשה דמצורע דלידחי עשה את ל\"ת (ועשה) משמע דבעי למילף מהתם אפילו כלאים בציצית:"),
            CommentaryLine(61, "תוספות על יבמות, ו., ב, א", "ניגמר מהכא דלא דחי - משמע דאי איירי בשחיטה ובישול ניחא ותימה דמנא ליה לתנא לאוקמי קרא בשחיטה ובישול לאשמועינן דבעלמא דחי אדרבה נוקמה בלאו דמחמר ונגמר "),
            CommentaryLine(62, "תוספות על יבמות, ו., ג, א", "והא תנא בעלמא קאי ולא קפריך - קשה דמשמע דאי איירי בשחיטה ובישול ניחא ליה ואדרבה כ\"ש דקשה טפי דהיכי יליף דהיטמא ולא תחזיר"),
            CommentaryLine(64, "תוספות על יבמות, ו., יב, א", "יכול יתיירא אדם מבית המקדש - גבי אביו לא הוצרך לומר כן דפשיטא שלא ישתחוה לו לשם אלהות אבל גבי המקדש "),
            CommentaryLine(66, "תוספות על יבמות, ו:, ז, א", "מושבות דכתב רחמנא למה לי - והא דדרשינן בפ\"ק דשבת (דף כ.) בכל מושבות אי אתה מבעיר אבל אתה מבעיר במדורת בית המוקד היינו מש"),
            CommentaryLine(67, "תוספות על יבמות, ו:, י, א", " או אינו אלא אפילו בשבת. משום מה לי חומרא רבה מה לי חומרא זוטא הקשה ה\"ר יהודה כהן היכא בעי לאוקמי רב"),
            CommentaryLine(68, "תוספות על יבמות, ו:, יב, א", "טעמא דכתב רחמנא לא תבערו הא לאו הכי דחי - בסמוך מוכח דלא בעי למימר השתא מדאיצטריך לא תבערו לאסור מכלל דבעלמא דחי דמפרש דאי לאו לא תבערו ה\"א דלידחי כמו בכלאים בציצית דמה לי חומרא רבה ומה לי חומרא זוטא ואיצטריך לא תבערו לגופיה א\"נ השתא נמי מדאצטריך כדלעיל ואין חושש על או אינו:"),
            CommentaryLine(69, "תוספות על יבמות, ו:, יג, א", "לא רבי יוסי - ואו אינו דקאמר משום דשבת עשה ול\"ת (וה\"ק או אינו אלא אפי' מיתת ב\"ד) א\"נ משום דשאני לאוי דשבת דחמירי:"),
    )

    @Test
    fun aQuoteHeldByACommentOpeningAlikeTwoAmudsBackMovesTheParagraphThere() {
        // חמדת שלמה על יבמות 35 under `דף ו:`: `תוס' ד"ה טעמא דכתב רחמנא ולתנא דבר"י נמי איצטריך כו' ועוד ס"ד דלא
        // לידחי עשה דציצית לאו דכלאים …` quotes Tosafot 59 on ה:, `טעמא דכתב רחמנא את שבתותי תשמורו`, which goes on
        // `ולתנא דבי רבי ישמעאל נמי איצטריך … ועוד ס"ד דלא לידחי עשה דציצית לאו דכלאים`, not ו:'s 68, `טעמא דכתב רחמנא
        // לא תבערו`, which opens with the same three words and has only `נמי` and `דלא`. The quote begins in 59 once
        // `דבר"י` is read out as it spells it.
        val book = listOf(
            BookLine(34, "דף ו:"),
            BookLine(35, "תוס' ד\"ה טעמא דכתב רחמנא ולתנא דבר\"י נמי איצטריך כו' ועוד ס\"ד דלא לידחי עשה דציצית לאו דכלאים שאינו שוה בנשים כו' מכאן קש' על מ\"ש בס' כפות תמרים."),
        )
        assertEquals(listOf(Match(35, TOSAFOT, 59)), DibburHamatchilLinks.align(book, chemdatShlomoTosafot, emptyList()))
    }

    @Test
    fun aCommentOpeningAlikeTwoAmudsBackHoldingTheQuoteButNotWhereItBeginsLeavesTheParagraphUnlinked() {
        // As חמדת שלמה 35, but the quote opens with words of his own: 59 holds what follows `כו'`, so 68 is refuted,
        // and the opening alike is no reason to move there.
        val book = listOf(
            BookLine(34, "דף ו:"),
            BookLine(35, "תוס' ד\"ה טעמא דכתב רחמנא וקשה לי טובא כו' ועוד ס\"ד דלא לידחי עשה דציצית לאו דכלאים שאינו שוה בנשים כו' מכאן קש' על מ\"ש בס' כפות תמרים."),
        )
        assertEquals(emptyList(), DibburHamatchilLinks.align(book, chemdatShlomoTosafot, emptyList()))
    }

    // רש"י על נדה לה: (lines 1732-1747 of the v42 DB).
    private val niddahRashi = listOf(
            CommentaryLine(1732, "רש\"י על נדה, לה:, יז, ב", "<b><b></b><i></i>וסיפא לקולא</b> - דכיון דלא פסקה לא נסתם מעין טהור:"),
            CommentaryLine(1733, "רש\"י על נדה, לה:, יט, א", "<b><b></b><i></i>קס\"ד דפסקה</b> - יום או שנים לאחר שבועים ומשום הכי מטמא לח ויבש דממעין טמא בא והתורה לא טהרתו לב\"ה אלא ביומי וטבילה:"),
            CommentaryLine(1734, "רש\"י על נדה, לה:, יט, ב", "<b><b></b><i></i>אלא ללוי</b> - הא ממעין טהור אתא דכי פסקה נסתם הטמא:"),
            CommentaryLine(1741, "רש\"י על נדה, לה:, כג, א", "<b><b></b><i></i>ומודים ביולדת בזוב שמטמאה</b> - ואוקימנא כשעברו ימי לידתה ולא ספרה אחריהן ז' נקיים וקס\"ד הכא נמי דפסקה אחר שבועים ומשום הכי מטמא דממעיין טמא אתו והתורה לא טהרתו עד שתשב ז' נקיים כדין זבה:"),
            CommentaryLine(1744, "רש\"י על נדה, לה:, כו, ב", "<b><b></b><i></i>דהני מילי</b> - דהוי דם טוהר לאחר ימי לידה ביולדת גרידתא אבל ביולדת בזוב דבעיא ספורים כל זמן שלא ספרה הוי דמה כדם זיבה דהא מחד מעין אתי ותורה לא טהרתו עד שתספור כדכתיב ואחר תטהר אחר אחר לכולן:"),
            CommentaryLine(1746, "רש\"י על נדה, לה:, כח, א", "<b><b></b><i></i>לרבות שמטמאה את בועלה כנדה ולרבות את הלילות כימים</b> - דלא תימא ימים כתיב:"),
            CommentaryLine(1747, "רש\"י על נדה, לה:, כח, ב", "<b><b></b><i></i>משום הכי בעיא</b> - הפסקה שבעה נקיים דממעין דמים טמאים אתי והתורה לא טהרתו עד שתספור שבעה נקיים כדכתיב דותה תטמא:"),
    )

    @Test
    fun aNoteInBracketsIsNoPartOfTheDibburOrTheQuote() {
        // איזהו מקומן על נדה 4725: `ד"ה משום הכי - [הפתחי נדה והר"ש מדעסוי כתבו שהוא דיבור חדש, וכן משמע במהרש"א].
        // והתורה לא טהרתו לב"ה אלא ביומי וטבילה` is the `ומשום הכי` inside Rashi 1733, `קס"ד דפסקה`, which his edition
        // prints as a dibbur of its own: the note is read past, and the quote, not 1747's two words `משום הכי`, decides.
        val book = listOf(
            BookLine(4700, "דף לה:"),
            BookLine(4722, "<h3>רש\"י</h3>"),
            BookLine(4724, "<b><big>ד\"ה</big> קס\"ד דפסקה - יום או שנים -</b> עי' בדברינו בגמ' ד\"ה קא ס\"ד דפסקה."),
            BookLine(4725, "<b><big>ד\"ה</big> משום הכי -</b> [הפתחי נדה והר\"ש מדעסוי כתבו שהוא דיבור חדש, וכן משמע במהרש\"א]. <b>והתורה לא טהרתו לב\"ה אלא ביומי וטבילה -</b> נראה דקאמר הכי לפי המסקנא, דהא השתא אכתי לא אסיק אדעתיה דפליגי ביומי או ביומי וטבילה - מהרש\"א עי\"ש."),
        )
        assertEquals(listOf(Match(4724, RASHI, 1733), Match(4725, RASHI, 1733)), DibburHamatchilLinks.align(book, emptyList(), niddahRashi))
    }

    @Test
    fun aBracketWithoutWordsOfHisOwnIsReadAsTheQuote() {
        // Brackets may hold the words he quotes (or corrects): without `כתבו`, `משמע`, `עי'` … they are read.
        val book = listOf(
            BookLine(4700, "דף לה:"),
            BookLine(4722, "<h3>רש\"י</h3>"),
            BookLine(4725, "ד\"ה משום הכי - [והתורה לא טהרתו לב\"ה אלא ביומי וטבילה] נראה דקאמר הכי לפי המסקנא."),
        )
        assertEquals(listOf(Match(4725, RASHI, 1733)), DibburHamatchilLinks.align(book, emptyList(), niddahRashi))
    }

    @Test
    fun aBaDOnTheLastCommentOfTheAmudIsNotTakenToOneOfTwoCommentsOfTheNextHoldingItAlike() {
        // Both comments of ב: have a dibbur of their own and all four quoted words; no quoted pair is one's alone. The
        // next amud's first comment is no continuation of the chain's: it is weighed as the second is, and they tie.
        val book = listOf(
            BookLine(0, "<h2>דף ב.</h2>"),
            BookLine(1, "תוס' ד\"ה הלכה."),
            BookLine(2, "בא\"ד אמירת תפילה בכוונה מועילה."),
        )
        val tosafot = listOf(
            CommentaryLine(1, "תוספות על ברכות, ב., א, א", "הלכה - כמה מילים אחרות בלבד"),
            CommentaryLine(2, "תוספות על ברכות, ב:, א, א", "ראשון - אמירת תפילה בכוונה מועילה"),
            CommentaryLine(3, "תוספות על ברכות, ב:, ב, א", "שני - אמירת תפילה בכוונה מועילה"),
        )
        assertEquals(listOf(Match(1, TOSAFOT, 1)), DibburHamatchilLinks.align(book, tosafot, emptyList()))
    }

    @Test
    fun aBaDFollowsALineContinuingItsCommentOverThePage() {
        // Sefaria prints the end of `הלכה` as a line of ב: without a dibbur of its own: the בא"ד goes on into it.
        val book = listOf(
            BookLine(0, "<h2>דף ב.</h2>"),
            BookLine(1, "תוס' ד\"ה הלכה."),
            BookLine(2, "בא\"ד אמירת תפילה בכוונה מועילה."),
        )
        val tosafot = listOf(
            CommentaryLine(1, "תוספות על ברכות, ב., א, א", "הלכה - כמה מילים אחרות בלבד"),
            CommentaryLine(2, "תוספות על ברכות, ב:, א, א", "אמירת תפילה בכוונה מועילה לקבלת בקשה"),
            CommentaryLine(3, "תוספות על ברכות, ב:, ב, א", "שני - אמירת תפילה בכוונה מועילה"),
        )
        assertEquals(listOf(Match(1, TOSAFOT, 1), Match(2, TOSAFOT, 2)), DibburHamatchilLinks.align(book, tosafot, emptyList()))
    }

    @Test
    fun aShortQuoteOfASameHeadOnThePreviousAmudDoesNotKeepTheNamedComment() {
        // ראש יוסף על פסחים 296–297, under דף טו.: the heading matches Tosafot 163,
        // but דלא מדמינן איסור לטומאה and לר"י לא משכחת שלישי דאורייתא discuss 160.
        // Three opening quoted words are too little to move the head. When only the
        // same-head rival holds them and the named comment holds no pair, abstain;
        // the following בא"ד must not inherit the refuted target either.
        val book = listOf(
            BookLine(294, "<h3>דף טו.</h3>"),
            BookLine(295, "בתוס' ד\"ה אב הטומאה לא נ\"מ למ\"ד אין אוכל כו' ולמ\"ד מטמא מ\"ה ההכרח להזכיר דאוריית' דאי דרבנן לא מצי לילף כלל. משא\"כ מדרבנן ויליף ע\"י צירוף כמ\"ש התוס' ד\"ה דמדאורייתא אין צורך לזה אלא אגב ולד כו':"),
            BookLine(296, "<b>בד\"ה</b> ולד טומאה. כו' דלא מדמינן איסור לטומאה. לכאורה דאין המדה דלא לומר ע\"י צירוף למ\"ד מדרבנן. וכפירוש רש\"י כאן. דהך אקומתא דוקא למ\"ד מדרבנן. וכדפרישנא התם ברש\"י וא\"כ באמת צ\"ל דר\"י אמר אין המדה דפסול תורה ראשון שפיר. אבל איסור דרבנן שני דרבנן לא ור\"ח משלישי דוקא שני. ולא היה להם לתוס' להזכיר איסור מטומאה כי זה שייך למ\"ד אוכל מטמא מ\"ה סובר דבדרבנן יש חילוק בין דרגות. ולכן פירש מהרש\"א, דסברתם דודאי ע\"י צירוף יש שפיר למילף אי איסור כמו פסול אלא דר\"י סובר דלא מדמינן כלל איסור לטומאה. כלומר לפסול וכמ\"ש ע\"ב ד\"ה נימא כו' והשתא א\"ש. מה שכתב רש\"י כאן. ולד דרבנן כלי במשקין דהוא למ\"ד מדרבנן. ולקמן דמסיק בשבע ד\"ה. וע\"כ נד מאקומתא זו דאל\"כ אמאי אין המדה. ומשני ר\"מ לטעמי'. ור\"י לטעמי' ומיהו באמת אין נ\"מ. דהתם למ\"ד אוכל מטמא. אלא דאין זכר לנו התם רק משבע ד\"ה שורפין נד וכאמור והבן ויתבאר: "),
            BookLine(297, "<b>בא\"ד</b> לר\"י לא משכחת שלישי. דאוריית' כו'. עיין מהרש\"א. וכוונתו דהא ודאי הך אוקומתא דכאן עכ\"פ. ר\"מ ור\"י יאמר דפליג'. לר\"מ מיירי בדרבנן. ולר\"ח מיירי בד\"ת. והוקשה להם איך יצויר שלישי ד\"ת לר\"י כיון דאין אוכל מטמא מ\"ה. וע\"כ באמצעות משקין. וא\"כ שני ושני. וכ\"ש לקמן לר' ירמי' פשיטא קשיא. ואהא תירצו דכאן יאמר ע\"י עצים ולבונה ולקמן ע\"כ כתי' קמא דאכתי לא גזרו: "),
        )
        val tosafot = listOf(
            CommentaryLine(158, "תוספות על פסחים, יד:, יא, א", "<b><b></b><i></i>התם פסול וטמא והכא טהור וטמא</b> - וקשה לר\"י בשלמא למ\"ד אוכל מטמא אוכל א\"ש דלא יליף איסורא דרבנן בשעה ששית מפסול דאורייתא אבל למ\"ד אין אוכל מטמא אוכל מדאורייתא אמאי לא יליף שפיר כמו שמותר לעשות מפסול דאורייתא ראשון דאורייתא ה\"נ מותר לעשות מאיסורא דרבנן שני דרבנן כדקמדמי בסמוך דקאמר נימא דקסבר ר\"מ כו' ואור\"י דלא דמי דמקלקול דאורייתא שיכול לקלקלו עוד יותר אין ללמוד שיוכל לקלקל קלקול דרבנן יותר אפי' בקלקול דרבנן אבל בסמוך מדמי שפיר קלקול איסור דרבנן לקלקול שלישי דרבנן תדע דהא ר' יוסי דס\"ל לקמן (טז.) טומאת משקין לטמא אחרים דאורייתא וה\"ל וולד טומאה דר' חנינא דאורייתא לא יליף מיניה איסורא דרבנן שיהא מותר לעשותו שני דרבנן דלמ\"ד אין אוכל מטמא אוכל כששורפו עם טמאה לא הוי אלא שני דרבנן וא\"ת למאי דמוקים לה בולד טומאה דרבנן ר' חנינא נמי מוסיף אדר' עקיבא דמר\"ע דאמר פסול מדאורייתא מותר לעשותו ראשון לא שמעינן שיהא שלישי דרבנן מותר לעשותו שני ובירושלמי פריך לה וקאמר למ\"ד בולד טומאה דרבנן לא בא ר\"ע אלא לפחות תיפתר בטבול יום דבית הפרס שהוא מדבריהם אך שמחליף דברי רבי יוחנן לבר קפרא:"),
            CommentaryLine(159, "תוספות על פסחים, יד:, יב, א", "<b><b></b><i></i>באב הטומאה דאורייתא</b> - נראה לר\"י דלהכי נקט דאורייתא משום דאיכא אב הטומאה דרבנן כגון מעת לעת שבנדה ובית הפרס וארץ העמים והרבה כיוצא בהן והא דנקט דאורייתא לא נפקא מינה מידי למ\"ד אין אוכל מטמא אוכל דמ\"מ לא מטמא אלא מדרבנן ולא נקט דאורייתא אלא משום דבעי למימר ולד טומאה דרבנן דהוי דווקא דרבנן:"),
            CommentaryLine(160, "תוספות על פסחים, יד:, יב, ב", "<b><b></b><i></i>ולד טומאה דרבנן</b> - פ\"ה כגון כלי שנטמא במשקין והק' ה\"ר יעקב דאורלינ\"ש א\"כ היכי יליף רבי מאיר מדברי ר' חנינא הא בשר קודש שנטמא מכלי שנטמא במשקין אינו נשרף אלא בעיבור צורה כדמוכח במס' חגיגה (דף כב. ושם) ובפ' על אלו מומין (בכורות דף לח. ושם) דקאמר כלי שנטמא במשקין מאחוריו תוכו ואזנו ואוגנו וידיו טהורין דעבוד בהו רבנן היכרא דלא לישרוף עליה תרומה וקדשים ומאחר שנעש' נותר אפי' היה טהור לגמרי מותר לשורפו עם הטמא' כדמוכח לקמן (טו ע\"ב) מיהו אי עיבור צורה היינו לינה בעלמא אע\"ג דלא הוי נותר לא קשה מידי ולפרש\"י אינה היא מן המדה דר' יוסי היינו דלא מדמינן איסור דרבנן לטומאה דרבנן ונראה לר\"י דוולד טומאה דרבנן היינו כדמפרש ר' ירמיה הכא בבשר שנטמא במשקין ור' מאיר לטעמיה וכו' ור' יוסי לטעמיה דאמר טומאת משקים לטמא אחרים דאורייתא אע\"ג דבכלי שנטמא במשקין אין שורפין קדשים אלא בעיבור צורה בשאר טומאה דרבנן שורפין דלא כל הטומאות שוות ואור\"י דלמ\"ד אוכל מטמא אוכל לא איצטריך לאוקמא לעיל בולד ולד אלא לרבי יוסי דאמר משקין לטמא אחרים דאורייתא והוי ולד טומאה דאורייתא אבל לרבי מאיר דהוי ולד טומאה דרבנן בלא ולד ולד איכא תוספת טומאה דמעיקרא טמא דרבנן והשתא כששורפין טמא דאורייתא הקשה ר\"י למ\"ד אין אוכל מטמא אוכל מדאוריי' א\"כ לר' יוסי לא משכחת שלישי דאורייתא אלא שנגע שלישי במשקין שנגעו באוכל ראשון א\"כ מאי תוספת טומאה איכא כששורפו עם הבשר שנטמא באב הטומאה דכיון דאין אוכל מטמא אוכל לא הוי שני אלא מדרבנן ובלאו הכי הוי שני דרבנן כיון שנטמא מן המשקין דהוי תחלה ואור\"י דאכתי לא נגזרה גזירה דכל הפוסל התרומה מטמא משקין להיות תחלה כדפי' לעיל א\"נ דהאי שלישי נטמא בעצים ולבונה כדפירש ר\"ת לקמן גבי רביעי בקדש וסבירא ליה השתא דחיבת הקודש מהני למימני ביה ראשון ושני אע\"ג דר\"ל בעי לה (לקמן דף כ.) ולא איפשיט:"),
            CommentaryLine(161, "תוספות על פסחים, יד:, יב, ג", "<b><b></b><i></i>דמדאורייתא טהור מעליא הוא</b> - הקשה ר\"י הניחא למ\"ד אוכל מטמא אוכל יליף שפיר איסור דרבנן לעשותו שני משלישי מדרבנן אע\"ג דאיסור הוי כמו פסול ולעיל משמע דטמא ופסול אינם שוין דחשיב ליה הוסיף מ\"מ בטומאה דרבנן לא משמע ליה לחלק אלא למאן דסבר אין אוכל מטמא אוכל מדאורייתא מאי קסבר אי קסבר דיש להשוותם א\"כ בלא שום ראיה יהא איסור דרבנן מותר לעשותו שני דרבנן ואי קסבר דאין להשוותם אם כן היכי יליף משלישי וי\"ל דלא יליף טפי אלא מכיון דחזינא דשלישי שהוא מקולקל דרבנן מותר לעשותו שני א\"כ אין לחלק בין דרבנן לדאורייתא וילפינן איסורא דרבנן מפסול דאורייתא לרבי עקיבא דמותר לעשותו טמא ואור\"י דהא דשרי ר' יהושע במתני' לשרוף תלויה עם הטמאה לר' יוסי היינו תלויה דאורייתא דלדידיה שלישי דרבנן אסור לעשות שני:"),
            CommentaryLine(162, null, "<h2>דף טו.</h2>"),
            CommentaryLine(163, "תוספות על פסחים, טו., ב, א", "<b><b></b><i></i>ולד טומאה דאורייתא</b> - הכא דקיימינן אליבא דר\"ל לא אשכחן שלישי דאורייתא למ\"ד אין אוכל מטמא אוכל אלא ע\"י משקין ואז הוי שני דרבנן ומאי תוספת איכא וצ\"ל דלא נגזרה גזרה עדיין דכל הפוסל וכו' כדפי' וע\"י עצים ולבונה ליכא לאוקמא דר\"ל הוא דבעי בפ\"ב דחולין (דף לו.) אי מהני חיבת הקודש למימני ביה ראשון ושני והא דנקט ר\"ל ולד טומאה דאורייתא כלומר אפי' אם נאמר בולד טומאה דאורייתא איכא לפרושי מדבריהם דר' אליעזר ור' יהושע א\"נ נקט דאורייתא לאוקמא אפי' לר\"א אבל לר' יהושע אפי' שלישי דרבנן מותר לעשותו שני וכן חמץ בשש שעות שהוא איסור דרבנן יליף ר\"מ מדבריו של רבי יהושע: "),
            CommentaryLine(164, "תוספות על פסחים, טו., ב, ב", "<b><b></b><i></i>מדברי ר\"א ור' יהושע</b> -  והא דתני במתני' מילתיה דר' חנינא ור\"ע משום דר' יוסי קטעי וסבר דר\"מ מר' חנינא סגן הכהנים קאמר כדקאמר בסמוך:"),
            CommentaryLine(165, "תוספות על פסחים, טו., ג, א", "<b><b></b><i></i>חבית שנולד לה ספק טומאה</b> - פירש הקונטרס כגון שנכנס שם אדם טמא ולא ידעינן אי נגע אי לא נגע וקשה לריב\"א אי ברה\"י ספיקו טמא ואי ברה\"ר ספיקו טהור ונראה לר\"י לפרש כגון שתי חביות ברה\"י ונגע באחת מהן ואינו יודע באיזה מהן נגע דהשתא שתיהן תלויות דבר תורה דלא ילפינן מסוטה דברשות היחיד ספקו טמא אלא דבר שיכול להיות אמת כעין סוטה אבל הכא דודאי אחת מהן טהורה אין לטמאות שתיהן מספק כדתנן בפרק שני נזירים (נזיר ד' נז.) ב' נזירים שאמר להם אחד ראיתי אחד מכם שנטמא מביאין קרבן טומאה וטהרה ומפרש בגמ' דהוי ספק טומאה ברה\"י ואפ\"ה לא אמרי' דכל אחד יביא קרבן טומאה משום דודאי לא נטמא רק אחד מהן:"),
            CommentaryLine(166, null, "<h2>דף טו:</h2>"),
        )
        val matches = DibburHamatchilLinks.align(book, tosafot, emptyList())
        assertTrue(matches.none { it.bookLineIndex == 296 }, "Head must not fall back to Tosafot 163")
        assertTrue(matches.none { it.bookLineIndex == 297 }, "Continuation must not inherit the refuted head")
    }

    @Test
    fun threeQuotedWordsDoNotRefuteACommentWithADifferentHead() {
        val book = listOf(
            BookLine(0, "<h2>דף ה.</h2>"),
            BookLine(1, "תוס' ד\"ה תנא קמא כו' ארבע חמש שש שבע כו'."),
        )
        val tosafot = listOf(
            CommentaryLine(10, "תוספות על יבמות, ה., א, א", "תנא קמא - פירוש אחר:"),
            CommentaryLine(11, "תוספות על יבמות, ה., ב, א", "דיבור אחר - ארבע חמש שש:"),
        )
        assertEquals(listOf(Match(1, TOSAFOT, 10)), DibburHamatchilLinks.align(book, tosafot, emptyList()))
    }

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
