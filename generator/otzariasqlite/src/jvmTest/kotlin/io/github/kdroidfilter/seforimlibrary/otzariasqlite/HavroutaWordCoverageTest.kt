package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import io.github.kdroidfilter.seforimlibrary.core.models.Line
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Otzaria link reports v42, B.7: חברותא על בכורות 3427-3428 continue the Mishnah of לט. (בכורות 1331)
 * but were linked to the baraita at 1335. Real v42 lines; Talmud index = v42 index - 1327.
 */
class HavroutaWordCoverageTest {
    private val talmud = listOf(
        "<h2>דף לט.</h2>",
        "וְאִי מִיכָּן וּלְהַבָּא הָוֵי מוּמָא — לָא מָעֵיל, מַאי? קָרֵי שְׁמוּאֵל עֲלֵיהּ: ״פִּסְחִים בָּזְזוּ בַז״.",
        "<strong><big>מַתְנִי׳</big></strong> חוֹטְמוֹ שֶׁנִּיקַּב, וְשֶׁנִּפְגַּם, וְשֶׁנִּסְדַּק. שְׂפָמוֹ שֶׁנִּיקְּבָה, שֶׁנִּפְגְּמָה, שֶׁנִּסְדְּקָה.",
        "<strong><big>גְּמָ׳</big></strong> תָּנוּ רַבָּנַן: נִיקְּבוּ חֳוטָמִין זֶה לְתוֹךְ זֶה — מִבַּחוּץ הֲרֵי זֶה מוּם, מִבִּפְנִים אֵינוֹ מוּם. שְׂפָתוֹ שֶׁנִּיקְּבָה וְשֶׁנִּפְגְּמָה וְשֶׁנִּסְדְּקָה, אָמַר רַב פָּפָּא: תּוֹרָא בָּרָא דְּשִׂיפְתֵּיהּ.",
        "<strong><big>מַתְנִי׳</big></strong> חוּטִין הַחִיצוֹנוֹת שֶׁנִּפְגְּמוּ, וְשֶׁנִּגְמְמוּ, הַפְּנִימִיִּם שֶׁנֶּעֶקְרוּ. רַבִּי חֲנִינָא בֶּן אַנְטִיגְנוֹס אוֹמֵר: אֵין בּוֹדְקִין מִן הַתְּיוֹמֶת וְלִפְנִים, וְאַף לֹא אֶת הַתְּיוֹמֶת.",
        "<strong><big>גְּמָ׳</big></strong> תָּנוּ רַבָּנַן: הַתְּיוֹמֶת, אֵיזֶהוּ תְּיוֹמֶת? מִן הַתְּיוֹמֶת וְלִפְנִים, וּתְיוֹמֶת עַצְמָהּ כְּלִפְנִים. רַבִּי יְהוֹשֻׁעַ בֶּן קַפּוֹצַאי אוֹמֵר: אֵין שׁוֹחֲטִין אֶלָּא עַל הַחִיצוֹנוֹת בִּלְבַד. רַבִּי חֲנִינָא בֶּן אַנְטִיגְנוֹס אוֹמֵר: אֵין מַשְׁגִּיחִין עַל הַתְּיוֹמֶת כׇּל עִיקָּר.",
        "מַאי קָאָמַר? וְתוּ, רַבִּי יְהוֹשֻׁעַ בֶּן קַפּוֹצַאי הַיְינוּ תַּנָּא קַמָּא!",
        "חַסּוֹרֵי מִיחַסְּרָא וְהָכִי קָתָנֵי: אֵיזֶהוּ הַפְּנִימִית? מִן הַתְּיוֹמֶת וְלִפְנִים, וּתְיוֹמֶת עַצְמָהּ כְּלִפְנִים. בַּמֶּה דְּבָרִים אֲמוּרִים? שֶׁנִּפְגְּמוּ וְשֶׁנִּגְמְמוּ, אֲבָל נֶעְקְרוּ — שׁוֹחֲטִין.",
        "רַבִּי יְהוֹשֻׁעַ בֶּן קַפּוֹצַאי אוֹמֵר: אֵין שׁוֹחֲטִין אֶלָּא עַל הַחִיצוֹנוֹת, אֲבָל פְּנִימִיּוֹת שֶׁנֶּעֶקְרוּ — מִישְׁחָט עֲלַיְיהוּ לָא שָׁחֲטִינַן, אֲבָל אִפְּסוֹלֵי מִיפְּסֵל. רַבִּי חֲנִינָא בֶּן אַנְטִיגְנוֹס אוֹמֵר: אֵין מַשְׁגִּיחִין עַל הַתְּיוֹמֶת כׇּל עִיקָּר, וַאֲפִילּוּ אִיפְּסוֹלֵי לָא אִיפְּסִיל.",
        "בָּעֵי רַב אַחָדְבוּי בַּר אַמֵּי: יֵשׁ מְחוּסַּר אֵבֶר מִבִּפְנִים, אוֹ אֵין מְחוּסַּר אֵבֶר מִבִּפְנִים? לְמַאי? אִי לִבְכוֹר — ״פִּסֵּחַ אוֹ עִוֵּר״ כְּתִיב,",
    ).mapIndexed { i, c -> Line(id = 100L + i, bookId = 1, lineIndex = i, content = c) }
    private val dafs = listOf(DafSection("לט.", 0, talmud.size))

    private fun row(index: Int, content: String, target: Int, section: HavroutaSection) =
        QuoteRow(Line(id = 1000L + index, bookId = 2, lineIndex = index, content = content), "לט.",
            extractBoldText(content), target, section)

    private val h3426 = "<b>חוטין</b> החניכיים, <b>החיצונות</b> שבאמצע הפה <sup class=\"footnote-marker\">(20)</sup> <b>שנפגמו,</b> שחסרו מעט, <b>ושנגממו</b> שלא נחסרו אלא נחתכו בסכין כעין סדק."
    private val h3427 = "<b>והפנימיות</b>, החניכיים של השינים הטוחנות, <b>שנעקרו.</b>"
    private val h3428 = "<b>רבי חנינא בן אנטיגנוס אומר: אין בודקין מן המתאימות,</b> שיניים טוחנות, <b>ולפנים.</b> שכל מום שיש שם אינו מום שבגלוי ואין שוחטין עליו את הבכור. <b>ואף לא את המתאימות,</b> אף המתאימות עצמן אין בודקים שאין מומן מום שבגלוי."
    private val h3430 = "<b>תנו רבנן: איזהו התיומת?</b>"

    @Test
    fun `the Mishnah's continuation goes back to the Mishnah (בכורות 3427-3428)`() {
        val rows = listOf(
            row(3426, h3426, 4, HavroutaSection.MISHNAH),
            row(3427, h3427, 8, HavroutaSection.MISHNAH),
            row(3428, h3428, 8, HavroutaSection.MISHNAH),
            row(3430, h3430, 5, HavroutaSection.GEMARA),
        )
        assertEquals(2, realignByWordCoverage(rows, talmud, dafs))
        assertEquals(listOf(4, 4, 4, 5), rows.map { it.talmudLineIndex })
    }

    @Test
    fun `a two-word row between rows of another line stays without the Mishnah evidence`() {
        // Same rows in a Gemara section: 3427's two words are all on its own line, so it stays.
        val rows = listOf(
            row(3426, h3426, 4, HavroutaSection.GEMARA),
            row(3427, h3427, 8, HavroutaSection.GEMARA),
            row(3428, h3428, 4, HavroutaSection.GEMARA),
        )
        assertEquals(0, realignByWordCoverage(rows, talmud, dafs))
        assertEquals(listOf(4, 8, 4), rows.map { it.talmudLineIndex })
    }

    @Test
    fun `a prefixed and an unprefixed form are the same word (שבת 12134)`() {
        // Real v42 lines: שבת 3021-3023 and חברותא על שבת 12133-12135. "ומעשר" on the line and
        // "מעשר" in the quote must meet, and the bold "ו" is no word.
        val g = listOf(
            "<h2>דף קכו:</h2>",
            "מַתְנִי׳ <big><strong>מְפַנִּין</strong></big> אֲפִילּוּ אַרְבַּע וְחָמֵשׁ קוּפּוֹת שֶׁל תֶּבֶן וְשֶׁל תְּבוּאָה מִפְּנֵי הָאוֹרְחִים, וּמִפְּנֵי בִּטּוּל בֵּית הַמִּדְרָשׁ. אֲבָל לֹא אֶת הָאוֹצָר.",
            "מְפַנִּין תְּרוּמָה טְהוֹרָה, וּדְמַאי, וּמַעֲשֵׂר רִאשׁוֹן שֶׁנִּיטְלָהּ תְּרוּמָתוֹ, וּמַעֲשֵׂר שֵׁנִי וְהֶקְדֵּשׁ שֶׁנִּפְדּוּ, וְהַתּוֹרְמוֹס הַיָּבֵשׁ מִפְּנֵי שֶׁהוּא מַאֲכָל לְעִזִּים.",
            "אֲבָל לֹא אֶת הַטֶּבֶל, וְלֹא אֶת מַעֲשֵׂר [רִאשׁוֹן] שֶׁלֹּא נִטְּלָה תְּרוּמָתוֹ, וְלֹא אֶת מַעֲשֵׂר שֵׁנִי וְהֶקְדֵּשׁ שֶׁלֹּא נִפְדּוּ, וְלֹא אֶת הַלּוּף, וְלָא אֶת הַחַרְדָּל.",
        ).mapIndexed { i, c -> Line(id = 100L + i, bookId = 1, lineIndex = i, content = c) }
        fun r(i: Int, c: String) = QuoteRow(Line(id = 1000L + i, bookId = 2, lineIndex = i, content = c), "קכו:",
            extractBoldText(c), 2, HavroutaSection.MISHNAH)
        val rows = listOf(
            r(12133, "<b>ו</b>מפנין את ה<b>דמאי,</b> ואף שהוא ספק מעושר."),
            r(12134, "<b>ו</b>כן מפנין <b>מעשר ראשון שנטלה</b> ממנו <b>תרומתו,</b> היינו תרומת מעשר."),
            r(12135, "<b>ו</b>כן <b>מעשר שני והקדש</b> לאחר <b>שנפדו</b>."),
        )
        assertEquals(0, realignByWordCoverage(rows, g, listOf(DafSection("קכו:", 0, g.size))))
        assertEquals(listOf(2, 2, 2), rows.map { it.talmudLineIndex })
    }

    @Test
    fun `a quote that runs over into the next line stays on its first line`() {
        val g = listOf(
            "<h2>דף ב.</h2>",
            "אמר רבי חנינא: בשביל קרבנות שהקריב בלק מלך מואב הובקעו מישראל",
            "ארבעים ושנים ילדים, ותו לא מידי דהוה עובדא בעלמא בהדיה",
            "מילתא אחריתי לגמרי דלא שייכא",
        ).mapIndexed { i, c -> Line(id = 100L + i, bookId = 1, lineIndex = i, content = c) }
        val rows = listOf(
            QuoteRow(Line(id = 1, bookId = 2, lineIndex = 1, content = ""), "ב.",
                "הובקעו מישראל ארבעים ושנים ילדים ותו לא מידי דהוה עובדא", 1),
        )
        assertEquals(0, realignByWordCoverage(rows, g, listOf(DafSection("ב.", 0, g.size))))
        assertEquals(1, rows.single().talmudLineIndex)
    }

    private fun lines(vararg contents: String) =
        contents.mapIndexed { i, c -> Line(id = 100L + i, bookId = 1, lineIndex = i, content = c) }

    private fun row(index: Int, content: String, target: Int, section: HavroutaSection, daf: String) =
        QuoteRow(Line(id = 1000L + index, bookId = 2, lineIndex = index, content = content), daf,
            extractBoldText(content), target, section)

    @Test
    fun `a quote that starts on its line stays there (כתובות 1469)`() {
        // Real v42 lines: כתובות 280-284 (index - 279) and חברותא על כתובות 1462-1473. 1469 quotes the
        // Gemara's "כל שלא מושמש מיבעי ליה" (283) with the baraita's "אינו יכול לטעון טענת בתולים",
        // which 282 holds with more of the quote's words.
        val g = lines(
            "<h2>דף יב.</h2>",
            "בִּיהוּדָה, בָּרִאשׁוֹנָה הָיוּ מַעֲמִידִין לָהֶם שְׁנֵי שׁוֹשְׁבִינִין, אֶחָד לוֹ וְאֶחָד לָהּ, כְּדֵי לְמַשְׁמֵשׁ אֶת הֶחָתָן וְאֶת הַכַּלָּה בִּשְׁעַת כְּנִיסָתָן לַחוּפָּה, וּבַגָּלִיל לֹא הָיוּ עוֹשִׂין כֵּן.",
            "בִּיהוּדָה, בָּרִאשׁוֹנָה הָיוּ שׁוֹשְׁבִינִין יְשֵׁנִים בַּבַּיִת שֶׁחָתָן וְכַלָּה יְשֵׁנִים בָּהּ, וּבַגָּלִיל לֹא הָיוּ עוֹשִׂין כֵּן.",
            "וְכֹל שֶׁלֹּא נָהַג כַּמִּנְהָג הַזֶּה — אֵינוֹ יָכוֹל לִטְעוֹן טַעֲנַת בְּתוּלִים. אַהֵיָיא? אִילֵּימָא אַרֵישָׁא, ״כֹּל שֶׁנָּהַג״ מִיבְּעֵי לֵיהּ!",
            "אֶלָּא אַסֵּיפָא, ״כֹּל שֶׁלֹּא מוּשְׁמַשׁ״ מִיבְּעֵי לֵיהּ!",
            "אָמַר אַבָּיֵי: לְעוֹלָם אַרֵישָׁא, וּתְנִי: ״כֹּל שֶׁנָּהַג״. אֲמַר לֵיהּ רָבָא: וְהָא ״כֹּל שֶׁלֹּא נָהַג״ קָתָנֵי. אֶלָּא אָמַר רָבָא, הָכִי קָאָמַר: כׇּל שֶׁלֹּא נָהַג מִנְהַג גָּלִיל בַּגָּלִיל, אֶלָּא מִנְהַג יְהוּדָה בַּגָּלִיל — אֵינוֹ יָכוֹל לִטְעוֹן טַעֲנַת בְּתוּלִים. רַב אָשֵׁי אָמַר: לְעוֹלָם אַסֵּיפָא, וּתְנִי: ״כֹּל שֶׁלֹּא מוּשְׁמַשׁ״.",
        )
        val rows = listOf(
            row(1462, "עוד שנינו בהמשך הברייתא: <b>וכל שלא נהג כמנהג הזה, אינו יכול לטעון טענת בתולים.</b>", 3, HavroutaSection.GEMARA, "יב."),
            row(1466, "ו<b>\"כל שנהג כמנהג הזה</b> להתייחד עם הכלה, אין לו טענת בתולים\" - <b>מיבעי ליה</b> לתנא <b>לומר!</b>", 3, HavroutaSection.GEMARA, "יב."),
            row(1467, "<b>אלא</b> שמא תרצה לתרץ, ש\"כל שלא נהג\" <b>אסיפא</b> נאמר, על המנהנ שמייחדים עדים למשמש את החתן והכלה, שאם לא העמיד עדים למשמש אין לו טענת בתולים.", 4, HavroutaSection.GEMARA, "יב."),
            row(1469, "<b>\"כל שלא מושמש</b> על ידי עדים, <b>אינו יכול לטעון טענת בתולים</b>\" - <b>מיבעי ליה,</b> היה צריך <b>התנ</b>א לומר! שהרי הבעל הוא זה שמושמש על ידי העדים.", 4, HavroutaSection.GEMARA, "יב."),
            row(1470, "ומתרץ <b>אמר אביי: לעולם</b> \"כל שלא נהג\" - נאמר <b>ארישא,</b> על המנהג ביהודה שהיו מייחדים את החתן והכלה.", 5, HavroutaSection.GEMARA, "יב."),
            row(1473, "<b>אמר ליה רבא: והא כל \"שלא נהג\" קתני!</b>", 5, HavroutaSection.GEMARA, "יב."),
        )
        realignByWordCoverage(rows, g, listOf(DafSection("יב.", 0, g.size)))
        assertEquals(4, rows.single { it.havroutaLine.lineIndex == 1469 }.talmudLineIndex)
    }

    @Test
    fun `a line that holds the opening among other words does not keep the quote (זבחים 3646)`() {
        // זבחים 2169-2170: "אמר רבי יוחנן" opens the quote and the linked line, but the rest of that
        // line is another saying; the quote is on the line before.
        val g = lines(
            "<h2>דף סד.</h2>",
            "מִלְּמַעְלָה: נִיסּוּךְ הַמַּיִם, וְהַיַּיִן, וְעוֹלַת הָעוֹף כְּשֶׁהִיא רַבָּה בַּמִּזְרָח. מַאי טַעְמָא? רַבִּי יוֹחָנָן אָמַר: מִפְּנֵי שֶׁקְּרוֹבָה מִבֵּית הַדֶּשֶׁן.",
            "אָמַר רַבִּי יוֹחָנָן: בֹּא וּרְאֵה כַּמָּה גָּדוֹל כֹּחָן שֶׁל כֹּהֲנִים – שֶׁאֵין לָךְ קַל בָּעוֹפוֹת יוֹתֵר מִמּוּרְאָה וְנוֹצָה, פְּעָמִים שֶׁהַכֹּהֵן זוֹרְקָן יוֹתֵר מִשְּׁלֹשִׁים אַמָּה.",
        )
        val rows = listOf(row(3646, "<b>אמר רבי יוחנן</b>: טעם הדבר שעיקר מקומה של עולת העוף הוא במזרח <b>מפני שקרובה מבית הדשן</b> שבמזרחו של כבש היה מקום הדשן ששם היו מניחים בכל בוקר את תרומת הדשן, ומפני שנאמר להשליך את המוראה והנוצה [פירוש: מקום הרעי של העוף עם בני המעיים] של עולת העוף אל מקום הדשן, לכן לכתחלה היתה עולת העוף נעשית במזרח שהוא הקרוב למקום הדשן כדי שיהיה קל להשליך המוראה והנוצה.", 2, HavroutaSection.GEMARA, "סד."))
        assertEquals(1, realignByWordCoverage(rows, g, listOf(DafSection("סד.", 0, g.size))))
        assertEquals(1, rows.single().talmudLineIndex)
    }

    @Test
    fun `a quote whose opening is on the winner too still moves (בבא קמא 11328)`() {
        // בבא קמא 4420-4421: both lines open with "מעיקרא סברי כרבי אבין"; the quote goes on with
        // "דאמר רבי אבין" of the second.
        val g = lines(
            "<h2>דף קיז.</h2>",
            "לָא; מֵעִיקָּרָא סָבְרִי כְּרַבִּי אָבִין, וּלְבַסּוֹף סָבְרִי כְּרַבִּי יִרְמְיָה.",
            "מֵעִיקָּרָא סָבְרִי כְּרַבִּי אָבִין – דְּאָמַר רַבִּי אָבִין: זָרַק חֵץ מִתְּחִילַּת אַרְבַּע לְסוֹף אַרְבַּע, וְקָרַע שִׁירָאִין בַּהֲלִיכָתוֹ – פָּטוּר; שֶׁהֲרֵי עֲקִירָה צוֹרֶךְ הַנָּחָה הִיא, וּמִתְחַיֵּיב בְּנַפְשׁוֹ.",
        )
        val rows = listOf(row(11328, "<b>מעיקרא סברי כרבי אבין, דאמר רבי אבין: זרק</b> בשבת <b>חץ</b> ברשות הרבים <b>מתחילת ארבע</b> אמות <b>ולבסוף ארבע</b> אמות <b>וקרע</b> החץ <b>שיראין</b> [בגדים] <b>בהליכתו</b> - <b>פטור</b> מלשלם על הבגדים שקרע.", 1, HavroutaSection.GEMARA, "קיז."))
        assertEquals(1, realignByWordCoverage(rows, g, listOf(DafSection("קיז.", 0, g.size))))
        assertEquals(2, rows.single().talmudLineIndex)
    }
}
