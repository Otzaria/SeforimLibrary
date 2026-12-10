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
}
