package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** Otzaria/otzaria-library#1559: chapters and ketiv/qere of שיר השירים in סידור עדות המזרח. */
class SefariaSiddurSongOfSongsLayoutTest {
    private val book = "Siddur Edot HaMizrach"
    private val ref = "$book, Song of Songs 5"

    // Two excerpts of the paragraph "Song of Songs 5" as stored in library 44 (seforim.db v44).
    private val raw = "הִנְּךָ֨ יָפֶ֤ה דוֹדִי֙ אַ֣ף נָעִ֔ים אַף־עַרְשֵׂ֖נוּ רַעֲנָנָֽה׃ קֹר֤וֹת בָּתֵּ֙ינוּ֙ אֲרָזִ֔ים (רחיטנו) רַהִיטֵ֖נוּ בְּרוֹתִֽים׃ אֲנִי֙ חֲבַצֶּ֣לֶת הַשָּׁר֔וֹן שֽׁוֹשַׁנַּ֖ת הָעֲמָקִֽים׃ " +
        "הִשְׁבַּ֨עְתִּי אֶתְכֶ֜ם בְּנ֤וֹת יְרוּשָׁלַ֙\u200Dִם֙ בִּצְבָא֔וֹת א֖וֹ בְּאַיְל֣וֹת הַשָּׂדֶ֑ה אִם־תָּעִ֧ירוּ\u2009׀\u2009וְֽאִם־תְּע֥וֹרְר֛וּ אֶת־הָאַהֲבָ֖ה עַ֥ד שֶׁתֶּחְפָּֽץ׃ <br><br><b>ק֣וֹל</b> דּוֹדִ֔י הִנֵּה־זֶ֖ה בָּ֑א מְדַלֵּג֙ עַל־הֶ֣הָרִ֔ים מְקַפֵּ֖ץ עַל־הַגְּבָעֽוֹת׃ "

    @Test
    fun breaksBetweenChaptersOnlyAndMarksKetivQereLikeTheTanakh() {
        val expected = "הִנְּךָ֨ יָפֶ֤ה דוֹדִי֙ אַ֣ף נָעִ֔ים אַף־עַרְשֵׂ֖נוּ רַעֲנָנָֽה׃ קֹר֤וֹת בָּתֵּ֙ינוּ֙ אֲרָזִ֔ים <span class=\"mam-kq\"><span class=\"mam-kq-k\">(רחיטנו)</span> <span class=\"mam-kq-q\">[רַהִיטֵ֖נוּ]</span></span> בְּרוֹתִֽים׃ <br><br>אֲנִי֙ חֲבַצֶּ֣לֶת הַשָּׁר֔וֹן שֽׁוֹשַׁנַּ֖ת הָעֲמָקִֽים׃ " +
            "הִשְׁבַּ֨עְתִּי אֶתְכֶ֜ם בְּנ֤וֹת יְרוּשָׁלַ֙\u200Dִם֙ בִּצְבָא֔וֹת א֖וֹ בְּאַיְל֣וֹת הַשָּׂדֶ֑ה אִם־תָּעִ֧ירוּ\u2009׀\u2009וְֽאִם־תְּע֥וֹרְר֛וּ אֶת־הָאַהֲבָ֖ה עַ֥ד שֶׁתֶּחְפָּֽץ׃ <br><br><b>ק֣וֹל</b> דּוֹדִ֔י הִנֵּה־זֶ֖ה בָּ֑א מְדַלֵּג֙ עַל־הֶ֣הָרִ֔ים מְקַפֵּ֖ץ עַל־הַגְּבָעֽוֹת׃ "
        assertEquals(expected, SefariaSiddurSongOfSongsLayout.apply(raw, book, ref))
    }

    @Test
    fun breaksBeforeEveryChapterThatBeginsInsideAParagraph() {
        // The last words of chapters 1, 4, 5, 6 and 7, and the first of the next, as stored in the library.
        val chapterStarts = listOf(
            "רַהִיטֵ֖נוּ בְּרוֹתִֽים׃ " to "אֲנִי֙ חֲבַצֶּ֣לֶת הַשָּׁר֔וֹן", // 2
            "פְּרִ֥י מְגָדָֽיו׃ " to "בָּ֣אתִי לְגַנִּי֮ אֲחֹתִ֣י", // 5
            "בְּנ֖וֹת יְרוּשָׁלָֽ\u200Dִם׃ " to "אָ֚נָה הָלַ֣ךְ דּוֹדֵ֔ךְ", // 6
            "עַמִּ֥י נָדִֽיב׃ " to "שׁ֤וּבִי שׁ֙וּבִי֙ הַשּׁ֣וּלַמִּ֔ית", // 7
            "צָפַ֥נְתִּי לָֽךְ׃ " to "מִ֤י יִתֶּנְךָ֙ כְּאָ֣ח לִ֔י", // 8
        )
        for ((end, start) in chapterStarts) {
            assertEquals("$end<br><br>$start", SefariaSiddurSongOfSongsLayout.apply(end + start, book, ref))
        }
    }

    @Test
    fun changesNoLetterOrMarkOfTheText() {
        val laidOut = SefariaSiddurSongOfSongsLayout.apply(raw, book, ref)
        assertEquals(textOnly(raw), textOnly(laidOut).replace("[", "").replace("]", ""))
        // The space after each verse stays, so copied and indexed text keeps its words apart.
        assertEquals(plain(raw), plain(laidOut).replace("[", "").replace("]", ""))
    }

    @Test
    fun allThreeReviewedKetivQerePlaces() {
        for ((k, q) in listOf("רחיטנו" to "רַהִיטֵ֖נוּ", "לכי" to "לָ֛ךְ", "באחד" to "בְּאַחַ֣ת")) {
            val laidOut = SefariaSiddurSongOfSongsLayout.apply("א֥ ($k) $q ב֥", book, ref)
            assertTrue("<span class=\"mam-kq-k\">($k)</span> <span class=\"mam-kq-q\">[$q]</span>" in laidOut, laidOut)
        }
    }

    @Test
    fun touchesOnlyTheSongOfThisSiddur() {
        assertSame(raw, SefariaSiddurSongOfSongsLayout.apply(raw, book, null))
        assertSame(raw, SefariaSiddurSongOfSongsLayout.apply(raw, book, "$book, Kabbalat Shabbat 5"))
        assertSame(raw, SefariaSiddurSongOfSongsLayout.apply(raw, book, "$book, Song of Songs, Introduction 5"))
        assertSame(raw, SefariaSiddurSongOfSongsLayout.apply(raw, "Siddur Sefard", ref))
        assertSame(raw, SefariaSiddurSongOfSongsLayout.apply(raw, "Song of Songs", "Song of Songs 1"))
        // The default node's address as the reader writes it.
        assertEquals(
            SefariaSiddurSongOfSongsLayout.apply(raw, book, ref),
            SefariaSiddurSongOfSongsLayout.apply(raw, book, "$book, Song of Songs,  5"),
        )
    }

    @Test
    fun leavesTheIntroductionAndTheLastVerseOfALineAlone() {
        // Line 971 (library 44): the introduction has no sof pasuq, and a name in parentheses.
        val intro = "<small>לְיַחֲדָא שֵׁם יוֹ”ד קֵ”א בְּוָא”ו קֵ”א בְּיִחוּדָא שְׁלִים (יהוה). בְּשֵׁם כָּל־יִשְׂרָאֵל. הִנֵּה אֲנַחְנוּ בָּאִים לְשׁוֹרֵר</small>"
        assertSame(intro, SefariaSiddurSongOfSongsLayout.apply(intro, book, ref))
        val last = "אֶשְׁכֹּ֨ל הַכֹּ֤פֶר ׀ דּוֹדִי֙ לִ֔י בְּכַרְמֵ֖י עֵ֥ין גֶּֽדִי׃ "
        assertSame(last, SefariaSiddurSongOfSongsLayout.apply(last, book, ref))
        val beforeSmall = "בְשָׂמִֽים׃ </small>"
        assertSame(beforeSmall, SefariaSiddurSongOfSongsLayout.apply(beforeSmall, book, ref))
    }

    @Test
    fun skipsAmbiguousOrPartialMatches() {
        val pair = "(לכי) לָ֛ךְ"
        for (source in listOf("$pair $pair", "${pair}א", "א׃ אני חבצלת׃ השרון", "א׃ אני <b>חבצלת</b> השרון")) {
            assertSame(source, SefariaSiddurSongOfSongsLayout.apply(source, book, ref))
        }
    }

    @Test
    fun breaksTwiceInOneParagraphWithoutReplacingExistingBreaks() {
        val source = "נדיב׃ שובי שובי השולמית׃ <br><br>לכה דודי׃ צפנתי לך׃ מי יתנך כאח לי"
        val expected = "נדיב׃ <br><br>שובי שובי השולמית׃ <br><br>לכה דודי׃ צפנתי לך׃ <br><br>מי יתנך כאח לי"
        assertEquals(expected, SefariaSiddurSongOfSongsLayout.apply(source, book, "$book, Song of Songs 10"))
    }

    @Test
    fun isIdempotent() {
        val once = SefariaSiddurSongOfSongsLayout.apply(raw, book, ref)
        assertSame(once, SefariaSiddurSongOfSongsLayout.apply(once, book, ref))
    }

    private fun plain(s: String) = s.replace(Regex("<[^>]+>"), "")
    private fun textOnly(s: String) = plain(s).filter { !it.isWhitespace() }
}
