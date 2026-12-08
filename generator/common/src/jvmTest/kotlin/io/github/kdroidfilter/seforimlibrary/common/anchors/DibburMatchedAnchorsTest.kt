package io.github.kdroidfilter.seforimlibrary.common.anchors

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.assertEquals
import kotlin.test.assertNull

class DibburMatchedAnchorsTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    private val logger = Logger.withTag("DibburMatchedAnchorsTest")

    private val berakhot =
        "(א) מֵאֵימָתַי קוֹרִין אֶת שְׁמַע בְּעַרְבִית. מִשָּׁעָה שֶׁהַכֹּהֲנִים נִכְנָסִים לֶאֱכֹל בִּתְרוּמָתָן, " +
            "עַד סוֹף הָאַשְׁמוּרָה הָרִאשׁוֹנָה, דִּבְרֵי רַבִּי אֱלִיעֶזֶר. וַחֲכָמִים אוֹמְרִים, עַד חֲצוֹת."

    /** Visible offset right after the last letter (and its points) of [word] in [html]. */
    private fun after(html: String, word: String): Int {
        val i = html.indexOf(word)
        require(i >= 0) { "$word not in line" }
        return countVisibleChars(html, i + word.length)
    }

    private fun anchorOf(html: String, dibbur: String): Int? =
        DibburMatcher.find(DibburMatcher.tokens(dibbur), DibburMatcher.words(html))?.visEnd

    @Test
    fun `words skip the numbering marker and end after the last letter's points`() {
        val words = DibburMatcher.words("(א) מֵאֵימָתַי <b>קוֹרִין</b>, אֶת")
        assertEquals(listOf("מאימתי", "קורינ", "את"), words.map { it.letters })
        assertEquals(4, words[0].visStart)
        assertEquals(countVisibleChars("(א) מֵאֵימָתַי"), words[0].visEnd)
        assertEquals(countVisibleChars("(א) מֵאֵימָתַי <b>קוֹרִין</b>"), words[1].visEnd)
    }

    @Test
    fun `a plain dibbur anchors after its last word, across full and defective spelling`() {
        assertEquals(after(berakhot, "קוֹרִין"), anchorOf(berakhot, "מאימתי קורין"))
        assertEquals(after(berakhot, "בִּתְרוּמָתָן"), anchorOf(berakhot, "לאכול בתרומתן"))
        assertEquals(after(berakhot, "הָרִאשׁוֹנָה"), anchorOf(berakhot, "עד סוף האשמורה הראשונה."))
    }

    @Test
    fun `abbreviations match the words their letters open`() {
        assertEquals(after(berakhot, "אֱלִיעֶזֶר"), anchorOf(berakhot, "דברי ר\"א"))
        assertEquals(after(berakhot, "אֱלִיעֶזֶר"), anchorOf(berakhot, "דברי ר' אליעזר"))
        assertEquals(after(berakhot, "אוֹמְרִים"), anchorOf(berakhot, "וחכ\"א"))
        assertEquals(after(berakhot, "שְׁמַע"), anchorOf(berakhot, "קורין את ש'"))
        val line = "פָּטוּר מִקְּרִיאַת שְׁמַע בַּלַּיְלָה. רַבָּן שִׁמְעוֹן בֶּן גַּמְלִיאֵל אוֹמֵר"
        assertEquals(after(line, "שְׁמַע"), anchorOf(line, "פטור מק\"ש"))
        assertEquals(after(line, "גַּמְלִיאֵל"), anchorOf(line, "רשב\"ג"))
        assertEquals(after(line, "אוֹמֵר"), anchorOf(line, "רשב\"ג אומר"))
        assertEquals(after(line, "גַּמְלִיאֵל"), anchorOf(line, "רשב&quot;ג"))
        // The base prints the abbreviation too: it must not be split over the next word.
        val alphabet = "יְוָנִית כָּתוּב בָּהֶן אָלפ\"א בֵית\"א גָמל\"א. אֵין הַתּוֹרֵם"
        assertEquals(after(alphabet, "גָמל\"א"), anchorOf(alphabet, "יונית כתוב בהן אלפ\"א בית\"א גמל\"א"))
    }

    @Test
    fun `a continuation marker cuts the dibbur and unrelated words never match`() {
        assertEquals(after(berakhot, "שְׁמַע"), anchorOf(berakhot, "מאימתי קורין את שמע כו'"))
        assertNull(anchorOf(berakhot, "שכן דרך בני מלכים"))
        assertNull(anchorOf(berakhot, "אם כן"))
        // Two-word dibburim are never fuzzy.
        assertNull(anchorOf(berakhot, "מאימתי קורא"))
    }

    @Test
    fun `approximate matching never substitutes inserts or drops whole words`() {
        assertNull(anchorOf(berakhot, "משעה שהכהנים באים לאכול"))
        assertNull(anchorOf(berakhot, "עד האשמורה הראשונה"))
        assertNull(anchorOf(berakhot, "משעה שהכהנים נכנסים לשתות"))
        assertNull(anchorOf("של גזלן מחשבה מטמאתן", "של גנב מחשבה מטמאתן"))
        assertNull(anchorOf("ושל גנב אין מחשבה מטמאתן", "של גנב מחשבה מטמאתן"))
        assertNull(anchorOf("ושל גנב מחשבה מטמאתן", "של גנב אין מחשבה מטמאתן"))
        assertNull(anchorOf("חייב אלא חטאת אחת", "חייב שני חטאות"))
        assertNull(anchorOf("חייב שתי חטאות", "חייב שני חטאות"))
    }

    @Test
    fun `a unique one-letter typo in one long word is tolerated for a long dibbur only`() {
        val avot = "וּדְלָא יָלֵיף, קְטָלָא חַיָּב. וּדְאִשְׁתַּמַּשׁ בְּתָגָא, חָלַף:"
        val m = DibburMatcher.find(DibburMatcher.tokens("ודישתמש בתגא חלף"), DibburMatcher.words(avot))
        assertEquals(DibburMatcher.Quality.FUZZY, m?.quality)
        assertEquals(after(avot, "חָלַף"), m?.visEnd)
        assertNull(anchorOf(avot, "ודישתמש בתגא"))
        assertNull(anchorOf("ודאשתמש בתגא חלף. ודאשתמש בתגא חלף", "ודישתמש בתגא חלף"))
        assertNull(anchorOf("ודאשתמש במלאכתו חלף", "ודישתמש במלאחתו חלף"))
    }

    @Test
    fun `dibburim are found in order and a repeated phrase takes its next occurrence`() {
        val line = "עַד שֶׁיַּעֲלֶה עַמּוּד הַשַּׁחַר. הֶקְטֵר חֲלָבִים, מִצְוָתָן עַד שֶׁיַּעֲלֶה עַמּוּד הַשַּׁחַר."
        val words = DibburMatcher.words(line)
        val matches = DibburMatcher.matchInOrder(
            words,
            listOf("עד שיעלה עמוד השחר", "הקטר חלבים", "עד שיעלה עמוד השחר", "לא קיים").map(DibburMatcher::tokens),
        )
        val second = line.lastIndexOf("הַשַּׁחַר")
        assertEquals(
            listOf(after(line, "הַשַּׁחַר"), after(line, "חֲלָבִים"), countVisibleChars(line, second + "הַשַּׁחַר".length), null),
            matches.map { it?.visEnd },
        )
    }

    @Test
    fun `a repeated dibbur moves on and a leading vav must be in the base`() {
        val line = "הַנּוֹגֵעַ בַּבָּשָׂר, טָמֵא. בָּאֲדָמָה, טָמֵא. נוֹדְרִים וְנִדָּרִים, אֲבָל לֹא עוֹלוֹת. וּבֵית הִלֵּל מַתִּירִין וְעוֹלוֹת"
        val matches = DibburMatcher.matchInOrder(
            DibburMatcher.words(line),
            listOf("טמא", "טמא", "נודרים", "ונידרים", "אבל לא עולות", "ועולות").map(DibburMatcher::tokens),
        )
        assertEquals(
            listOf(
                after(line, "טָמֵא"),
                countVisibleChars(line, line.lastIndexOf("טָמֵא") + "טָמֵא".length),
                after(line, "נוֹדְרִים"),
                after(line, "וְנִדָּרִים"),
                after(line, "לֹא עוֹלוֹת"),
                after(line, "וְעוֹלוֹת"),
            ),
            matches.map { it?.visEnd },
        )
        // A dibbur may drop the base's vav.
        assertEquals(after(berakhot, "אוֹמְרִים"), anchorOf(berakhot, "חכמים אומרים"))
        assertNull(anchorOf(line, "ומטמא"))
    }

    @Test
    fun `short words must be identical`() {
        val line = "אָמַר רַבָּן שִׁמְעוֹן בֶּן גַּמְלִיאֵל, הִיא אֲנִי"
        assertNull(anchorOf(line, "הוא"))
        assertNull(anchorOf(line, "בין"))
        assertNull(anchorOf(line, "אין"))
        assertEquals(after(line, "הִיא"), anchorOf(line, "היא"))
    }

    @Test
    fun `an omitted base conjunction matches short words without preferring a later literal quote`() {
        val line = "ושל גנב מחשבה מטמאתן. של גנב מחשבה מטמאתן"
        assertEquals(after(line, "מטמאתן"), anchorOf(line, "של גנב מחשבה מטמאתן"))
        assertEquals(3, anchorOf("ולא", "לא"))
        assertNull(anchorOf("לא", "ולא"))
        assertNull(anchorOf("ובן", "בין"))
        assertNull(anchorOf("והיא", "הוא"))
    }

    @Test
    fun `live Sefaria Kelim 26 8 keeps Yachin 87 through 92 on their own clauses`() {
        // https://www.sefaria.org/Mishnah_Kelim.26.8 and Yachin 26:87:1–26:92:1.
        // The short של/ושל mismatch used to put פט on Rabbi Shimon's later גזלן
        // clause, צ on the opposite גנב clause, and lose צא–צב completely.
        val line = "(ח) עוֹרוֹת בַּעַל הַבַּיִת, מַחֲשָׁבָה מְטַמֵּאתָן. " +
            "וְשֶׁל עַבְּדָן, אֵין מַחֲשָׁבָה מְטַמֵּאתָן. " +
            "וְשֶׁל גַּנָּב, מַחֲשָׁבָה מְטַמֵּאתָן. " +
            "וְשֶׁל גַּזְלָן, אֵין מַחֲשָׁבָה מְטַמֵּאתָן. " +
            "רַבִּי שִׁמְעוֹן אוֹמֵר, חִלּוּף הַדְּבָרִים, שֶׁל גַּזְלָן, מַחֲשָׁבָה מְטַמֵּאתָן. " +
            "וְשֶׁל גַּנָּב, אֵין מַחֲשָׁבָה מְטַמֵּאתָן, מִפְּנֵי שֶׁלֹּא נִתְיָאֲשׁוּ הַבְּעָלִים: "
        val dibburim = listOf(
            "מחשבה מטמאתן", "ושל עבדן אין מחשבה מטמאתן", "של גנב מחשבה מטמאתן",
            "ושל גזלן אין מחשבה מטמאתן", "רש\"א חלוף הדברים של גזלן מחשבה מטמאתן",
            "ושל גנב אין מחשבה מטמאתן",
        )
        val labels = listOf("פז", "פח", "פט", "צ", "צא", "צב")
        val db = db(
            baseLines = listOf(line),
            comments = labels.zip(dibburim).map { (label, dh) -> "יכין כלים, כו, $label, א" to "<b>$dh</b><br>פירוש" },
            links = labels.indices.map { Triple(it + 1L, 0, it) },
        )
        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(6, report.exact)
        assertEquals(0, report.fuzzy)
        val expected = labels.zip(listOf(51, 97, 137, 183, 268, 313)).mapIndexed { i, (label, offset) ->
            listOf<Any?>(i + 1, offset, label)
        }
        assertEquals(expected, query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"))
        assertEquals(0, connect(db).use { buildDibburMatchedAnchors(it, logger) }.written)
        assertEquals(expected, query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"))
    }

    @Test
    fun `a later conjunction does not promote a repeated dibbur past its following comment`() {
        // Mishnah Shabbat 1:2 / Yachin 1:27:1–1:28:1: the comment on אין מפסיקים
        // explains ואם התחילו, not the later ואין מפסיקים לתפלה.
        val line = "(ב) לֹא יֵשֵׁב אָדָם לִפְנֵי הַסַּפָּר סָמוּךְ לַמִּנְחָה, עַד שֶׁיִּתְפַּלֵּל. " +
            "לֹא יִכָּנֵס אָדָם לַמֶּרְחָץ וְלֹא לַבֻּרְסְקִי וְלֹא לֶאֱכֹל וְלֹא לָדִין. " +
            "וְאִם הִתְחִילוּ, אֵין מַפְסִיקִין. מַפְסִיקִים לִקְרוֹת קְרִיאַת שְׁמַע, וְאֵין מַפְסִיקִים לַתְּפִלָּה: "
        val matches = DibburMatcher.matchInOrder(
            DibburMatcher.words(line), listOf("אין מפסיקים", "מפסיקים לקרות ק\"ש").map(DibburMatcher::tokens),
        )
        assertEquals(listOf(191, 229), matches.map { it?.visEnd })
    }

    @Test
    fun `long-word conjunction matching and literal preference keep their verified Sefaria clauses`() {
        // Sheviit refers to תחום טבריא, Gittin to the final command, and Negaim to פשיון.
        assertEquals(
            380,
            anchorOf("(ב) שָׁלֹשׁ אֲרָצוֹת לַבִּעוּר, יְהוּדָה, וְעֵבֶר הַיַּרְדֵּן, וְהַגָּלִיל. וְשָׁלֹשׁ שָׁלֹשׁ אֲרָצוֹת לְכָל אַחַת וְאַחַת. גָּלִיל הָעֶלְיוֹן, וְגָלִיל הַתַּחְתּוֹן, וְהָעֵמֶק. מִכְּפַר חֲנַנְיָה וּלְמַעְלָן, כָּל שֶׁאֵינוֹ מְגַדֵּל שִׁקְמִין, גָּלִיל הָעֶלְיוֹן, וּמִכְּפַר חֲנַנְיָה וּלְמַטָּן, כָּל שֶׁהוּא מְגַדֵּל שִׁקְמִין, גָּלִיל הַתַּחְתּוֹן. וּתְחוּם טְבֶרְיָא, הָעֵמֶק. וּבִיהוּדָה, הָהָר וְהַשְּׁפֵלָה וְהָעֵמֶק. וּשְׁפֵלַת לוּד כִּשְׁפֵלַת הַדָּרוֹם, וְהָהָר שֶׁלָּהּ כְּהַר הַמֶּלֶךְ. מִבֵּית חוֹרוֹן וְעַד הַיָּם מְדִינָה אֶחָת:", "העמק"),
        )
        assertEquals(
            271,
            anchorOf("(ב) אָמְרוּ לוֹ, נִכְתֹּב גֵּט לְאִשְׁתֶּךָ, וְאָמַר לָהֶם כְּתֹבוּ, אָמְרוּ לַסּוֹפֵר וְכָתַב, וְלָעֵדִים וְחָתְמוּ, אַף עַל פִּי שֶׁכְּתָבוּהוּ וַחֲתָמוּהוּ וּנְתָנוּהוּ לוֹ וְחָזַר וּנְתָנוֹ לָהּ, הֲרֵי הַגֵּט בָּטֵל, עַד שֶׁיֹּאמַר לַסּוֹפֵר כְּתֹב וְלָעֵדִים חֲתֹמוּ:", "ולעדים חתומו"),
        )
        assertEquals(
            315,
            anchorOf("(ג) עוֹר הַבָּשָׂר מִטַּמֵּא בִשְׁנֵי שָׁבוּעוֹת וּבִשְׁלשָׁה סִימָנִין, בְּשֵׂעָר לָבָן וּבְמִחְיָה וּבְפִסְיוֹן. בְּשֵׂעָר לָבָן וּבְמִחְיָה, בַּתְּחִלָּה, וּבְסוֹף שָׁבוּעַ רִאשׁוֹן, וּבְסוֹף שָׁבוּעַ שֵׁנִי, לְאַחַר הַפְּטוּר. וּבְפִסְיוֹן, בְּסוֹף שָׁבוּעַ רִאשׁוֹן, וּבְסוֹף שָׁבוּעַ שֵׁנִי, לְאַחַר הַפְּטוּר. וּמִטַּמֵּא בִשְׁנֵי שָׁבוּעוֹת, שֶׁהֵן שְׁלשָׁה עָשָׂר יוֹם:", "בסוף שבוע ראשון ובסוף שבוע שני לאחר הפטור"),
        )
    }

    @Test
    fun `missing Menachot dibbur does not move a later repeated yavi to the earlier clause`() {
        // Mishnah Menachot 7:5 / Yachin 7:37:1–7:41:1. The omitted היא in
        // comment לח is unsafe to guess; without it, לט must not move to the second יביא.
        val line = "(ה) הָאוֹמֵר הֲרֵי עָלַי תּוֹדָה, יָבִיא הִיא וְלַחְמָהּ מִן הַחֻלִּין. תּוֹדָה מִן הַחֻלִּין וְלַחְמָהּ מִן הַמַּעֲשֵׂר, יָבִיא הִיא וְלַחְמָהּ מִן הַחֻלִּין. תּוֹדָה מִן הַמַּעֲשֵׂר וְלַחְמָהּ מִן הַחֻלִּין, יָבִיא. הַתּוֹדָה הִיא וְלַחְמָהּ מִן הַמַּעֲשֵׂר, יָבִיא. וְלֹא יָבִיא מֵחִטֵּי מַעֲשֵׂר שֵׁנִי, אֶלָּא מִמְּעוֹת מַעֲשֵׂר שֵׁנִי:"
        val matches = DibburMatcher.matchInOrder(
            DibburMatcher.words(line),
            listOf("יביא היא ולחמה מן החולין", "יביא לחמה מן החולין", "יביא", "ולא יביא", "אלא ממעות מעשר שני")
                .map(DibburMatcher::tokens),
        )
        assertEquals(listOf(70, null, null, 281, 340), matches.map { it?.visEnd })
    }

    @Test
    fun `missing Tahorot dibbur does not move tahor to a different opinion`() {
        // Mishnah Tahorot 4:8 / Yachin 4:43:1–4:45:1. מה explains רבי יוסי,
        // not the earlier רבי יהודה: after מד is skipped its repeated טהור is ambiguous.
        val line = "(ח) סְפֵק טֻמְאָה צָפָה עַל פְּנֵי הַמַּיִם, בֵּין בַּכֵּלִים בֵּין בַּקַּרְקַע. רַבִּי שִׁמְעוֹן אוֹמֵר, בַּכֵּלִים, טָמֵא. וּבַקַּרְקַע, טָהוֹר. רַבִּי יְהוּדָה אוֹמֵר, סְפֵק יְרִידָתוֹ, טָמֵא. וּסְפֵק עֲלִיָּתוֹ, טָהוֹר. רַבִּי יוֹסֵי אוֹמֵר, אֲפִלּוּ אֵין שָׁם אֶלָּא מְלֹא אָדָם וְטֻמְאָה, טָהוֹר:"
        val matches = DibburMatcher.matchInOrder(
            DibburMatcher.words(line),
            listOf("ספק ירידתו טמא", "ר' יוסי אומר אפי' אין שם", "טהור").map(DibburMatcher::tokens),
        )
        assertEquals(listOf(194, null, null), matches.map { it?.visEnd })
    }

    @Test
    fun `a unique dibbur recovers order after missing and ambiguous comments without advancing on skips`() {
        val line = "ראשון. טמא. טמא. סימן ברור. טמא. טמא"
        val matches = DibburMatcher.matchInOrder(
            DibburMatcher.words(line),
            listOf("ראשון", "דיבור חסר", "טמא", "סימן ברור", "טמא", "טמא").map(DibburMatcher::tokens),
        )
        val afterRecovery = line.indexOf("טמא", line.indexOf("סימן ברור"))
        assertEquals(
            listOf(after(line, "ראשון"), null, null, after(line, "סימן ברור"), afterRecovery + 3, line.lastIndexOf("טמא") + 3),
            matches.map { it?.visEnd },
        )
    }

    @Test
    fun `footnote bodies count but are never matched`() {
        val line = "שָׁלוֹם<sup class=\"footnote-marker\">א</sup><i class=\"footnote\">מאימתי קורין</i> מֵאֵימָתַי קוֹרִין עוֹלָם"
        assertEquals(after(line, "קוֹרִין"), anchorOf(line, "מאימתי קורין"))
        assertNull(anchorOf(line, "שלום א"))
    }

    @Test
    fun `comment label is the comment number of a first segment`() {
        assertEquals(CommentLabel.Letter("יב", "א"), commentLabel("יכין ברכות, א, יב, א"))
        assertEquals(CommentLabel.LaterSegment, commentLabel("יכין ברכות, א, יב, ב"))
        assertEquals(CommentLabel.None, commentLabel("יכין ברכות, הקדמה"))
        assertEquals(CommentLabel.None, commentLabel(null))
    }

    @Test
    fun `anchors each matched comment once, skipping ambiguous, unlabelled and anchored links`() {
        val db = db(
            baseLines = listOf(berakhot, "(ב) וַחֲכָמִים אוֹמְרִים עַד חֲצוֹת"),
            comments = listOf(
                "יכין ברכות, א, א, א" to "<b>מאימתי קורין</b> – פירוש",
                "יכין ברכות, א, ב, א" to "<b>לאכול בתרומתן</b> – פירוש",
                "יכין ברכות, א, ב, ב" to "<b>לאכול בתרומתן</b> – המשך",
                "יכין ברכות, א, ג, א" to "<b>וחכ\"א עד חצות</b> – פירוש",
                "יכין ברכות, א, ד, א" to "בלי דיבור",
                "יכין ברכות, א, ה, א" to "<b>דבר שאינו</b> – פירוש",
                "יכין ברכות, ב, א, א" to "<b>עד סוף האשמורה</b> – פירוש",
            ),
            links = listOf(
                // linkId, base line index, comment index
                Triple(1L, 0, 0), Triple(2L, 0, 1), Triple(3L, 0, 2),
                // comment ג matches in both linked mishnayot: ambiguous
                Triple(4L, 0, 3), Triple(5L, 1, 3),
                Triple(6L, 0, 4), Triple(7L, 0, 5), Triple(8L, 0, 6),
            ),
        )
        connect(db).use {
            it.createStatement().use { st ->
                st.execute("INSERT INTO link_anchor(linkId, side, charStart, label) VALUES (8, 0, 3, 'ו')")
            }
        }

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(
            DibburAnchorReport(
                candidates = 8, exact = 2, fuzzy = 0, laterSegments = 1, noDibbur = 1, noLabel = 0,
                notFound = 1, ambiguous = 2, alreadyAnchored = 1,
            ),
            report,
        )
        assertEquals(
            listOf(
                listOf<Any?>(1, after(berakhot, "קוֹרִין"), null, "א"),
                listOf<Any?>(2, after(berakhot, "בִּתְרוּמָתָן"), null, "ב"),
                listOf<Any?>(8, 3, null, "ו"),
            ),
            query(db, "SELECT linkId, charStart, charEnd, label FROM link_anchor WHERE side = 0 ORDER BY linkId"),
        )

        // A rerun leaves every chapter that has anchors alone.
        val rerun = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(0, rerun.written)
        assertEquals(6, rerun.alreadyAnchored)
    }

    @Test
    fun `a comment matched in two mishnayot is placed by its number`() {
        val first = "(ג) נָטַל אֶת הַדָּם מִמִּי שֶׁהָיָה מְמָרֵס בּוֹ, נִכְנַס לַמָּקוֹם שֶׁנִּכְנַס, וְעָמַד"
        val second = "(ד) הֵבִיאוּ לוֹ אֶת הַשָּׂעִיר, שְׁחָטוֹ. נִכְנַס לַמָּקוֹם שֶׁנִּכְנַס, וְעָמַד"
        val db = db(
            baseLines = listOf(first, second),
            comments = listOf(
                "יכין יומא, ה, א, א" to "<b>נטל את הדם</b> – פירוש",
                "יכין יומא, ה, ב, א" to "<b>נכנס למקום שנכנס</b> – פירוש",
                "יכין יומא, ה, ג, א" to "<b>הביאו לו את השעיר</b> – פירוש",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1), Triple(3L, 1, 1), Triple(4L, 1, 2)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        // Comment ב cannot precede ג in the second mishnah, so only the first one is left.
        assertEquals(3, report.written)
        assertEquals(1, report.notFound)
        assertEquals(0, report.ambiguous)
        val anchors = listOf(
            listOf<Any?>(1, after(first, "הַדָּם"), "א"),
            listOf<Any?>(2, after(first, "שֶׁנִּכְנַס"), "ב"),
            listOf<Any?>(4, after(second, "הַשָּׂעִיר"), "ג"),
        )
        assertEquals(anchors, query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"))

        val rerun = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(0, rerun.written)
        assertEquals(anchors, query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"))
    }

    @Test
    fun `a second link between the same lines takes the same anchor`() {
        val db = db(
            baseLines = listOf(berakhot),
            comments = listOf("יכין ברכות, א, א, א" to "<b>מאימתי קורין</b> – פירוש"),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 0)),
        )
        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(2, report.written)
        assertEquals(
            listOf(listOf<Any?>(1, after(berakhot, "קוֹרִין")), listOf<Any?>(2, after(berakhot, "קוֹרִין"))),
            query(db, "SELECT linkId, charStart FROM link_anchor ORDER BY linkId"),
        )
    }

    @Test
    fun `only the configured commentary on its base book is anchored`() {
        val db = db(
            baseLines = listOf(berakhot),
            comments = listOf("יכין ברכות, א, א, א" to "<b>מאימתי קורין</b> – פירוש"),
            links = listOf(Triple(1L, 0, 0)),
            commentaryTitle = "בועז ברכות",
        )
        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(0, report.candidates)
        assertEquals(emptyList(), query(db, "SELECT linkId FROM link_anchor"))
    }

    @Test
    fun `per-seif comment label numbers comments within the seif`() {
        assertEquals(CommentLabel.Letter("ב", "א, ג"), commentLabel("ביאור הלכה, א, ג, ב", perSeif = true))
        assertEquals(CommentLabel.None, commentLabel("ביאור הלכה, הקדמה", perSeif = true))
    }

    @Test
    fun `Biur Halacha's asterisk stands before each dibbur, in order within the seif`() {
        // Shulchan Arukh OC 1:1 with Biur Halacha 1:1:1–2 (Sefaria). The third comment quotes
        // words that come before the second one's, out of order, so it is not guessed.
        val seif = "<b>דין השכמת הבוקר. ובו ט סעיפים:</b><br>יתגבר כארי לעמוד בבוקר לעבודת בוראו " +
            "שיהא הוא מעורר השחר: <small>הגה ועכ\"פ לא יאחר זמן התפלה שהצבור מתפללין (טור). " +
            "הגה שויתי ה' לנגדי תמיד הוא כלל גדול בתורה ובמעלות הצדיקים אשר הולכים לפני האלהים</small>"
        val db = db(
            baseLines = listOf(seif),
            comments = listOf(
                "ביאור הלכה, א, א, א" to "<b> שיהא הוא מעורר השחר</b> - נכון מאד",
                "ביאור הלכה, א, א, ב" to "<b> הוא כלל גדול בתורה וכו'</b> - הרוצה לקיים",
                "ביאור הלכה, א, א, ג" to "<b> לא יאחר</b> - פירוש",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1), Triple(3L, 0, 2)),
            commentaryTitle = "ביאור הלכה",
            baseTitle = "שולחן ערוך, אורח חיים",
        )
        val before = { word: String -> countVisibleChars(seif, seif.indexOf(word)) }

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(2, report.written)
        assertEquals(1, report.notFound)
        val anchors = listOf(
            listOf<Any?>(1, before("שיהא"), null, "*"),
            listOf<Any?>(2, before("הוא כלל"), null, "*"),
        )
        assertEquals(anchors, query(db, "SELECT linkId, charStart, charEnd, label FROM link_anchor ORDER BY linkId"))
        assertEquals(0, connect(db).use { buildDibburMatchedAnchors(it, logger) }.written)
        assertEquals(anchors, query(db, "SELECT linkId, charStart, charEnd, label FROM link_anchor ORDER BY linkId"))
    }

    @Test
    fun `per-seif comments are told apart by seif, also on a rerun`() {
        val first = "(א) יתגבר כארי לעמוד בבוקר"
        val second = "(ב) המשכים להתחנן לפני בוראו"
        val db = db(
            baseLines = listOf(first, second),
            comments = listOf(
                "ביאור הלכה, א, א, א" to "<b> לעמוד בבוקר</b> - פירוש",
                "ביאור הלכה, א, ב, א" to "<b> להתחנן לפני בוראו</b> - פירוש",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 1, 1)),
            commentaryTitle = "ביאור הלכה",
            baseTitle = "שולחן ערוך, אורח חיים",
        )
        // Seif א is already anchored; comment א of seif ב must still be placed.
        connect(db).use { it.createStatement().use { st -> st.execute("INSERT INTO link_anchor(linkId, side, charStart, label) VALUES (1, 0, 4, '*')") } }

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(1, report.written)
        assertEquals(1, report.alreadyAnchored)
        assertEquals(
            listOf(listOf<Any?>(1, 4, "*"), listOf<Any?>(2, countVisibleChars(second, second.indexOf("להתחנן")), "*")),
            query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"),
        )
    }

    private fun db(
        baseLines: List<String>,
        comments: List<Pair<String, String>>,
        links: List<Triple<Long, Int, Int>>,
        commentaryTitle: String = "יכין ברכות",
        baseTitle: String = "משנה ברכות",
    ): Path {
        val path = tmp.newFolder().toPath().resolve("seforim.db")
        JdbcSqliteDriver("jdbc:sqlite:${path.toAbsolutePath()}").use { SeforimDb.Schema.create(it) }
        connect(path).use { conn ->
            conn.createStatement().use { st ->
                st.execute("INSERT INTO source(id, name) VALUES (1, 'Sefaria')")
                st.execute("INSERT INTO category(id, title) VALUES (1, 'cat')")
                st.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (1, 1, 1, '$baseTitle')")
                st.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (2, 1, 1, '$commentaryTitle')")
                st.execute("INSERT INTO connection_type(id, name) VALUES (1, 'COMMENTARY')")
            }
            conn.prepareStatement("INSERT INTO line(id, bookId, lineIndex, content) VALUES (?, 1, ?, ?)").use { ps ->
                baseLines.forEachIndexed { i, content ->
                    ps.setLong(1, 10L + i); ps.setInt(2, i); ps.setString(3, content); ps.executeUpdate()
                }
            }
            conn.prepareStatement("INSERT INTO line(id, bookId, lineIndex, heRef, content) VALUES (?, 2, ?, ?, ?)").use { ps ->
                comments.forEachIndexed { i, (heRef, content) ->
                    ps.setLong(1, 100L + i); ps.setInt(2, i); ps.setString(3, heRef); ps.setString(4, content)
                    ps.executeUpdate()
                }
            }
            conn.prepareStatement(
                "INSERT INTO link(id, sourceBookId, targetBookId, sourceLineId, targetLineId, targetLineIndex, " +
                    "targetBookOrderIndex, connectionTypeId) VALUES (?, 1, 2, ?, ?, ?, 0, 1)",
            ).use { ps ->
                for ((id, baseIndex, commentIndex) in links) {
                    ps.setLong(1, id); ps.setLong(2, 10L + baseIndex); ps.setLong(3, 100L + commentIndex)
                    ps.setInt(4, commentIndex); ps.executeUpdate()
                }
            }
        }
        return path
    }

    private fun connect(p: Path): Connection = DriverManager.getConnection("jdbc:sqlite:${p.toAbsolutePath()}")

    private fun query(p: Path, sql: String): List<List<Any?>> = connect(p).use { conn ->
        conn.createStatement().use { st ->
            st.executeQuery(sql).use { rs ->
                val n = rs.metaData.columnCount
                buildList { while (rs.next()) add((1..n).map { rs.getObject(it) }) }
            }
        }
    }
}
