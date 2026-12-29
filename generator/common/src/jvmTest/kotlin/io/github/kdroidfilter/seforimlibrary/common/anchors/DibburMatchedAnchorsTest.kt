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

    @Test
    fun `a verified base point becomes visible only when its sole suppression was a coarse base ref`() {
        val db = chinuch(
            baseLines = listOf("דיני המצוה ענין הקרבן וענין המומין פרטי ההלכה"),
            comments = listOf("דיני המצוה", "ענין הקרבן", "וענין המומין", "פרטי ההלכה", "מילים אחרות")
                .mapIndexed { index, dh -> "מנחת חינוך, יח, ${"אבגדה"[index]}, א" to "<b>$dh.</b> הפירוש" },
            links = (0..4).map { Triple(it + 1L, 0, it) },
        )
        connect(db).use { conn ->
            conn.createStatement().use { st ->
                st.execute("INSERT INTO link_suppressed_side VALUES (1,0,1),(1,1,1),(2,0,3),(3,0,1),(4,0,1),(5,0,1)")
                st.execute("INSERT INTO link_range VALUES (3,0,10,0)")
                st.execute("INSERT INTO link_coverage VALUES (10,4,0)")
            }
            val report = buildDibburMatchedAnchors(conn, logger)
            assertEquals(4, report.written)
        }
        assertEquals(
            listOf(listOf(1,1,1), listOf(2,0,3), listOf(3,0,1), listOf(4,0,1), listOf(5,0,1)),
            query(db, "SELECT linkId, side, reasonMask FROM link_suppressed_side ORDER BY linkId, side"),
        )
    }

    private val berakhot =
        "(א) מֵאֵימָתַי קוֹרִין אֶת שְׁמַע בְּעַרְבִית. מִשָּׁעָה שֶׁהַכֹּהֲנִים נִכְנָסִים לֶאֱכֹל בִּתְרוּמָתָן, " +
            "עַד סוֹף הָאַשְׁמוּרָה הָרִאשׁוֹנָה, דִּבְרֵי רַבִּי אֱלִיעֶזֶר. וַחֲכָמִים אוֹמְרִים, עַד חֲצוֹת."

    /** Visible offset right after the last letter (and its points) of [word] in [html]. */
    private fun after(html: String, word: String): Int {
        val i = html.indexOf(word)
        require(i >= 0) { "$word not in line" }
        return countVisibleChars(html, i + word.length)
    }

    /** Visible offset of the first letter of [word] in [html]. */
    private fun before(html: String, word: String): Int {
        val i = html.indexOf(word)
        require(i >= 0) { "$word not in line" }
        return countVisibleChars(html, i)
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
        fun ends(mem: String) = DibburMatcher.matchInOrder(
            DibburMatcher.words(line),
            listOf("ספק ירידתו טמא", mem, "טהור").map(DibburMatcher::tokens),
        ).map { it?.visEnd }
        // A מד that is not in the line.
        assertEquals(listOf(194, null, null), ends("ר' יוסי אומר כלום"))
        // The real מד: `אפי'` is the base's `אֲפִלּוּ` (Otzaria/otzaria#7989); מה is R. Yossi's last טהור.
        assertEquals(listOf(194, 264, 301), ends("ר' יוסי אומר אפי' אין שם"))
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
        // words that precede the second one's. The first point is certain; either later
        // comment would fit by itself, so the two conflicting points are withheld.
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

        assertEquals(1, report.written)
        assertEquals(2, report.ambiguous)
        val anchors = listOf(listOf<Any?>(1, before("שיהא"), null, "*"))
        assertEquals(anchors, query(db, "SELECT linkId, charStart, charEnd, label FROM link_anchor ORDER BY linkId"))
        assertEquals(0, connect(db).use { buildDibburMatchedAnchors(it, logger) }.written)
        assertEquals(anchors, query(db, "SELECT linkId, charStart, charEnd, label FROM link_anchor ORDER BY linkId"))
    }

    @Test
    fun `the Gra strips explicit headings but a bare letter needs the first comment`() {
        assertEquals("וחוץ מניגוב כו'", withoutGraSeifHeading("ס\"ג וחוץ מניגוב כו'", "ג", firstComment = true))
        assertEquals("מצא ארנקי", withoutGraSeifHeading("סי\"ג מצא ארנקי", "יג", firstComment = true))
        assertEquals("יתגבר כו'", withoutGraSeifHeading("סעי' א יתגבר כו'", "א", firstComment = true))
        assertEquals("ברכה אחרונה", withoutGraSeifHeading("ס\"י ברכה אחרונה", "י", firstComment = false))
        assertEquals("טוב כו'", withoutGraSeifHeading("ה טוב כו'", "ה", firstComment = true))
        assertEquals("ה טוב כו'", withoutGraSeifHeading("ה טוב כו'", "ה", firstComment = false))
        assertEquals("ס\"ח ינענע כו'", withoutGraSeifHeading("ס\"ח ינענע כו'", "יא", firstComment = true))
        assertEquals("סדר כו'", withoutGraSeifHeading("סדר כו'", "ה", firstComment = true))
        assertEquals("אם היה כו'", withoutGraSeifHeading("ס\"יג אם היה כו'", "יג", firstComment = true))
        assertEquals("ישן כו'", withoutGraSeifHeading("ס\"טו ישן כו'", "טו", firstComment = true))
        assertEquals("נר בתוך", withoutGraSeifHeading("סי\"ה נר בתוך", "טו", firstComment = false))
        assertEquals("או חולה", withoutGraSeifHeading("סעיף ב' או חולה", "ב", firstComment = true))
        assertEquals("אם הגדיל", withoutGraSeifHeading("סעי' יא אם הגדיל", "יא", firstComment = false))
        assertEquals("לא יקנח", withoutGraSeifHeading("יא לא יקנח", "יא", firstComment = true))
        assertEquals("נעילת כו'", withoutGraSeifHeading("ט\"ז נעילת כו'", "טז", firstComment = true))
        // A siman citation, "some say", and ordinary words are not headings.
        for ((dibbur, seif) in listOf("סי' תו ס\"א כיון" to "י", "י\"א כו'" to "יא", "לא יאמר" to "לא", "אם כו'" to "מא")) {
            assertEquals(dibbur, withoutGraSeifHeading(dibbur, seif, firstComment = true))
        }
    }

    @Test
    fun `Beur HaGra anchors first and later dibburim in their seif`() {
        val base = "שולחן ערוך, אורח חיים"
        val first = "(א) יתגבר כארי לעמוד בבוקר לעבודת בוראו שיהא הוא מעורר השחר"
        val later = "(י) ברכה אחרונה אשר נתן לנו"
        val gra = "ביאור הגר\"א על שולחן ערוך אורח חיים"
        val db = db(
            baseLines = listOf(first, later),
            baseRefs = listOf("$base, א, א", "$base, קלט, י"),
            comments = listOf(
                "$gra, א, א, א" to "<b>סעי' א יתגבר כו' לעבודת כו'. </b>כמ\"ש בפרק ה' דאבות",
                "$gra, א, א, ב" to "<b>כארי לעמוד. </b>מ\"ר פ' בלק",
                "$gra, א, א, ג" to "<b>שיהא כו'. </b>ירושלמי פ\"ק דברכות",
                "$gra, קלט, י, ה" to "<b>ס\"י ברכה אחרונה. </b>מתניתין וגמ'",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1), Triple(3L, 0, 2), Triple(4L, 1, 3)),
            commentaryTitle = gra,
            baseTitle = base,
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(4, report.written)
        assertEquals(
            listOf(
                listOf<Any?>(1, before(first, "יתגבר"), null, "א"),
                listOf<Any?>(2, before(first, "כארי"), null, "ב"),
                listOf<Any?>(3, before(first, "שיהא"), null, "ג"),
                listOf<Any?>(4, before(later, "ברכה"), null, "ה"),
            ),
            query(db, "SELECT linkId, charStart, charEnd, label FROM link_anchor ORDER BY linkId"),
        )
        assertEquals(0, connect(db).use { buildDibburMatchedAnchors(it, logger) }.written)
    }

    @Test
    fun `a repeated Gra quotation is anchored only where its neighbours fix the place`() {
        val base = "שולחן ערוך, אורח חיים"
        val gra = "ביאור הגר\"א על שולחן ערוך אורח חיים"
        val between = "(יא) יש אומרים שמותר לשתות ויש אומרים שאסור לאכול ויש אומרים בדיעבד"
        val open = "(ב) ויש אומרים שמותר ויש אומרים שאסור"
        val db = db(
            baseLines = listOf(between, open),
            baseRefs = listOf("$base, רעא, יא", "$base, רעא, ב"),
            comments = listOf(
                "$gra, רעא, יא, א" to "<b>ס\"יא שמותר כו'. </b>פירוש",
                "$gra, רעא, יא, ב" to "<b>וי\"א כו'. </b>פירוש",
                "$gra, רעא, יא, ג" to "<b>לאכול. </b>פירוש",
                "$gra, רעא, ב, א" to "<b>ס\"ב וי\"א כו'. </b>פירוש",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1), Triple(3L, 0, 2), Triple(4L, 1, 3)),
            commentaryTitle = gra,
            baseTitle = base,
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(1, report.ambiguous)
        assertEquals(
            listOf(
                listOf<Any?>(1, before(between, "שמותר"), "א"),
                listOf<Any?>(2, before(between, "ויש אומרים שאסור"), "ב"),
                listOf<Any?>(3, before(between, "לאכול"), "ג"),
            ),
            query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"),
        )
    }

    @Test
    fun `an identical Gra quotation only anchors in its named siman and seif`() {
        val base = "שולחן ערוך, אורח חיים"
        val gra = "ביאור הגר\"א על שולחן ערוך אורח חיים"
        val seif = "יין מותר לשתות"
        val refs = listOf("$base, קג, א", "$base, קד, ב", "$base, קג,  ב", "$base, קג", "$base, קג, ב, א")
        val db = db(
            baseLines = refs.map { seif },
            baseRefs = refs,
            comments = listOf("$gra, קג, ב, ג" to "<b>יין מותר.</b> פירוש"),
            links = refs.indices.map { Triple(it + 1L, it, 0) },
            commentaryTitle = gra,
            baseTitle = base,
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(1, report.written)
        assertEquals(4, report.notFound)
        assertEquals(
            listOf(listOf<Any?>(3, before(seif, "יין"), "ג")),
            query(db, "SELECT linkId, charStart, label FROM link_anchor"),
        )
        assertEquals(refs.size, query(db, "SELECT id FROM link").size)
    }

    @Test
    fun `rejecting another seif does not give a Gra comment priority over its neighbours`() {
        val base = "שולחן ערוך, אורח חיים"
        val gra = "ביאור הגר\"א על שולחן ערוך אורח חיים"
        // Library v44, 159:17. The first comment names a later word in this edition.
        val seif = "לא יטול מהנהר מים בידו אחת ויתן על ידו השנית לפי שאין כאן לא נטילה ולא טבילה"
        val db = db(
            baseLines = listOf(seif, "ידו אחת בנטילה וידו אחת בטבילה"),
            baseRefs = listOf("$base, קנט, יז", "$base, קנט, יח"),
            comments = listOf(
                "$gra, קנט, יז, א" to "<b>סי\"ז ולא כו'. </b>אף לר\"ת",
                "$gra, קנט, יז, ב" to "<b>ידו כו'. </b>גיטין",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 1, 0), Triple(3L, 0, 1)),
            commentaryTitle = gra,
            baseTitle = base,
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(1, report.written)
        assertEquals(
            listOf(listOf<Any?>(3, before(seif, "ידו השנית"), "ב")),
            query(db, "SELECT linkId, charStart, label FROM link_anchor"),
        )
    }

    @Test
    fun `Biur Halacha keeps a leading letter that belongs to its dibbur`() {
        val base = "שולחן ערוך, אורח חיים"
        val seif = "טוב לאדם ללמוד ה טוב ארץ"
        val db = db(
            baseLines = listOf(seif),
            baseRefs = listOf("$base, קד, ה"),
            comments = listOf("ביאור הלכה, קד, ה, א" to "<b>ה טוב.</b> פירוש"),
            links = listOf(Triple(1L, 0, 0)),
            commentaryTitle = "ביאור הלכה",
            baseTitle = base,
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(1, report.written)
        assertEquals(
            listOf(listOf<Any?>(1, seif.indexOf("ה טוב"), "*")),
            query(db, "SELECT linkId, charStart, label FROM link_anchor"),
        )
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

    @Test
    fun `Biur Halacha markers belong to the exact Sefaria book pair`() {
        fun assertSkipped(commentaryTitle: String, baseTitle: String, differentSource: Boolean = false) {
            val db = db(
                baseLines = listOf("שיהא הוא מעורר השחר"),
                comments = listOf("ביאור הלכה, א, א, א" to "<b>שיהא הוא מעורר</b> - פירוש"),
                links = listOf(Triple(1L, 0, 0)),
                commentaryTitle = commentaryTitle,
                baseTitle = baseTitle,
            )
            connect(db).use { conn ->
                if (differentSource) conn.createStatement().use { st ->
                    st.execute("INSERT INTO source(id, name) VALUES (2, 'Other')")
                    st.execute("UPDATE book SET sourceId = 2 WHERE id = 2")
                }
                assertEquals(0, buildDibburMatchedAnchors(conn, logger).candidates)
            }
        }
        assertSkipped("ביאור הלכה נוסף", "שולחן ערוך, אורח חיים")
        assertSkipped("ביאור הלכה", "שולחן ערוך, אורח חיים עם פירוש")
        assertSkipped("ביאור הלכה", "שולחן ערוך, אורח חיים", differentSource = true)
    }

    @Test
    fun `two Biur Halacha comments on hamashkim in OC 47 13 occupy separate occurrences`() {
        val base = "המשכים קודם אור היום ללמוד מברך ברכת התורה. המשכים קודם אור היום מברך כל סדר הברכות"
        val db = db(
            baseLines = listOf(base),
            comments = listOf(
                "ביאור הלכה, מז, יג, א" to "<b>המשכים וכו' מברך בה״ת</b> - פירוש",
                "ביאור הלכה, מז, יג, ב" to "<b>המשכים קודם אור היום וכו'</b> - פירוש",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1)),
            commentaryTitle = "ביאור הלכה",
            baseTitle = "שולחן ערוך, אורח חיים",
        )
        connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(listOf(listOf<Any?>(1, 0), listOf<Any?>(2, base.lastIndexOf("המשכים"))),
            query(db, "SELECT linkId, charStart FROM link_anchor ORDER BY linkId"))

        val words = DibburMatcher.words(base)
        val repeated = DibburMatcher.tokens("המשכים קודם אור היום")
        val ambiguous = DibburMatcher.orderedStarts(listOf(DibburMatcher.possibleStarts(repeated, words)))
        assertEquals(listOf(null), ambiguous.matches)
        assertEquals(1, ambiguous.ambiguousCount)
    }

    @Test
    fun `repeated starts in one of several linked lines cannot make the other line unique`() {
        val db = db(
            baseLines = listOf("קודם אור היום קודם אור היום", "קודם אור היום"),
            comments = listOf("ביאור הלכה, מז, יג, א" to "<b>קודם אור היום</b> - פירוש"),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 1, 0)),
            commentaryTitle = "ביאור הלכה",
            baseTitle = "שולחן ערוך, אורח חיים",
        )
        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(2, report.ambiguous)
        assertEquals(0, report.written)
    }

    @Test
    fun `a later literal occurrence cannot displace three clear intervening comments in OC 398 6`() {
        val base = "והאוצרו' שיש בהם בית דירה תקרה ומעזיבה ומערה שיש בנין על פיה ואם היו שני בתים והאוצרות שאין בהם בית דירה"
        val words = DibburMatcher.words(base)
        val quotes = listOf("והאוצרות", "תקרה ומעזיבה", "שיש בנין על פיה", "ואם היו שני בתים").map(DibburMatcher::tokens)
        val result = DibburMatcher.orderedStarts(quotes.map { DibburMatcher.possibleStarts(it, words) })
        assertEquals(listOf(0, base.indexOf("תקרה"), base.indexOf("שיש בנין"), base.indexOf("ואם היו")),
            result.matches.map { m -> m?.let { words[it.firstWord].visStart } })
    }

    @Test
    fun `an unsupported late quotation is skipped when later comments have a longer consistent sequence`() {
        val words = DibburMatcher.words("שני שלישי רביעי ראשון")
        val quotes = listOf("ראשון", "שני", "שלישי", "רביעי").map(DibburMatcher::tokens)
        assertEquals(listOf(null, 0, 1, 2), DibburMatcher.orderedStarts(quotes.map { DibburMatcher.possibleStarts(it, words) }).matches.map { it?.firstWord })
    }

    @Test
    fun `printed evidence is tied to the quotation and its surrounding words`() {
        val verified = requireNotNull(PrintedBiurHalachaStart.get("ביאור הלכה, קסט, א, ד", "מיד"))
        val words = DibburMatcher.words("מיד נתנו לו ומיד אחר כך מיד מכל מין ומין")
        assertEquals(listOf(6), words.indices.filter { verified.matches(words, it) })
        assertEquals(null, PrintedBiurHalachaStart.get("ביאור הלכה, קסט, א, ד", "מיד אחרת"))
        assertEquals(false, verified.matches(DibburMatcher.words("מיד באותו יום"), 0))
    }

    @Test
    fun `a printed marker belongs to its verified base seif and a unique excerpt`() {
        val evidence = requireNotNull(PrintedBiurHalachaStart.get("ביאור הלכה, קיד, ד, ד", "מחזירין אותו"))
        val excerpt = "מחזירין אותו וה״מ שלא הזכיר טל"
        val words = DibburMatcher.words("הגשם $excerpt אבל אם הזכיר טל אין מחזירין אותו")
        val baseRef = "שולחן ערוך, אורח חיים, קיד, ה"
        assertEquals(1, evidence.locate(baseRef, words)?.firstWord)
        assertNull(evidence.locate("שולחן ערוך, אורח חיים, קיד, ד", words))
        assertNull(evidence.locate(baseRef, DibburMatcher.words("$excerpt $excerpt")))
        assertNull(evidence.locate(baseRef, DibburMatcher.words("מחזירין אותו אם הזכיר טל")))
    }

    @Test
    fun `printed evidence prevails when neighbouring inferred quotations occur out of order`() {
        fun match(word: Int, quality: DibburMatcher.Quality = DibburMatcher.Quality.EXACT) =
            DibburMatcher.Match(word, word, word + 1, quality)
        val positions = listOf(listOf(match(2)), listOf(match(3)), listOf(match(1, DibburMatcher.Quality.PRINTED)),
            listOf(match(0), match(4)))
        assertEquals(listOf(null, null, 1, 4), DibburMatcher.orderedStarts(positions).matches.map { it?.firstWord })
        val reversed = listOf(listOf(match(2)), listOf(match(3, DibburMatcher.Quality.PRINTED)),
            listOf(match(0, DibburMatcher.Quality.PRINTED)), listOf(match(1)))
        val matches = DibburMatcher.orderedStarts(reversed)
        assertEquals(listOf(null, 3, 0, null), matches.matches.map { it?.firstWord })
        assertEquals(2, matches.ambiguousCount)
    }

    @Test
    fun `a star before a printed parenthesis includes the opening visible delimiter`() {
        val evidence = requireNotNull(PrintedBiurHalachaStart.get("ביאור הלכה, ג, ה, א", "ולהטיל מים בכ\"ע שרי"))
        for (delimiter in listOf("(", "[")) {
            val base = "(ה) אסור $delimiter<b>ולהטיל מים בכל ענין שרי</b>)"
            val words = DibburMatcher.words(base)
            val match = requireNotNull(evidence.locate("שולחן ערוך, אורח חיים, ג, ה", words))
            assertEquals(countVisibleChars(base, base.indexOf("<b>") - 1), evidence.markerOffset(words[match.firstWord]))
        }
        val plain = DibburMatcher.words("אסור ולהטיל מים בכל ענין שרי")
        assertEquals(plain[1].visStart, evidence.markerOffset(plain[1]))
        val wordEvidence = requireNotNull(PrintedBiurHalachaStart.get("ביאור הלכה, קסט, א, ד", "מיד"))
        val unchanged = DibburMatcher.words("[מיד מכל מין ומין")
        assertEquals(unchanged[0].visStart, wordEvidence.markerOffset(unchanged[0]))
    }

    private fun chinuch(baseLines: List<String>, comments: List<Pair<String, String>>, links: List<Triple<Long, Int, Int>>) = db(
        baseLines = baseLines,
        comments = comments,
        links = links,
        commentaryTitle = "מנחת חינוך",
        baseTitle = "ספר החינוך",
        baseRefs = baseLines.indices.map { if (it < 3) "ספר החינוך,  יח, ${"אבג"[it]}" else "ספר החינוך,  יט, א" },
    )

    private fun sourceLines(p: Path) = query(p, "SELECT id, sourceLineId FROM link ORDER BY id")

    @Test
    fun `a Minchat Chinuch dibbur in another paragraph of the mitzvah moves its link there`() {
        // Sefaria links Minchat Chinuch 18:7 to the mitzvah's first paragraph; its dibbur is in the third.
        val first = "קֹדֶשׁ לַשֵּׁם, שֶׁנֶּאֱמַר (שמות יג ב) קַדֶּשׁ לִי כָל בְּכוֹר"
        val third = "וְעִנְיַן הַמּוּמִין הַפּוֹסְלִין בּוֹ, וְאֵי זֶה מוּם קָבוּעַ"
        val db = chinuch(
            baseLines = listOf(
                first,
                "מִשָּׁרְשֵׁי הַמִּצְוָה",
                third,
                "וְעִנְיַן הַמּוּמִין שֶׁבַּמִּצְוָה הַבָּאָה",
            ),
            comments = listOf(
                "מנחת חינוך,  יח, א, א" to "<b>שנאמר וכו'. </b>פירוש",
                "מנחת חינוך,  יח, ז, א" to "<b>וענין המומין וכו' ואיזה מום קבוע וכו'. </b>פירוש",
                "מנחת חינוך,  יח, ז, ב" to "<b>והנה </b>המשך",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(2, report.written)
        assertEquals(1, report.relinked)
        assertEquals(0, report.notFound)
        assertEquals(listOf(listOf<Any?>(1, 10), listOf<Any?>(2, 12)), sourceLines(db))
        val anchors = listOf(
            listOf<Any?>(1, after(first, "שֶׁנֶּאֱמַר"), "א"),
            listOf<Any?>(2, after(third, "הַמּוּמִין"), "ז"),
        )
        assertEquals(anchors, query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"))

        val rerun = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(0, rerun.written)
        assertEquals(listOf(listOf<Any?>(1, 10), listOf<Any?>(2, 12)), sourceLines(db))
        assertEquals(anchors, query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"))
    }

    @Test
    fun `a spelling variant out of seif order is searched again in the mitzvah`() {
        // Synthetic collision: שאסרו also matches שאסר. In v42 the real quote belongs to
        // Minchat Chinuch 26:2 and is already linked to paragraph 2.
        val second = "מִדִּינֵי הַמִּצְוָה. וְכֵן מַה שֶּׁאָסְרוּ חֲכָמִים"
        val db = chinuch(
            baseLines = listOf("וְכֵן מַה שֶּׁאָסַר לַעֲשׂוֹת", second),
            comments = listOf(
                "מנחת חינוך,  יח, ב, א" to "<b>מדיני המצוה. </b>פירוש",
                "מנחת חינוך,  יח, ד, א" to "<b>וכן מה שאסרו וכו'. </b>פירוש",
            ),
            links = listOf(Triple(1L, 1, 0), Triple(2L, 0, 1)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(2, report.written)
        assertEquals(1, report.relinked)
        assertEquals(listOf(listOf<Any?>(1, 11), listOf<Any?>(2, 11)), sourceLines(db))
        assertEquals(
            listOf(listOf<Any?>(1, after(second, "הַמִּצְוָה"), "ב"), listOf<Any?>(2, after(second, "שֶּׁאָסְרוּ"), "ד")),
            query(db, "SELECT linkId, charStart, label FROM link_anchor ORDER BY linkId"),
        )
    }

    @Test
    fun `a dibbur twice between its neighbours is not anchored`() {
        val db = chinuch(
            baseLines = listOf("פְּתִיחָה", "וְנוֹהֶגֶת בְּכָל מָקוֹם", "וְנוֹהֶגֶת בְּכָל מָקוֹם"),
            comments = listOf("מנחת חינוך,  יח, א, א" to "<b>ונוהגת בכל מקום. </b>פירוש"),
            links = listOf(Triple(1L, 0, 0)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(0, report.written)
        assertEquals(1, report.ambiguous)
        assertEquals(listOf(listOf<Any?>(1, 10)), sourceLines(db))
        assertEquals(emptyList(), query(db, "SELECT linkId FROM link_anchor"))
    }

    @Test
    fun `a link with a base-side range or coverage keeps its line`() {
        val db = chinuch(
            baseLines = listOf("פְּתִיחָה", "מִשָּׁרְשֵׁי הַמִּצְוָה", "וְנוֹהֶגֶת בְּכָל מָקוֹם"),
            comments = listOf(
                "מנחת חינוך,  יח, א, א" to "<b>משרשי המצוה. </b>פירוש",
                "מנחת חינוך,  יח, ב, א" to "<b>ונוהגת בכל מקום. </b>פירוש",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1)),
        )
        connect(db).use {
            it.createStatement().use { st ->
                st.execute("INSERT INTO link_range(linkId, side, endLineId, endLineIndex) VALUES (1, 0, 12, 2)")
                st.execute("INSERT INTO link_coverage(lineId, linkId, side) VALUES (10, 2, 0)")
            }
        }

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(0, report.written)
        assertEquals(2, report.notFound)
        assertEquals(listOf(listOf<Any?>(1, 10), listOf<Any?>(2, 10)), sourceLines(db))
    }

    @Test
    fun `a second link between the same lines moves with the first`() {
        val third = "וְעִנְיַן הַמּוּמִין הַפּוֹסְלִין בּוֹ"
        val db = chinuch(
            baseLines = listOf("פְּתִיחָה", "מִשָּׁרְשֵׁי הַמִּצְוָה", third),
            comments = listOf("מנחת חינוך,  יח, ב, א" to "<b>וענין המומין. </b>פירוש"),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 0)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(2, report.written)
        assertEquals(2, report.relinked)
        assertEquals(listOf(listOf<Any?>(1, 12), listOf<Any?>(2, 12)), sourceLines(db))
        assertEquals(
            listOf(listOf<Any?>(1, after(third, "הַמּוּמִין")), listOf<Any?>(2, after(third, "הַמּוּמִין"))),
            query(db, "SELECT linkId, charStart FROM link_anchor ORDER BY linkId"),
        )
    }

    @Test
    fun `a long dibbur worded otherwise further on is anchored after its opening`() {
        // Minchat Chinuch 486: the print abbreviates the day the base spells out.
        val second = "וְעוֹד, שֶׁלֹּא לְהוֹתִיר דָּבָר מִבְּשַׂר חֲגִיגַת אַרְבָּעָה עָשָׂר"
        val db = chinuch(
            baseLines = listOf("פְּתִיחָה", second),
            comments = listOf("מנחת חינוך,  יח, א, א" to "<b>שלא להותיר דבר מבשר חגיגת י\"ד. </b>פירוש"),
            links = listOf(Triple(1L, 0, 0)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(1, report.partial)
        assertEquals(1, report.written)
        assertEquals(1, report.relinked)
        assertEquals(listOf(listOf<Any?>(1, 11)), sourceLines(db))
        assertEquals(
            listOf(listOf<Any?>(1, after(second, "חֲגִיגַת"))),
            query(db, "SELECT linkId, charStart FROM link_anchor ORDER BY linkId"),
        )
    }

    @Test
    fun `a dibbur opening found twice, or a short dibbur, is not anchored by its opening`() {
        val db = chinuch(
            baseLines = listOf("וְכֵן אָסוּר לֶאֱכֹל בָּשָׂר", "וְכֵן אָסוּר לֶאֱכֹל חָלָב", "וְהָעוֹבֵר לוֹקֶה"),
            comments = listOf(
                "מנחת חינוך,  יח, א, א" to "<b>וכן אסור לאכול דגים. </b>פירוש",
                "מנחת חינוך,  יח, ב, א" to "<b>והעובר אינו לוקה. </b>פירוש",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(0, report.written)
        assertEquals(listOf(listOf<Any?>(1, 10), listOf<Any?>(2, 10)), sourceLines(db))
        assertEquals(emptyList(), query(db, "SELECT linkId FROM link_anchor"))
    }

    @Test
    fun `a long dibbur's opening cannot take the next comment's full dibbur`() {
        val second = "וְלֹא יֹאכַל מִמֶּנּוּ עַד הָעֶרֶב"
        val db = chinuch(
            baseLines = listOf("פְּתִיחָה", second),
            comments = listOf(
                "מנחת חינוך,  יח, א, א" to "<b>ולא יאכל ממנו כלום היום. </b>פירוש",
                "מנחת חינוך,  יח, ב, א" to "<b>ולא יאכל ממנו. </b>פירוש",
            ),
            links = listOf(Triple(1L, 0, 0), Triple(2L, 0, 1)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(0, report.partial)
        assertEquals(1, report.written)
        assertEquals(listOf(listOf<Any?>(2, after(second, "מִמֶּנּוּ"), "ב")), query(db, "SELECT linkId, charStart, label FROM link_anchor"))
    }

    @Test
    fun `a dibbur quoted in full elsewhere in the mitzvah is not placed by its opening`() {
        // Seif ג's dibbur stands, in full, before seif ב's anchor; only its opening follows it.
        val db = chinuch(
            baseLines = listOf("וְכֵן אָסוּר לֶאֱכֹל חֵלֶב בְּהֵמָה", "מִשָּׁרְשֵׁי הַמִּצְוָה", "וְכֵן אָסוּר לֶאֱכֹל דָּם"),
            comments = listOf(
                "מנחת חינוך,  יח, ב, א" to "<b>משרשי המצוה. </b>פירוש",
                "מנחת חינוך,  יח, ג, א" to "<b>וכן אסור לאכול חלב בהמה. </b>פירוש",
            ),
            links = listOf(Triple(1L, 1, 0), Triple(2L, 1, 1)),
        )

        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }

        assertEquals(1, report.written)
        assertEquals(0, report.partial)
        assertEquals(listOf(listOf<Any?>(1)), query(db, "SELECT linkId FROM link_anchor"))
    }

    @Test
    fun `a repeated quote on the linked paragraph is ambiguous even before the first neighbour`() {
        for (lines in listOf(listOf("והעובר לוקה והעובר לוקה"), listOf("והעובר לוקה", "והעובר לוקה"))) {
            val db = chinuch(lines, listOf("מנחת חינוך, יח, א, א" to "<b>והעובר לוקה.</b>פירוש"), listOf(Triple(1L, 0, 0)))
            connect(db).use { conn ->
                conn.createStatement().use { it.execute("INSERT INTO link_suppressed_side VALUES (1, 0, 1)") }
            }
            val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
            assertEquals(0, report.written)
            assertEquals(1, report.ambiguous)
        }
    }

    @Test
    fun `a segment-level reference distinguishes paragraphs but not repeated words within a paragraph`() {
        for (repeated in listOf(false, true)) {
            val phrase = "והעובר לוקה"
            val db = chinuch(
                listOf(if (repeated) "$phrase ושוב $phrase" else phrase, phrase),
                listOf("מנחת חינוך, יח, א, א" to "<b>$phrase.</b>פירוש"),
                listOf(Triple(1L, 0, 0)),
            )
            val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
            assertEquals(if (repeated) 0 else 1, report.written)
            assertEquals(if (repeated) 1 else 0, report.ambiguous)
            assertEquals(0, report.relinked)
        }
    }

    @Test
    fun `a full quote anywhere takes priority over a typo in the linked paragraph`() {
        val db = chinuch(
            listOf("לא יעשה כמשפטם", "לא יעשה כמשפטכם"),
            listOf("מנחת חינוך, יח, א, א" to "<b>לא יעשה כמשפטכם.</b>פירוש"),
            listOf(Triple(1L, 0, 0)),
        )
        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(1, report.exact)
        assertEquals(0, report.fuzzy)
        assertEquals(listOf(listOf<Any?>(1, 11)), sourceLines(db))
    }

    @Test
    fun `an exact quote outside its bounds cannot become a typo inside them`() {
        val db = chinuch(
            listOf("לא יעשה כמשפטכם", "משרשי המצוה", "לא יעשה כמשפטם"),
            listOf("מנחת חינוך, יח, א, א" to "<b>משרשי המצוה.</b>פירוש", "מנחת חינוך, יח, ב, א" to "<b>לא יעשה כמשפטכם.</b>פירוש"),
            listOf(Triple(1L, 1, 0), Triple(2L, 2, 1)),
        )
        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(1, report.written)
        assertEquals(0, report.fuzzy)
        assertEquals(listOf(listOf<Any?>(1)), query(db, "SELECT linkId FROM link_anchor"))
    }

    @Test
    fun `source range on any duplicate prevents the pair from moving regardless of id order`() {
        for (fixed in listOf(1, 2)) {
            for (range in listOf(true, false)) {
                val db = chinuch(listOf("פתיחה", "משרשי המצוה"), listOf("מנחת חינוך, יח, א, א" to "<b>משרשי המצוה.</b>פירוש"),
                    listOf(Triple(1L, 0, 0), Triple(2L, 0, 0)))
                connect(db).use { conn ->
                    conn.createStatement().use { st ->
                        if (range) st.execute("INSERT INTO link_range VALUES ($fixed, 0, 11, 1)")
                        else st.execute("INSERT INTO link_coverage VALUES (11, $fixed, 0)")
                    }
                }
                val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
                assertEquals(0, report.written)
                assertEquals(listOf(listOf<Any?>(1, 10), listOf<Any?>(2, 10)), sourceLines(db))
            }
        }
    }

    @Test
    fun `misnumbered mitzvah or supplement does not anchor in an unrelated base chapter`() {
        val db = chinuch(
            listOf("משרשי המצוה", "והעובר לוקה"),
            listOf("מנחת חינוך, יט, א, א" to "<b>משרשי המצוה.</b>פירוש", "מנחת חינוך, קומץ מנחה, יח, א" to "<b>והעובר לוקה.</b>פירוש"),
            listOf(Triple(1L, 0, 0), Triple(2L, 0, 1)),
        )
        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(0, report.written)
        assertEquals(0, report.relinked)
    }

    @Test
    fun `two abbreviation ends from one start are distinct possible marker positions`() {
        val db = chinuch(listOf("אב בית בית"), listOf("מנחת חינוך, יח, א, א" to "<b>אב״ב.</b>פירוש"),
            listOf(Triple(1L, 0, 0)))
        val report = connect(db).use { buildDibburMatchedAnchors(it, logger) }
        assertEquals(0, report.written)
        assertEquals(1, report.ambiguous)
    }

    private fun db(
        baseLines: List<String>,
        comments: List<Pair<String, String>>,
        links: List<Triple<Long, Int, Int>>,
        commentaryTitle: String = "יכין ברכות",
        baseTitle: String = "משנה ברכות",
        baseRefs: List<String>? = null,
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
            conn.prepareStatement("INSERT INTO line(id, bookId, lineIndex, heRef, content) VALUES (?, 1, ?, ?, ?)").use { ps ->
                baseLines.forEachIndexed { i, content ->
                    ps.setLong(1, 10L + i); ps.setInt(2, i); ps.setString(3, baseRefs?.get(i)); ps.setString(4, content)
                    ps.executeUpdate()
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
