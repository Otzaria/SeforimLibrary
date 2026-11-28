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
    fun `fuzzy matching tolerates one stray word but needs the first and last words`() {
        val m = DibburMatcher.find(DibburMatcher.tokens("משעה שהכהנים באים לאכול"), DibburMatcher.words(berakhot))
        assertEquals(DibburMatcher.Quality.FUZZY, m?.quality)
        assertEquals(after(berakhot, "לֶאֱכֹל"), m?.visEnd)
        // The base has a word the dibbur skips.
        assertEquals(after(berakhot, "הָרִאשׁוֹנָה"), anchorOf(berakhot, "עד האשמורה הראשונה"))
        assertNull(anchorOf(berakhot, "משעה שהכהנים נכנסים לשתות"))
        // A one-letter variant of a long word is tolerated in fuzzy matching only.
        val avot = "וּדְלָא יָלֵיף, קְטָלָא חַיָּב. וּדְאִשְׁתַּמַּשׁ בְּתָגָא, חָלַף:"
        assertEquals(after(avot, "חָלַף"), anchorOf(avot, "ודישתמש בתגא חלף"))
        assertNull(anchorOf(avot, "ודישתמש בתגא"))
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

    private fun db(
        baseLines: List<String>,
        comments: List<Pair<String, String>>,
        links: List<Triple<Long, Int, Int>>,
        commentaryTitle: String = "יכין ברכות",
    ): Path {
        val path = tmp.newFolder().toPath().resolve("seforim.db")
        JdbcSqliteDriver("jdbc:sqlite:${path.toAbsolutePath()}").use { SeforimDb.Schema.create(it) }
        connect(path).use { conn ->
            conn.createStatement().use { st ->
                st.execute("INSERT INTO source(id, name) VALUES (1, 'Sefaria')")
                st.execute("INSERT INTO category(id, title) VALUES (1, 'cat')")
                st.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (1, 1, 1, 'משנה ברכות')")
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
