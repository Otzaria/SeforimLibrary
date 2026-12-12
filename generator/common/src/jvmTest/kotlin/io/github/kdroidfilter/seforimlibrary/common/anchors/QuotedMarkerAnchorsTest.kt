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

class QuotedMarkerAnchorsTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    private val logger = Logger.withTag("QuotedMarkerAnchorsTest")

    private val deot = "(ב) וְעוֹד אָמְרוּ בְּשַׁמְתָּא מַאן דְּאִית בֵּיהּ גַּסּוּת הָרוּחַ וַאֲפִלּוּ מִקְצָתָהּ. " +
        "וְאִם רָצָה לְהַטִּיל אֵימָה עַל בָּנָיו וּבְנֵי בֵיתוֹ."

    private fun after(html: String, word: String): Int {
        val i = html.indexOf(word)
        require(i >= 0) { "$word not in line" }
        return countVisibleChars(html, i + word.length)
    }

    private fun before(html: String, word: String): Int {
        val i = html.indexOf(word)
        require(i >= 0) { "$word not in line" }
        return countVisibleChars(html, i)
    }

    @Test
    fun `a letter is anchored where the quotation sets it, on the gloss link`() {
        val db = db(
            baseLines = listOf(deot),
            comments = listOf(
                "<h4>אות א</h4>",
                "<b>ועוד אמרו בשמתא מאן דאית ביה גסות הרוח ואפילו [א] מקצתה.</b>",
                "<b>[א]</b> דלא כרב חייא בר אשי",
                "<h4>אות ב</h4>",
                "<b>ואם רצה להטיל [ב] אימה על בניו ובני ביתו.</b>",
                "<b>[ב]</b> פ' האורג",
            ),
            links = listOf(Triple(1L, 0, 1), Triple(2L, 0, 2), Triple(3L, 0, 4), Triple(4L, 0, 5)),
        )
        val report = run(db)
        assertEquals(2, report.full)
        assertEquals(
            listOf(listOf(2, 0, after(deot, "וַאֲפִלּוּ"), null, "א"), listOf(4, 0, after(deot, "לְהַטִּיל"), null, "ב")),
            anchors(db),
        )
    }

    @Test
    fun `a marker opening the quotation stands before its first word`() {
        val base = "(ג) כֵּיוָן שֶׁנִּגְמַל אֵיתָן זֶה הִתְחִיל לְשׁוֹטֵט בְּדַעְתּוֹ וְהוּא קָטָן"
        val db = db(
            baseLines = listOf(base),
            comments = listOf("<h4>אות ו</h4>", "<b>[ו] התחיל לשוטט בדעתו.</b>", "[ו] הנה נוכל לקיים"),
            links = listOf(Triple(1L, 0, 2)),
        )
        run(db)
        assertEquals(listOf(listOf(1, 0, before(base, "הִתְחִיל"), null, "ו")), anchors(db))
    }

    @Test
    fun `an addition and a letter share one quotation, in print order`() {
        val base = "(ד) וְלֹא יֶאֱנֹס אוֹתָהּ וְהִיא אֵינָהּ רוֹצָה אֶלָּא בִּרְצוֹן שְׁנֵיהֶם. יְסַפֵּר וִישַׂחֵק מְעַט עִמָּהּ"
        val db = db(
            baseLines = listOf(base),
            comments = listOf(
                "<h4>אות ג</h4>",
                "<b>ולא יאנוס אותה *והיא אינה רוצה אלא ברצון שניהם. [ג] יספר וישחק מעט עמה.</b>",
                "*{בעירובין דף ק'}",
                "<b>[ג]</b> כדאמרינן פ' הרואה",
            ),
            links = listOf(Triple(1L, 0, 2), Triple(2L, 0, 3)),
        )
        val report = run(db)
        assertEquals(QuotedMarkerReport(entries = 2, full = 2), report)
        assertEquals(
            listOf(listOf(1, 0, after(base, "אוֹתָהּ"), null, "*"), listOf(2, 0, after(base, "שְׁנֵיהֶם"), null, "ג")),
            anchors(db),
        )
    }

    @Test
    fun `an addition sign may close the quotation`() {
        val base = "(ה) וְחַיָּב לְלַמְּדוֹ בְּשָׂכָר עַד שֶׁיִּקְרָא תּוֹרָה שֶׁבִּכְתָב כֻּלָּהּ. מָקוֹם שֶׁנָּהֲגוּ"
        val db = db(
            baseLines = listOf(base),
            comments = listOf("<b>עד שיקרא תורה שבכתב כולה.•</b>", "•{כתב הרא\"ש}"),
            links = listOf(Triple(1L, 0, 1)),
        )
        run(db)
        assertEquals(listOf(listOf(1, 0, after(base, "כֻּלָּהּ"), null, "•")), anchors(db))
    }

    @Test
    fun `a parenthesized verse reference in the base is passed over`() {
        val base = "(יג) לוֹקֶה שֶׁנֶּאֱמַר (דברים יח י) \"לֹא יִמָּצֵא בְךָ מַעֲבִיר\" וְגוֹ'"
        val db = db(
            baseLines = listOf(base),
            comments = listOf("<h4>אות ח</h4>", "<b>שנאמר [ח] לא ימצא בך מעביר וגו’ ודורש אל המתים.</b>", "<b>[ח]</b> פירוש"),
            links = listOf(Triple(1L, 0, 2)),
        )
        val report = run(db)
        assertEquals(1, report.full)
        assertEquals(listOf(listOf(1, 0, after(base, "שֶׁנֶּאֱמַר"), null, "ח")), anchors(db))
    }

    @Test
    fun `a different version is placed by the longest unique run of words at the marker`() {
        val zaken = "(ט) וַאֲפִלּוּ זָקֵן כּוּתִי מְהַדְּרִין אוֹתוֹ בִּדְבָרִים וְנוֹתְנִין לוֹ יָד"
        val lashon = "(ב) וְהוּא הַמְסַפֵּר בִּגְנוּת חֲבֵרוֹ אַף עַל פִּי שֶׁאוֹמֵר אֱמֶת. אֲבָל הָאוֹמֵר שֶׁקֶר"
        val db = db(
            baseLines = listOf(zaken, lashon),
            comments = listOf(
                "<h4>אות ד</h4>", "<b>ואפילו זקן גוי [ד] מהדרין אותו בדברים.</b>", "<b>[ד]</b> פירוש",
                "<h4>אות א</h4>", "<b>והוא המספר בגנות חבירו אע\"פ [א] שהוא אמת.</b>", "<b>[א]</b> פירוש",
            ),
            links = listOf(Triple(1L, 0, 2), Triple(2L, 1, 5)),
        )
        val report = run(db)
        assertEquals(2, report.partial)
        assertEquals(
            listOf(listOf(1, 0, before(zaken, "מְהַדְּרִין"), null, "ד"), listOf(2, 0, after(lashon, "פִּי"), null, "א")),
            anchors(db),
        )
    }

    @Test
    fun `only the words after a continuation marker lead up to the marker`() {
        val base = "(א) כֶּתֶר כְּהֻנָּה זָכָה בּוֹ אַהֲרֹן. כֶּתֶר מַלְכוּת זָכָה בּוֹ דָּוִד. כֶּתֶר תּוֹרָה הֲרֵי הוּא מֻנָּח"
        val db = db(
            baseLines = listOf(base),
            comments = listOf("<h4>אות א</h4>", "כתר כהונה זכה בו אהרן וכו’ [א] כתר מלכות זכה בו דוד וכו’ כתר תורה.", "[א] אבות"),
            links = listOf(Triple(1L, 0, 2)),
        )
        val report = run(db)
        assertEquals(1, report.full)
        assertEquals(listOf(listOf(1, 0, before(base, "כֶּתֶר מַלְכוּת"), null, "א")), anchors(db))
    }

    @Test
    fun `a quotation found in two places is never anchored`() {
        val base = "(ג) וְיֹאכַל וְיִשְׁתֶּה בַּיּוֹם. וְיֹאכַל וְיִשְׁתֶּה בַּלַּיְלָה"
        val db = db(
            baseLines = listOf(base),
            comments = listOf("<h4>אות ב</h4>", "<b>ויאכל [ב] וישתה.</b>", "<b>[ב]</b> פירוש"),
            links = listOf(Triple(1L, 0, 2)),
        )
        val report = run(db)
        assertEquals(QuotedMarkerReport(entries = 1, ambiguous = 1), report)
        assertEquals(emptyList(), anchors(db))
    }

    @Test
    fun `missing words, broken entries and unlinked glosses are counted, not anchored`() {
        val db = db(
            baseLines = listOf(deot),
            comments = listOf(
                "<h4>אות א</h4>", "<b>שאינו אוכל ושותה [א] אלא המתוק לחך.</b>", "<b>[א]</b> פירוש",
                "<h4>אות ב</h4>", "<b>ואם רצה להטיל אימה.</b>", "<b>[ב]</b> פירוש",
                "<h4>אות ג</h4>", "<b>ואם רצה להטיל [ג] אימה.</b>", "פירוש בלי אות",
                "<b>[ג]</b> פירוש", "•{תוספת על הפירוש}",
                "<h4>אות ד</h4>", "<b>ובני [ד] ביתו.</b>", "<b>[ד]</b> פירוש",
            ),
            links = listOf(Triple(1L, 0, 2), Triple(2L, 0, 5), Triple(3L, 0, 8)),
        )
        val report = run(db)
        assertEquals(QuotedMarkerReport(entries = 2, notFound = 1, malformed = 3, unlinked = 1), report)
        assertEquals(emptyList(), anchors(db))
    }

    @Test
    fun `a rerun leaves anchored glosses alone`() {
        val db = db(
            baseLines = listOf(deot),
            comments = listOf("<h4>אות ב</h4>", "<b>ואם רצה להטיל [ב] אימה.</b>", "<b>[ב]</b> פירוש"),
            links = listOf(Triple(1L, 0, 2)),
        )
        run(db)
        val first = anchors(db)
        assertEquals(QuotedMarkerReport(entries = 1, alreadyAnchored = 1), run(db))
        assertEquals(first, anchors(db))
    }

    @Test
    fun `other commentaries and base books are untouched`() {
        val db = db(
            baseLines = listOf(deot),
            comments = listOf("<h4>אות ב</h4>", "<b>ואם רצה להטיל [ב] אימה.</b>", "<b>[ב]</b> פירוש"),
            links = listOf(Triple(1L, 0, 2)),
            commentaryTitle = "כסף משנה על הלכות דעות",
        )
        assertEquals(QuotedMarkerReport(), run(db))
        assertEquals(emptyList(), anchors(db))
    }

    private fun run(db: Path): QuotedMarkerReport = connect(db).use { buildQuotedMarkerAnchors(it, logger) }

    private fun anchors(db: Path) = query(db, "SELECT linkId, side, charStart, charEnd, label FROM link_anchor ORDER BY linkId")

    private fun db(
        baseLines: List<String>,
        comments: List<String>,
        links: List<Triple<Long, Int, Int>>,
        commentaryTitle: String = "הגהות מיימוניות על הלכות דעות",
        baseTitle: String = "משנה תורה, הלכות דעות",
    ): Path {
        val path = tmp.newFolder().toPath().resolve("seforim.db")
        JdbcSqliteDriver("jdbc:sqlite:${path.toAbsolutePath()}").use { SeforimDb.Schema.create(it) }
        connect(path).use { conn ->
            conn.createStatement().use { st ->
                st.execute("INSERT INTO source(id, name) VALUES (1, 'Sefaria'), (2, 'MoreBooks')")
                st.execute("INSERT INTO category(id, title) VALUES (1, 'cat')")
                st.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (1, 1, 1, '$baseTitle')")
                st.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (2, 1, 2, '$commentaryTitle')")
                st.execute("INSERT INTO connection_type(id, name) VALUES (1, 'COMMENTARY')")
            }
            conn.prepareStatement("INSERT INTO line(id, bookId, lineIndex, content) VALUES (?, ?, ?, ?)").use { ps ->
                baseLines.forEachIndexed { i, content ->
                    ps.setLong(1, 10L + i); ps.setLong(2, 1); ps.setInt(3, i); ps.setString(4, content)
                    ps.executeUpdate()
                }
                comments.forEachIndexed { i, content ->
                    ps.setLong(1, 100L + i); ps.setLong(2, 2); ps.setInt(3, i); ps.setString(4, content)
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
