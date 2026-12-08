package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/**
 * Reviewed same-length spelling fixes in Sefaria text (Otzaria/otzaria#5272:
 * "יהורה" for "יהודה"), keyed by book, canonical address and a phrase that
 * must occur exactly once. Checked against SefariaExport 2026-12-03_21-57-47190368917-1.
 * Applied like [SefariaMekhiltaTextCorrection]: after line-ID allocation and on versions.
 */
internal object SefariaReviewedSpellingCorrections {
    internal data class Correction(val book: String, val ref: String, val old: String, val new: String) {
        init {
            require(old.length == new.length && old != new) { "Same-length change required: $old" }
        }
    }

    private const val WRONG = "יהורה"
    private const val RIGHT = "יהודה"

    private fun fix(book: String, ref: String, phrase: String) =
        Correction(book, ref, phrase, phrase.replace(WRONG, RIGHT))

    internal val corrections: List<Correction> = listOf(
        fix("Haamek Sheilah on Sheiltot d'Rav Achai Gaon", "Haamek Sheilah on Sheiltot d'Rav Achai Gaon 92:8:1", "יהורה א\"ש חלב"),
        fix("Sheilat Shalom on Sheiltot d'Rav Achai Gaon", "Sheilat Shalom on Sheiltot d'Rav Achai Gaon 57:1", "וס\"ל לר' יהורה"),
        fix("Ohr Zarua", "Ohr Zarua, Volume I, Alpha Beta 46:1", "יהורה אומר אף"),
        fix("Ohr Zarua", "Ohr Zarua, Volume I 43:1", "מורי רבי' יהורה"),
        fix("Ohr Zarua", "Ohr Zarua, Volume I 387:1", "כר' יהורה. וא\"ר"),
        fix("Ohr Zarua", "Ohr Zarua, Volume I 687:1", "יהורה בר נתן"),
        fix("Ohr Zarua", "Ohr Zarua, Volume II 185:1", "הלכה כר' יהורה."),
        fix("Ohr Zarua", "Ohr Zarua, Volume II 306:6", "א\"ר יהורה אמר"),
        fix("Beur HaGra on Shulchan Arukh, Yoreh De'ah", "Beur HaGra on Shulchan Arukh, Yoreh De'ah 97:6", "יהורה וכן לר'"),
        fix("Beur HaGra on Shulchan Arukh, Yoreh De'ah", "Beur HaGra on Shulchan Arukh, Yoreh De'ah 110:1", "ר' יהורה אלא"),
        fix("Beur HaGra on Shulchan Arukh, Yoreh De'ah", "Beur HaGra on Shulchan Arukh, Yoreh De'ah 331:31", "רב יהורה בשם"),
        fix("Ketzot HaChoshen on Shulchan Arukh, Choshen Mishpat", "Ketzot HaChoshen on Shulchan Arukh, Choshen Mishpat 278:5:1", "רב יהורה אמר"),
        fix("Ketzot HaChoshen on Shulchan Arukh, Choshen Mishpat", "Ketzot HaChoshen on Shulchan Arukh, Choshen Mishpat 284:1:1", "בן יהורה שהרי"),
        fix("Tur", "Tur, Choshen Mishpat 75:20", "וכ\"כ הר\"ר יהורה"),
        fix("Tur", "Tur, Choshen Mishpat 157:14", "וכ\"כ ה\"ר יהורה"),
        fix("Crescas on Guide for the Perplexed", "Crescas on Guide for the Perplexed, Prefatory Remarks 24", "יהורה הריזי ואל"),
        fix("Ketem Paz on Zohar", "Ketem Paz on Zohar 32b:1", "יהורה אמר ז'"),
        fix("Ohr HaChammah on Zohar", "Ohr HaChammah on Zohar 2:55b:2", "ור' יהורה</b> פי'"),
        fix("Ohr HaChammah on Zohar", "Ohr HaChammah on Zohar 2:90b:9", "ר' יהורה פתח"),
        fix("Beur HaRe'em on Midrash Lekach Tov", "Beur HaRe'em on Midrash Lekach Tov, Deuteronomy, Ha'Azinu 41", "ר׳ יהורה לבנו"),
        fix("Perush Maharzu on Bereshit Rabbah", "Perush Maharzu on Bereshit Rabbah 95:1:1", "ואת יהורה שלח."),
        fix("Perush Maharzu on Shemot Rabbah", "Perush Maharzu on Shemot Rabbah 49:2:12", "שרי יהורה רגמתם."),
        fix("Rashi on Bereshit Rabbah", "Rashi on Bereshit Rabbah 85:4:7", "יהורה רע שהיה"),
        fix("Melekhet Shelomoh on Mishnah Chullin", "Melekhet Shelomoh on Mishnah Chullin 3:4:7", "יהורה אומר אם"),
        fix("Melekhet Shelomoh on Mishnah Zevachim", "Melekhet Shelomoh on Mishnah Zevachim 8:6:5", "ר' יהורה אומר"),
        fix("Melekhet Shelomoh on Mishnah Eruvin", "Melekhet Shelomoh on Mishnah Eruvin 4:5:6", "ר' יהורה אומר"),
        fix("Melekhet Shelomoh on Mishnah Pesachim", "Melekhet Shelomoh on Mishnah Pesachim 4:2:2", "ר' יהורה אומר"),
        fix("Melekhet Shelomoh on Mishnah Shabbat", "Melekhet Shelomoh on Mishnah Shabbat 19:3:5", "ר' יהורה מתיר"),
        fix("Melekhet Shelomoh on Mishnah Yevamot", "Melekhet Shelomoh on Mishnah Yevamot 15:5:3", "ר' יהורה ור'"),
        fix("Melekhet Shelomoh on Mishnah Kelim", "Melekhet Shelomoh on Mishnah Kelim 12:8:6", "ר' יהורה אומר"),
        fix("Melekhet Shelomoh on Mishnah Negaim", "Melekhet Shelomoh on Mishnah Negaim 14:12:1", "יהורה אומר אף"),
        fix("Melekhet Shelomoh on Mishnah Maasrot", "Melekhet Shelomoh on Mishnah Maasrot 2:3:8", "ר' יהורה אומר"),
        fix("Yachin on Mishnah Peah", "Yachin on Mishnah Peah 3:29:1", "רבי יהורה בן"),
        fix("Sefer HaTashbetz", "Sefer HaTashbetz, Introduction 37", "יהורה עיאש נר\"ו"),
        fix("Haggahot Ya'avetz on Yoma", "Haggahot Ya'avetz on Yoma 79a:1", "חזי לרב יהורה"),
        fix("Maharam on Chullin", "Maharam on Chullin 88a:4", "דר' יהורה בא"),
        fix("Maharam on Beitzah", "Maharam on Beitzah 3b:3", "כר' יהורה היה"),
        fix("Maharam on Beitzah", "Maharam on Beitzah 24b:4", "ור' יהורה היה"),
        fix("Maharam on Pesachim", "Maharam on Pesachim 55a:1", "ר' יהורה ופי'"),
        fix("Maharam on Gittin", "Maharam on Gittin 4a:1", "ר' יהורה בריש"),
        fix("Maharam on Niddah", "Maharam on Niddah 53a:3", "יהורה בן אגרא"),
        fix("Shita Mekubetzet on Beitzah", "Shita Mekubetzet on Beitzah 28a:2", "ר' יהורה בשל"),
        fix("Shita Mekubetzet on Beitzah", "Shita Mekubetzet on Beitzah 31a:2", "יהורה אית ליה"),
        fix("Shita Mekubbetzet on Nedarim", "Shita Mekubbetzet on Nedarim 11a:6", "ר' יהורה כ\"ף"),
        fix("Shita Mekubbetzet on Nedarim", "Shita Mekubbetzet on Nedarim 51b:2", "דברי רבי יהורה"),
        fix("Shita Mekubetzet on Bava Kamma", "Shita Mekubetzet on Bava Kamma 9b:14", "יהורה דמחייב על"),
        fix("Shita Mekubetzet on Bava Kamma", "Shita Mekubetzet on Bava Kamma 28b:11", "יהורה סבר דמכל"),
        fix("Shita Mekubetzet on Bava Kamma", "Shita Mekubetzet on Bava Kamma 28b:11", "יהורה נתקל לאו"),
        fix("Shita Mekubetzet on Bava Kamma", "Shita Mekubetzet on Bava Kamma 36b:13", "עלה מדרב יהורה."),
        fix("Shita Mekubetzet on Bava Kamma", "Shita Mekubetzet on Bava Kamma 39a:20", "יהורה אבל בתם"),
        fix("Shita Mekubetzet on Bava Kamma", "Shita Mekubetzet on Bava Kamma 40a:1", "יהורה מיירי בתם"),
        fix("Shita Mekubetzet on Bava Kamma", "Shita Mekubetzet on Bava Kamma 46a:6", "יהורה לא רצו"),
        fix("Shita Mekubetzet on Bava Kamma", "Shita Mekubetzet on Bava Kamma 61b:6", "יהורה ורבנן לא"),
        fix("HaMaor HaGadol on Bava Batra", "HaMaor HaGadol on Bava Batra 50b:1", "דרב יהורה כשום"),
        fix("HaMaor HaGadol on Yevamot", "HaMaor HaGadol on Yevamot 10a:1", "כר' יהורה ולא"),
        fix("HaMaor HaKatan on Berakhot", "HaMaor HaKatan on Berakhot 2a:1", "רב יהורה אמר"),
        fix("HaMaor HaKatan on Chullin", "HaMaor HaKatan on Chullin 4a:1", "בין לר' יהורה"),
        fix("HaMaor HaKatan on Chullin", "HaMaor HaKatan on Chullin 30a:1", "יהורה לשיטתו וכי"),
        fix("HaMaor HaKatan on Pesachim", "HaMaor HaKatan on Pesachim 5a:1", "כר' יהורה קי\"ל"),
        fix("Rif Chullin", "Rif Chullin 14b:9", "יהורה אמר רב"),
        fix("Rif Halakhot Ketanot (Menachot)", "Rif Halakhot Ketanot (Menachot) 5b:2", "רב יהורה אמר"),
        fix("Rif Gittin", "Rif Gittin 28a:7", "הא דרב יהורה"),
        fix("Rif Gittin", "Rif Gittin 42b:1", "רב יהורה אמר"),
        fix("Rif Gittin", "Rif Gittin 44a:3", "א\"ר יהורה בן"),
        fix("Rif Yevamot", "Rif Yevamot 40b:3", "הלכה כר' יהורה"),
        fix("Rif Bava Metzia", "Rif Bava Metzia 40a:5", "ר' יהורה מתיר"),
        fix("Rif Bava Metzia", "Rif Bava Metzia 50b:7", "שכר ר' יהורה"),
        fix("Beur HaGra on Jerusalem Talmud Peah", "Beur HaGra on Jerusalem Talmud Peah 2:1:10:3", "כמה דר' יהורה"),
        fix("Beur HaGra on Jerusalem Talmud Peah", "Beur HaGra on Jerusalem Talmud Peah 2:5:5:11", "דרבי ורבי יהורה"),
        fix("Mareh HaPanim on Jerusalem Talmud Kilayim", "Mareh HaPanim on Jerusalem Talmud Kilayim 1:9:5:1", "ר' יהורה וכו'"),
        fix("Aderet Eliyahu (Rabbi Yosef Chaim)", "Aderet Eliyahu (Rabbi Yosef Chaim), Vayechi 3", "יהודה היה יהורה"),
        fix("Malbim on Exodus", "Malbim on Exodus 12:15:5", "ר' יהורה אומר"),
        fix("Tosefta Kifshutah on Nazir", "Tosefta Kifshutah on Nazir 4:7:3", "דר' יהורה גננא,"),
        fix("Tosefta Kifshutah on Berakhot", "Tosefta Kifshutah on Berakhot 5:2:3", "אבל לר' יהורה"),
        fix("Tosefta Kifshutah on Demai", "Tosefta Kifshutah on Demai 2:2:11", "שר' יהורה סובר"),
        fix("Tosefta Kifshutah on Peah", "Tosefta Kifshutah on Peah 1:8:5", "ור' יהורה לא"),
        fix("Tosefta Kifshutah on Terumot", "Tosefta Kifshutah on Terumot 5:10:11", "ור' יהורה ור'"),
        fix("Ikar Tosafot Yom Tov on Mishnah Kelim", "Ikar Tosafot Yom Tov on Mishnah Kelim 19:1:3", "ר' יהורה אומר"),
        fix("Jerusalem Talmud Eruvin", "Jerusalem Talmud Eruvin 5:3:4", "רב יהורה רבי"),
    )

    private val byBook: Map<String, List<Correction>> = corrections.groupBy { it.book }

    fun apply(content: String, bookTitle: String, ref: String?): String {
        val candidates = byBook[bookTitle] ?: return content
        if (ref == null) return content
        val canonicalRef = canonicalCitation(ref)
        var result = content
        for (fix in candidates) {
            if (canonicalCitation(fix.ref) != canonicalRef) continue
            val start = result.indexOf(fix.old)
            if (start < 0 || start != result.lastIndexOf(fix.old)) continue
            result = result.replaceRange(start, start + fix.old.length, fix.new)
        }
        // Keep the original instance when nothing changed (callers compare by identity).
        return if (result == content) content else result
    }
}
