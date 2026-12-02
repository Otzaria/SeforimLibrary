package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/**
 * One reviewed transcription correction, applied only when book, edition,
 * canonical address and the complete source paragraph all still match.
 *
 * Printed source: Hoffmann, Frankfurt 1905, p. 52; Otzaria/otzaria#5272.
 * Scan: https://archive.org/details/mekhiltaderabish00hoffuoft
 * Digital source: Sefaria-Export-Archive@3f1013631fdfe452e953a93a2c5f921319e394ed,
 * json/Midrash/Halakhah/Mekhilta DeRabbi Shimon Ben Yochai/Hebrew/merged.json,
 * text[""][13][22]. The issue's v41 audit independently identifies the same text.
 *
 * Call after allocating primary line IDs, and before storing a version overlay.
 * The original payload remains the input to natural and legacy line keys.
 */
internal object SefariaMekhiltaTextCorrection {
    private const val BOOK = "Mekhilta DeRabbi Shimon Ben Yochai"
    private const val EDITION = "Mechilta de-Rabbi Simon b. Jochai, Dr. D. Hoffman, Frankfurt 1905"
    private const val REF = "${BOOK} 14:23"
    private const val OLD_NAME = "ר' יהורה ביר' שמעון"
    private const val NEW_NAME = "ר' יהודה ביר' שמעון"
    private const val EXPECTED_SEGMENT = """<b>ויסר את אופן מרכבותיו</b> רבי יהודה אומר מחמת אש שלמעלה נשרפו גלגלים שלמטה והיו מוטות מרכבות רצות ונכנסות על כרחן שהיו טעונות כסף וזהב ואבנים טובות ומרגליות כדי שיטלו ישראל את הבזה: ר' נחמיה אומר מחמת רעם שלמעלה ניתזו צינורות מלמטה שנ' (תהלים ע"ז י"ט) קול רעמך בגלגל האירו ברקים תבל (ראמה ותחל) [רגזה ותרעש] הארץ, והיו מוטות מרכבות רצות ונכנסות על כרחן שהיו טעונות כסף וזהב ואבנים טובות ומרגליות כדי שיטלו ישראל את הבזה: וינהגהו בכבדות. במדה שמדדו בה מדדת להן הם אמרו (ה' ט') תכבד העבודה אף אתה באותה מדה מדדת להן וינהגיהו בכבדות: לשעבר פרדות מושכות את המרכבות עכשיו מרכבה מושכת את הפרדות: וינהגיהו בכבדות ר' יהורה ביר' שמעון אומר לפי שיצאו מצרים כולם בסוסים לפיכך העמיד להן הקב״ה סוסים של אש בים והיו מכין את הפרדות כולן ומחזירין אותן ליבשה והגלגלים משיבין אותן לים לכך נאמר וינהגהו בכבדות: ר' מאיר אומר כשנגלה הקב״ה על המצרים בים עלה עליהן בתשעת אלפים רבוא ממלאכי חבלה מהן מלאכי זייע ומהן מלאכי רתת ומהן מלאכי ברד ומהן מלאכי שלהבת וחלחלה אוחזת למי שרואה אותן אמרו לפניו רבונו של עולם הנה לנו ונעשה רצונך במצרים אמר להן אין דעתי מתקוררת עד שאני בעצמי נפרע משונאיהן של ישראל לכך נאמר וינהגהו בכבדות: ויאמר מצרים אנוסה מפני בני ישראל. טפשין שבהן אמרו מפני דווים וסכופים אלו אנו בורחין, פקחין שבהן אומרין מי שנלחם להן במצרים הוא יעשה להם נסים בכל זמן: ר' יוסי אומר מניין שהמכות שלקו על הים היו מעין מכות שבמצרים שנ' כי ה' נלחם להם במצרים מעין מכות שבמצרים ואומר (ש"א ד' ח') אלה הם האלהים המכים את מצרים בכל מכה במדבר, ולא במצרים לבד אלא בכל המצירין להן עד סוף כל הדורות וכן הוא אומר (תהלים ע"ח ס"ו) ויך צריו אחור חרפת עולם נתן למו, ואומר (תהלים כ״ז ב') צרי ואויבי לי המה כשלו ונפלו: כמעט איביהם אכניע ועל צריהם אשיב ידי (תהלים פ"א ט"ו), ואומר (ישעיה י"א י"ג) וסרה קנאת אפרים וצררי יהודה יכרתו ואומר (שם י"ד כ"ה) לשבור אשור בארצי ועל הר אבוסנו וסר מעליהם עולו וסבלו מעל שכמו יסור: מדה זו נוהגת על פני הארץ שנא' (שם כ"ו) זאת העצה היעוצה על כל הארץ וזאת היד הנטויה על כל הגוים, מפני מה (שם כ"ז) כי ה' צבאות יעץ ומי יפר וידו הנטויה ומי ישיבנה: הא לא במצרים בלבד אלא בכל המצירין להם עד סוף כל הדורות לכך נאמר כי ה' נלחם להם במצרים:"""

    fun apply(
        content: String,
        bookTitle: String,
        versionTitle: String?,
        ref: String?,
        encodedShift: Int? = null,
        insertion: GeneratedTextInsertion? = null,
    ): String {
        if (bookTitle != BOOK || versionTitle != EDITION || ref == null) return content
        // The reader's default node emits a comma and extra space after the
        // title. Use the same canonical address as the links resolver.
        if (canonicalCitation(ref) != canonicalCitation(REF)) return content
        if (rawSegmentForKey(content, encodedShift, insertion) != EXPECTED_SEGMENT) return content
        val start = content.indexOf(OLD_NAME)
        if (start < 0 || start != content.lastIndexOf(OLD_NAME)) return content
        // Exactly one same-length letter substitution; generated labels, HTML
        // and the line's character count are preserved.
        return content.replaceRange(start, start + OLD_NAME.length, NEW_NAME)
    }
}
