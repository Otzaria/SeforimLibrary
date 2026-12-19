package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.serialization.json.Json
import kotlin.test.Test
import kotlin.test.assertEquals

class SefariaBundledDefaultCommentatorsTest {
    private val config = loadDefaultCommentatorsConfig(
        SefariaBundledDefaultCommentatorsTest::class.java.classLoader,
        Json,
        Logger.withTag("test")
    )

    @Test
    fun bavaBatraListsRashbamAfterRashiAndTosafot() {
        assertEquals(
            listOf("רשי על בבא בתרא", "תוספות על בבא בתרא", "רשבם על בבא בתרא"),
            config["בבא בתרא"]
        )
    }

    @Test
    fun nedarimListsRanAfterRashiAndTosafot() {
        assertEquals(
            listOf("רשי על נדרים", "תוספות על נדרים", "רן על נדרים"),
            config["נדרים"]
        )
    }

    /** חושן משפט: סמ"ע לפני ש"ך, כסדר הדפוס (Otzaria/otzaria#7645). */
    @Test
    fun choshenMishpatListsSmaBeforeShach() {
        val commentators = config["שולחן ערוך, חושן משפט"].orEmpty()
        assertEquals(
            listOf("מאירת עיניים על שולחן ערוך חושן משפט", "שפתי כהן על שולחן ערוך חושן משפט"),
            commentators.take(2)
        )
    }

    @Test
    fun shulchanArukhListsBiurHaGraAsFourthAfterBeerHaGolah() {
        val parts = mapOf(
            "אורח חיים" to listOf("מגן אברהם", "טורי זהב על שולחן ערוך אורח חיים"),
            "יורה דעה" to listOf("שפתי כהן על שולחן ערוך יורה דעה", "טורי זהב על שולחן ערוך יורה דעה"),
            "אבן העזר" to listOf("חלקת מחוקק", "בית שמואל"),
            "חושן משפט" to listOf("מאירת עיניים על שולחן ערוך חושן משפט", "שפתי כהן על שולחן ערוך חושן משפט")
        )
        parts.forEach { (part, firstTwo) ->
            assertEquals(
                firstTwo + listOf("באר הגולה על שולחן ערוך $part", "ביאור הגרא על שולחן ערוך $part"),
                config["שולחן ערוך, $part"],
                "שולחן ערוך, $part"
            )
        }
    }
}
