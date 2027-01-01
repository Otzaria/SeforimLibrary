package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.core.refs.RefKey
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/**
 * otzaria#8644: "שער הציון שטז יח" found the siman but never the seif katan, because every
 * Shaar HaTziyun line had the heRef "שער הציון <line number>". The seif katan exists only as
 * the "(יח)" that opens the line under "<h2>סימן שטז</h2>".
 */
class SimanSeifKatanRefsTest {

    private val book = listOf(
        "<h1>שער הציון</h1>",                // 0
        "רבי ישראל מאיר הכהן מראדין",         // 1 before any siman, no mark
        "<h2>סימן א</h2>",                    // 2
        "(א) מטור:",                          // 3
        "(ב) עיין בשערי תשובה:",              // 4
        "<h2>סימן יא</h2>",                   // 5
        "(מח) פרי מגדים:",                    // 6
        "(מח*) הוספה:",                       // 7 starred: an addition, not seif katan מח
        "<h2>סימן לו</h2>",                   // 8
        "(א) מנחות כ\"ט ע\"א:",               // 9  the letters restart inside the siman:
        "(ב) לעיל:",                          // 10 unique in its siman
        "(א) בית יוסף כל הענין:",             // 11 א repeats: neither 9 nor 11 is addressed
        "(ג) <b>פרי מגדים</b>:",              // 12 unique in its siman
        "<h2>סימן שטז</h2>",                  // 13
        "<b>(יח)</b> חיי אדם:",               // 14 a tag before the mark
        "תם ונשלם שבח לאל בורא עולם",         // 15 no mark
    )

    @Test
    fun aBookOfThatLayoutGetsTheMishnahBerurahFormAndNothingIsInvented() {
        assertEquals(
            mapOf(
                3 to "שער הציון, א, א",
                4 to "שער הציון, א, ב",
                6 to "שער הציון, יא, מח",
                10 to "שער הציון, לו, ב",
                12 to "שער הציון, לו, ג",
                14 to "שער הציון, שטז, יח",
            ),
            SimanSeifKatanRefs.plan("שער הציון", book.asSequence()),
        )
    }

    @Test
    fun anyOtherBookIsLeftAlone() {
        assertNull(SimanSeifKatanRefs.plan("תבואות שור", book.asSequence()))
        assertNull(SimanSeifKatanRefs.plan("משנה ברורה", book.asSequence()))
    }

    @Test
    fun aHeadingThatIsNotASimanStopsTheAddresses() {
        val lines = listOf("<h2>סימן ב</h2>", "(א) א", "<h2>הקדמה</h2>", "(ב) ב", "<h3>סימן ג</h3>", "(ג) ג")
        assertEquals(mapOf(1 to "שער הציון, ב, א"), SimanSeifKatanRefs.plan("שער הציון", lines.asSequence()))
    }

    @Test
    fun theGeneratorWritesTheHeRefsAndLineRefResolvesTheTypedSeifKatan() = runBlocking {
        val sourceDir = Files.createTempDirectory("otzaria-8644")
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repo = SeforimRepository(":memory:", driver)
        try {
            val bookDir = Files.createDirectories(sourceDir.resolve("אוצריא").resolve("הלכה"))
            Files.writeString(bookDir.resolve("שער הציון.txt"), book.joinToString("\n"))
            Files.writeString(bookDir.resolve("ספר אחר.txt"), listOf("<h1>ספר אחר</h1>", "<h2>סימן א</h2>", "(א) טקסט").joinToString("\n"))
            writeFilesManifest(sourceDir)
            DatabaseGenerator(sourceDirectory = sourceDir, repository = repo, allocator = InMemoryIdAllocator.load(null), buildVersion = 1)
                .generateLinesOnly()

            suspend fun linesOf(title: String): List<Line> {
                val id = repo.getAllBooks().single { it.title == title }.id
                return repo.getLines(id, 0, Int.MAX_VALUE)
            }
            val heRefs = linesOf("שער הציון").associate { it.lineIndex to it.heRef }
            assertEquals("שער הציון, שטז, יח", heRefs[14])
            assertEquals("שער הציון, יא, מח", heRefs[6])
            // Lines with no mark, a starred mark or a repeated letter keep the old default.
            assertEquals("שער הציון 2", heRefs[1])
            assertEquals("שער הציון 8", heRefs[7])
            assertEquals("שער הציון 10", heRefs[9])
            assertEquals("שער הציון 12", heRefs[11])
            assertEquals("שער הציון 16", heRefs[15])
            assertNull(heRefs[13], "a heading line carries no heRef")
            // The line_ref key of the new heRef is the key of the typed reference.
            assertEquals(RefKey.of("שטז יח"), RefKey.ofLine(heRefs.getValue(14)!!, listOf("שער הציון")))

            // Other books keep the line-number heRef.
            assertEquals("ספר אחר 3", linesOf("ספר אחר").single { it.lineIndex == 2 }.heRef)
        } finally {
            repo.close()
            sourceDir.toFile().deleteRecursively()
        }
    }
}
