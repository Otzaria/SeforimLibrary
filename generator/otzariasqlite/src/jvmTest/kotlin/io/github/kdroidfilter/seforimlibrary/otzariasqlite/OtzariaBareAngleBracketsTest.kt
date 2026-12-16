package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals

/** Editorial "<…>" in a library file (Targum Sheni's Paris manuscript) is stored as visible text. */
class OtzariaBareAngleBracketsTest {
    private val source = listOf(
        "<h1>ספר</h1>",
        "וכתרא דמלכותא אתיה<י>ב ברישיה",
        "<b>ויכתוב</b> וי[<י>]מי בגזירת",
        "<נ\"א מן לקדמין> בחכמה",
        "טקסט רגיל<br>",
    )

    @Test
    fun bracketsAreStoredAsTextWhileIdsStillHashTheSourceLine() = runBlocking {
        val sourceDir = Files.createTempDirectory("otzaria-bare-brackets")
        try {
            val bookDir = Files.createDirectories(sourceDir.resolve("אוצריא").resolve("תרגומים"))
            Files.writeString(bookDir.resolve("ספר.txt"), source.joinToString("\n"))
            writeFilesManifest(sourceDir)
            val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
            SeforimDb.Schema.create(driver)
            val repo = SeforimRepository(":memory:", driver)
            val allocator = InMemoryIdAllocator.load(null)
            val lines = try {
                DatabaseGenerator(sourceDirectory = sourceDir, repository = repo, allocator = allocator, buildVersion = 1)
                    .generateLinesOnly()
                val book = repo.getAllBooks().single { it.title == "ספר" }
                repo.getLines(book.id, 0, Int.MAX_VALUE)
            } finally {
                repo.close()
            }

            assertEquals(
                listOf(
                    "<h1>ספר</h1>",
                    "וכתרא דמלכותא אתיה&lt;י&gt;ב ברישיה",
                    "<b>ויכתוב</b> וי[&lt;י&gt;]מי בגזירת",
                    "&lt;נ\"א מן לקדמין&gt; בחכמה",
                    "טקסט רגיל<br>",
                ),
                lines.map { it.content },
            )
            assertEquals(listOf(3, 29, 23, 21, 9), lines.map { it.charCount })
            assertEquals(lines.map { countVisibleChars(it.content) }, lines.map { it.charCount })

            // Each line keeps the ID of its source text, as before brackets were encoded.
            val state = sourceDir.resolve("allocator.db")
            allocator.snapshotTo(state, mapOf("run" to "bare-brackets-test"))
            DriverManager.getConnection("jdbc:sqlite:$state").use { conn ->
                conn.prepareStatement("SELECT id FROM id_line WHERE content_hash = ?").use { ps ->
                    for ((raw, line) in source.zip(lines)) {
                        ps.setBytes(1, IdAllocatorBindings.normalisedContentHash(raw))
                        val ids = ps.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.getLong(1)) } }
                        assertEquals(listOf(line.id), ids, raw)
                    }
                }
            }
        } finally {
            sourceDir.toFile().deleteRecursively()
        }
    }
}
