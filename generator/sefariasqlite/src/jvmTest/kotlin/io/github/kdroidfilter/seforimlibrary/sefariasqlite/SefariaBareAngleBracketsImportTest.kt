package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.ids.LegacyLineKey
import io.github.kdroidfilter.seforimlibrary.common.ids.LineOccurrenceCounter
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.assertEquals

/** Pri Megadim's "<תמונה>" and "<חסר>" are stored as text, under the IDs their source segments had. */
class SefariaBareAngleBracketsImportTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    private val segments = listOf(
        "וי״ו עם תי״ו כזה <תמונה> שאם נגרר",
        "תינוק דלא ליהוי שלא כסדרן<חסר>",
        "<b>אבל</b> התינוק",
    )

    private fun read(): BookPayload {
        val root = tmp.newFolder().toPath()
        val schemas = Files.createDirectory(root.resolve("schemas"))
        Files.writeString(
            root.resolve("table_of_contents.json"),
            """[{"category":"Test","heCategory":"Test","contents":[{"title":"Book","heTitle":"ספר"}]}]""",
        )
        Files.writeString(
            schemas.resolve("Book.json"),
            """{"schema":{"key":"Book","title":"Book","heTitle":"ספר","depth":1,"sectionNames":["Paragraph"],
               |"heSectionNames":["פסקה"],"addressTypes":["Integer"]},"heCategories":["Test"],"categories":["Test"]}""".trimMargin(),
        )
        val merged = Files.createDirectories(root.resolve("json/Book")).resolve("merged.json")
        val text = segments.joinToString(",") { JsonPrimitive(it).toString() }
        Files.writeString(merged, """{"title":"Book","heTitle":"ספר","text":[$text]}""")
        val reader = SefariaBookPayloadReader(Json, Logger.withTag("BareAngleBrackets"))
        return requireNotNull(reader.parseBookFile(merged, schemas, reader.buildSchemaLookup(schemas)))
    }

    @Test
    fun bracketsAreStoredAsTextUnderTheSourceSegmentsIds() = runBlocking {
        val payload = read()
        // The payload keeps the source text, so line keys hash it unchanged.
        assertEquals(segments, payload.lines.filter { !it.startsWith("<h") }.map { it.substringAfter(") ") })

        val seeded = InMemoryIdAllocator.load(null)
        payload.precomputeLineData()
        val pre = requireNotNull(payload.precomputed)
        val bookId = seeded.bookId("Sefaria", "ספר")
        val occurrences = LineOccurrenceCounter()
        val legacyOccurrences = LineOccurrenceCounter()
        val sourceIds = payload.lines.indices.map { index ->
            val hash = pre.lineKeyHashes!![index]
            val legacyHash = pre.legacyLineKeyHashes!![index]
            seeded.lineId(bookId, hash, occurrences.next(bookId, hash), LegacyLineKey(legacyHash, legacyOccurrences.next(bookId, legacyHash)))
        }
        val state = tmp.newFolder().toPath().resolve("build_state.db")
        seeded.snapshotTo(state)

        val driver = JdbcSqliteDriver(JdbcSqliteDriver.IN_MEMORY)
        SeforimDb.Schema.create(driver)
        val repository = SeforimRepository(":memory:", driver)
        try {
            val allocator = InMemoryIdAllocator.load(state)
            SefariaDirectImporter(Path.of(requireNotNull(payload.sourceDirPath)).parent.parent, repository, SefariaSelection.AllowAll, allocator).import()
            val lines = repository.getLines(requireNotNull(allocator.peekBookId("Sefaria", "ספר")), 0, payload.lines.size)
            val stored = lines.map { it.content }.filter { !it.startsWith("<h") }
            assertEquals(
                listOf("וי״ו עם תי״ו כזה &lt;תמונה&gt; שאם נגרר", "תינוק דלא ליהוי שלא כסדרן&lt;חסר&gt;", "<b>אבל</b> התינוק"),
                stored.map { it.substringAfter(") ") },
            )
            assertEquals(sourceIds, lines.map { it.id })
            assertEquals(lines.map { countVisibleChars(it.content) }, lines.map { it.charCount })
        } finally {
            repository.close()
        }
    }
}
