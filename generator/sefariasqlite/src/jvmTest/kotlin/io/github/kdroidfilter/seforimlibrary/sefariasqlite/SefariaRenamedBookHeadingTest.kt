package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** otzaria-library#2230: the book was renamed, and its first line kept the former title. */
class SefariaRenamedBookHeadingTest {

    private val oldTitle = "דרך פקודך"
    private val newTitle = "דרך פקודיך"

    @Test
    fun renamedBookOpensWithItsNewTitle() {
        val before = read(emptyList())
        val after = read(listOf(oldTitle to newTitle))

        assertEquals("<h1>$oldTitle</h1>", before.lines.first())
        assertEquals("<h1>$newTitle</h1>", after.lines.first())
        assertEquals(newTitle, after.headings.single { it.level == 0 }.title)
        // Nothing else in the book moves, and the ForDB gates still find it by its Sefaria title.
        assertEquals(before.lines.drop(1), after.lines.drop(1))
        assertEquals(before.refEntries, after.refEntries)
        assertEquals(oldTitle, after.heTitle)
    }

    @Test
    fun renamedHeadingKeepsItsLineAndTocKeys() {
        val before = read(emptyList()).precomputeLineData()
        val after = read(listOf(oldTitle to newTitle)).precomputeLineData()

        assertContentEquals(IdAllocatorBindings.lineNaturalKeyHash("<h1>$oldTitle</h1>"), after.lineKeyHashOverrides[0])
        val keysBefore = requireNotNull(before.precomputed?.lineKeyHashes)
        val keysAfter = requireNotNull(after.precomputed?.lineKeyHashes)
        assertEquals(keysBefore.size, keysAfter.size)
        keysBefore.indices.forEach { assertContentEquals(keysBefore[it], keysAfter[it]) }
        assertEquals(oldTitle, after.headings.single { it.level == 0 }.keyTitleOverride)
        assertEquals(before.headings.drop(1), after.headings.drop(1))
    }

    @Test
    fun bookWithoutARuleIsUntouched() {
        val book = read(listOf("ספר אחר" to "שם אחר"))
        assertEquals("<h1>$oldTitle</h1>", book.lines.first())
        assertNull(book.headings.single { it.level == 0 }.keyTitleOverride)
        assertNull(book.lineKeyHashOverrides[0])
    }

    @Test
    fun rulesFollowTheDisplayTitleInFileOrder() {
        val source = "חידושי הלכות על שבת"
        val prefixed = "מהרש\"א - $source"
        // The rule names the prefixed title of `book`, not the Sefaria title.
        assertEquals("מהרש\"א על שבת", sefariaBookHeading(source, "Chidushei Halachot", listOf(prefixed to "מהרש\"א על שבת")))
        assertEquals(source, sefariaBookHeading(source, "Chidushei Halachot", emptyList()))
        assertEquals("ג", sefariaBookHeading("א", null, listOf("א" to "ב", "ב" to "ג")))
        assertEquals("ב", sefariaBookHeading("א", null, listOf("ב" to "ג", "א" to "ב")))
    }

    private fun read(renames: List<Pair<String, String>>): BookPayload {
        val root = Files.createTempDirectory("renamed-book-heading")
        try {
            val schemas = Files.createDirectories(root.resolve("schemas"))
            Files.writeString(schemas.resolve("RenamedFixture.json"), """
                {"authors":[],"heCategories":["בדיקה"],"categories":["Other"],
                 "schema":{"title":"RenamedFixture","heTitle":"$oldTitle","nodes":[
                   {"title":"First","heTitle":"חלק ראשון","key":"First","nodeType":"JaggedArrayNode",
                    "depth":1,"sectionNames":["Paragraph"],"addressTypes":["Integer"]}]}}
            """.trimIndent())
            Files.writeString(Files.createDirectories(root.resolve("json/RenamedFixture")).resolve("merged.json"), """
                {"title":"RenamedFixture","heTitle":"$oldTitle","language":"he","text":{"First":["גוף ראשון","גוף שני"]}}
            """.trimIndent())
            val reader = SefariaBookPayloadReader(
                Json { ignoreUnknownKeys = true }, Logger.withTag("RenamedBookHeadingTest"), bookTitleRenames = renames,
            )
            return runBlocking {
                reader.readBooksInParallel(root.resolve("json"), schemas, reader.buildSchemaLookup(schemas))
            }.single()
        } finally {
            Files.walk(root).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
        }
    }
}
