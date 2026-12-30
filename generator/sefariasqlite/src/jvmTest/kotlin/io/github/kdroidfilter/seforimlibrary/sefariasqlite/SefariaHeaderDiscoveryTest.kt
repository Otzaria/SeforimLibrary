package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.changes.SefariaJsonInventory
import kotlinx.serialization.json.Json
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class SefariaHeaderDiscoveryTest {
    private val reader = SefariaBookPayloadReader(Json { ignoreUnknownKeys = true }, Logger.withTag("HeaderDiscoveryTest"))

    private fun book(root: Path, en: String, he: String, schemaExtra: String = "") {
        Files.writeString(root.resolve("schemas/$en.json"), """
            {"heCategories":["תנ״ך","כתובים"],"categories":["Tanakh"],
             "schema":{"title":"$en","heTitle":"$he","nodeType":"JaggedArrayNode","depth":1,
             "sectionNames":["Paragraph"],"addressTypes":["Integer"]$schemaExtra}}
        """.trimIndent())
        val dir = Files.createDirectories(root.resolve("json/$en"))
        Files.writeString(dir.resolve("merged.json"), """{"title":"$en","heTitle":"$he","language":"he","text":["גוף","שני"]}""")
    }

    private fun <T> withExport(action: (Path) -> T): T {
        val root = Files.createTempDirectory("header-discovery")
        try {
            Files.createDirectories(root.resolve("schemas"))
            book(root, "Plain", "ספר רגיל")
            // Only the text walk reads index_offsets_by_depth; this one fails it.
            book(root, "BadOffsets", "ספר פגום", schemaExtra = ",\"index_offsets_by_depth\":{\"9\":1}")
            book(root, "NoText", "ספר בלי טקסט")
            Files.writeString(root.resolve("json/NoText/merged.json"), """{"title":"NoText","heTitle":"ספר בלי טקסט"}""")
            return action(root)
        } finally {
            Files.walk(root).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
        }
    }

    private fun scan(root: Path, selection: SefariaSelection = SefariaSelection.AllowAll): SefariaBookScan {
        val schemas = root.resolve("schemas")
        val merged = SefariaJsonInventory.scan(root.resolve("json")).mergedFiles
        return scanSefariaBooks(reader, merged, schemas, reader.buildSchemaLookup(schemas), selection)
    }

    @Test
    fun `discovery accepts on the header, the text is walked only when the book is parsed`() = withExport { root ->
        val books = scan(root).books.associateBy { it.enTitle }
        assertEquals(setOf("Plain", "BadOffsets"), books.keys)
        val schemas = root.resolve("schemas")
        val lookup = reader.buildSchemaLookup(schemas)
        assertFailsWith<SefariaSchemaException> { reader.parseBookFile(books.getValue("BadOffsets").path, schemas, lookup) }
        val plain = reader.parseBookFile(books.getValue("Plain").path, schemas, lookup)!!
        books.getValue("Plain").verify(plain)
        val header = reader.readBookHeader(books.getValue("Plain").path, schemas, lookup)!!
        assertEquals(plain.authors, header.authors)
        assertNull(reader.parseBookFile(root.resolve("json/NoText/merged.json"), schemas, lookup))
    }

    @Test
    fun `an unapproved book is never walked`() = withExport { root ->
        val selection = SefariaSelection.parse(
            root,
            decisions(
                bookDecision("json/Plain/merged.json", "Plain", "ספר רגיל"),
                bookDecision("json/BadOffsets/merged.json", "BadOffsets", "ספר פגום", decision = "reject"),
            ),
        )
        val result = scan(root, selection)
        assertEquals(listOf("Plain"), result.books.map { it.enTitle })
        assertEquals(listOf("ספר פגום"), result.skipped.map { it.heTitle })
    }

    @Test
    fun `the discovery estimate counts every text string as one line and ref`() {
        val text = Json.parseToJsonElement("""{"a":["אב",["ג"]],"b":[1,null,"דהו"]}""")
        assertEquals((2 + 1 + 3) * 2L + 3 * 160L, estimateDecodedBytes(text))
    }
}
