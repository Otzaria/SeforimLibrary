package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Synthetic Sefaria schemas, the production import pipeline, and real SQLite. */
class SefariaBeitYosefParallelImportTest {
    private data class Part(val en: String, val he: String, val simanim: List<Int>)

    private val parts = listOf(
        Part("Orach Chayim", "אורח חיים", listOf(1, 676, 697)),
        Part("Yoreh De'ah", "יורה דעה", listOf(1)),
        Part("Even HaEzer", "אבן העזר", listOf(1)),
        Part("Choshen Mishpat", "חושן משפט", listOf(1, 427)),
    )

    @Test
    fun pipelineAddsFullSimanCoverageWithoutChangingTextsIdsOrExistingPointLinks() = runBlocking {
        val root = Files.createTempDirectory("beit-yosef-parallel")
        val baselineDriver = JdbcSqliteDriver("jdbc:sqlite::memory:")
        val driver = JdbcSqliteDriver("jdbc:sqlite::memory:")
        SeforimDb.Schema.create(baselineDriver)
        SeforimDb.Schema.create(driver)
        val baseline = SeforimRepository(":memory:", baselineDriver)
        val repository = SeforimRepository(":memory:", driver)
        try {
            writeBooks(root)
            // Import exactly the same source without the links phase first.
            SefariaDirectImporter(root, baseline, SefariaSelection.AllowAll, InMemoryIdAllocator.load(path = null)).import()
            assertEquals(listOf(listOf("0")), rows(baselineDriver, "SELECT COUNT(*) FROM link"))

            writeLinks(root)
            val importer = SefariaDirectImporter(root, repository, SefariaSelection.AllowAll, InMemoryIdAllocator.load(path = null))
            importer.import()

            for (sql in listOf(
                "SELECT id, title, totalLines FROM book ORDER BY id",
                "SELECT id, bookId, lineIndex, content, heRef FROM line ORDER BY id",
            )) {
                assertEquals(rows(baselineDriver, sql), rows(driver, sql), sql)
            }

            assertEquals(
                listOf(listOf("REFERENCE", "1"), listOf("RELATED", "7")),
                rows(driver, """
                    SELECT t.name, COUNT(*) FROM link l
                    JOIN connection_type t ON t.id = l.connectionTypeId
                    GROUP BY t.name ORDER BY t.name
                """.trimIndent()),
            )
            assertEquals(mapOf("REFERENCE" to 1L, "RELATED" to 7L), importer.persistedLinkCountsByType)
            assertEquals(7L, importer.linkImportMetrics!!.insertedByType.getValue("RELATED").written)
            assertEquals(listOf(listOf("0")), rows(driver, "SELECT COUNT(*) FROM link_anchor"))

            fun line(token: String): String = rows(
                driver, "SELECT id FROM line WHERE instr(content, '$token') > 0",
            ).single().single()

            // The existing CSV point link remains alongside the new RELATED
            // range even when both have exactly the same two endpoints.
            val reference = rows(driver, """
                SELECT sourceLineId, targetLineId FROM link l
                JOIN connection_type t ON t.id = l.connectionTypeId WHERE t.name = 'REFERENCE'
            """.trimIndent()).single().toSet()
            assertEquals(setOf(line("by0_1_1"), line("sa0_1_1")), reference)

            parts.forEachIndexed { partIndex, part ->
                for (siman in part.simanim) {
                    val byStart = line("by${partIndex}_${siman}_1")
                    val byEnd = line("by${partIndex}_${siman}_3")
                    val saStart = line("sa${partIndex}_${siman}_1")
                    val saEnd = line("sa${partIndex}_${siman}_3")
                    val link = rows(driver, """
                        SELECT l.id, l.targetLineId FROM link l
                        JOIN connection_type t ON t.id = l.connectionTypeId
                        WHERE t.name = 'RELATED' AND l.sourceLineId = $byStart
                    """.trimIndent()).single()
                    assertEquals(saStart, link[1], "${part.en} $siman")
                    val linkId = link[0]
                    assertEquals(
                        listOf(listOf("0", byEnd), listOf("1", saEnd)),
                        rows(driver, "SELECT side, endLineId FROM link_range WHERE linkId = $linkId ORDER BY side"),
                    )
                    // Both middle and final paragraphs/seifim expose the same
                    // relation; no character-level position is borrowed.
                    for ((prefix, side) in listOf("by" to "0", "sa" to "1")) {
                        for (segment in 2..3) {
                            val covered = line("$prefix${partIndex}_${siman}_$segment")
                            assertEquals(
                                listOf(listOf(linkId, side)),
                                rows(driver, "SELECT linkId, side FROM link_coverage WHERE lineId = $covered"),
                            )
                        }
                    }
                }
            }
            assertEquals(
                listOf(listOf("0")),
                rows(driver, """
                    SELECT COUNT(*) FROM link_coverage c JOIN line l ON l.id = c.lineId
                    WHERE l.content LIKE '<h%'
                """.trimIndent()),
            )
            for (token in listOf("by-introduction", "by0_2_1", "sa0_10_1")) {
                val unmatched = line(token)
                assertTrue(rows(driver, """
                    SELECT l.id FROM link l JOIN connection_type t ON t.id = l.connectionTypeId
                    WHERE t.name = 'RELATED' AND (
                        l.sourceLineId = $unmatched OR l.targetLineId = $unmatched OR
                        EXISTS (SELECT 1 FROM link_coverage c WHERE c.linkId = l.id AND c.lineId = $unmatched)
                    )
                """.trimIndent()).isEmpty(), token)
            }
        } finally {
            baseline.close()
            repository.close()
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists)
            }
        }
    }

    private fun writeBooks(root: Path) {
        Files.createDirectories(root.resolve("schemas"))
        Files.createDirectories(root.resolve("json"))
        Files.writeString(root.resolve("table_of_contents.json"), "[]")

        val nodes = buildList {
            add(buildJsonObject {
                put("key", "Introduction")
                put("title", "Introduction")
                put("heTitle", "הקדמה")
                put("depth", 1)
                put("sectionNames", strings("Paragraph"))
                put("heSectionNames", strings("פסקה"))
                put("addressTypes", strings("Integer"))
            })
            parts.forEach { part ->
                add(buildJsonObject {
                    put("key", part.en)
                    put("title", part.en)
                    put("heTitle", part.he)
                    put("depth", 3)
                    put("sectionNames", strings("Siman", "Seif", "Paragraph"))
                    put("heSectionNames", strings("סימן", "סעיף", "פסקה"))
                    put("addressTypes", strings("Integer", "Integer", "Integer"))
                })
            }
        }
        val byText = buildJsonObject {
            put("Introduction", strings("by-introduction"))
            parts.forEachIndexed { index, part ->
                val simanim = part.simanim + if (index == 0) listOf(2) else emptyList()
                put(part.en, JsonArray((1..simanim.max()).map { siman ->
                    if (siman in simanim) JsonArray(listOf(
                        strings("by${index}_${siman}_1", "by${index}_${siman}_2"),
                        strings("by${index}_${siman}_3"),
                    )) else JsonArray(emptyList())
                }))
            }
        }
        writeBook(root, "Beit Yosef", "בית יוסף", buildJsonObject {
            put("title", "Beit Yosef")
            put("heTitle", "בית יוסף")
            put("nodes", JsonArray(nodes))
        }, byText)

        // The production sparse-commentary stage requires this complete trio
        // whenever Beit Yosef is present, even when its CSV has no commentary.
        for ((title, heTitle) in listOf("Tur" to "טור", "Darkhei Moshe" to "דרכי משה")) {
            val companionParts = if (title == "Tur") listOf(parts[0]) else listOf(parts[0], parts[3])
            val companionNodes = companionParts.map { part ->
                buildJsonObject {
                    put("key", part.en)
                    put("title", part.en)
                    put("heTitle", part.he)
                    put("depth", 2)
                    put("sectionNames", strings("Siman", "Seif"))
                    put("heSectionNames", strings("סימן", "סעיף"))
                    put("addressTypes", strings("Integer", "Integer"))
                }
            }
            writeBook(root, title, heTitle, buildJsonObject {
                put("title", title)
                put("heTitle", heTitle)
                put("nodes", JsonArray(companionNodes))
            }, buildJsonObject {
                companionParts.forEach { part ->
                    val content = if (title == "Tur") {
                        """<i data-commentator="Beit Yosef" data-order="1.1"></i>tur-fixture"""
                    } else "darkhei-moshe-fixture"
                    put(part.en, JsonArray(listOf(strings(content))))
                }
            })
        }

        parts.forEachIndexed { index, part ->
            val title = "Shulchan Arukh, ${part.en}"
            val heTitle = "שולחן ערוך ${part.he}"
            val simanim = part.simanim + if (index == 0) listOf(10) else emptyList()
            val text = JsonArray((1..simanim.max()).map { siman ->
                if (siman in simanim) strings(
                    "sa${index}_${siman}_1", "sa${index}_${siman}_2", "sa${index}_${siman}_3",
                ) else JsonArray(emptyList())
            })
            writeBook(root, title, heTitle, buildJsonObject {
                put("title", title)
                put("heTitle", heTitle)
                put("depth", 2)
                put("sectionNames", strings("Siman", "Seif"))
                put("heSectionNames", strings("סימן", "סעיף"))
                put("addressTypes", strings("Integer", "Integer"))
            }, text)
        }
    }

    private fun writeBook(
        root: Path, title: String, heTitle: String,
        schema: JsonObject, text: kotlinx.serialization.json.JsonElement,
    ) {
        Files.writeString(root.resolve("schemas/${title.replace(' ', '_')}.json"), buildJsonObject {
            put("heCategories", strings("בדיקה"))
            put("schema", schema)
        }.toString())
        val directory = Files.createDirectories(root.resolve("json").resolve(title))
        Files.writeString(directory.resolve("merged.json"), buildJsonObject {
            put("title", title)
            put("heTitle", heTitle)
            put("language", "he")
            put("text", text)
        }.toString())
    }

    private fun writeLinks(root: Path) {
        val links = Files.createDirectories(root.resolve("links"))
        Files.writeString(links.resolve("links0.csv"), """
            Citation 1,Citation 2,Conection Type,Suppression Mask 1,Suppression Mask 2
            "Beit Yosef, Orach Chayim 1:1:1","Shulchan Arukh, Orach Chayim 1:1",Reference,0,0
        """.trimIndent())

        // Satisfy the production schema-3 export contract, with no suppressed
        // sides. These unrelated unit refs are fixture metadata only.
        val units = mapOf("perek_refs" to "Berakhot 1", "parasha_refs" to "Genesis 1:1-6:8")
        val metadata = buildJsonObject {
            put("schema_version", 1)
            put("sefaria_project_sha", "0".repeat(40))
            put("mask_bits", JsonObject(LINK_VISIBILITY_MASK_NAMES.mapValues { JsonPrimitive(it.value) }))
            for ((key, ref) in units) {
                put(key, strings(ref))
                val digest = MessageDigest.getInstance("SHA-256").digest(ref.toByteArray())
                    .joinToString("") { "%02x".format(it) }
                put("${key}_sha256", digest)
            }
            put("counts", buildJsonObject {
                units.keys.forEach { put(it, 1) }
                put("suppressed_side_1", 0)
                put("suppressed_side_2", 0)
                put("suppressed_by_side_and_bit", buildJsonObject {
                    for (side in 1..2) {
                        put(side.toString(), buildJsonObject {
                            LINK_VISIBILITY_MASK_NAMES.values.forEach { put(it, 0) }
                        })
                    }
                })
            })
        }
        Files.createDirectories(root.resolve("metadata"))
        Files.writeString(root.resolve("metadata/link-visibility-v1.json"), metadata.toString())
    }

    private fun strings(vararg values: String) = JsonArray(values.map(::JsonPrimitive))

    private fun rows(driver: JdbcSqliteDriver, sql: String): List<List<String>> =
        driver.getConnection().createStatement().use { statement ->
            statement.executeQuery(sql).use { result ->
                buildList {
                    while (result.next()) add((1..result.metaData.columnCount).map { result.getString(it) })
                }
            }
        }
}
