package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateSnapshot
import io.github.kdroidfilter.seforimlibrary.common.buildstate.IdTable
import io.github.kdroidfilter.seforimlibrary.common.buildstate.LineKey
import io.github.kdroidfilter.seforimlibrary.common.buildstate.LinkKey
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.db.LineContentCompression
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.ids.LegacyLineKey
import io.github.kdroidfilter.seforimlibrary.common.patch.LogicalContentHasher
import io.github.kdroidfilter.seforimlibrary.common.patch.PatchApplier
import io.github.kdroidfilter.seforimlibrary.common.patch.PatchDbProducer
import kotlinx.serialization.json.*
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption.REPLACE_EXISTING
import java.security.MessageDigest
import java.sql.Connection
import java.sql.DriverManager
import java.util.HexFormat
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/** Bounded v41 projection verification. See prepare_roundtrip.py, not a full library build. */
class Issue6006PublishedRoundtripTest {
    private val root = Path.of(requireNotNull(System.getenv("ISSUE6006_FIXTURE")))
    private val before = root.resolve("before.db")
    private val after = root.resolve("after.db")
    private val json = Json { prettyPrint = true }
    private val oldContent = Json.parseToJsonElement(Files.readString(root.resolve("before-content.json"))).jsonObject
    private val oldRows = oldContent.getValue("lines").jsonArray.map { it.jsonObject }

    @Test
    fun publishedReferencesSurviveTheVerifiedCompletionAndAppliedDelta() =
        SefariaKetubotSourceCompletionTest().withPayload { original, completed ->
            val replacements = mapOf(7139393L to "8b:3", 7139394L to "9a:1").mapValues { (id, ref) ->
                val index = completed.refEntries.single { it.ref == "Shita Mekubetzet on Ketubot $ref" }.lineIndex - 1
                val old = oldRows.single { it.getValue("id").jsonPrimitive.long == id }
                assertEquals(old.getValue("content").jsonPrimitive.content, original.lines[index], "exact published input")
                assertEquals(old.getValue("heRef").jsonPrimitive.content,
                    completed.refEntries.single { it.lineIndex == index + 1 }.heRef, "canonical address")
                assertEquals(completed.lines[index], SefariaTalmudDibburBold.bold(completed.lines[index]))
                completed.lines[index]
            }
            assertFalse("כאן חסר כמו שתי דפים" in replacements.getValue(7139393L))
            val prefix = replacements.getValue(7139394L).length - oldRows.single {
                it.getValue("id").jsonPrimitive.long == 7139394L
            }.getValue("content").jsonPrimitive.content.length
            val visiblePrefix = countVisibleChars(replacements.getValue(7139394L), prefix)
            assertTrue(prefix > 0)

            val linkRows = connect(before).use { rows(it, "SELECT * FROM link ORDER BY id") }
            assertEquals(84, linkRows.size)
            val seed = BuildStateSnapshot.empty().copy(
                counters = mapOf(IdTable.LINE to 50_000_000L, IdTable.LINK to 50_000_000L),
                lines = oldRows.filter { it.getValue("id").jsonPrimitive.long in replacements }.associate {
                    LineKey(2818, IdAllocatorBindings.lineNaturalKeyHash(it.getValue("content").jsonPrimitive.content), 0) to
                        it.getValue("id").jsonPrimitive.long
                },
                links = linkRows.associate { LinkKey(it[3]!!.toLong(), it[4]!!.toLong(), it[7]!!.toLong()) to it[0]!!.toLong() },
            )
            val allocator = InMemoryIdAllocator.fromSnapshot(seed)
            val lineMap = replacements.mapValues { (old, content) ->
                val heRef = oldRows.single { it.getValue("id").jsonPrimitive.long == old }
                    .getValue("heRef").jsonPrimitive.content
                allocator.lineId(2818, IdAllocatorBindings.lineNaturalKeyHash(content), 0,
                    LegacyLineKey(LegacyLineKey.hash(content, heRef), 0))
            }
            assertTrue(lineMap.all { (old, new) -> old != new })
            val linkMap = linkRows.associate {
                val source = it[3]!!.toLong()
                val target = it[4]!!.toLong()
                it[0]!!.toLong() to allocator.linkId(lineMap[source] ?: source, lineMap[target] ?: target, it[7]!!.toLong())
            }
            assertEquals(17, linkMap.count { (old, new) -> old != new })
            Files.copy(before, after, REPLACE_EXISTING)
            connect(after).use { db ->
                db.autoCommit = false
                db.createStatement().use { it.execute("PRAGMA defer_foreign_keys=ON") }
                LineContentCompression.Compressor().use { compressor ->
                    LineContentCompression.Decompressor().use { decompressor ->
                        for ((old, fresh) in lineMap) {
                            val content = replacements.getValue(old)
                            val frame = compressor.compress(content.toByteArray(Charsets.UTF_8))
                            assertEquals(content, decompressor.decompress(frame).toString(Charsets.UTF_8))
                            update(db, "UPDATE line SET id=?,charCount=? WHERE id=?", fresh, countVisibleChars(content, content.length), old)
                            update(db, "UPDATE line_content SET id=?,content=? WHERE id=?", fresh, frame, old)
                            update(db, "UPDATE line_toc SET lineId=? WHERE lineId=?", fresh, old)
                            assertEquals(emptyList(), rows(db, "SELECT noteIndex FROM line_note WHERE lineId=$old"), "neither changed source line contains an inline footnote")
                            update(db, "UPDATE tocEntry SET lineId=? WHERE lineId=?", fresh, old)
                            update(db, "UPDATE link SET sourceLineId=? WHERE sourceLineId=?", fresh, old)
                            update(db, "UPDATE link SET targetLineId=? WHERE targetLineId=?", fresh, old)
                            update(db, "UPDATE link_range SET endLineId=? WHERE endLineId=?", fresh, old)
                        }
                    }
                }
                for ((old, fresh) in linkMap.filter { (old, fresh) -> old != fresh }) {
                    update(db, "UPDATE link SET id=? WHERE id=?", fresh, old)
                    update(db, "UPDATE link_anchor SET linkId=? WHERE linkId=?", fresh, old)
                    update(db, "UPDATE link_range SET linkId=? WHERE linkId=?", fresh, old)
                }
                assertEquals(1, update(db, "UPDATE link_anchor SET charStart=charStart+?,charEnd=charEnd+? WHERE linkId=? AND side=0",
                    visiblePrefix, visiblePrefix, linkMap.getValue(10126626L)))
                val description = rows(db, "SELECT heDesc FROM book WHERE id=2818").single().single()
                update(db, "UPDATE book SET heDesc=? WHERE id=2818", SefariaKetubotSourceCompletion.withAttribution(description))
                update(db, "UPDATE schema_meta SET value='42' WHERE key='db_version'")
                assertEquals(emptyList(), rows(db, "PRAGMA foreign_key_check"))
                db.commit()
            }

            connect(before).use { old -> connect(after).use { next ->
                assertEquals(rows(old, lineAddresses), rows(next, lineAddresses), "every book/index/heRef/heading address")
                assertEquals(rows(old, linkProjection), rows(next, linkProjection), "all 84 links still resolve to their exact addresses")
                assertEquals(rows(old, rangeProjection), rows(next, rangeProjection), "all 15 preview ranges")
                for (table in listOf("source", "category", "category_closure", "author", "topic", "book_author", "book_topic", "book_base_text", "tocEntry", "tocText", "line_note")) {
                    assertEquals(rows(old, "SELECT * FROM $table ORDER BY 1,2"), rows(next, "SELECT * FROM $table ORDER BY 1,2"), table)
                }
                val bookColumns = rows(old, "PRAGMA table_info(book)").map { it[1]!! }.filter { it != "heDesc" }
                val bookQuery = "SELECT ${bookColumns.joinToString(",") { "\"$it\"" }} FROM book ORDER BY id"
                assertEquals(rows(old, bookQuery), rows(next, bookQuery), "all book identities and remaining metadata")
                assertEquals(rows(old, "SELECT id,heDesc FROM book WHERE id<>2818 ORDER BY id"),
                    rows(next, "SELECT id,heDesc FROM book WHERE id<>2818 ORDER BY id"))
                val unchanged = "SELECT l.*,hex(c.content) FROM line l JOIN line_content c ON c.id=l.id WHERE l.id NOT IN (7139393,7139394,50000000,50000001) ORDER BY l.id"
                assertEquals(rows(old, unchanged), rows(next, unchanged), "all 172 other sampled lines and their bytes")
                val oldAnchors = rows(old, "SELECT linkId,side,charStart,charEnd,label FROM link_anchor ORDER BY linkId,side,charStart")
                assertEquals(21, oldAnchors.size)
                for (anchor in oldAnchors) {
                    val oldLink = anchor[0]!!.toLong()
                    val shift = if (oldLink == 10126626L && anchor[1] == "0") visiblePrefix else 0
                    val expected = listOf(listOf(anchor[1], (anchor[2]!!.toInt()+shift).toString(), (anchor[3]!!.toInt()+shift).toString(), anchor[4]))
                    assertEquals(expected, rows(next, "SELECT side,charStart,charEnd,label FROM link_anchor WHERE linkId=${linkMap.getValue(oldLink)} AND side=${anchor[1]}"), "anchor $oldLink")
                }
                assertEquals(21, rows(next, "SELECT * FROM link_anchor").size)
            } }
            val patch = root.resolve("patch.db")
            Files.deleteIfExists(patch)
            val produced = PatchDbProducer().produce(before, after, patch, 41, 42, fromSchemaVersion = 7, toSchemaVersion = 7)
            assertEquals(2, produced.upsertCounts["line"])
            assertEquals(2, produced.deleteCounts["line"])
            assertEquals(17, produced.upsertCounts["link"])
            assertEquals(17, produced.deleteCounts["link"])
            val fromHash = connect(before).use { LogicalContentHasher.forSchemaVersion(7).compute(it) }
            val toHash = connect(after).use { LogicalContentHasher.forSchemaVersion(7).compute(it) }
            assertNotEquals(fromHash, toHash)
            val applied = root.resolve("applied-kotlin.db")
            Files.copy(before, applied, REPLACE_EXISTING)
            connect(applied).use { db ->
                PatchApplier().apply(db, patch, expectedToContentHash = toHash, expectedToSchemaVersion = 7)
                assertEquals(toHash, LogicalContentHasher.forSchemaVersion(7).compute(db))
                assertEquals(emptyList(), rows(db, "PRAGMA foreign_key_check"))
                connect(after).use { next ->
                    for (table in listOf("line", "line_toc", "link", "link_range", "link_anchor", "book")) {
                        assertEquals(rows(next, "SELECT * FROM $table ORDER BY 1,2"), rows(db, "SELECT * FROM $table ORDER BY 1,2"), "applied $table")
                    }
                    assertEquals(rows(next, "SELECT id,hex(content) FROM line_content ORDER BY id"), rows(db, "SELECT id,hex(content) FROM line_content ORDER BY id"))
                }
            }
            val newRows = oldRows.map { row ->
                val oldId = row.getValue("id").jsonPrimitive.long
                if (oldId !in replacements) row else JsonObject(row + mapOf(
                    "id" to JsonPrimitive(lineMap.getValue(oldId)), "content" to JsonPrimitive(replacements.getValue(oldId))))
            }
            Files.writeString(root.resolve("after-content.json"), json.encodeToString(JsonObject.serializer(),
                JsonObject(oldContent + ("lines" to JsonArray(newRows)))))
            val proof = buildJsonObject {
                put("fromContentHash", fromHash); put("toContentHash", toHash)
                put("fromVersion", 41); put("toVersion", 42); put("schemaVersion", 7)
                put("rawPrefixLength", prefix); put("visiblePrefixLength", visiblePrefix)
                put("completed9aSha256", HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(replacements.getValue(7139394L).toByteArray(Charsets.UTF_8))))
                put("completed9aUtf16Units", replacements.getValue(7139394L).length)
                put("linkRows", 84); put("anchorRows", 21); put("rangeRows", 15)
                put("shiftedPublishedAnchor", 10126626)
                put("changedLines", JsonArray(lineMap.map { (old, fresh) -> buildJsonObject {
                    put("beforeId", old); put("afterId", fresh)
                    put("lineIndex", oldRows.single { it.getValue("id").jsonPrimitive.long == old }.getValue("lineIndex"))
                } }))
                put("upsertCounts", buildJsonObject { produced.upsertCounts.forEach { (k, v) -> put(k, v) } })
                put("deleteCounts", buildJsonObject { produced.deleteCounts.forEach { (k, v) -> put(k, v) } })
                put("scope", "Public source-reader output and real allocator IDs projected into the bounded published v41 sample. LINKER import is independently tested through its real main; this is not a full library rebuild or release build_state.")
            }
            Files.writeString(root.resolve("kotlin-roundtrip.json"), json.encodeToString(JsonObject.serializer(), proof))
        }

    private fun connect(path: Path): Connection = DriverManager.getConnection("jdbc:sqlite:$path").also {
        it.createStatement().use { statement -> statement.execute("PRAGMA foreign_keys=ON") }
    }

    private fun rows(connection: Connection, sql: String): List<List<String?>> = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { result -> buildList {
            while (result.next()) add((1..result.metaData.columnCount).map { result.getString(it) })
        } }
    }

    private fun update(connection: Connection, sql: String, vararg values: Any?): Int = connection.prepareStatement(sql).use { statement ->
        values.forEachIndexed { index, value ->
            if (value is ByteArray) statement.setBytes(index+1, value) else statement.setObject(index+1, value)
        }
        statement.executeUpdate()
    }

    private val lineAddresses = "SELECT bookId,lineIndex,heRef,tocEntryId FROM line ORDER BY bookId,lineIndex"
    private val linkProjection = "SELECT l.sourceBookId,s.lineIndex,s.heRef,l.targetBookId,t.lineIndex,t.heRef,l.targetLineIndex,l.targetBookOrderIndex,l.connectionTypeId,l.baseProvenance FROM link l JOIN line s ON s.id=l.sourceLineId JOIN line t ON t.id=l.targetLineId ORDER BY 1,2,4,5,9"
    private val rangeProjection = "SELECT l.sourceBookId,s.lineIndex,l.targetBookId,t.lineIndex,l.connectionTypeId,r.side,e.bookId,e.lineIndex,r.endLineIndex FROM link_range r JOIN link l ON l.id=r.linkId JOIN line s ON s.id=l.sourceLineId JOIN line t ON t.id=l.targetLineId JOIN line e ON e.id=r.endLineId ORDER BY 1,2,3,4,5,6"
}
