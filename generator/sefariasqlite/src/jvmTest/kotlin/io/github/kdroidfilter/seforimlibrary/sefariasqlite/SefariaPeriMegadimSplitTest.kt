package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.core.refs.RefKey
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.sql.Connection
import java.sql.SQLException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Real schema walking, ID allocation, links, editions and SQLite transactions. */
class SefariaPeriMegadimSplitTest {
    @Test
    fun strictLinkerImportRelocatesSegmentsAndCompleteScopesWithoutChangingIds() = runBlocking {
        for (splitContent in listOf(false, true)) {
            withImported(linkerSidecar = true) { fixture ->
                val conn = fixture.connection
                val sidecar = fixture.root.resolve("sidecar.tsv")
                val originalSidecar = Files.readString(sidecar)
                val records = listOf(
                    fixture.artifact("base-1", "$SOURCE_EN, Eshel Avraham 1:1:1"),
                    fixture.artifact("base-2", "$SOURCE_EN, Eshel Avraham 1:1"),
                    fixture.artifact("base-3", "$SOURCE_EN, Eshel Avraham 1:1:1-1:2:1"),
                    fixture.artifact("base-4", "$SOURCE_EN, Mishbezot Zahav 1:1:1"),
                    fixture.artifact("base-5", "$SOURCE_EN, Author's Introduction 1"),
                    fixture.artifact("base-6", "$BASE_EN 1"),
                )
                val before = fixture.runLinker("before", records, splitContent)
                assertNull(before.failure)
                val split = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
                val after = fixture.runLinker("after", records, splitContent)
                assertNull(after.failure)
                val expected = listOf(
                    Triple("base-1", "eshel-a", null),
                    Triple("base-2", "eshel-a", "eshel-b"),
                    Triple("base-3", "eshel-a", "eshel-c"),
                    Triple("base-4", "mish-a", null),
                    Triple("base-5", "opening-0", null),
                    Triple("base-6", "base-1", null),
                ).map { (source, target, end) ->
                    val targetId = fixture.lineId(target)
                    val meta = conn.rows("SELECT bookId,lineIndex FROM line WHERE id=?", targetId).single()
                    val endId = end?.let { fixture.lineId(it) }
                    listOf(fixture.lineId(source).toString(), targetId.toString()) + meta + listOf(
                        endId?.toString(), endId?.let { conn.number("SELECT lineIndex FROM line WHERE id=?", it).toString() },
                        "0", "4",
                    )
                }
                assertEquals(expected, after.links.map { it.drop(1) })
                assertEquals(before.links.map { it[0] }, after.links.map { it[0] }, "stable link IDs across the split")
                assertEquals(after.links, fixture.runLinker("after", records, splitContent).also { assertNull(it.failure) }.links)
                assertEquals(originalSidecar, Files.readString(sidecar), "recovery keeps its pinned sidecar bytes")
                assertEquals(split.eshelBookId.toString(), after.links.first()[3])
            }
        }
    }

    @Test
    fun splitSourceBookCanCiteBothRetainedAndMovedTargets() = runBlocking {
        withImported(linkerSidecar = true) { fixture ->
            val split = assertNotNull(splitPeriMegadimOrachChayim(fixture.connection, fixture.allocator))
            val run = fixture.runLinker("split-sources", listOf(
                fixture.artifact("eshel-a", "$SOURCE_EN, Mishbezot Zahav 1:1:1"),
                fixture.artifact("mish-a", "$SOURCE_EN, Eshel Avraham 1:1:1"),
            ))
            assertNull(run.failure)
            assertEquals(setOf(split.sourceBookId.toString(), split.eshelBookId.toString()), run.links.map { it[3] }.toSet())
            assertEquals(setOf(fixture.lineId("eshel-a").toString(), fixture.lineId("mish-a").toString()), run.links.map { it[1] }.toSet())
        }
    }

    @Test
    fun relocationPreservesRefsAndOnlyChangesTheVerifiedSourceSuffix() = runBlocking {
        withImported(linkerSidecar = true) { fixture ->
            val split = assertNotNull(splitPeriMegadimOrachChayim(fixture.connection, fixture.allocator))
            val rows = readLinkerSidecar(fixture.root.resolve("sidecar.tsv").toString())
            for (row in rows) {
                val moved = row.canonicalHeTitle == PERI_MEGADIM_SOURCE_TITLE && row.lineIndex > split.eshelStart
                val relocated = split.relocateLinkerSidecar(row)
                assertEquals(row.ref, relocated.ref)
                assertEquals(row.heRef, relocated.heRef)
                assertEquals(row.lineId, relocated.lineId)
                assertEquals(relocated, split.relocateLinkerSidecar(relocated), "must not subtract the offset twice")
                val meta = fixture.connection.rows(
                    "SELECT l.bookId,l.lineIndex,l.heRef,b.heRef FROM line l JOIN book b ON b.id=l.bookId WHERE l.id=?", row.lineId,
                ).single()
                assertTrue(targetIdentityMatches(RefEntry(relocated.ref, relocated.heRef, relocated.path, relocated.lineIndex),
                    meta[0]!!.toLong(), meta[1]!!.toInt(), meta[2],
                    fixture.connection.number("SELECT id FROM book WHERE heRef=?", relocated.canonicalHeTitle)))
                if (moved) assertEquals(row.lineIndex - split.eshelStart, relocated.lineIndex)
                else assertTrue(row === relocated, "unrelated/retained rows must pass through unchanged")
            }
            val old = rows.first { it.canonicalHeTitle == PERI_MEGADIM_SOURCE_TITLE }
            assertEquals(old.copy(lineIndex = split.eshelStart), split.relocateLinkerSidecar(old.copy(lineIndex = split.eshelStart)))
            assertEquals(1, split.relocateLinkerSidecar(old.copy(lineIndex = split.eshelStart + 1)).lineIndex)
            for (index in listOf(0, split.originalLineCount + 1)) {
                assertFailsWith<IllegalStateException> { split.relocateLinkerSidecar(old.copy(lineIndex = index)) }
            }
        }
    }

    @Test
    fun relocationDoesNotAcceptWrongSidecarIdentityOrMissingSplitProof() = runBlocking {
        withImported(linkerSidecar = true) { fixture ->
            val split = assertNotNull(splitPeriMegadimOrachChayim(fixture.connection, fixture.allocator))
            val sidecar = fixture.root.resolve("sidecar.tsv")
            val original = Files.readString(sidecar)
            val targetId = fixture.lineId("eshel-a")
            val target = listOf(fixture.artifact("base-1", "$SOURCE_EN, Eshel Avraham 1:1:1"))
            val mutations: List<(MutableList<String>) -> Unit> = listOf(
                { it[4] = fixture.lineId("eshel-b").toString() },
                { it[3] = (it[3].toInt() + 1).toString() },
                { it[1] = "unverified reference" },
                { it[5] = "OtherSource" },
                { it[6] = "OtherBook" },
            )
            for ((index, mutate) in mutations.withIndex()) {
                Files.writeString(sidecar, original.lineSequence().joinToString("\n") { line ->
                    val fields = line.split('\t').toMutableList()
                    if (fields.size == 7 && fields[4] == targetId.toString()) mutate(fields)
                    fields.joinToString("\t")
                })
                val failed = assertNotNull(fixture.runLinker("bad-sidecar-$index", target).failure)
                val expected = when (index) {
                    1 -> "Conflicting line IDs in linker sidecar"
                    3, 4 -> "Conflicting stable book identities in linker sidecar"
                    else -> "target identity mismatch=1"
                }
                assertTrue(failed.message.orEmpty().contains(expected), failed.toString())
            }
            Files.writeString(sidecar, original)
            val missing = fixture.runLinker("missing-proof", target, prepareDb = {
                it.execute("DELETE FROM schema_meta WHERE key=?", PERI_MEGADIM_SPLIT_KEY)
            })
            assertTrue(assertNotNull(missing.failure).message.orEmpty().contains("target identity mismatch=1"))
            val corrupt = fixture.runLinker("corrupt-proof", target, prepareDb = {
                it.execute("UPDATE schema_meta SET value=replace(value,?,?) WHERE key=?",
                    split.sourceLineIdsSha256, "0".repeat(64), PERI_MEGADIM_SPLIT_KEY)
            })
            assertTrue(assertNotNull(corrupt.failure).message.orEmpty().contains("original ordered lines"))
            val changed = fixture.runLinker("changed-heRef", target, prepareDb = {
                it.execute("UPDATE line SET heRef='changed reference' WHERE id=?", targetId)
            })
            assertTrue(assertNotNull(changed.failure).message.orEmpty().contains("target identity mismatch=1"))
        }
    }

    @Test
    fun releaseQaChecksTheRealImportedSplitAndRejectsCorruptLineage() = runBlocking {
        withImported(versions = true) { fixture ->
            val conn = fixture.connection
            val scripts = listOf("check1_dependence_count.py", "check2_book_base_text.py", "check6_metadata_rowbyrow.py")
            val before = fixture.root.resolve("qa-before.db")
            conn.execute("VACUUM INTO ?", before.toString())
            for (script in scripts) {
                val result = fixture.runQa(script, before)
                assertEquals(0, result.first, result.second)
            }
            for ((en, bases) in listOf(SOURCE_EN to listOf(BASE_EN, SOURCE_EN), BASE_EN to listOf(SOURCE_EN))) {
                val path = fixture.root.resolve("schemas/${en.replace(' ', '_')}.json")
                val schema = Json.parseToJsonElement(Files.readString(path)).jsonObject.toMutableMap()
                schema["base_text_titles"] = JsonArray(bases.map(::JsonPrimitive))
                Files.writeString(path, JsonObject(schema).toString())
            }
            conn.execute("INSERT INTO book_base_text(bookId,baseBookId) VALUES (?,?),(?,?)",
                fixture.bookId, fixture.bookId, fixture.baseId, fixture.bookId)
            val split = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            assertEquals(split.copy(alreadyApplied = true), splitPeriMegadimOrachChayim(conn, fixture.allocator))
            val after = fixture.root.resolve("qa-after.db")
            conn.execute("VACUUM INTO ?", after.toString())
            java.sql.DriverManager.getConnection("jdbc:sqlite:$after").use { copy ->
                copy.execute("CREATE TABLE line_content (id INTEGER PRIMARY KEY NOT NULL, content BLOB NOT NULL)")
                copy.execute("INSERT INTO line_content SELECT id,CAST(content AS BLOB) FROM line")
                copy.execute("ALTER TABLE line DROP COLUMN content")
            }
            for (script in scripts) {
                val result = fixture.runQa(script, after)
                assertEquals(0, result.first, result.second)
            }
            java.sql.DriverManager.getConnection("jdbc:sqlite:$after").use { copy ->
                copy.execute("DELETE FROM book_base_text WHERE bookId=? AND baseBookId=?", split.eshelBookId, split.eshelBookId)
            }
            val missingPair = fixture.runQa("check2_book_base_text.py", after)
            assertTrue(missingPair.first != 0 && missingPair.second.contains("חסרים"), missingPair.second)
            java.sql.DriverManager.getConnection("jdbc:sqlite:$after").use { copy ->
                copy.execute("INSERT INTO book_base_text(bookId,baseBookId) VALUES (?,?)", split.eshelBookId, split.eshelBookId)
                copy.execute("UPDATE schema_meta SET value=replace(value,?,?) WHERE key=?",
                    split.sourceLineIdsSha256, "0".repeat(64), PERI_MEGADIM_SPLIT_KEY)
            }
            for (script in scripts) {
                val result = fixture.runQa(script, after)
                assertTrue(result.first != 0 && result.second.contains("schema_meta"), result.second)
            }
        }
    }

    @Test
    fun pipelineKeepsLineLinkAndTocIdsWhileBothBooksHaveDenseIndices() = runBlocking {
        withImported { fixture ->
            val conn = fixture.connection
            val oldLines = conn.rows("SELECT id,lineIndex,content,heRef,charCount FROM line WHERE bookId=? ORDER BY lineIndex", fixture.bookId)
            val oldToc = conn.rows("SELECT id,lineId,level,parentId FROM tocEntry WHERE bookId=? ORDER BY id", fixture.bookId)
            val immutable = conn.immutableRows()
            assertEquals(5L, conn.number("SELECT COUNT(*) FROM link"))
            assertTrue(conn.number("SELECT COUNT(*) FROM link_anchor") >= 2)
            assertTrue(conn.number("SELECT COUNT(*) FROM link_coverage") >= 4)
            assertEquals(1L, conn.number("SELECT COUNT(*) FROM link_suppressed_side"))

            val result = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            assertFalse(result.alreadyApplied)
            assertEquals(fixture.bookId, result.sourceBookId)
            // Only the retained part's title line and TOC root take its new title.
            val titleLineId = oldLines.single { it[1] == "0" }[0]
            val rootTocId = oldToc.single { it[3] == null }[0]
            val retitled = conn.rows("SELECT content,charCount FROM line WHERE id=?", titleLineId!!.toLong()).single()
            val rootTextId = conn.rows("SELECT textId FROM tocEntry WHERE id=?", rootTocId!!.toLong()).single().single()
            assertEquals(immutable + mapOf(
                "lines" to immutable.getValue("lines").map {
                    if (it[0] == titleLineId) listOf(it[0], retitled[0], it[2], retitled[1], it[4]) else it
                },
                "toc" to immutable.getValue("toc").map {
                    if (it[0] == rootTocId) listOf(it[0], rootTextId, it[2], it[3]) else it
                },
            ), conn.immutableRows())
            assertEquals(oldLines.size, result.originalLineCount)
            assertTrue(result.eshelStart > 0)
            val identityBytes = oldLines.joinToString("") { "${it[0]}\n" }.toByteArray(Charsets.UTF_8)
            assertEquals(java.util.HexFormat.of().formatHex(
                java.security.MessageDigest.getInstance("SHA-256").digest(identityBytes),
            ), result.sourceLineIdsSha256)
            for (line in oldLines) {
                val oldIndex = line[1]!!.toInt()
                val moved = oldIndex >= result.eshelStart
                val expectedBook = if (moved) result.eshelBookId else result.sourceBookId
                val expectedIndex = if (moved) oldIndex - result.eshelStart else oldIndex
                assertEquals(
                    listOf(expectedBook.toString(), expectedIndex.toString()),
                    conn.rows("SELECT bookId,lineIndex FROM line WHERE id=?", line[0]!!.toLong()).single(),
                )
                // The versioned map relocates every old book/index, including
                // all five opening units and the retained Mishbezot lines.
                assertEquals(
                    line[0],
                    conn.rows("SELECT id FROM line WHERE bookId=? AND lineIndex=?", expectedBook, expectedIndex).single().single(),
                )
            }
            for (toc in oldToc) {
                val oldIndex = oldLines.single { it[0] == toc[1] }[1]!!.toInt()
                val moved = oldIndex >= result.eshelStart
                val current = conn.rows("SELECT bookId,lineId,level,parentId FROM tocEntry WHERE id=?", toc[0]!!.toLong()).single()
                assertEquals((if (moved) result.eshelBookId else result.sourceBookId).toString(), current[0])
                assertEquals(toc[1], current[1])
                assertEquals((toc[2]!!.toInt() - if (moved) 1 else 0).toString(), current[2])
                assertEquals(if (oldIndex == result.eshelStart) null else toc[3], current[3])
            }
            assertEquals(listOf(listOf("0", "אשל אברהם")), conn.rows(
                "SELECT t.level,x.text FROM tocEntry t JOIN tocText x ON x.id=t.textId WHERE t.bookId=? AND t.parentId IS NULL",
                result.eshelBookId,
            ))
            assertTrue(conn.number("SELECT COUNT(*) FROM link WHERE sourceBookId=?", result.eshelBookId) > 0)
            assertTrue(conn.number("SELECT COUNT(*) FROM link WHERE targetBookId=?", result.eshelBookId) > 0)
            assertEquals(0L, conn.number(
                "SELECT COUNT(*) FROM link k JOIN line l ON l.id=k.targetLineId WHERE k.targetLineIndex<>l.lineIndex OR k.targetBookId<>l.bookId",
            ))
            assertEquals(0L, conn.number(
                "SELECT COUNT(*) FROM link_range r JOIN line l ON l.id=r.endLineId WHERE r.endLineIndex<>l.lineIndex",
            ))
            assertTrue(conn.rows("PRAGMA foreign_key_check").isEmpty())
            val metadata = Json.parseToJsonElement(conn.rows(
                "SELECT value FROM schema_meta WHERE key=?", PERI_MEGADIM_SPLIT_KEY,
            ).single().single()!!).jsonObject
            assertEquals(1, metadata.getValue("version").jsonPrimitive.int)
            assertEquals(listOf(0, result.eshelStart), metadata.getValue("parts").jsonArray.map {
                it.jsonObject.getValue("sourceStart").jsonPrimitive.int
            })

            // The later reference index accepts book.heRef as an alias. Keep
            // the source's original references without retaining its old prefix
            // as part of a newly indexed Eshel address.
            for (bookId in listOf(result.sourceBookId, result.eshelBookId)) {
                val aliases = conn.rows("SELECT title,heRef FROM book WHERE id=?", bookId).single().filterNotNull()
                for (row in conn.rows("SELECT heRef FROM line WHERE bookId=? AND heRef IS NOT NULL AND heRef<>''", bookId)) {
                    val ref = row.single()!!
                    assertTrue(RefKey.hasTitleAliasPrefix(ref, aliases), ref)
                    assertNotNull(RefKey.ofLine(ref, aliases), ref)
                }
            }
        }
    }

    @Test
    fun retainedPartTitleLineAndTocRootCarryItsOwnTitle() = runBlocking {
        withImported(versions = true) { fixture ->
            val conn = fixture.connection
            val titleLine = conn.rows("SELECT id FROM line WHERE bookId=? AND lineIndex=0", fixture.bookId).single().single()
            val rootToc = conn.rows("SELECT id FROM tocEntry WHERE bookId=? AND parentId IS NULL", fixture.bookId).single().single()
            val result = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            val heading = "<h1>$PERI_MEGADIM_MISHBEZOT_TITLE</h1>"
            // Same ids, the new book's own title: no "new title / old title" in a search hit.
            assertEquals(
                listOf(titleLine, heading, countVisibleChars(heading).toString()),
                conn.rows("SELECT id,content,charCount FROM line WHERE bookId=? AND lineIndex=0", result.sourceBookId).single(),
            )
            assertEquals(listOf(listOf(rootToc, "0", PERI_MEGADIM_MISHBEZOT_TITLE)), conn.rows(
                "SELECT t.id,t.level,x.text FROM tocEntry t JOIN tocText x ON x.id=t.textId WHERE t.bookId=? AND t.parentId IS NULL",
                result.sourceBookId,
            ))
            assertEquals(0L, conn.number("SELECT COUNT(*) FROM version_line WHERE content LIKE ?", "%<h1>$PERI_MEGADIM_SOURCE_TITLE</h1>%"))
            // The Sefaria address is unchanged.
            assertEquals(listOf(PERI_MEGADIM_SOURCE_TITLE), conn.rows("SELECT heRef FROM book WHERE id=?", result.sourceBookId).single())
            assertEquals(result.copy(alreadyApplied = true), splitPeriMegadimOrachChayim(conn, fixture.allocator))
        }
    }

    @Test
    fun editionsStayOnTheirOriginalLineIdsIncludingAnEditionMissingEshel() = runBlocking {
        withImported(versions = true) { fixture ->
            val conn = fixture.connection
            val before = conn.rows(
                "SELECT b.versionTitle,v.lineId,v.content,v.charCount FROM version_line v JOIN book_version b ON b.id=v.versionId ORDER BY 1,2",
            )
            assertTrue(before.any { it[0] == "Complete edition" && it[2]!!.contains("edition-eshel") })
            assertTrue(before.any { it[0] == "Retained edition" })
            val result = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            assertEquals(before, conn.rows(
                "SELECT b.versionTitle,v.lineId,v.content,v.charCount FROM version_line v JOIN book_version b ON b.id=v.versionId ORDER BY 1,2",
            ))
            assertEquals(listOf(listOf("Complete edition", "1"), listOf("Retained edition", "0")), conn.rows(
                "SELECT versionTitle,hasContent FROM book_version WHERE bookId=? ORDER BY versionTitle", result.eshelBookId,
            ))
            assertEquals(0L, conn.number(
                "SELECT COUNT(*) FROM version_line v JOIN book_version b ON b.id=v.versionId JOIN line l ON l.id=v.lineId WHERE b.bookId<>l.bookId",
            ))
            assertEquals(listOf(listOf("https://example.test/edition", "Public Domain", "verified edition")), conn.rows(
                "SELECT versionSource,license,versionNotes FROM book_version WHERE bookId=? AND versionTitle='Complete edition'",
                result.eshelBookId,
            ))
        }
    }

    @Test
    fun bookMetadataDefaultsAndRelationshipsRemainAvailableForBothParts() = runBlocking {
        withImported { fixture ->
            val conn = fixture.connection
            for ((table, column) in listOf("author" to "name", "pub_place" to "name", "pub_date" to "date", "topic" to "name", "generation" to "name")) {
                conn.execute("INSERT INTO $table(id,$column) VALUES (99001,?)", "fixture-$table")
            }
            for ((table, column) in listOf("book_author" to "authorId", "book_pub_place" to "pubPlaceId", "book_pub_date" to "pubDateId", "book_topic" to "topicId", "book_generation" to "generationId")) {
                conn.execute("INSERT INTO $table(bookId,$column) VALUES (?,99001)", fixture.bookId)
            }
            conn.execute("INSERT INTO banner(id,text) VALUES (99001,'banner {title}')")
            conn.execute("INSERT INTO book_banner(bookId,bannerId) VALUES (?,99001)", fixture.bookId)
            conn.execute("INSERT INTO book_protection(bookId,level) VALUES (?,2)", fixture.bookId)
            conn.execute("INSERT INTO book_acronym(bookId,term) VALUES (?,'פמג')", fixture.bookId)
            conn.execute("INSERT INTO default_commentator(bookId,commentatorBookId,position) VALUES (?,?,0)", fixture.baseId, fixture.bookId)
            conn.execute("INSERT INTO default_targum(bookId,targumBookId,position) VALUES (?,?,0)", fixture.bookId, fixture.baseId)
            conn.execute("INSERT INTO book_base_text(bookId,baseBookId) VALUES (?,?)", fixture.baseId, fixture.bookId)
            conn.execute("UPDATE book SET heShortDesc='short',heDesc='long',contentHash=42 WHERE id=?", fixture.bookId)
            val result = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            for (table in listOf("book_author", "book_pub_place", "book_pub_date", "book_topic", "book_generation", "book_banner", "book_protection", "book_acronym")) {
                assertEquals(
                    conn.rows("SELECT * FROM $table WHERE bookId=?", result.sourceBookId).map { it.drop(1) },
                    conn.rows("SELECT * FROM $table WHERE bookId=?", result.eshelBookId).map { it.drop(1) },
                    table,
                )
            }
            for (bookId in listOf(result.sourceBookId, result.eshelBookId)) {
                assertEquals(listOf(listOf("short", "long", "0")), conn.rows("SELECT heShortDesc,heDesc,contentHash FROM book WHERE id=?", bookId))
                assertEquals(1L, conn.number("SELECT COUNT(*) FROM default_commentator WHERE bookId=? AND commentatorBookId=?", fixture.baseId, bookId))
                assertEquals(1L, conn.number("SELECT COUNT(*) FROM default_targum WHERE bookId=? AND targumBookId=?", bookId, fixture.baseId))
                assertEquals(1L, conn.number("SELECT COUNT(*) FROM book_base_text WHERE bookId=? AND baseBookId=?", fixture.baseId, bookId))
            }
            assertEquals(listOf(listOf("0", "0")), conn.rows(
                "SELECT hasCommentaryConnection,hasSourceConnection FROM book WHERE id=?", result.sourceBookId,
            ))
            assertEquals(listOf(listOf("1", "1")), conn.rows(
                "SELECT hasCommentaryConnection,hasSourceConnection FROM book WHERE id=?", result.eshelBookId,
            ))
        }
    }

    @Test
    fun splitIsIdempotentAndFreshRebuildReusesTheSavedAllocatorIds() = runBlocking {
        withImported(versions = true) { first ->
            val result = assertNotNull(splitPeriMegadimOrachChayim(first.connection, first.allocator))
            val snapshot = first.connection.snapshot()
            assertEquals(result.copy(alreadyApplied = true), splitPeriMegadimOrachChayim(first.connection, first.allocator))
            assertEquals(snapshot, first.connection.snapshot())
            val state = first.root.resolve("build-state.db")
            first.allocator.snapshotTo(state, emptyMap())
            withImported(versions = true, allocator = InMemoryIdAllocator.load(state)) { rebuilt ->
                assertEquals(result, splitPeriMegadimOrachChayim(rebuilt.connection, rebuilt.allocator))
                assertEquals(snapshot, rebuilt.connection.snapshot())
            }
        }
    }

    @Test
    fun unrelatedBooksAreNotSplitByTheirDisplayTitleAlone() = runBlocking {
        withImported { fixture ->
            fixture.connection.execute("UPDATE book SET heRef='another source' WHERE id=?", fixture.bookId)
            val before = fixture.connection.snapshot()
            assertNull(splitPeriMegadimOrachChayim(fixture.connection, fixture.allocator))
            assertEquals(before, fixture.connection.snapshot())
        }
    }

    @Test
    fun changedSchemaReferencesOrDenseIndicesAreRejectedWithoutPartialChanges() = runBlocking {
        val mutations: List<(Fixture) -> Unit> = listOf(
            { f -> f.connection.execute("UPDATE tocText SET text='unreviewed heading' WHERE text='אשל אברהם'") },
            { f -> f.connection.execute("UPDATE line SET lineIndex=lineIndex+1 WHERE bookId=? AND lineIndex=(SELECT MAX(lineIndex) FROM line WHERE bookId=?)", f.bookId, f.bookId) },
            { f -> f.connection.execute("UPDATE line SET heRef='wrong reference' WHERE id=?", f.lineId("eshel-a")) },
            { f -> f.connection.execute("INSERT INTO line_ref(bookId,refKeyHash,lineIndex) VALUES (?,1,0)", f.bookId) },
            { f -> f.connection.execute("INSERT INTO line_dh(bookId,dhText,lineIndex,dhDisplay) VALUES (?,'dh',0,'dh')", f.bookId) },
            { f -> f.connection.execute("INSERT INTO alt_toc_structure(id,bookId,key) VALUES (99001,?,'unmapped')", f.bookId) },
            { f -> f.connection.execute("UPDATE book SET title=? WHERE id=?", PERI_MEGADIM_ESHEL_TITLE, f.baseId) },
        )
        for (mutate in mutations) {
            withImported { fixture ->
                mutate(fixture)
                val before = fixture.connection.snapshot()
                assertFailsWith<IllegalStateException> { splitPeriMegadimOrachChayim(fixture.connection, fixture.allocator) }
                assertEquals(before, fixture.connection.snapshot())
                assertTrue(fixture.connection.autoCommit)
            }
        }
    }

    @Test
    fun rangeCrossingTheSplitBoundaryFailsBeforeChangingEitherEndpoint() = runBlocking {
        withImported { fixture ->
            val conn = fixture.connection
            val link = conn.rows("SELECT k.id FROM link k JOIN line l ON l.id=k.sourceLineId WHERE l.content LIKE '%mish-a%'").single().single()!!.toLong()
            val end = fixture.lineId("eshel-a")
            conn.execute("UPDATE link_range SET endLineId=?,endLineIndex=(SELECT lineIndex FROM line WHERE id=?) WHERE linkId=? AND side=0", end, end, link)
            val before = conn.snapshot()
            assertFailsWith<IllegalStateException> { splitPeriMegadimOrachChayim(conn, fixture.allocator) }
            assertEquals(before, conn.snapshot())
        }
    }

    @Test
    fun failureAfterMovingRowsRollsBackTheWholeDatabaseAndCanBeRetried() = runBlocking {
        withImported(versions = true) { fixture ->
            val conn = fixture.connection
            conn.execute("CREATE TRIGGER reject_split BEFORE INSERT ON schema_meta WHEN NEW.key='$PERI_MEGADIM_SPLIT_KEY' BEGIN SELECT RAISE(ABORT,'fixture publication failure'); END")
            val before = conn.snapshot()
            assertFailsWith<SQLException> { splitPeriMegadimOrachChayim(conn, fixture.allocator) }
            assertEquals(before, conn.snapshot())
            assertTrue(conn.autoCommit)
            conn.execute("DROP TRIGGER reject_split")
            assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            assertTrue(conn.rows("PRAGMA foreign_key_check").isEmpty())
        }
    }

    @Test
    fun existingSplitRecordIsValidatedInsteadOfSilentlyAcceptingChangedOwnership() = runBlocking {
        withImported { fixture ->
            val conn = fixture.connection
            val result = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            conn.execute("UPDATE book SET totalLines=totalLines+1 WHERE id=?", result.eshelBookId)
            val before = conn.snapshot()
            assertFailsWith<IllegalStateException> { splitPeriMegadimOrachChayim(conn, fixture.allocator) }
            assertEquals(before, conn.snapshot())
        }
    }

    @Test
    fun changedLineIdentityInTheMigrationRecordIsRejected() = runBlocking {
        withImported { fixture ->
            val result = assertNotNull(splitPeriMegadimOrachChayim(fixture.connection, fixture.allocator))
            fixture.connection.execute(
                "UPDATE schema_meta SET value=? WHERE key=?",
                result.copy(sourceLineIdsSha256 = "0".repeat(64)).metadata(), PERI_MEGADIM_SPLIT_KEY,
            )
            val before = fixture.connection.snapshot()
            assertFailsWith<IllegalStateException> {
                splitPeriMegadimOrachChayim(fixture.connection, fixture.allocator)
            }
            assertEquals(before, fixture.connection.snapshot())
        }
    }

    @Test
    fun legacyForDbRowsApplyBeforeAndAfterTheVerifiedSplit() = runBlocking {
        for (split in listOf(false, true)) withImported { fixture ->
            val conn = fixture.connection
            val result = if (split) assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator)) else null
            val ids = result?.let { listOf(it.sourceBookId, it.eshelBookId) } ?: listOf(fixture.bookId)
            val lines = conn.rows("SELECT id,bookId,lineIndex,content FROM line ORDER BY id")
            val logger = Logger.withTag("PeriMegadimForDbTest")
            val retitled = loadRetitledBooks(conn)
            val bindings = IdAllocatorBindings(fixture.allocator, fixture.repository)
            val generation = applyGenerations(conn, listOf(PERI_MEGADIM_SOURCE_TITLE to "אחרונים"), logger)
            assertEquals(ids.size, generation.linksCreated)
            assertEquals(0, generation.unmatched)
            val metadata = applyMetadata(
                fixture.repository, bindings,
                mapOf(PERI_MEGADIM_SOURCE_TITLE to BulkMetadata(listOf(1877), "ורשה")),
                mapOf(PERI_MEGADIM_SOURCE_TITLE to Description(shortEdit = DescriptionEdit.Replace("shared description"))),
                retitled, logger,
            )
            assertEquals(ids.size, metadata.updated)
            assertEquals(emptyList(), metadata.unmatchedTitles)
            val extension = applyBookInfoExtensions(
                fixture.repository, bindings,
                mapOf(PERI_MEGADIM_SOURCE_TITLE to BookInfoExtension(topics = listOf("הלכה"), description = "site description")),
                retitled, logger,
            )
            assertEquals(BookInfoExtensionResult(ids.size, 0), extension)
            for (id in ids) {
                assertEquals(listOf(listOf("shared description", "site description")), conn.rows("SELECT heShortDesc,heDesc FROM book WHERE id=?", id))
                assertEquals(listOf(listOf("אחרונים")), conn.rows("SELECT g.name FROM generation g JOIN book_generation b ON b.generationId=g.id WHERE b.bookId=?", id))
                assertEquals(listOf(listOf("הלכה")), conn.rows("SELECT t.name FROM topic t JOIN book_topic b ON b.topicId=t.id WHERE b.bookId=?", id))
                assertEquals(listOf(listOf("1877")), conn.rows("SELECT p.date FROM pub_date p JOIN book_pub_date b ON b.pubDateId=p.id WHERE b.bookId=?", id))
            }

            val state = fixture.root.resolve("fordb-build-state.db")
            fixture.allocator.snapshotTo(state, emptyMap())
            conn.execute("ATTACH DATABASE ? AS $BOOK_MOVE_STATE_SCHEMA", state.toString())
            val leafIds = BookMoveLeafIds(conn)
            val moves = listOf(BookMove(PERI_MEGADIM_SOURCE_TITLE, "בדיקה", "בדיקה/פרי מגדים"))
            conn.autoCommit = false
            try {
                assertTrue(collectForDbRuleFailures(conn, emptyList(), emptyList(), emptyList(), moves, logger).isEmpty())
                conn.rollback()
                assertEquals(0L, conn.number("SELECT COUNT(*) FROM category WHERE title='פרי מגדים'"))
                val resolved = expandSplitBookMoves(conn, moves)
                assertEquals(ids.size, resolved.sumOf { applyBookMove(conn, it, logger, leafIds) })
                assertEquals(0, resolved.sumOf { applyBookMove(conn, it, logger, leafIds) })
                conn.commit()
            } finally {
                conn.rollback()
                conn.autoCommit = true
            }
            val category = conn.number("SELECT id FROM category WHERE title='פרי מגדים'")
            for (id in ids) assertEquals(category, conn.number("SELECT categoryId FROM book WHERE id=?", id))
            assertEquals(lines, conn.rows("SELECT id,bookId,lineIndex,content FROM line ORDER BY id"))
            assertEquals(0, applyGenerations(conn, listOf(PERI_MEGADIM_SOURCE_TITLE to "אחרונים"), logger).linksCreated)
        }
    }

    @Test
    fun explicitForDbPartRowsOverrideInheritedSourceRowsWithoutMergingValues() = runBlocking {
        withImported { fixture ->
            val conn = fixture.connection
            val result = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            val logger = Logger.withTag("PeriMegadimForDbTest")
            val retitled = loadRetitledBooks(conn)
            val bindings = IdAllocatorBindings(fixture.allocator, fixture.repository)
            applyGenerations(conn, listOf(PERI_MEGADIM_SOURCE_TITLE to "אחרונים", PERI_MEGADIM_ESHEL_TITLE to "אחרונים בדיקה"), logger)
            assertEquals(listOf(listOf("אחרונים")), conn.rows("SELECT g.name FROM generation g JOIN book_generation b ON b.generationId=g.id WHERE b.bookId=?", result.sourceBookId))
            assertEquals(listOf(listOf("אחרונים בדיקה")), conn.rows("SELECT g.name FROM generation g JOIN book_generation b ON b.generationId=g.id WHERE b.bookId=?", result.eshelBookId))
            applyMetadata(
                fixture.repository, bindings,
                mapOf(PERI_MEGADIM_SOURCE_TITLE to BulkMetadata(listOf(1877), null), PERI_MEGADIM_ESHEL_TITLE to BulkMetadata(listOf(1900), null)),
                mapOf(PERI_MEGADIM_SOURCE_TITLE to Description(shortEdit = DescriptionEdit.Replace("shared")),
                    PERI_MEGADIM_ESHEL_TITLE to Description(shortEdit = DescriptionEdit.Replace("specific"))),
                retitled, logger,
            )
            assertEquals(listOf(listOf("shared")), conn.rows("SELECT heShortDesc FROM book WHERE id=?", result.sourceBookId))
            assertEquals(listOf(listOf("specific")), conn.rows("SELECT heShortDesc FROM book WHERE id=?", result.eshelBookId))
            assertEquals(listOf(listOf("1900")), conn.rows("SELECT p.date FROM pub_date p JOIN book_pub_date b ON b.pubDateId=p.id WHERE b.bookId=?", result.eshelBookId))
            val sourceRecord = BookInfoRecord(PERI_MEGADIM_SOURCE_TITLE, "", "", "", "", "", BookInfoExtension(description = "inherited"))
            val records = listOf(sourceRecord,
                sourceRecord.copy(bookName = PERI_MEGADIM_ESHEL_TITLE, extension = BookInfoExtension(description = "part")),
                sourceRecord.copy(bookName = PERI_MEGADIM_MISHBEZOT_TITLE, extension = BookInfoExtension()))
            val fields = bookInfoExtensions(records, logger, retitled)
            assertEquals(setOf(PERI_MEGADIM_ESHEL_TITLE), fields.keys)
            applyBookInfoExtensions(fixture.repository, bindings, fields, retitled, logger)
            assertNull(conn.rows("SELECT heDesc FROM book WHERE id=?", result.sourceBookId).single().single())
            assertEquals(listOf(listOf("part")), conn.rows("SELECT heDesc FROM book WHERE id=?", result.eshelBookId))

            val moves = listOf(BookMove(PERI_MEGADIM_SOURCE_TITLE, "בדיקה", "בדיקה/משותף"),
                BookMove(PERI_MEGADIM_ESHEL_TITLE, "בדיקה", "בדיקה/מיוחד"))
            val resolved = expandSplitBookMoves(conn, moves)
            assertEquals(listOf(moves[0].copy(name = PERI_MEGADIM_MISHBEZOT_TITLE), moves[1]), resolved)
            conn.autoCommit = false
            try {
                assertTrue(collectForDbRuleFailures(conn, emptyList(), emptyList(), emptyList(), moves, logger).isEmpty())
                assertEquals("משותף", conn.rows("SELECT c.title FROM category c JOIN book b ON b.categoryId=c.id WHERE b.id=?", result.sourceBookId).single().single())
                assertEquals("מיוחד", conn.rows("SELECT c.title FROM category c JOIN book b ON b.categoryId=c.id WHERE b.id=?", result.eshelBookId).single().single())
            } finally {
                conn.rollback()
                conn.autoCommit = true
            }
        }
    }

    @Test
    fun forDbInheritanceRejectsChangedSourceOrLineIdentityBeforeWriting() = runBlocking {
        for (change in listOf("hash", "source", "title")) withImported { fixture ->
            val conn = fixture.connection
            val result = assertNotNull(splitPeriMegadimOrachChayim(conn, fixture.allocator))
            when (change) {
                "hash" -> conn.execute("UPDATE schema_meta SET value=? WHERE key=?", result.copy(sourceLineIdsSha256 = "0".repeat(64)).metadata(), PERI_MEGADIM_SPLIT_KEY)
                "source" -> conn.execute("UPDATE book SET heRef='another source' WHERE id=?", result.eshelBookId)
                "title" -> conn.execute("UPDATE book SET title='another display title' WHERE id=?", result.eshelBookId)
            }
            val before = conn.snapshot()
            assertFailsWith<IllegalStateException> {
                applyGenerations(conn, listOf(PERI_MEGADIM_SOURCE_TITLE to "אחרונים"), Logger.withTag("test"))
            }
            assertEquals(before, conn.snapshot())
        }
    }

    @Test
    fun forDbSourceNameAloneDoesNotGrantSplitInheritance() = runBlocking {
        withImported { fixture ->
            val conn = fixture.connection
            splitPeriMegadimOrachChayim(conn, fixture.allocator)
            conn.execute("DELETE FROM schema_meta WHERE key=?", PERI_MEGADIM_SPLIT_KEY)
            val before = conn.snapshot()
            assertFailsWith<IllegalStateException> {
                applyGenerations(conn, listOf(PERI_MEGADIM_SOURCE_TITLE to "אחרונים"), Logger.withTag("test"))
            }
            assertEquals(before, conn.snapshot())
        }
    }

    @Test
    fun inheritedMovesKeepStrictMissingPathAndUnrelatedBookFailures() = runBlocking {
        withImported { fixture ->
            val conn = fixture.connection
            splitPeriMegadimOrachChayim(conn, fixture.allocator)
            val before = conn.snapshot()
            conn.autoCommit = false
            try {
                val failures = collectForDbRuleFailures(conn, emptyList(), emptyList(), emptyList(), listOf(
                    BookMove(PERI_MEGADIM_SOURCE_TITLE, "missing", "בדיקה/חדש"),
                    BookMove("unrelated missing book", "בדיקה", "בדיקה/חדש"),
                ), Logger.withTag("test"))
                assertEquals(3, failures.size)
                assertEquals(setOf(PERI_MEGADIM_MISHBEZOT_TITLE, PERI_MEGADIM_ESHEL_TITLE),
                    failures.take(2).map { it.rule.substringAfter("'").substringBefore("'") }.toSet())
                assertTrue(failures.last().message.contains("not found"))
                conn.rollback()
            } finally {
                conn.rollback()
                conn.autoCommit = true
            }
            assertEquals(before, conn.snapshot())
        }
    }

    private fun Fixture.runQa(script: String, db: Path): Pair<Int, String> {
        val qaScript = generateSequence(Path.of("").toAbsolutePath()) { it.parent }
            .map { it.resolve("scripts/qa/$script") }.first { Files.isRegularFile(it) }
        val log = root.resolve("$script.log")
        val builder = ProcessBuilder("python3", qaScript.toString(), "--db", db.toString(), "--sefaria-dir", root.toString())
            .redirectErrorStream(true).redirectOutput(log.toFile())
        builder.environment().remove("QA_DRIFT_MAX_SHRINK_PCT")
        val process = builder.start()
        if (!process.waitFor(30, java.util.concurrent.TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor()
            error("QA timed out: $script: ${Files.readString(log)}")
        }
        return process.exitValue() to Files.readString(log)
    }

    private data class LinkerRun(val failure: Throwable?, val links: List<List<String?>>)

    private fun Fixture.artifact(sourceToken: String, target: String): ArtifactRecord {
        val source = connection.rows(
            "SELECT l.lineIndex,l.content,b.heRef FROM line l JOIN book b ON b.id=l.bookId WHERE l.id=?", lineId(sourceToken),
        ).single()
        return ArtifactRecord(ArtifactBookKey("Sefaria", source[2]!!), source[0]!!.toInt(), 0, 4,
            target, source_hash = linkerContentHash(source[1]!!))
    }

    private fun Fixture.runLinker(
        label: String,
        records: List<ArtifactRecord>,
        splitContent: Boolean = false,
        prepareDb: (Connection) -> Unit = {},
    ): LinkerRun {
        val db = root.resolve("$label.db")
        val state = root.resolve("$label.buildstate")
        if (!Files.exists(db)) {
            connection.execute("VACUUM INTO ?", db.toString())
            allocator.snapshotTo(state)
            java.sql.DriverManager.getConnection("jdbc:sqlite:$db").use { copy ->
                prepareDb(copy)
                if (splitContent) {
                    copy.execute("CREATE TABLE line_content (id INTEGER PRIMARY KEY NOT NULL, content TEXT NOT NULL)")
                    copy.execute("INSERT INTO line_content SELECT id,content FROM line")
                    copy.execute("ALTER TABLE line DROP COLUMN content")
                }
            }
        }
        val artifacts = Files.createDirectories(root.resolve("$label-artifacts"))
        Files.writeString(artifacts.resolve("a.jsonl"), records.joinToString("\n") { Json.encodeToString(it) })
        val properties = mapOf("seforimDb" to db.toString(), "linkerArtifacts" to artifacts.toString(),
            "linkerSidecar" to root.resolve("sidecar.tsv").toString(), "linkerStrict" to "true", "buildStatePath" to state.toString())
        val saved = properties.keys.associateWith { System.getProperty(it) }
        val severity = Logger.config.minSeverity
        try {
            properties.forEach { (key, value) -> System.setProperty(key, value) }
            val main = Class.forName("io.github.kdroidfilter.seforimlibrary.sefariasqlite.GenerateLinkerLinksKt")
                .getMethod("main", Array<String>::class.java)
            val failure = runCatching { main.invoke(null, arrayOf<String>() as Any) }.exceptionOrNull()
                ?.let { (it as? java.lang.reflect.InvocationTargetException)?.cause ?: it }
            val links = java.sql.DriverManager.getConnection("jdbc:sqlite:$db").use { copy -> copy.rows(
                "SELECT k.id,k.sourceLineId,k.targetLineId,k.targetBookId,k.targetLineIndex,r.endLineId,r.endLineIndex,a.charStart,a.charEnd " +
                    "FROM link k JOIN connection_type c ON c.id=k.connectionTypeId " +
                    "LEFT JOIN link_range r ON r.linkId=k.id AND r.side=1 " +
                    "JOIN link_anchor a ON a.linkId=k.id AND a.side=0 WHERE c.name='LINKER' ORDER BY k.sourceLineId,k.id",
            ) }
            return LinkerRun(failure, links)
        } finally {
            for ((key, value) in saved) if (value == null) System.clearProperty(key) else System.setProperty(key, value)
            Logger.setMinSeverity(severity)
        }
    }

    private data class Fixture(
        val root: Path,
        val connection: Connection,
        val allocator: InMemoryIdAllocator,
        val bookId: Long,
        val baseId: Long,
        val repository: SeforimRepository,
    )

    private fun Fixture.lineId(token: String): Long =
        connection.number("SELECT id FROM line WHERE instr(content,?)>0", token)

    private suspend fun withImported(
        versions: Boolean = false,
        linkerSidecar: Boolean = false,
        allocator: InMemoryIdAllocator = InMemoryIdAllocator.load(path = null),
        body: suspend (Fixture) -> Unit,
    ) {
        val root = Files.createTempDirectory("peri-megadim-split")
        var driver: JdbcSqliteDriver? = null
        var repository: SeforimRepository? = null
        try {
            val activeDriver = JdbcSqliteDriver("jdbc:sqlite::memory:")
            driver = activeDriver
            SeforimDb.Schema.create(activeDriver)
            val activeRepository = SeforimRepository(":memory:", activeDriver)
            repository = activeRepository
            writeBooks(root, versions)
            writeLinks(root)
            val savedSidecar = System.getProperty("linkerSidecarPath")
            try {
                if (linkerSidecar) System.setProperty("linkerSidecarPath", root.resolve("sidecar.tsv").toString())
                SefariaDirectImporter(root, activeRepository, SefariaSelection.AllowAll, allocator).import()
            } finally {
                if (savedSidecar == null) System.clearProperty("linkerSidecarPath")
                else System.setProperty("linkerSidecarPath", savedSidecar)
            }
            val conn = activeDriver.getConnection()
            body(Fixture(root, conn, allocator,
                conn.number("SELECT id FROM book WHERE title=?", PERI_MEGADIM_SOURCE_TITLE),
                conn.number("SELECT id FROM book WHERE title='בסיס בדיקת הפיצול'"),
                activeRepository,
            ))
        } finally {
            try {
                if (repository != null) repository.close() else driver?.close()
            } finally {
                Files.walk(root).use { it.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
            }
        }
    }

    private val sections = listOf(
        Triple("Author's Introduction", "הקדמת המחבר", 1),
        Triple("Letters", "אגרות", 2),
        Triple("General Introduction", "פתיחה כוללת", 2),
        Triple("Guidance on Addressing Halakhic Queries", "סדר והנהגת הנשאל עם השואל", 2),
        Triple("Principles in Shulchan Arukh", "כללים בשולחן ערוך", 1),
        Triple("Mishbezot Zahav", "משבצות זהב", 3),
        Triple("Eshel Avraham", "אשל אברהם", 3),
    )

    private fun writeBooks(root: Path, versions: Boolean) {
        Files.createDirectories(root.resolve("schemas"))
        Files.createDirectories(root.resolve("json"))
        Files.writeString(root.resolve("table_of_contents.json"), "[]")
        val schema = buildJsonObject {
            put("title", SOURCE_EN)
            put("heTitle", PERI_MEGADIM_SOURCE_TITLE)
            put("nodes", JsonArray(sections.map { (en, he, depth) -> buildJsonObject {
                put("key", en)
                put("title", en)
                put("heTitle", he)
                put("depth", depth)
                put("sectionNames", strings(*(if (depth == 3) listOf("Siman", "Seif", "Paragraph") else List(depth) { "Paragraph" }).toTypedArray()))
                put("heSectionNames", strings(*(if (depth == 3) listOf("סימן", "סעיף", "פסקה") else List(depth) { "פסקה" }).toTypedArray()))
                put("addressTypes", strings(*Array(depth) { "Integer" }))
            } }))
        }
        val sourceDir = writeBook(
            root, SOURCE_EN, PERI_MEGADIM_SOURCE_TITLE, schema, sourceText(), commentary = true,
            editionTitles = if (versions) listOf("Complete edition", "Retained edition") else listOf("Fixture primary"),
        )
        if (versions) {
            for ((name, text) in listOf("Complete edition" to sourceText("edition-"), "Retained edition" to sourceText("retained-", omitEshel = true))) {
                Files.writeString(sourceDir.resolve("$name.json"), buildJsonObject {
                    put("title", SOURCE_EN)
                    put("language", "he")
                    put("actualLanguage", "he")
                    put("versionTitle", name)
                    put("versionSource", "https://example.test/edition")
                    put("license", "Public Domain")
                    put("versionNotes", "verified edition")
                    put("text", text)
                }.toString())
            }
        }
        writeBook(root, BASE_EN, "בסיס בדיקת הפיצול", buildJsonObject {
            put("title", BASE_EN)
            put("heTitle", "בסיס בדיקת הפיצול")
            put("depth", 1)
            put("sectionNames", strings("Paragraph"))
            put("heSectionNames", strings("פסקה"))
            put("addressTypes", strings("Integer"))
        }, strings(*(1..6).map { "base-$it" }.toTypedArray()))
    }

    private fun sourceText(prefix: String = "", omitEshel: Boolean = false): JsonObject = buildJsonObject {
        sections.forEachIndexed { index, (en, _, depth) ->
            val text: JsonElement = when {
                omitEshel && index == 6 -> JsonArray(emptyList())
                depth == 1 -> strings("${prefix}opening-$index")
                depth == 2 -> JsonArray(listOf(strings("${prefix}opening-$index")))
                else -> JsonArray(listOf(JsonArray(listOf(
                    strings("$prefix${if (index == 5) "mish" else "eshel"}-a", "$prefix${if (index == 5) "mish" else "eshel"}-b"),
                    strings("$prefix${if (index == 5) "mish" else "eshel"}-c"),
                ))))
            }
            put(en, text)
        }
    }

    private fun writeBook(
        root: Path, en: String, he: String, schema: JsonObject, text: JsonElement,
        commentary: Boolean = false, editionTitles: List<String> = listOf("Fixture primary"),
    ): Path {
        Files.writeString(root.resolve("schemas/${en.replace(' ', '_')}.json"), buildJsonObject {
            put("heCategories", strings("בדיקה"))
            if (commentary) {
                put("dependence", "Commentary")
                put("base_text_titles", strings(BASE_EN))
            }
            put("schema", schema)
        }.toString())
        val directory = Files.createDirectories(root.resolve("json").resolve(en))
        Files.writeString(directory.resolve("merged.json"), buildJsonObject {
            put("title", en)
            put("heTitle", he)
            put("language", "he")
            put("versions", JsonArray(editionTitles.map { strings(it, "https://example.test/primary") }))
            put("text", text)
        }.toString())
        return directory
    }

    private fun writeLinks(root: Path) {
        val offsets = """{"startChar":0,"endChar":4,"versionTitle":"Fixture primary","language":"he"}"""
        val records = listOf(
            listOf("$BASE_EN 1", "$SOURCE_EN, Author's Introduction 1", "Reference", offsets, offsets, "0", "0"),
            listOf("$SOURCE_EN, Mishbezot Zahav 1:1:1-2", "$BASE_EN 2-3", "Reference", "", "", "1", "0"),
            listOf("$SOURCE_EN, Eshel Avraham 1:1:1-2", "$BASE_EN 4-5", "Reference", "", "", "0", "0"),
            listOf("$BASE_EN 6", "$SOURCE_EN, Eshel Avraham 1:2:1", "Commentary", offsets, offsets, "0", "0"),
            listOf("$SOURCE_EN, Mishbezot Zahav 1:2:1", "$SOURCE_EN, Eshel Avraham 1:2:1", "Reference", "", "", "0", "0"),
        )
        val links = Files.createDirectories(root.resolve("links"))
        Files.writeString(links.resolve("links0.csv"),
            "Citation 1,Citation 2,Conection Type,Char Level Data 1,Char Level Data 2,Suppression Mask 1,Suppression Mask 2\n" +
                records.joinToString("\n") { row -> row.joinToString(",") { "\"${it.replace("\"", "\"\"")}\"" } },
        )
        val units = mapOf("perek_refs" to "Berakhot 1", "parasha_refs" to "Genesis 1:1-6:8")
        Files.createDirectories(root.resolve("metadata"))
        Files.writeString(root.resolve("metadata/link-visibility-v1.json"), buildJsonObject {
            put("schema_version", 1)
            put("sefaria_project_sha", "0".repeat(40))
            put("mask_bits", JsonObject(LINK_VISIBILITY_MASK_NAMES.mapValues { JsonPrimitive(it.value) }))
            for ((key, ref) in units) {
                put(key, strings(ref))
                put("${key}_sha256", MessageDigest.getInstance("SHA-256").digest(ref.toByteArray()).joinToString("") { "%02x".format(it) })
            }
            put("counts", buildJsonObject {
                units.keys.forEach { put(it, 1) }
                put("suppressed_side_1", 1)
                put("suppressed_side_2", 0)
                put("suppressed_by_side_and_bit", buildJsonObject {
                    for (side in 1..2) put(side.toString(), buildJsonObject {
                        for ((bit, name) in LINK_VISIBILITY_MASK_NAMES) put(name, if (side == 1 && bit == "1") 1 else 0)
                    })
                })
            })
        }.toString())
    }

    private fun Connection.immutableRows(): Map<String, List<List<String?>>> = mapOf(
        "lines" to rows("SELECT id,content,heRef,charCount,tocEntryId FROM line ORDER BY id"),
        "toc" to rows("SELECT id,textId,lineId,hasChildren FROM tocEntry ORDER BY id"),
        "links" to rows("SELECT id,sourceLineId,targetLineId,targetBookOrderIndex,connectionTypeId,baseProvenance FROM link ORDER BY id"),
        "ranges" to rows("SELECT linkId,side,endLineId FROM link_range ORDER BY 1,2"),
        "coverage" to rows("SELECT * FROM link_coverage ORDER BY 1,2,3"),
        "anchors" to rows("SELECT * FROM link_anchor ORDER BY 1,2,3"),
        "suppression" to rows("SELECT * FROM link_suppressed_side ORDER BY 1,2"),
        "lineToc" to rows("SELECT * FROM line_toc ORDER BY 1"),
    )

    private fun Connection.snapshot(): Map<String, List<List<String?>>> =
        listOf("book", "line", "tocEntry", "tocText", "line_toc", "link", "link_range", "link_coverage", "link_anchor", "link_suppressed_side", "book_version", "version_line", "book_has_links", "schema_meta", "line_ref", "line_dh", "alt_toc_structure", "book_base_text", "default_commentator", "default_targum").associateWith {
            rows("SELECT * FROM $it ORDER BY 1,2")
        }

    private fun Connection.rows(sql: String, vararg values: Any): List<List<String?>> = prepareStatement(sql).use { statement ->
        values.forEachIndexed { index, value -> statement.setObject(index + 1, value) }
        statement.executeQuery().use { rows -> buildList {
            while (rows.next()) add((1..rows.metaData.columnCount).map(rows::getString))
        } }
    }

    private fun Connection.execute(sql: String, vararg values: Any) {
        prepareStatement(sql).use { statement ->
            values.forEachIndexed { index, value -> statement.setObject(index + 1, value) }
            statement.executeUpdate()
        }
    }

    private fun Connection.number(sql: String, vararg values: Any): Long = rows(sql, *values).single().single()!!.toLong()
    private fun strings(vararg values: String) = JsonArray(values.map(::JsonPrimitive))

    private companion object {
        const val SOURCE_EN = "Peri Megadim on Orach Chayim"
        const val BASE_EN = "Split Fixture Base"
    }
}
