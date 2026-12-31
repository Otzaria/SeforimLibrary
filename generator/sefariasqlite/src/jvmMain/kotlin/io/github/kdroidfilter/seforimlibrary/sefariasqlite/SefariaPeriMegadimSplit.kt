package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocator
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.put
import java.security.MessageDigest
import java.sql.Connection
import java.util.HexFormat

internal const val PERI_MEGADIM_SPLIT_KEY = "otzaria.book_split.peri_megadim_oc.v1"
internal const val PERI_MEGADIM_SOURCE_TITLE = "פרי מגדים על אורח חיים"
internal const val PERI_MEGADIM_MISHBEZOT_TITLE = "פרי מגדים משבצות זהב על אורח חיים"
internal const val PERI_MEGADIM_ESHEL_TITLE = "פרי מגדים אשל אברהם על אורח חיים"

private val periMegadimSections = listOf(
    "הקדמת המחבר",
    "אגרות",
    "פתיחה כוללת",
    "סדר והנהגת הנשאל עם השואל",
    "כללים בשולחן ערוך",
    "משבצות זהב",
    "אשל אברהם",
)

internal data class PeriMegadimSplitResult(
    val sourceBookId: Long,
    val eshelBookId: Long,
    val eshelStart: Int,
    val originalLineCount: Int,
    val sourceLineIdsSha256: String,
    val retainedLineIdsSha256: String,
    val eshelLineIdsSha256: String,
    val alreadyApplied: Boolean,
) {
    val eshelLineCount: Int get() = originalLineCount - eshelStart

    fun metadata(): String = buildJsonObject {
        put("version", 1)
        put("source", "Sefaria")
        put("sourceBookId", sourceBookId)
        put("sourceTitle", PERI_MEGADIM_SOURCE_TITLE)
        put("sourceLineCount", originalLineCount)
        put("sourceLineIdsSha256", sourceLineIdsSha256)
        put("parts", buildJsonArray {
            add(buildJsonObject {
                put("bookId", sourceBookId)
                put("title", PERI_MEGADIM_MISHBEZOT_TITLE)
                put("sourceStart", 0)
                put("lineCount", eshelStart)
                put("lineIdsSha256", retainedLineIdsSha256)
            })
            add(buildJsonObject {
                put("bookId", eshelBookId)
                put("title", PERI_MEGADIM_ESHEL_TITLE)
                put("sourceStart", eshelStart)
                put("lineCount", eshelLineCount)
                put("lineIdsSha256", eshelLineIdsSha256)
            })
        })
    }.toString()
}

// Phase-1 writes the sidecar before the split; keep its refs/IDs but use final book coordinates.
internal fun PeriMegadimSplitResult.relocateLinkerSidecar(row: LinkerSidecarEntry): LinkerSidecarEntry {
    if (row.sourceName != "Sefaria" || row.canonicalHeTitle != PERI_MEGADIM_SOURCE_TITLE) return row
    check(row.lineIndex in 1..originalLineCount) { "Peri Megadim sidecar index is outside the verified source" }
    if (row.lineIndex <= eshelStart) return row
    return row.copy(
        path = "${row.path}/אשל אברהם",
        lineIndex = row.lineIndex - eshelStart,
        canonicalHeTitle = "$PERI_MEGADIM_SOURCE_TITLE, אשל אברהם",
    )
}

/**
 * Splits the final Eshel Avraham node after the normal Sefaria import has assigned
 * every line/link/TOC id and joined the edition text. Allocation keeps using the
 * complete original source on every build; only the persisted ownership changes.
 * The five shared opening units remain before Mishbezot Zahav in their original
 * positions. No line id is duplicated, removed or rewritten, and no text changes
 * except the retained part's title line and TOC root, which take its own title.
 *
 * Must run before the later metadata, line-ref and content-hash stages. The small
 * versioned schema_meta record lets a compatible reader relocate a saved original
 * book/index without guessing a boundary from a title or a fixed source length.
 */
internal fun splitPeriMegadimOrachChayim(
    connection: Connection,
    allocator: IdAllocator,
): PeriMegadimSplitResult? {
    check(connection.autoCommit) { "Peri Megadim split requires an unowned connection" }
    connection.createStatement().use { it.execute("PRAGMA foreign_keys = ON") }
    connection.autoCommit = false
    return try {
        val result = splitPeriMegadimInTransaction(connection, allocator)
        connection.commit()
        result
    } catch (failure: Throwable) {
        runCatching { connection.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        connection.autoCommit = true
    }
}

private fun splitPeriMegadimInTransaction(
    conn: Connection,
    allocator: IdAllocator,
): PeriMegadimSplitResult? {
    val sources = conn.splitRows(
        "SELECT b.id, b.title, b.totalLines FROM book b JOIN source s ON s.id=b.sourceId " +
            "WHERE s.name='Sefaria' AND b.heRef=?",
        PERI_MEGADIM_SOURCE_TITLE,
    )
    if (sources.isEmpty()) return null
    check(sources.size == 1) { "Ambiguous Peri Megadim source book" }
    val source = sources.single()
    val sourceId = source.long("id")
    val stored = loadVerifiedPeriMegadimSplit(conn)
    if (stored != null) {
        val result = stored
        check(result.sourceBookId == sourceId)
        validatePeriMegadimResult(conn, result)
        return result
    }
    check(source["title"] == PERI_MEGADIM_SOURCE_TITLE) { "Unexpected Peri Megadim source title" }
    val originalCount = source.long("totalLines").toIntExact()
    checkDenseLines(conn, sourceId, originalCount)

    val roots = conn.splitRows(
        "SELECT t.id, t.level, x.text, l.lineIndex FROM tocEntry t " +
            "JOIN tocText x ON x.id=t.textId JOIN line l ON l.id=t.lineId " +
            "WHERE t.bookId=? AND t.parentId IS NULL ORDER BY l.lineIndex",
        sourceId,
    )
    check(roots.size == 1 && roots.single()["text"] == PERI_MEGADIM_SOURCE_TITLE &&
        roots.single().long("level") == 0L && roots.single().long("lineIndex") == 0L) {
        "Unexpected Peri Megadim root TOC"
    }
    val rootId = roots.single().long("id")
    val sections = conn.splitRows(
        "SELECT t.id, t.level, x.text, l.lineIndex FROM tocEntry t " +
            "JOIN tocText x ON x.id=t.textId JOIN line l ON l.id=t.lineId " +
            "WHERE t.bookId=? AND t.parentId=? ORDER BY l.lineIndex",
        sourceId, rootId,
    )
    check(sections.map { it["text"] } == periMegadimSections && sections.all { it.long("level") == 1L }) {
        "Peri Megadim split requires the reviewed seven-node schema in its original order"
    }
    val eshel = sections.last()
    val start = eshel.long("lineIndex").toIntExact()
    check(start in 1 until originalCount)
    check(conn.scalarLong("SELECT COUNT(*) AS n FROM alt_toc_structure WHERE bookId=?", sourceId) == 0L) {
        "Peri Megadim alternate structures need an explicit split mapping"
    }
    check(conn.scalarLong("SELECT COUNT(*) AS n FROM line_ref WHERE bookId=?", sourceId) == 0L) {
        "Peri Megadim split must precede line-ref indexing"
    }
    check(conn.scalarLong("SELECT COUNT(*) AS n FROM line_dh WHERE bookId=?", sourceId) == 0L) {
        "Peri Megadim split must precede dibbur-hamatchil indexing"
    }
    val eshelPrefix = "$PERI_MEGADIM_SOURCE_TITLE, אשל אברהם"
    val references = conn.splitRows(
        "SELECT lineIndex, heRef FROM line WHERE bookId=? AND heRef IS NOT NULL AND heRef<>''",
        sourceId,
    )
    val eshelRefs = references.filter { it.long("lineIndex") >= start }
    check(eshelRefs.isNotEmpty() && eshelRefs.all {
        val ref = it["heRef"] as String
        ref == eshelPrefix || ref.startsWith("$eshelPrefix, ") || ref.startsWith("$eshelPrefix ")
    }) { "Peri Megadim suffix contains a reference outside Eshel Avraham" }
    check(references.none { it.long("lineIndex") < start && (it["heRef"] as String).startsWith(eshelPrefix) })
    val crossingRanges = conn.scalarLong(
        "SELECT COUNT(*) AS n FROM link_range r JOIN link k ON k.id=r.linkId " +
            "JOIN line a ON a.id=CASE r.side WHEN 0 THEN k.sourceLineId ELSE k.targetLineId END " +
            "JOIN line z ON z.id=r.endLineId WHERE (a.bookId=? OR z.bookId=?) " +
            "AND (a.bookId<>z.bookId OR (a.lineIndex<?)<>(z.lineIndex<?))",
        sourceId, sourceId, start, start,
    )
    check(crossingRanges == 0L) { "A link range crosses the Peri Megadim split boundary" }

    val eshelId = allocator.bookId("Sefaria", PERI_MEGADIM_ESHEL_TITLE)
    check(eshelId != sourceId)
    check(conn.scalarLong("SELECT COUNT(*) AS n FROM book WHERE id=? OR title=?", eshelId, PERI_MEGADIM_ESHEL_TITLE) == 0L) {
        "Eshel Avraham destination already exists without a split record"
    }
    val originalLineIds = conn.periMegadimLineIds(sourceId)
    val result = PeriMegadimSplitResult(
        sourceId, eshelId, start, originalCount,
        lineIdsSha256(originalLineIds),
        lineIdsSha256(originalLineIds.take(start)),
        lineIdsSha256(originalLineIds.drop(start)),
        alreadyApplied = false,
    )
    conn.copySplitRows("book", "id", sourceId, mapOf(
        "id" to eshelId,
        "title" to PERI_MEGADIM_ESHEL_TITLE,
        "heRef" to eshelPrefix,
        "totalLines" to result.eshelLineCount,
        "contentHash" to 0L,
    ))
    for (table in listOf("book_author", "book_pub_place", "book_pub_date", "book_topic", "book_generation",
        "book_base_text", "book_acronym", "book_banner", "book_protection", "default_commentator", "default_targum")) {
        conn.copySplitRows(table, "bookId", sourceId, mapOf("bookId" to eshelId))
    }
    // A previous default selected the whole commentary; keep both separated parts.
    conn.copySplitRows("default_commentator", "commentatorBookId", sourceId, mapOf("commentatorBookId" to eshelId))
    conn.copySplitRows("default_targum", "targumBookId", sourceId, mapOf("targumBookId" to eshelId))
    conn.copySplitRows("book_base_text", "baseBookId", sourceId, mapOf("baseBookId" to eshelId))

    conn.splitExecute("UPDATE line SET bookId=?, lineIndex=lineIndex-? WHERE bookId=? AND lineIndex>=?", eshelId, start, sourceId, start)
    conn.splitExecute("UPDATE tocEntry SET bookId=?, level=level-1 WHERE bookId=? AND lineId IN (SELECT id FROM line WHERE bookId=?)", eshelId, sourceId, eshelId)
    conn.splitExecute("UPDATE tocEntry SET parentId=NULL, isLastChild=1 WHERE id=?", eshel.long("id"))
    conn.splitExecute("UPDATE tocEntry SET isLastChild=(id=?) WHERE parentId=?", sections[sections.lastIndex - 1].long("id"), rootId)
    conn.splitExecute("UPDATE link SET sourceBookId=? WHERE sourceLineId IN (SELECT id FROM line WHERE bookId=?)", eshelId, eshelId)
    conn.splitExecute("UPDATE link SET targetBookId=?, targetLineIndex=targetLineIndex-? WHERE targetLineId IN (SELECT id FROM line WHERE bookId=?)", eshelId, start, eshelId)
    conn.splitExecute("UPDATE link_range SET endLineIndex=endLineIndex-? WHERE endLineId IN (SELECT id FROM line WHERE bookId=?)", start, eshelId)

    for (version in conn.splitRows("SELECT id, versionTitle FROM book_version WHERE bookId=?", sourceId)) {
        val versionId = allocator.bookVersionId(eshelId, version["versionTitle"] as String)
        conn.copySplitRows("book_version", "id", version.long("id"), mapOf("id" to versionId, "bookId" to eshelId))
        conn.splitExecute("UPDATE version_line SET versionId=? WHERE versionId=? AND lineId IN (SELECT id FROM line WHERE bookId=?)", versionId, version.long("id"), eshelId)
    }
    conn.splitExecute("UPDATE book_version SET hasContent=EXISTS(SELECT 1 FROM version_line v WHERE v.versionId=book_version.id) WHERE bookId IN (?,?)", sourceId, eshelId)
    conn.splitExecute("UPDATE book SET title=?, totalLines=?, contentHash=0 WHERE id=?", PERI_MEGADIM_MISHBEZOT_TITLE, start, sourceId)
    retitleRetainedHeading(conn, allocator, sourceId, rootId)
    refreshSplitLinkFlags(conn, sourceId, eshelId)
    conn.splitExecute("INSERT INTO schema_meta(key,value) VALUES (?,?)", PERI_MEGADIM_SPLIT_KEY, result.metadata())
    validatePeriMegadimResult(conn, result)
    return result
}

/**
 * The retained part is shown as its own book, so its title line and TOC root
 * carry its title, as a renamed book's heading does (withBookHeading). Line and
 * TOC ids stay; heRef keeps the Sefaria address (the reference index alias).
 */
private fun retitleRetainedHeading(conn: Connection, allocator: IdAllocator, sourceId: Long, rootId: Long) {
    val oldHeading = "<h1>$PERI_MEGADIM_SOURCE_TITLE</h1>"
    val heading = "<h1>$PERI_MEGADIM_MISHBEZOT_TITLE</h1>"
    val first = conn.splitRows("SELECT id, content FROM line WHERE bookId=? AND lineIndex=0", sourceId).single()
    check(first["content"] == oldHeading) { "Unexpected Peri Megadim title line" }
    val lineId = first.long("id")
    val charCount = countVisibleChars(heading)
    conn.splitExecute("UPDATE line SET content=?, charCount=? WHERE id=?", heading, charCount, lineId)
    conn.splitExecute("UPDATE version_line SET content=?, charCount=? WHERE lineId=? AND content=?", heading, charCount, lineId, oldHeading)
    val textId = allocator.tocTextId(PERI_MEGADIM_MISHBEZOT_TITLE)
    conn.splitExecute("INSERT OR IGNORE INTO tocText(id, text) VALUES (?, ?)", textId, PERI_MEGADIM_MISHBEZOT_TITLE)
    check(conn.splitRows("SELECT text FROM tocText WHERE id=?", textId).single()["text"] == PERI_MEGADIM_MISHBEZOT_TITLE)
    conn.splitExecute("UPDATE tocEntry SET textId=? WHERE id=?", textId, rootId)
}

/**
 * Reads the versioned split only when both actual books still have the reviewed
 * source identity and complete ordered line IDs. Later ForDB stages use this
 * proof to inherit the old source row; a matching display name alone is not an
 * alias. Databases released before the split keep their existing exact matching.
 */
internal fun loadVerifiedPeriMegadimSplit(conn: Connection): PeriMegadimSplitResult? {
    if (conn.splitRows("SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_meta'").isEmpty()) return null
    val stored = conn.splitRows("SELECT value FROM schema_meta WHERE key=?", PERI_MEGADIM_SPLIT_KEY)
        .singleOrNull()?.get("value") as String? ?: return null
    val metadata = Json.parseToJsonElement(stored).jsonObject
    val parts = metadata.getValue("parts").jsonArray
    check(metadata.getValue("version").jsonPrimitive.int == 1 && parts.size == 2)
    val retained = parts[0].jsonObject
    val moved = parts[1].jsonObject
    val result = PeriMegadimSplitResult(
        metadata.getValue("sourceBookId").jsonPrimitive.long,
        moved.getValue("bookId").jsonPrimitive.long,
        moved.getValue("sourceStart").jsonPrimitive.int,
        metadata.getValue("sourceLineCount").jsonPrimitive.int,
        metadata.getValue("sourceLineIdsSha256").jsonPrimitive.content,
        retained.getValue("lineIdsSha256").jsonPrimitive.content,
        moved.getValue("lineIdsSha256").jsonPrimitive.content,
        alreadyApplied = true,
    )
    check(result.sourceBookId > 0 && result.eshelBookId > 0 && result.eshelBookId != result.sourceBookId)
    check(result.eshelStart in 1 until result.originalLineCount)
    check(retained.getValue("bookId").jsonPrimitive.long == result.sourceBookId)
    check(Json.parseToJsonElement(result.metadata()) == metadata) { "Unknown Peri Megadim split metadata" }
    validatePeriMegadimIdentity(conn, result)
    return result
}

private fun validatePeriMegadimIdentity(conn: Connection, result: PeriMegadimSplitResult) {
    checkDenseLines(conn, result.sourceBookId, result.eshelStart)
    checkDenseLines(conn, result.eshelBookId, result.eshelLineCount)
    val retainedIds = conn.periMegadimLineIds(result.sourceBookId)
    val eshelIds = conn.periMegadimLineIds(result.eshelBookId)
    check(lineIdsSha256(retainedIds) == result.retainedLineIdsSha256 &&
        lineIdsSha256(eshelIds) == result.eshelLineIdsSha256 &&
        lineIdsSha256(retainedIds + eshelIds) == result.sourceLineIdsSha256) {
        "Peri Megadim split metadata no longer identifies the original ordered lines"
    }
    for ((id, title, count) in listOf(
        Triple(result.sourceBookId, PERI_MEGADIM_MISHBEZOT_TITLE, result.eshelStart),
        Triple(result.eshelBookId, PERI_MEGADIM_ESHEL_TITLE, result.eshelLineCount),
    )) {
        val book = conn.splitRows(
            "SELECT b.title,b.totalLines,b.heRef,s.name AS sourceName FROM book b JOIN source s ON s.id=b.sourceId WHERE b.id=?", id,
        ).single()
        check(book["title"] == title && book.long("totalLines") == count.toLong())
        check(book["sourceName"] == "Sefaria" && book["heRef"] ==
            if (id == result.sourceBookId) PERI_MEGADIM_SOURCE_TITLE else "$PERI_MEGADIM_SOURCE_TITLE, אשל אברהם") {
            "Peri Megadim split no longer identifies the reviewed Sefaria books"
        }
    }
}

private fun validatePeriMegadimResult(conn: Connection, result: PeriMegadimSplitResult) {
    validatePeriMegadimIdentity(conn, result)
    check(conn.scalarLong(
        "SELECT COUNT(*) AS n FROM link k JOIN line a ON a.id=k.sourceLineId JOIN line z ON z.id=k.targetLineId " +
            "WHERE (k.sourceBookId IN (?,?) OR k.targetBookId IN (?,?)) " +
            "AND (k.sourceBookId<>a.bookId OR k.targetBookId<>z.bookId OR k.targetLineIndex<>z.lineIndex)",
        result.sourceBookId, result.eshelBookId, result.sourceBookId, result.eshelBookId,
    ) == 0L) { "Peri Megadim links disagree with their preserved line targets" }
    check(conn.scalarLong(
        "SELECT COUNT(*) AS n FROM link_range r JOIN line z ON z.id=r.endLineId " +
            "WHERE z.bookId IN (?,?) AND r.endLineIndex<>z.lineIndex",
        result.sourceBookId, result.eshelBookId,
    ) == 0L) { "Peri Megadim range ends disagree with their preserved line targets" }
    check(conn.scalarLong(
        "SELECT COUNT(*) AS n FROM tocEntry t JOIN line l ON l.id=t.lineId " +
            "LEFT JOIN tocEntry p ON p.id=t.parentId WHERE t.bookId IN (?,?) " +
            "AND (t.bookId<>l.bookId OR (p.id IS NOT NULL AND p.bookId<>t.bookId))",
        result.sourceBookId, result.eshelBookId,
    ) == 0L) { "Peri Megadim TOC still points across the split" }
    check(conn.scalarLong(
        "SELECT COUNT(*) AS n FROM line_toc m JOIN line l ON l.id=m.lineId " +
            "JOIN tocEntry t ON t.id=m.tocEntryId WHERE l.bookId IN (?,?) AND l.bookId<>t.bookId",
        result.sourceBookId, result.eshelBookId,
    ) == 0L) { "Peri Megadim line-to-TOC ownership changed" }
    check(conn.scalarLong(
        "SELECT COUNT(*) AS n FROM version_line v JOIN book_version b ON b.id=v.versionId " +
            "JOIN line l ON l.id=v.lineId WHERE l.bookId IN (?,?) AND b.bookId<>l.bookId",
        result.sourceBookId, result.eshelBookId,
    ) == 0L) { "Peri Megadim edition text still belongs to the unsplit book" }
    check(conn.splitRows("PRAGMA foreign_key_check").isEmpty()) { "Peri Megadim split broke a foreign key" }
}

private fun Connection.periMegadimLineIds(bookId: Long): List<Long> =
    splitRows("SELECT id FROM line WHERE bookId=? ORDER BY lineIndex", bookId).map { it.long("id") }

// The reader uses exactly UTF-8 decimal IDs followed by one LF, including the last.
private fun lineIdsSha256(ids: List<Long>): String {
    val digest = MessageDigest.getInstance("SHA-256")
    for (id in ids) digest.update("$id\n".toByteArray(Charsets.UTF_8))
    return HexFormat.of().formatHex(digest.digest())
}

private fun checkDenseLines(conn: Connection, bookId: Long, expected: Int) {
    val row = conn.splitRows("SELECT COUNT(*) AS n, COUNT(DISTINCT lineIndex) AS d, MIN(lineIndex) AS lo, MAX(lineIndex) AS hi FROM line WHERE bookId=?", bookId).single()
    check(expected > 0 && row.long("n") == expected.toLong() && row.long("d") == expected.toLong() &&
        row.long("lo") == 0L && row.long("hi") == expected - 1L) { "Non-dense Peri Megadim line indices" }
}

private fun refreshSplitLinkFlags(conn: Connection, sourceId: Long, targetId: Long) {
    for (id in listOf(sourceId, targetId)) {
        conn.splitExecute("INSERT OR REPLACE INTO book_has_links(bookId,hasSourceLinks,hasTargetLinks) VALUES (?,EXISTS(SELECT 1 FROM link WHERE sourceBookId=?),EXISTS(SELECT 1 FROM link WHERE targetBookId=?))", id, id, id)
        for ((type, column) in listOf("TARGUM" to "hasTargumConnection", "REFERENCE" to "hasReferenceConnection", "COMMENTARY" to "hasCommentaryConnection", "OTHER" to "hasOtherConnection")) {
            conn.splitExecute("UPDATE book SET $column=EXISTS(SELECT 1 FROM link k JOIN connection_type c ON c.id=k.connectionTypeId WHERE c.name=? AND (k.sourceBookId=? OR k.targetBookId=?)) WHERE id=?", type, id, id, id)
        }
        val sourceTypes = ConnectionType.SOURCE_VIEW_TYPES.joinToString(",") { "'${it.name}'" }
        conn.splitExecute("UPDATE book SET hasSourceConnection=EXISTS(SELECT 1 FROM link k JOIN connection_type c ON c.id=k.connectionTypeId WHERE c.name IN ($sourceTypes) AND k.targetBookId=? AND k.sourceBookId<>k.targetBookId) WHERE id=?", id, id)
    }
}

/** Copy the current schema's columns so future publication metadata is retained. */
private fun Connection.copySplitRows(table: String, key: String, sourceId: Long, overrides: Map<String, Any>) {
    val columns = splitRows("PRAGMA table_info($table)").map { it["name"] as String }
    check(columns.isNotEmpty() && overrides.keys.all { it in columns }) { "Unexpected schema for $table" }
    check(columns.all { it.matches(Regex("[A-Za-z_][A-Za-z_0-9]*")) })
    val values = columns.filter { it in overrides }.map { overrides.getValue(it) } + sourceId
    val fields = columns.joinToString(",") { "\"$it\"" }
    val selections = columns.joinToString(",") { if (it in overrides) "?" else "\"$it\"" }
    splitExecute("INSERT INTO $table($fields) SELECT $selections FROM $table WHERE $key=?", *values.toTypedArray())
}

private fun Connection.splitRows(sql: String, vararg values: Any): List<Map<String, Any?>> =
    prepareStatement(sql).use { statement ->
        values.forEachIndexed { index, value -> statement.setObject(index + 1, value) }
        statement.executeQuery().use { rows ->
            val columns = (1..rows.metaData.columnCount).map { rows.metaData.getColumnLabel(it) }
            buildList { while (rows.next()) add(columns.associateWith { rows.getObject(it) }) }
        }
    }

private fun Connection.splitExecute(sql: String, vararg values: Any) {
    prepareStatement(sql).use { statement ->
        values.forEachIndexed { index, value -> statement.setObject(index + 1, value) }
        statement.executeUpdate()
    }
}

private fun Connection.scalarLong(sql: String, vararg values: Any): Long = splitRows(sql, *values).single().long("n")
private fun Map<String, Any?>.long(key: String): Long = (getValue(key) as Number).toLong()
private fun Long.toIntExact(): Int = toInt().also { check(it.toLong() == this) }
