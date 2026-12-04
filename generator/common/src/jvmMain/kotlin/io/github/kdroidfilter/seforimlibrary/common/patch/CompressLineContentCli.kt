package io.github.kdroidfilter.seforimlibrary.common.patch

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import com.github.luben.zstd.Zstd
import com.github.luben.zstd.ZstdDictCompress
import com.github.luben.zstd.ZstdDictDecompress
import io.github.kdroidfilter.seforimlibrary.common.db.LineContentCompression
import io.github.kdroidfilter.seforimlibrary.common.db.LineContentShape
import io.github.kdroidfilter.seforimlibrary.common.divine.openReadOnly
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CharsetDecoder
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.sql.Connection
import java.sql.DriverManager
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit

/**
 * Compresses the line text of a finished schema-6 or schema-7 `seforim.db`: every
 * `line_content.content`, every non-NULL `version_line.content` and (schema 7) every
 * `line_note.body` becomes one zstd frame (BLOB) made with
 * [LineContentCompression.bundledDictionary], which is stored in `zstd_dict`.
 *
 * Runs after the last reader of plain text (Phase-2 `generateLinkerLinks`) and
 * before `compactSeforimDb`, which reclaims the space the shorter rows free.
 *
 * Every frame is decompressed and compared before it is written. Rows already
 * stored as BLOB are skipped, so an interrupted run resumes; [validateCompressed]
 * then decodes every frame, the skipped ones included. NULL in `version_line`
 * (inherit the base text) stays NULL. Compression keeps the schema version: readers decode when `zstd_dict` exists.
 *
 * A row whose exact text an attested earlier DB (`reuseDb`) already holds keeps that DB's
 * frame instead of a new encode; see [FrameAttestations]. The bytes are the same either way.
 *
 * System properties: `dbPath` (required), `chunkRows` (default [COMPRESS_CHUNK_ROWS]),
 * `threads` (default: available processors), `attestDir` (attest the result there),
 * `reuseDb` (needs `attestDir`).
 */
fun main() {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("CompressLineContentCli")

    val dbPath = System.getProperty("dbPath") ?: error("-PdbPath= missing")
    val chunkRows = System.getProperty("chunkRows")?.toIntOrNull() ?: COMPRESS_CHUNK_ROWS
    val threads = System.getProperty("threads")?.toIntOrNull() ?: Runtime.getRuntime().availableProcessors()
    val attestations = System.getProperty("attestDir")?.takeIf { it.isNotBlank() }?.let { FrameAttestations(Paths.get(it)) }
    val reuseDb = System.getProperty("reuseDb")?.takeIf { it.isNotBlank() }?.let { Paths.get(it) }
    require(reuseDb == null || attestations != null) { "-PreuseDb needs -PattestDir to check the source's attestation" }
    val path = Paths.get(dbPath)
    require(Files.isRegularFile(path)) { "Database file not found: $dbPath" }

    val started = System.nanoTime()
    DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
        val report = compressLineContent(
            conn, chunkRows = chunkRows, threads = threads, logger = logger,
            reuseDb = reuseDb, attestations = attestations,
        )
        logger.i { report.describe() }
    }
    logger.i { "Compressed $dbPath in ${(System.nanoTime() - started) / 1_000_000} ms" }
}

internal const val COMPRESS_CHUNK_ROWS: Int = 20_000

/** Text bytes a chunk stops at even below [COMPRESS_CHUNK_ROWS]; two chunks are in flight. */
internal const val COMPRESS_CHUNK_BYTES: Long = 32L shl 20

/** Text bytes per encode task, so long and short rows spread evenly over the workers. */
private const val ENCODE_TASK_BYTES: Long = 1L shl 20

/** Row index ranges of [rows] holding about [ENCODE_TASK_BYTES] of text each. */
private fun encodeTasks(rows: List<Pair<LongArray, ByteArray>>): List<IntRange> {
    val tasks = ArrayList<IntRange>()
    var start = 0
    var bytes = 0L
    for (i in rows.indices) {
        bytes += rows[i].second.size
        if (bytes >= ENCODE_TASK_BYTES || i == rows.lastIndex) {
            tasks += start..i
            start = i + 1
            bytes = 0L
        }
    }
    return tasks
}

internal data class CompressLineContentReport(
    val lineRowsCompressed: Long,
    val versionRowsCompressed: Long,
    val noteRowsCompressed: Long,
    val textBytes: Long,
    val frameBytes: Long,
    val framesValidated: Long,
    val framesEncoded: Long = 0,
    val framesReused: Long = 0,
) {
    val alreadyCompressed: Boolean
        get() = lineRowsCompressed == 0L && versionRowsCompressed == 0L && noteRowsCompressed == 0L

    fun describe(): String =
        "line text compression ${if (alreadyCompressed) "already in place (validated)" else "done"}: " +
            "line_content=$lineRowsCompressed version_line=$versionRowsCompressed line_note=$noteRowsCompressed rows, " +
            "$textBytes → $frameBytes bytes ($framesEncoded frames encoded, $framesReused reused), " +
            "$framesValidated frames decoded"
}

/** See [main]. [dictionary] is the bundled one in production; tests pass their own. */
internal fun compressLineContent(
    conn: Connection,
    dictionary: ByteArray = LineContentCompression.bundledDictionary,
    chunkRows: Int = COMPRESS_CHUNK_ROWS,
    threads: Int = Runtime.getRuntime().availableProcessors(),
    logger: Logger = Logger.withTag("CompressLineContent"),
    reuseDb: Path? = null,
    attestations: FrameAttestations? = null,
): CompressLineContentReport {
    require(chunkRows > 0) { "chunkRows=$chunkRows must be positive" }
    require(threads > 0) { "threads=$threads must be positive" }
    check(conn.autoCommit) { "compressLineContent requires an unowned JDBC connection" }
    check(LineContentShape.isSplit(conn)) { "compressLineContent needs the schema-6 line_content shape" }
    require(reuseDb == null || attestations != null) { "reuseDb needs attestations" }

    storeDictionary(conn, dictionary)
    val fingerprint = attestations?.let { LineContentCompression.codecFingerprint(dictionary) }
    val source = reuseDb?.let { openFrameSource(it, dictionary, checkNotNull(attestations), checkNotNull(fingerprint), logger) }

    val journalMode = conn.createStatement().use { st ->
        st.executeQuery("PRAGMA journal_mode").use { rs -> rs.next(); rs.getString(1) }
    }
    val switchJournal = journalMode.equals("wal", ignoreCase = true)
    if (switchJournal) conn.createStatement().use { it.execute("PRAGMA journal_mode=DELETE") }

    val dictId = Zstd.getDictIdFromDict(dictionary)
    val cdict = ZstdDictCompress(dictionary, LineContentCompression.LEVEL)
    val ddict = ZstdDictDecompress(dictionary)
    val workers = ConcurrentLinkedQueue<Pair<LineContentCompression.Compressor, LineContentCompression.Decompressor>>()
    val local = ThreadLocal.withInitial {
        (LineContentCompression.Compressor(cdict) to LineContentCompression.Decompressor(ddict, dictId))
            .also(workers::add)
    }
    val pool = Executors.newFixedThreadPool(threads)
    try {
        val encode = { rows: List<Pair<LongArray, ByteArray>>, candidates: Array<ByteArray?>? ->
            encodeTasks(rows).map { part ->
                pool.submit<List<ByteArray>> {
                    val (compressor, decompressor) = local.get()
                    part.map { i ->
                        val (key, text) = rows[i]
                        check(text.size <= LineContentCompression.MAX_LINE_BYTES) {
                            "row ${keyText(key)} is ${text.size} bytes, over the reader cap ${LineContentCompression.MAX_LINE_BYTES}"
                        }
                        // An attested frame of this exact text is the frame a new encode would make.
                        val reused = candidates?.get(i)?.takeIf { decompressor.decompress(it).contentEquals(text) }
                        reused ?: compressor.compress(text).also { frame ->
                            check(decompressor.decompress(frame).contentEquals(text)) {
                                "zstd round trip failed for row ${keyText(key)}"
                            }
                        }
                    }
                }
            }
        }
        val results = frameColumns(conn).map { column ->
            compressColumn(conn, column, chunkRows, encode, source).also {
                logger.i { "${column.table}: ${it.rows} rows compressed (${it.reused} frames reused)" }
            }
        }
        val validated = validateCompressed(conn, dictionary, threads)
        val produced = results.sumOf { it.rows }
        if (attestations != null && validated != produced) {
            // Frames stored before this run may come from another codec.
            logger.w { "frame set not attested: ${validated - produced} frames predate this run" }
        } else if (attestations != null) {
            val digest = frameSetDigest(conn)
            attestations.attest(digest, checkNotNull(fingerprint))
            logger.i { "frame set $digest attested for codec $fingerprint" }
        }
        return CompressLineContentReport(
            lineRowsCompressed = results[0].rows,
            versionRowsCompressed = results[1].rows,
            noteRowsCompressed = results.getOrNull(2)?.rows ?: 0,
            textBytes = results.sumOf { it.textBytes },
            frameBytes = results.sumOf { it.frameBytes },
            framesValidated = validated,
            framesEncoded = results.sumOf { it.rows - it.reused },
            framesReused = results.sumOf { it.reused },
        )
    } finally {
        // A failed chunk leaves other tasks running; their contexts close only after they stop.
        pool.shutdownNow()
        pool.awaitTermination(1, TimeUnit.MINUTES)
        workers.forEach { (c, d) -> c.close(); d.close() }
        cdict.close()
        ddict.close()
        source?.close()
        if (switchJournal) conn.createStatement().use { it.execute("PRAGMA journal_mode=$journalMode") }
    }
}

/** One compressed column: [table].[value] and its primary key [keys], the order of every scan. */
internal class FrameColumn(val table: String, val keys: List<String>, val value: String) {
    private val keyList = keys.joinToString(", ")
    private val keyTuple = if (keys.size == 1) keys.single() else "($keyList)"
    private val keyBinds = if (keys.size == 1) "?" else keys.joinToString(", ", "(", ")") { "?" }

    fun selectText(chunkRows: Int): String =
        "SELECT $keyList, CAST($value AS BLOB) FROM $table WHERE $keyTuple >= $keyBinds " +
            "AND typeof($value) = 'text' ORDER BY $keyList LIMIT $chunkRows"

    val update: String = "UPDATE $table SET $value = ? WHERE " + keys.joinToString(" AND ") { "$it = ?" }

    /** Stored values in an inclusive key range, NULLs excluded. */
    val selectRange: String =
        "SELECT $keyList, $value FROM $table WHERE $keyTuple >= $keyBinds AND $keyTuple <= $keyBinds " +
            "AND $value IS NOT NULL ORDER BY $keyList"

    val selectAll: String = "SELECT $keyList, typeof($value), $value FROM $table WHERE $value IS NOT NULL ORDER BY $keyList"
}

private val LINE_CONTENT_FRAMES = FrameColumn("line_content", listOf("id"), "content")

// By primary key, not rowid: VACUUM may renumber rowids, and a reuse source is matched by key.
private val VERSION_LINE_FRAMES = FrameColumn("version_line", listOf("versionId", "lineId"), "content")
private val LINE_NOTE_FRAMES = FrameColumn("line_note", listOf("lineId", "noteIndex"), "body")

private fun frameColumns(conn: Connection): List<FrameColumn> =
    listOfNotNull(LINE_CONTENT_FRAMES, VERSION_LINE_FRAMES, LINE_NOTE_FRAMES.takeIf { hasLineNote(conn) })

/**
 * SHA-256 over every stored value of the frame columns with its table, key and storage
 * type, in key order: the identity an attestation is bound to. NULL version text is no frame.
 */
internal fun frameSetDigest(conn: Connection): String {
    val digest = MessageDigest.getInstance("SHA-256")
    val number = ByteBuffer.allocate(Long.SIZE_BYTES)
    fun long(v: Long) {
        number.clear()
        digest.update(number.putLong(v).array())
    }
    for (column in frameColumns(conn)) {
        digest.update("${column.table}.${column.value}\u0000".toByteArray(Charsets.UTF_8))
        conn.prepareStatement(column.selectAll).use { ps ->
            ps.fetchSize = 2_000
            ps.executeQuery().use { rs ->
                val keys = column.keys.size
                while (rs.next()) {
                    for (k in 1..keys) long(rs.getLong(k))
                    digest.update(rs.getString(keys + 1).toByteArray(Charsets.UTF_8))
                    val bytes = rs.getBytes(keys + 2)
                    long(bytes.size.toLong())
                    digest.update(bytes)
                }
            }
        }
    }
    return digest.digest().joinToString("") { "%02x".format(it) }
}

/**
 * Codec fingerprints of frame sets, one file per [frameSetDigest]. Written only after every
 * frame of the set was encoded, or reused from a set attested for the same codec, and
 * validated: each frame of an attested set is exactly what that codec makes of its text.
 */
internal class FrameAttestations(private val dir: Path, private val keep: Int = 16) {
    fun fingerprintOf(digest: String): String? {
        val file = dir.resolve("$digest.codec")
        return if (Files.isRegularFile(file)) Files.readString(file).trim() else null
    }

    fun attest(digest: String, fingerprint: String) {
        Files.createDirectories(dir)
        val tmp = Files.createTempFile(dir, "$digest.", ".tmp")
        Files.writeString(tmp, fingerprint + "\n")
        Files.move(tmp, dir.resolve("$digest.codec"), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
        val attested = Files.list(dir).use { files -> files.filter { it.fileName.toString().endsWith(".codec") }.toList() }
        attested.sortedWith(compareByDescending<Path> { Files.getLastModifiedTime(it) }.thenBy { it.fileName.toString() })
            .drop(keep).forEach(Files::deleteIfExists)
    }
}

/** Frames of an attested reuse source, matched to rows by key. */
internal class FrameSource(private val conn: Connection) : AutoCloseable {
    // A valid older schema may not hold a column introduced in the target
    // schema (notably schema 6 -> 7 line_note). Such rows have no reuse
    // candidates; the normal encoder must still process and attest them.
    private val tables = frameColumns(conn).mapTo(HashSet()) { it.table }

    /** The source frame stored under each of [keys] (ascending, distinct), or null. */
    fun frames(column: FrameColumn, keys: List<LongArray>): Array<ByteArray?> {
        val out = arrayOfNulls<ByteArray>(keys.size)
        if (keys.isEmpty() || column.table !in tables) return out
        conn.prepareStatement(column.selectRange).use { ps ->
            val width = column.keys.size
            keys.first().forEachIndexed { k, v -> ps.setLong(k + 1, v) }
            keys.last().forEachIndexed { k, v -> ps.setLong(width + k + 1, v) }
            ps.fetchSize = 2_000
            ps.executeQuery().use { rs ->
                // Both sides ascend by key: a merge keeps only the matching frames in memory.
                var i = 0
                val key = LongArray(width)
                while (i < keys.size && rs.next()) {
                    for (k in 0 until width) key[k] = rs.getLong(k + 1)
                    while (i < keys.size && compareKeys(keys[i], key) < 0) i++
                    if (i < keys.size && compareKeys(keys[i], key) == 0) out[i++] = rs.getBytes(width + 1)
                }
            }
        }
        return out
    }

    override fun close() = conn.close()
}

private fun compareKeys(a: LongArray, b: LongArray): Int {
    for (k in a.indices) a[k].compareTo(b[k]).let { if (it != 0) return it }
    return 0
}

/**
 * [path] as a reuse source, or null (logged) when it may not serve: it must hold exactly
 * [dictionary], and its frame set must be attested for [fingerprint].
 */
private fun openFrameSource(
    path: Path,
    dictionary: ByteArray,
    attestations: FrameAttestations,
    fingerprint: String,
    logger: Logger,
): FrameSource? {
    require(Files.isRegularFile(path)) { "reuse source not found: $path" }
    val conn = openReadOnly(path)
    try {
        val stored = LineContentCompression.storedDictionaries(conn)
        val id = Zstd.getDictIdFromDict(dictionary)
        if (stored.keys != setOf(id) || !stored.getValue(id).contentEquals(dictionary)) {
            logger.w { "reuse source $path holds dictionaries ${stored.keys}, not $id: every row is encoded" }
            conn.close()
            return null
        }
        val digest = frameSetDigest(conn)
        val attested = attestations.fingerprintOf(digest)
        if (attested != fingerprint) {
            logger.w {
                "reuse source $path (frame set $digest) is " +
                    (if (attested == null) "not attested" else "attested for codec $attested") +
                    ", not $fingerprint: every row is encoded"
            }
            conn.close()
            return null
        }
        logger.i { "reuse source $path: frame set $digest is attested for this codec" }
        return FrameSource(conn)
    } catch (failure: Throwable) {
        runCatching { conn.close() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    }
}

/** A DB holds exactly one dictionary; a different one already stored is a hard error. */
private fun storeDictionary(conn: Connection, dictionary: ByteArray) {
    val id = com.github.luben.zstd.Zstd.getDictIdFromDict(dictionary)
    check(id != 0L) { "the dictionary has no zstd dictionary id" }
    conn.createStatement().use {
        it.execute(
            "CREATE TABLE IF NOT EXISTS ${LineContentCompression.DICT_TABLE} " +
                "(id INTEGER PRIMARY KEY NOT NULL, dict BLOB NOT NULL)",
        )
    }
    val stored = LineContentCompression.storedDictionaries(conn)
    if (stored.isEmpty()) {
        conn.prepareStatement("INSERT INTO ${LineContentCompression.DICT_TABLE}(id, dict) VALUES (?, ?)").use { ps ->
            ps.setLong(1, id)
            ps.setBytes(2, dictionary)
            ps.executeUpdate()
        }
        return
    }
    check(stored.keys == setOf(id) && stored.getValue(id).contentEquals(dictionary)) {
        "${LineContentCompression.DICT_TABLE} already holds dictionaries ${stored.keys}, not $id"
    }
}

/** `line_note` exists (schema 7); its bodies are compressed and validated like line text. */
private fun hasLineNote(conn: Connection): Boolean =
    conn.prepareStatement("SELECT 1 FROM sqlite_master WHERE type='table' AND name='line_note'").use { ps ->
        ps.executeQuery().use { it.next() }
    }

private class ColumnResult(val rows: Long, val textBytes: Long, val frameBytes: Long, val reused: Long)

/** A row key as messages name it: `id`, or `(lineId, noteIndex)`. */
private fun keyText(key: LongArray): String = key.singleOrNull()?.toString() ?: key.joinToString(", ", "(", ")")

/** The key right after [key] in key order; null after the last one, (MAX_VALUE, …). */
private fun keyAfter(key: LongArray): LongArray? {
    val next = key.copyOf()
    for (i in next.indices.reversed()) {
        if (next[i] != Long.MAX_VALUE) return next.also { it[i]++ }
        next[i] = Long.MIN_VALUE
    }
    return null
}

/**
 * Rows of [selectSql]: its key columns, then the value; [from] binds the inclusive lower key
 * bound. Stops after the row that brings the values to [maxBytes].
 */
private fun readChunk(
    conn: Connection,
    selectSql: String,
    from: LongArray,
    maxBytes: Long = Long.MAX_VALUE,
): List<Pair<LongArray, ByteArray?>> =
    conn.prepareStatement(selectSql).use { ps ->
        from.forEachIndexed { i, k -> ps.setLong(i + 1, k) }
        ps.executeQuery().use { rs ->
            buildList {
                var bytes = 0L
                while (bytes < maxBytes && rs.next()) {
                    val value = rs.getBytes(from.size + 1)
                    add(LongArray(from.size) { rs.getLong(it + 1) } to value)
                    bytes += value?.size ?: 0
                }
            }
        }
    }

private class EncodingChunk(
    val rows: List<Pair<LongArray, ByteArray>>,
    val candidates: Array<ByteArray?>?,
    val tasks: List<Future<List<ByteArray>>>,
)

/**
 * Reads chunk k+1 and queues it for the workers before writing chunk k, so this thread's reads
 * and writes overlap the encoding. Each chunk is still one transaction, in key order.
 */
private fun compressColumn(
    conn: Connection,
    column: FrameColumn,
    chunkRows: Int,
    encode: (List<Pair<LongArray, ByteArray>>, Array<ByteArray?>?) -> List<Future<List<ByteArray>>>,
    source: FrameSource?,
): ColumnResult {
    // An inclusive bound covers the full signed range; stop before incrementing past the last key.
    var nextKey: LongArray? = LongArray(column.keys.size) { Long.MIN_VALUE }
    var rows = 0L
    var textBytes = 0L
    var frameBytes = 0L
    var reused = 0L
    val selectSql = column.selectText(chunkRows)
    var pending: EncodingChunk? = null
    try {
        while (true) {
            val chunk = nextKey?.let { from ->
                readChunk(conn, selectSql, from, COMPRESS_CHUNK_BYTES).map { (key, text) ->
                    key to checkNotNull(text) { "row ${keyText(key)} is NULL" }
                }
            }.orEmpty()
            val next = chunk.takeIf { it.isNotEmpty() }?.let {
                val candidates = source?.frames(column, it.map { row -> row.first })
                EncodingChunk(it, candidates, encode(it, candidates))
            }
            val done = pending
            pending = next
            if (done != null) {
                val frames = done.tasks.flatMap { task -> task.get() }
                writeFrames(conn, column, done.rows, frames)
                rows += done.rows.size
                textBytes += done.rows.sumOf { row -> row.second.size.toLong() }
                frameBytes += frames.sumOf { frame -> frame.size.toLong() }
                if (done.candidates != null) reused += frames.indices.count { i -> frames[i] === done.candidates[i] }
            }
            if (next == null) break
            nextKey = keyAfter(chunk.last().first)
        }
    } catch (failure: Throwable) {
        pending?.tasks?.forEach { it.cancel(true) }
        throw failure
    }
    return ColumnResult(rows, textBytes, frameBytes, reused)
}

/** Stores [frames] of [rows] in one transaction. */
private fun writeFrames(conn: Connection, column: FrameColumn, rows: List<Pair<LongArray, ByteArray>>, frames: List<ByteArray>) {
    conn.autoCommit = false
    try {
        conn.prepareStatement(column.update).use { ps ->
            rows.forEachIndexed { i, (key, _) ->
                ps.setBytes(1, frames[i])
                key.forEachIndexed { k, v -> ps.setLong(k + 2, v) }
                ps.addBatch()
            }
            ps.executeBatch()
        }
        conn.commit()
    } catch (failure: Throwable) {
        runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        conn.autoCommit = true
    }
}

internal const val VALIDATE_CHUNK_ROWS: Int = 20_000

/**
 * The DB holds only [approvedDictionary], and every line text is a frame the app
 * decodes: that dictionary's id, a known size within the reader cap, strict UTF-8.
 * Decodes every row and throws on the first bad one, naming it. Returns the frames decoded.
 */
internal fun validateCompressed(
    conn: Connection,
    approvedDictionary: ByteArray = LineContentCompression.bundledDictionary,
    threads: Int = Runtime.getRuntime().availableProcessors(),
    chunkRows: Int = VALIDATE_CHUNK_ROWS,
): Long {
    require(threads > 0) { "threads=$threads must be positive" }
    require(chunkRows > 0) { "chunkRows=$chunkRows must be positive" }
    val dictionaries = LineContentCompression.storedDictionaries(conn)
    check(dictionaries.size == 1) { "expected one dictionary in ${LineContentCompression.DICT_TABLE}, found ${dictionaries.keys}" }
    val (storedId, stored) = dictionaries.entries.single()
    val approvedId = Zstd.getDictIdFromDict(approvedDictionary)
    check(storedId == approvedId && stored.contentEquals(approvedDictionary)) {
        "${LineContentCompression.DICT_TABLE} holds dictionary $storedId, not the approved $approvedId"
    }
    fun count(sql: String): Long =
        conn.createStatement().use { st -> st.executeQuery(sql).use { rs -> rs.next(); rs.getLong(1) } }
    // A BLOB that is not a zstd frame (wrong magic) would pass a typeof check alone.
    fun notFrame(column: String) = "(typeof($column) <> 'blob' OR substr($column, 1, 4) <> X'28B52FFD')"
    val plainLines = count("SELECT COUNT(*) FROM line_content WHERE ${notFrame("content")}")
    check(plainLines == 0L) { "$plainLines line_content rows are not zstd frames" }
    val plainVersions = count("SELECT COUNT(*) FROM version_line WHERE content IS NOT NULL AND ${notFrame("content")}")
    check(plainVersions == 0L) { "$plainVersions version_line rows are not zstd frames" }
    val notes = hasLineNote(conn)
    if (notes) {
        val plainNotes = count("SELECT COUNT(*) FROM line_note WHERE ${notFrame("body")}")
        check(plainNotes == 0L) { "$plainNotes line_note rows are not zstd frames" }
    }

    val ddict = ZstdDictDecompress(approvedDictionary)
    val checkers = ConcurrentLinkedQueue<FrameChecker>()
    val local = ThreadLocal.withInitial {
        FrameChecker(LineContentCompression.Decompressor(ddict, approvedId)).also(checkers::add)
    }
    val pool = Executors.newFixedThreadPool(threads)
    try {
        val lineFrames = decodeColumn(
            conn, "line_content",
            "SELECT id, content FROM line_content WHERE id >= ? ORDER BY id LIMIT $chunkRows",
            pool, threads, local,
        ) + decodeColumn(
            conn, "version_line",
            "SELECT rowid, content FROM version_line WHERE rowid >= ? AND content IS NOT NULL ORDER BY rowid LIMIT $chunkRows",
            pool, threads, local,
        )
        if (!notes) return lineFrames
        return lineFrames + decodeColumn(
            conn, "line_note",
            "SELECT lineId, noteIndex, body FROM line_note WHERE (lineId, noteIndex) >= (?, ?) " +
                "ORDER BY lineId, noteIndex LIMIT $chunkRows",
            pool, threads, local, keyColumns = 2,
        )
    } finally {
        // Contexts close only after every task stopped using them.
        pool.shutdownNow()
        pool.awaitTermination(1, TimeUnit.MINUTES)
        checkers.forEach { it.decompressor.close() }
        ddict.close()
    }
}

private class FrameChecker(val decompressor: LineContentCompression.Decompressor) {
    // newDecoder() reports malformed input; String(bytes, UTF_8) would replace it silently.
    private val utf8: CharsetDecoder = Charsets.UTF_8.newDecoder()

    fun check(table: String, key: LongArray, frame: ByteArray) {
        val text = try {
            decompressor.decompress(frame)
        } catch (failure: RuntimeException) {
            throw IllegalStateException("$table row ${keyText(key)}: ${failure.message}", failure)
        }
        try {
            utf8.decode(ByteBuffer.wrap(text))
        } catch (failure: CharacterCodingException) {
            throw IllegalStateException("$table row ${keyText(key)} does not decode to valid UTF-8", failure)
        }
    }
}

/** Reads the next chunk while the previous one decodes, so at most two chunks are in memory. */
private fun decodeColumn(
    conn: Connection,
    table: String,
    selectSql: String,
    pool: ExecutorService,
    threads: Int,
    local: ThreadLocal<FrameChecker>,
    keyColumns: Int = 1,
): Long {
    // An inclusive bound covers the full signed range; stop before incrementing past the last key.
    var nextKey: LongArray? = LongArray(keyColumns) { Long.MIN_VALUE }
    var rows = 0L
    var pending: List<Future<*>> = emptyList()
    while (nextKey != null) {
        val chunk = readChunk(conn, selectSql, nextKey)
        awaitAll(pending)
        pending = emptyList()
        if (chunk.isEmpty()) return rows
        val slice = maxOf((chunk.size + threads - 1) / threads, 1)
        pending = chunk.chunked(slice).map { part ->
            pool.submit {
                val checker = local.get()
                for ((key, frame) in part) checker.check(table, key, checkNotNull(frame) { "$table row ${keyText(key)} is NULL" })
            }
        }
        rows += chunk.size
        nextKey = keyAfter(chunk.last().first)
    }
    awaitAll(pending)
    return rows
}

private fun awaitAll(futures: List<Future<*>>) {
    var first: Throwable? = null
    for (future in futures) {
        try {
            future.get()
        } catch (failure: ExecutionException) {
            if (first == null) first = failure.cause ?: failure
        }
    }
    first?.let { throw it }
}
