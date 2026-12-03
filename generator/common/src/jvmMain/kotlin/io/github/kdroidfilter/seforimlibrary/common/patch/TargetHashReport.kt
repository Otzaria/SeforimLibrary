package io.github.kdroidfilter.seforimlibrary.common.patch

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.put
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.security.MessageDigest
import java.sql.DriverManager

/**
 * The logical hash report of a patch fan's target DB, computed once and shared by every anchor.
 * Bound to the exact bytes of the file (size + sha256) and to the hash contract of its schema.
 */
data class TargetHashReport(
    val schemaVersion: Int,
    val hashTables: List<String>,
    val hashRowOrder: Map<String, List<String>>?,
    val fileSize: Long,
    val fileSha256: String,
    val report: LogicalContentHasher.Report,
) {
    init {
        require(report.tableHashes.keys.toList() == hashTables) {
            "report tables ${report.tableHashes.keys} are not the contract's $hashTables"
        }
    }

    /** The report, only if [db] is the hashed file and [schemaVersion]'s contract is the one it was hashed under. */
    fun reportFor(db: Path, schemaVersion: Int): LogicalContentHasher.Report {
        check(schemaVersion == this.schemaVersion) {
            "target report is for schema ${this.schemaVersion}, this target is schema $schemaVersion"
        }
        check(hashTables == LogicalContentHasher.tablesForSchemaVersion(schemaVersion)) {
            "target report hash tables differ from the schema $schemaVersion contract"
        }
        check(hashRowOrder == LogicalContentHasher.rowOrderForSchemaVersion(schemaVersion)) {
            "target report row order differs from the schema $schemaVersion contract"
        }
        val size = Files.size(db)
        check(size == fileSize) { "target report is for a $fileSize-byte DB, $db has $size bytes" }
        val sha = fileSha256(db)
        check(sha == fileSha256) { "target report is for DB sha256 $fileSha256, $db is $sha" }
        return report
    }

    fun write(path: Path) {
        val json = buildJsonObject {
            put("format", FORMAT)
            put("schemaVersion", schemaVersion)
            put("hashTables", JsonArray(hashTables.map(::JsonPrimitive)))
            put(
                "hashRowOrder",
                hashRowOrder?.let { order -> JsonObject(order.mapValues { (_, cols) -> JsonArray(cols.map(::JsonPrimitive)) }) }
                    ?: JsonNull,
            )
            put("fileSize", fileSize)
            put("fileSha256", fileSha256)
            put("wholeHash", report.wholeHash)
            put("tableHashes", JsonObject(report.tableHashes.mapValues { JsonPrimitive(it.value) }))
        }
        Files.createDirectories(path.toAbsolutePath().parent)
        val tmp = path.resolveSibling("${path.fileName}.tmp")
        Files.writeString(tmp, PRETTY.encodeToString(JsonObject.serializer(), json) + "\n")
        Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    }

    companion object {
        const val FORMAT: Int = 1

        private val KEYS = setOf(
            "format", "schemaVersion", "hashTables", "hashRowOrder", "fileSize", "fileSha256", "wholeHash", "tableHashes",
        )
        private val PRETTY = Json { prettyPrint = true }

        /** Hashes [db] under [schemaVersion]'s contract; fails if the file changed while it was read. */
        fun compute(db: Path, schemaVersion: Int): TargetHashReport {
            val sizeBefore = Files.size(db)
            val shaBefore = fileSha256(db)
            val report = DriverManager.getConnection("jdbc:sqlite:${db.toAbsolutePath()}").use {
                LogicalContentHasher.forSchemaVersion(schemaVersion).computeReport(it)
            }
            val shaAfter = fileSha256(db)
            check(shaAfter == shaBefore && Files.size(db) == sizeBefore) { "$db changed while it was hashed" }
            return TargetHashReport(
                schemaVersion = schemaVersion,
                hashTables = LogicalContentHasher.tablesForSchemaVersion(schemaVersion),
                hashRowOrder = LogicalContentHasher.rowOrderForSchemaVersion(schemaVersion),
                fileSize = sizeBefore,
                fileSha256 = shaBefore,
                report = report,
            )
        }

        fun read(path: Path): TargetHashReport {
            val o = Json.parseToJsonElement(Files.readString(path)).jsonObject
            check(o.keys == KEYS) { "$path is not a target report: keys ${o.keys}" }
            val format = o.getValue("format").jsonPrimitive.int
            check(format == FORMAT) { "$path has target report format $format, expected $FORMAT" }
            fun str(key: String) = o.getValue(key).jsonPrimitive.also { check(it.isString) { "$key must be a string" } }.content
            val rowOrder = o.getValue("hashRowOrder")
            return TargetHashReport(
                schemaVersion = o.getValue("schemaVersion").jsonPrimitive.int,
                hashTables = o.getValue("hashTables").jsonArray.map { it.jsonPrimitive.content },
                hashRowOrder = if (rowOrder is JsonNull) {
                    null
                } else {
                    rowOrder.jsonObject.mapValues { (_, cols) -> cols.jsonArray.map { it.jsonPrimitive.content } }
                },
                fileSize = o.getValue("fileSize").jsonPrimitive.long,
                fileSha256 = str("fileSha256"),
                report = LogicalContentHasher.Report(
                    wholeHash = str("wholeHash"),
                    tableHashes = o.getValue("tableHashes").jsonObject
                        .mapValuesTo(LinkedHashMap()) { it.value.jsonPrimitive.content },
                ),
            )
        }

        fun fileSha256(path: Path): String {
            val md = MessageDigest.getInstance("SHA-256")
            FileChannel.open(path, StandardOpenOption.READ).use { ch ->
                val buf = ByteBuffer.allocateDirect(1 shl 22)
                while (ch.read(buf) >= 0) {
                    buf.flip()
                    md.update(buf)
                    buf.clear()
                }
            }
            return md.digest().joinToString("") { "%02x".format(it) }
        }
    }
}
