package io.github.kdroidfilter.seforimlibrary.common.patch

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import io.github.kdroidfilter.seforimlibrary.common.db.BookContentHash
import io.github.kdroidfilter.seforimlibrary.common.db.BookLeadsShelf
import io.github.kdroidfilter.seforimlibrary.common.db.BookUnlisted
import io.github.kdroidfilter.seforimlibrary.common.db.LineContentCompression
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.nio.file.Files
import java.nio.file.Paths
import java.sql.Connection
import java.sql.DriverManager

/**
 * Stamps `schema_meta.db_version` (and `schema_meta.db_schema_version`) into
 * a freshly-built `seforim.db` so the delta-update client can read its
 * current version off the live DB.
 *
 * Required system properties (forwarded via Gradle `-P` flags):
 *
 *   - `dbPath`         absolute path to the seforim.db to stamp
 *   - `dbVersion`      integer release version (matches release_meta.json
 *                      `latestVersion` and `deltas[].toVersion`)
 *   - `dbSchemaVersion` integer SQLDelight schema version (optional, defaults
 *                      to [CURRENT_DB_SCHEMA_VERSION]); matches the
 *                      manifest's `toSchemaVersion`
 *
 * Idempotent: re-running with the same values is a no-op
 * (`INSERT OR REPLACE`).
 */
fun main() {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("StampSchemaVersionCli")

    val dbPath = System.getProperty("dbPath") ?: error("-PdbPath= missing")
    val dbVersion = System.getProperty("dbVersion")?.toIntOrNull()
        ?: error("-PdbVersion= missing or not an integer")
    val dbSchemaVersion = System.getProperty("dbSchemaVersion")?.toIntOrNull()
        ?: CURRENT_DB_SCHEMA_VERSION

    val path = Paths.get(dbPath)
    require(Files.isRegularFile(path)) { "Database file not found: $dbPath" }

    DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
        stampSchemaVersion(conn, dbVersion, dbSchemaVersion)
    }
    logger.i {
        "Stamped $dbPath: db_version=$dbVersion, db_schema_version=$dbSchemaVersion"
    }
}

/** The working DB has no fixed-page tables. Create them only when it becomes a schema-8 release. */
internal fun createFixedPageSchema(conn: Connection) {
    val resource = checkNotNull(PatchTable::class.java.getResource("/fixed-page-schema.json"))
    val schema = Json.parseToJsonElement(resource.readText()).jsonObject
    conn.createStatement().use { st ->
        for (table in schema.getValue("tables").jsonArray) {
            st.execute(table.jsonObject.getValue("ddl").jsonPrimitive.content)
        }
        for (index in schema.getValue("indexes").jsonArray) {
            st.execute(index.jsonPrimitive.content)
        }
    }
}

/** Writes release/schema metadata only after the DB satisfies that schema's table contract. */
internal fun stampSchemaVersion(conn: Connection, dbVersion: Int, dbSchemaVersion: Int) {
    require(dbVersion >= 1) { "dbVersion=$dbVersion must be positive" }
    require(dbSchemaVersion in 1..CURRENT_DB_SCHEMA_VERSION) {
        "dbSchemaVersion=$dbSchemaVersion is outside the supported range 1..$CURRENT_DB_SCHEMA_VERSION"
    }
    check(conn.autoCommit) { "stampSchemaVersion requires an unowned JDBC connection" }

    if (dbSchemaVersion < 8) {
        val hasEditionTables = conn.createStatement().use { st ->
            st.executeQuery(
                "SELECT 1 FROM sqlite_master WHERE type='table' " +
                    "AND name IN ('fixed_page_edition','fixed_page_dependency','fixed_page_source_book','fixed_page_page') LIMIT 1",
            ).use { it.next() }
        }
        require(!hasEditionTables) { "Cannot stamp a database containing fixed-page tables as schema $dbSchemaVersion" }
    }

    val requiredTables = when (dbSchemaVersion) {
        4, 5 -> setOf("line_ref", "line_dh")
        6 -> setOf("line_ref", "line_dh", "line_content", "version_line")
        7, 8 -> setOf("line_ref", "line_dh", "line_content", "version_line") + SCHEMA_7_TABLES
        else -> emptySet()
    }
    val existingTables = if (requiredTables.isEmpty()) {
        emptySet()
    } else {
        conn.prepareStatement(
            "SELECT name FROM sqlite_master WHERE type='table' " +
                "AND name IN (${requiredTables.joinToString { "?" }})",
        ).use { ps ->
            requiredTables.forEachIndexed { index, table -> ps.setString(index + 1, table) }
            ps.executeQuery().use { rs -> buildSet { while (rs.next()) add(rs.getString(1)) } }
        }
    }
    val missingTables = requiredTables - existingTables
    require(missingTables.isEmpty()) {
        "Cannot stamp DB as schema $dbSchemaVersion; missing required tables: " +
            missingTables.sorted().joinToString()
    }

    if (dbSchemaVersion >= 5) {
        val dhDisplay = PatchDbSchema.readTableInfo(conn, "main", "line_dh")
            .find { it.name == "dhDisplay" }
        require(
            dhDisplay != null &&
                dhDisplay.type.equals("TEXT", ignoreCase = true) &&
                dhDisplay.notNull,
        ) {
            "Cannot stamp DB as schema $dbSchemaVersion; " +
                "line_dh.dhDisplay must exist as TEXT NOT NULL"
        }
    }

    if (dbSchemaVersion >= LINE_CONTENT_SPLIT_SCHEMA_VERSION) {
        require(PatchDbSchema.readTableInfo(conn, "main", "line").none { it.name == "content" }) {
            "Cannot stamp DB as schema $dbSchemaVersion; line.content must be split into line_content"
        }
        val versionContent = PatchDbSchema.readTableInfo(conn, "main", "version_line").find { it.name == "content" }
        require(versionContent != null && !versionContent.notNull) {
            "Cannot stamp DB as schema $dbSchemaVersion; version_line.content must be nullable"
        }
        // Compression is optional within schema 6, but a compressed DB has no plain row left.
        if (LineContentCompression.isCompressed(conn)) validateCompressed(conn)
    }

    if (dbSchemaVersion >= 7) {
        require(BookContentHash.hasColumn(conn)) {
            "Cannot stamp DB as schema $dbSchemaVersion; book.contentHash must exist as INTEGER NOT NULL DEFAULT 0"
        }
    }

    if (dbSchemaVersion >= 8) {
        for (column in listOf(BookLeadsShelf, BookUnlisted)) {
            require(column.hasColumn(conn)) {
                "Cannot stamp DB as schema $dbSchemaVersion; book.${column.column} must exist as INTEGER NOT NULL DEFAULT 0"
            }
        }
    }

    conn.autoCommit = false
    try {
        if (dbSchemaVersion == 8) createFixedPageSchema(conn)
        // An older schema's frozen contract has neither column (SCHEMA_8_COLUMNS).
        if (dbSchemaVersion < 8) {
            BookLeadsShelf.dropColumn(conn)
            BookUnlisted.dropColumn(conn)
        }
        // The stamp follows every line and line_note writer, so the hashes are computed here.
        if (dbSchemaVersion >= 7) BookContentHash.updateAll(conn)
        conn.prepareStatement(
            "INSERT OR REPLACE INTO schema_meta(key, value) VALUES (?, ?)",
        ).use { ps ->
            ps.setString(1, "db_version"); ps.setString(2, dbVersion.toString()); ps.executeUpdate()
            ps.setString(1, "db_schema_version"); ps.setString(2, dbSchemaVersion.toString()); ps.executeUpdate()
        }
        conn.commit()
    } catch (failure: Throwable) {
        runCatching { conn.rollback() }.exceptionOrNull()?.let(failure::addSuppressed)
        throw failure
    } finally {
        conn.autoCommit = true
    }
}
