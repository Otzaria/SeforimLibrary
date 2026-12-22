package io.github.kdroidfilter.seforimlibrary.common.buildstate

import co.touchlab.kermit.Logger
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.util.concurrent.CompletableFuture

/**
 * Reads a `build_state.db` artifact from disk into a [BuildStateSnapshot] held in RAM.
 *
 * If the file does not exist, returns [BuildStateSnapshot.empty] — this is the
 * normal case for the first build that adopts stable ids.
 */
class BuildStateReader(private val logger: Logger = Logger.withTag("BuildStateReader")) {

    internal companion object {
        /** The families [readForDelta] can leave on disk, and their tables. */
        val COMPOSITE_STORAGE: Map<IdTable, String> = mapOf(
            IdTable.LINE to "id_line",
            IdTable.TOC_ENTRY to "id_toc_entry",
            IdTable.ALT_TOC_STRUCTURE to "id_alt_toc_structure",
            IdTable.ALT_TOC_ENTRY to "id_alt_toc_entry",
            IdTable.LINK to "id_link",
        )
    }

    fun read(path: Path): BuildStateSnapshot {
        if (!Files.exists(path)) {
            logger.i { "No previous build_state at $path — starting with empty snapshot." }
            return BuildStateSnapshot.empty()
        }
        Class.forName("org.sqlite.JDBC")
        DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
            conn.autoCommit = false
            try {
                return readFrom(conn)
            } finally {
                conn.rollback()
            }
        }
    }

    /** A snapshot plus the [BuildStateBase] a delta write may start from (null when it may not). */
    class Loaded(val snapshot: BuildStateSnapshot, val base: BuildStateBase?)

    /**
     * [read] inside one read transaction that also digests the file, so the snapshot
     * and [Loaded.base] describe the same bytes. With [loadComposite] false the
     * line/toc/alt-toc/link maps stay on disk, and an unfit file yields nothing.
     */
    fun readForDelta(path: Path, loadComposite: Boolean = true): Loaded {
        if (!Files.exists(path)) {
            logger.i { "No previous build_state at $path — starting with empty snapshot." }
            return Loaded(BuildStateSnapshot.empty(), null)
        }
        Class.forName("org.sqlite.JDBC")
        DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
            // The SHARED lock of this transaction keeps every SQLite writer out while we digest and read.
            conn.autoCommit = false
            try {
                val unfit = baseUnfitReason(conn)
                if (unfit != null) {
                    logger.i { "build_state at $path cannot take a delta ($unfit); it will be rewritten whole" }
                    if (!loadComposite) return Loaded(BuildStateSnapshot.empty(), null)
                    return Loaded(readFrom(conn), null)
                }
                val size = Files.size(path)
                val sha256 = CompletableFuture.supplyAsync { BuildStateBase.sha256Of(path) }
                try {
                    val snapshot = readFrom(conn, path, loadComposite)
                    val unloadedMaxIds = if (loadComposite) null else COMPOSITE_STORAGE.mapValues { maxId(conn, it.value) }
                    return Loaded(snapshot, BuildStateBase(path.toAbsolutePath(), size, sha256.join(), unloadedMaxIds))
                } finally {
                    // Keep the read lock until hashing has stopped, including on a failed table read.
                    sha256.handle { _, _ -> Unit }.join()
                }
            } finally {
                conn.rollback()
            }
        }
    }

    /** Why rewriting [conn]'s rows whole would not give back the same tables, or null if it would. */
    private fun baseUnfitReason(conn: Connection): String? {
        // A PRAGMA alone need not establish a WAL read snapshot. Read the schema first.
        val schema = schemaOf(conn)
        val journalMode = conn.createStatement().use { st ->
            st.executeQuery("PRAGMA journal_mode").use { rs -> rs.next(); rs.getString(1) }
        }
        if (journalMode.equals("wal", ignoreCase = true)) return "WAL journal"
        if (schema != expectedSchema()) return "schema differs from BuildStateSchema"
        val kinds = IdTable.values().mapNotNull { it.lookupKind }
        if (countNotIn(conn, "id_lookup", "kind", kinds) > 0) return "unknown id_lookup kinds"
        if (countNotIn(conn, "id_counters", "table_name", IdTable.values().map { it.tableName }) > 0) {
            return "unknown id_counters rows"
        }
        return null
    }

    private fun countNotIn(conn: Connection, table: String, column: String, values: List<String>): Long =
        conn.prepareStatement(
            "SELECT COUNT(*) FROM $table WHERE $column NOT IN (${values.joinToString { "?" }})",
        ).use { ps ->
            values.forEachIndexed { i, v -> ps.setString(i + 1, v) }
            ps.executeQuery().use { rs -> rs.next(); rs.getLong(1) }
        }

    private fun maxId(conn: Connection, table: String): Long =
        conn.createStatement().use { st ->
            st.executeQuery("SELECT COALESCE(MAX(id), 0) FROM $table").use { rs -> rs.next(); rs.getLong(1) }
        }

    private fun schemaOf(conn: Connection): Set<List<String?>> =
        conn.createStatement().use { st ->
            st.executeQuery("SELECT type, name, tbl_name, sql FROM sqlite_master").use { rs ->
                buildSet { while (rs.next()) add(listOf(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4))) }
            }
        }

    private fun expectedSchema(): Set<List<String?>> =
        DriverManager.getConnection("jdbc:sqlite::memory:").use { conn ->
            conn.createStatement().use { st -> BuildStateSchema.statements.forEach { st.executeUpdate(it) } }
            schemaOf(conn)
        }

    /** Parallel reads are only safe for a verified rollback-journal base held by [conn]'s read lock.
     * Other inputs, including WAL databases, must be read on the original transaction's snapshot.
     */
    private fun readFrom(conn: Connection, path: Path? = null, loadComposite: Boolean = true): BuildStateSnapshot {
        val rawMeta = readMeta(conn)
        val schemaVersion = rawMeta["schema_version"]?.toIntOrNull() ?: BuildStateSchema.CURRENT_VERSION
        val meta = rawMeta - "schema_version"
        check(schemaVersion <= BuildStateSchema.CURRENT_VERSION) {
            "build_state.db schema_version=$schemaVersion is newer than supported ${BuildStateSchema.CURRENT_VERSION}"
        }

        fun <K> composite(read: (Connection) -> Map<K, Long>): CompletableFuture<Map<K, Long>> =
            if (!loadComposite) CompletableFuture.completedFuture(emptyMap())
            else if (path == null) CompletableFuture.completedFuture(read(conn))
            else CompletableFuture.supplyAsync {
                DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use(read)
            }
        val linesRead = composite(::readLines)
        val tocEntriesRead = composite(::readTocEntries)
        val altStructuresRead = composite(::readAltTocStructures)
        val altEntriesRead = composite(::readAltTocEntries)
        val linksRead = composite(::readLinks)
        try {
            val counters = readCounters(conn)
            val lookups = readLookups(conn)
            val books = readBooks(conn)
            val lines = linesRead.join()
            val tocEntries = tocEntriesRead.join()
            val altStructures = altStructuresRead.join()
            val altEntries = altEntriesRead.join()
            val links = linksRead.join()
            val aliases = readBookAliases(conn)
            val sourceHashes = readSourceHashes(conn)

            logger.i {
                if (loadComposite) {
                    "Loaded build_state: ${books.size} books, ${lines.size} lines, " +
                        "${tocEntries.size} tocEntries, ${links.size} links, ${aliases.size} aliases, " +
                        "${sourceHashes.size} sourceHashes"
                } else {
                    "Loaded build_state without line/toc/alt-toc/link keys: ${books.size} books, " +
                        "${aliases.size} aliases, ${sourceHashes.size} sourceHashes"
                }
            }
            return BuildStateSnapshot(
                schemaVersion = schemaVersion,
                meta = meta,
                counters = counters,
                lookups = lookups,
                books = books,
                lines = lines,
                tocEntries = tocEntries,
                altTocStructures = altStructures,
                altTocEntries = altEntries,
                links = links,
                bookAliases = aliases,
                sourceHashes = sourceHashes,
            )
        } finally {
            // allOf waits for every reader even if one failed; do not release the main lock early.
            CompletableFuture.allOf(linesRead, tocEntriesRead, altStructuresRead, altEntriesRead, linksRead)
                .handle { _, _ -> Unit }.join()
        }
    }

    private fun readSourceHashes(conn: Connection): Map<BookKey, BookSourceHash> {
        if (!tableExists(conn, "book_source_hashes")) return emptyMap()
        val out = HashMap<BookKey, BookSourceHash>()
        conn.createStatement().use { st ->
            st.executeQuery(
                "SELECT source_name, canonical_he_title, source_hash, last_seen_version FROM book_source_hashes",
            ).use { rs ->
                while (rs.next()) {
                    out[BookKey(rs.getString(1), rs.getString(2))] =
                        BookSourceHash(rs.getBytes(3), rs.getInt(4))
                }
            }
        }
        return out
    }

    private fun readMeta(conn: Connection): Map<String, String> {
        if (!tableExists(conn, "meta")) return emptyMap()
        val out = HashMap<String, String>()
        conn.createStatement().use { st ->
            st.executeQuery("SELECT key, value FROM meta").use { rs ->
                while (rs.next()) out[rs.getString(1)] = rs.getString(2)
            }
        }
        return out
    }

    private fun readCounters(conn: Connection): Map<IdTable, Long> {
        if (!tableExists(conn, "id_counters")) return emptyMap()
        val out = HashMap<IdTable, Long>()
        conn.createStatement().use { st ->
            st.executeQuery("SELECT table_name, next_id FROM id_counters").use { rs ->
                while (rs.next()) {
                    val table = IdTable.fromTableName(rs.getString(1)) ?: continue
                    out[table] = rs.getLong(2)
                }
            }
        }
        return out
    }

    private fun readLookups(conn: Connection): Map<IdTable, Map<String, Long>> {
        if (!tableExists(conn, "id_lookup")) return emptyMap()
        val byKind = HashMap<String, HashMap<String, Long>>()
        conn.createStatement().use { st ->
            st.executeQuery("SELECT kind, natural_key, id FROM id_lookup").use { rs ->
                while (rs.next()) {
                    val kind = rs.getString(1)
                    val key = rs.getString(2)
                    val id = rs.getLong(3)
                    byKind.getOrPut(kind) { HashMap() }[key] = id
                }
            }
        }
        return IdTable.values()
            .filter { it.lookupKind != null }
            .mapNotNull { table -> byKind[table.lookupKind]?.let { table to it.toMap() } }
            .toMap()
    }

    private fun readBooks(conn: Connection): Map<BookKey, Long> {
        if (!tableExists(conn, "id_book")) return emptyMap()
        val out = HashMap<BookKey, Long>()
        conn.createStatement().use { st ->
            st.executeQuery("SELECT source_name, canonical_he_title, id FROM id_book").use { rs ->
                while (rs.next()) {
                    out[BookKey(rs.getString(1), rs.getString(2))] = rs.getLong(3)
                }
            }
        }
        return out
    }

    private fun readLines(conn: Connection): Map<LineKey, Long> {
        if (!tableExists(conn, "id_line")) return emptyMap()
        val out = HashMap<LineKey, Long>()
        conn.createStatement().use { st ->
            st.executeQuery("SELECT book_id, content_hash, occurrence_idx, id FROM id_line").use { rs ->
                while (rs.next()) {
                    out[LineKey(rs.getLong(1), rs.getBytes(2), rs.getInt(3))] = rs.getLong(4)
                }
            }
        }
        return out
    }

    private fun readTocEntries(conn: Connection): Map<TocEntryKey, Long> {
        if (!tableExists(conn, "id_toc_entry")) return emptyMap()
        val out = HashMap<TocEntryKey, Long>()
        conn.createStatement().use { st ->
            st.executeQuery("SELECT book_id, ancestor_path, id FROM id_toc_entry").use { rs ->
                while (rs.next()) {
                    out[TocEntryKey(rs.getLong(1), rs.getString(2))] = rs.getLong(3)
                }
            }
        }
        return out
    }

    private fun readAltTocStructures(conn: Connection): Map<AltTocStructureKey, Long> {
        if (!tableExists(conn, "id_alt_toc_structure")) return emptyMap()
        val out = HashMap<AltTocStructureKey, Long>()
        conn.createStatement().use { st ->
            st.executeQuery("SELECT book_id, key, id FROM id_alt_toc_structure").use { rs ->
                while (rs.next()) {
                    out[AltTocStructureKey(rs.getLong(1), rs.getString(2))] = rs.getLong(3)
                }
            }
        }
        return out
    }

    private fun readAltTocEntries(conn: Connection): Map<AltTocEntryKey, Long> {
        if (!tableExists(conn, "id_alt_toc_entry")) return emptyMap()
        val out = HashMap<AltTocEntryKey, Long>()
        conn.createStatement().use { st ->
            st.executeQuery("SELECT structure_id, ancestor_path, id FROM id_alt_toc_entry").use { rs ->
                while (rs.next()) {
                    out[AltTocEntryKey(rs.getLong(1), rs.getString(2))] = rs.getLong(3)
                }
            }
        }
        return out
    }

    private fun readLinks(conn: Connection): Map<LinkKey, Long> {
        if (!tableExists(conn, "id_link")) return emptyMap()
        val out = HashMap<LinkKey, Long>()
        conn.createStatement().use { st ->
            st.executeQuery(
                "SELECT src_line_id, tgt_line_id, connection_type_id, id FROM id_link",
            ).use { rs ->
                while (rs.next()) {
                    out[LinkKey(rs.getLong(1), rs.getLong(2), rs.getLong(3))] = rs.getLong(4)
                }
            }
        }
        return out
    }

    private fun readBookAliases(conn: Connection): List<BookAlias> {
        if (!tableExists(conn, "book_aliases")) return emptyList()
        val out = ArrayList<BookAlias>()
        conn.createStatement().use { st ->
            st.executeQuery(
                """
                SELECT old_source_name, old_canonical_he_title,
                       new_source_name, new_canonical_he_title,
                       detected_at_version
                FROM book_aliases
                """.trimIndent(),
            ).use { rs ->
                while (rs.next()) {
                    out += BookAlias(
                        oldKey = BookKey(rs.getString(1), rs.getString(2)),
                        newKey = BookKey(rs.getString(3), rs.getString(4)),
                        detectedAtVersion = rs.getInt(5),
                    )
                }
            }
        }
        return out
    }

    private fun tableExists(conn: Connection, name: String): Boolean {
        conn.prepareStatement(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        ).use { ps ->
            ps.setString(1, name)
            ps.executeQuery().use { rs -> return rs.next() }
        }
    }
}
