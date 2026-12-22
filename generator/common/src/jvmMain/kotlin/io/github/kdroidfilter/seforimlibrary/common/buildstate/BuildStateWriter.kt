package io.github.kdroidfilter.seforimlibrary.common.buildstate

import co.touchlab.kermit.Logger
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement

/** VACUUM when more than one page in this many is free. */
private const val MIN_FREE_SHARE = 100

/**
 * Persists an in-RAM [BuildStateSnapshot] to disk.
 *
 * The write is done atomically: we write to `<target>.tmp` and rename at the
 * very end so a crash mid-write never leaves a partial file in place.
 */
class BuildStateWriter(private val logger: Logger = Logger.withTag("BuildStateWriter")) {

    fun write(snapshot: BuildStateSnapshot, target: Path) {
        val startedAtNanos = System.nanoTime()
        Files.createDirectories(target.toAbsolutePath().parent)
        val tmp = target.resolveSibling("${target.fileName}.tmp")
        if (Files.exists(tmp)) Files.delete(tmp)

        Class.forName("org.sqlite.JDBC")
        DriverManager.getConnection("jdbc:sqlite:${tmp.toAbsolutePath()}").use { conn ->
            conn.autoCommit = false
            applyDdl(conn)
            writeAll(conn, snapshot)
            conn.commit()
            // Compact the file so the published artifact is small.
            conn.autoCommit = true
            conn.createStatement().use { it.execute("VACUUM") }
        }

        Files.move(
            tmp,
            target,
            java.nio.file.StandardCopyOption.REPLACE_EXISTING,
            java.nio.file.StandardCopyOption.ATOMIC_MOVE,
        )
        logWritten(target, startedAtNanos, snapshot.books.size, snapshot.lines.size, snapshot.tocEntries.size, snapshot.links.size)
    }

    /**
     * Writes the same tables [write] would, by applying [delta] to a copy of [base]
     * instead of re-inserting every key. Returns false, writing nothing, when the
     * copy is not byte-identical to the file [base] was read from.
     */
    fun writeDelta(base: BuildStateBase, delta: BuildStateDelta, target: Path): Boolean {
        val startedAtNanos = System.nanoTime()
        Files.createDirectories(target.toAbsolutePath().parent)
        val tmp = target.resolveSibling("${target.fileName}.tmp")
        Files.deleteIfExists(tmp)
        // A journal left by a crashed earlier attempt would be replayed into the fresh copy.
        for (suffix in listOf("-journal", "-wal", "-shm")) Files.deleteIfExists(tmp.resolveSibling("${tmp.fileName}$suffix"))
        // A new file, not Files.copy(path, path): that keeps the base's mode, and the runner's input cache seeds it read-only.
        Files.newOutputStream(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE).use { Files.copy(base.path, it) }
        if (!base.matches(tmp)) {
            Files.delete(tmp)
            logger.w { "build_state at ${base.path} changed since it was loaded; no delta written" }
            return false
        }

        val counts: List<Int>
        Class.forName("org.sqlite.JDBC")
        DriverManager.getConnection("jdbc:sqlite:${tmp.toAbsolutePath()}").use { conn ->
            conn.autoCommit = false
            conn.createStatement().use { st ->
                st.executeUpdate("DELETE FROM meta")
                st.executeUpdate("DELETE FROM id_counters")
            }
            writeMeta(conn, delta.schemaVersion, delta.meta)
            writeCounters(conn, delta.counters)
            val changed = LinkedHashMap<String, Int>()
            for ((table, family) in delta.lookups) {
                val kind = checkNotNull(table.lookupKind)
                changed[kind] = applyFamily(
                    conn, family,
                    clear = { c -> deleteWhere(c, "DELETE FROM id_lookup WHERE kind = ?") { it.setString(1, kind) } },
                    writeFull = { c, m -> writeLookups(c, mapOf(table to m)) },
                    deleteSql = "DELETE FROM id_lookup WHERE kind = ? AND natural_key = ?",
                    insertSql = "INSERT INTO id_lookup(kind, natural_key, id) VALUES (?, ?, ?)",
                ) { ps, key -> ps.setString(1, kind); ps.setString(2, key); 3 }
            }
            changed["book"] = applyFamily(
                conn, delta.books, "id_book", ::writeBooks,
                "DELETE FROM id_book WHERE source_name = ? AND canonical_he_title = ?",
                "INSERT INTO id_book(source_name, canonical_he_title, id) VALUES (?, ?, ?)",
            ) { ps, key -> ps.setString(1, key.sourceName); ps.setString(2, key.canonicalHeTitle); 3 }
            changed["line"] = applyFamily(
                conn, delta.lines, "id_line", ::writeLines,
                "DELETE FROM id_line WHERE book_id = ? AND content_hash = ? AND occurrence_idx = ?",
                "INSERT INTO id_line(book_id, content_hash, occurrence_idx, id) VALUES (?, ?, ?, ?)",
            ) { ps, key -> ps.setLong(1, key.bookId); ps.setBytes(2, key.contentHash); ps.setInt(3, key.occurrenceIdx); 4 }
            changed["tocEntry"] = applyFamily(
                conn, delta.tocEntries, "id_toc_entry", ::writeTocEntries,
                "DELETE FROM id_toc_entry WHERE book_id = ? AND ancestor_path = ?",
                "INSERT INTO id_toc_entry(book_id, ancestor_path, id) VALUES (?, ?, ?)",
            ) { ps, key -> ps.setLong(1, key.bookId); ps.setString(2, key.ancestorPath); 3 }
            changed["alt_toc_structure"] = applyFamily(
                conn, delta.altTocStructures, "id_alt_toc_structure", ::writeAltTocStructures,
                "DELETE FROM id_alt_toc_structure WHERE book_id = ? AND key = ?",
                "INSERT INTO id_alt_toc_structure(book_id, key, id) VALUES (?, ?, ?)",
            ) { ps, key -> ps.setLong(1, key.bookId); ps.setString(2, key.key); 3 }
            changed["alt_toc_entry"] = applyFamily(
                conn, delta.altTocEntries, "id_alt_toc_entry", ::writeAltTocEntries,
                "DELETE FROM id_alt_toc_entry WHERE structure_id = ? AND ancestor_path = ?",
                "INSERT INTO id_alt_toc_entry(structure_id, ancestor_path, id) VALUES (?, ?, ?)",
            ) { ps, key -> ps.setLong(1, key.structureId); ps.setString(2, key.ancestorPath); 3 }
            changed["link"] = applyFamily(
                conn, delta.links, "id_link", ::writeLinks,
                "DELETE FROM id_link WHERE src_line_id = ? AND tgt_line_id = ? AND connection_type_id = ?",
                "INSERT INTO id_link(src_line_id, tgt_line_id, connection_type_id, id) VALUES (?, ?, ?, ?)",
            ) { ps, key -> ps.setLong(1, key.srcLineId); ps.setLong(2, key.tgtLineId); ps.setLong(3, key.connectionTypeId); 4 }
            delta.bookAliases?.let { aliases ->
                conn.createStatement().use { it.executeUpdate("DELETE FROM book_aliases") }
                writeAliases(conn, aliases)
                changed["book_aliases"] = aliases.size
            }
            delta.sourceHashes?.let { hashes ->
                conn.createStatement().use { it.executeUpdate("DELETE FROM book_source_hashes") }
                writeSourceHashes(conn, hashes)
                changed["book_source_hashes"] = hashes.size
            }
            if (!base.compositeLoaded) pruneUnloadedOrphans(conn)
            counts = listOf(
                delta.bookCount,
                delta.lineCount ?: countRows(conn, "id_line"),
                delta.tocEntryCount ?: countRows(conn, "id_toc_entry"),
                delta.linkCount ?: countRows(conn, "id_link"),
            )
            conn.commit()
            conn.autoCommit = true
            // A full write ends VACUUMed; only deletes can leave free pages behind here, and a
            // few of them are not worth rewriting the whole file.
            val freePages = pragma(conn, "freelist_count")
            val compact = freePages * MIN_FREE_SHARE > pragma(conn, "page_count")
            if (compact) conn.createStatement().use { it.execute("VACUUM") }
            logger.i {
                "build_state delta over ${base.path.fileName}: " +
                    changed.filterValues { it > 0 }.entries.joinToString { "${it.key}=${it.value}" }
                        .ifEmpty { "no id rows changed" } +
                    (if (compact) "; vacuumed $freePages free pages" else "")
            }
        }

        Files.move(
            tmp,
            target,
            java.nio.file.StandardCopyOption.REPLACE_EXISTING,
            java.nio.file.StandardCopyOption.ATOMIC_MOVE,
        )
        logWritten(target, startedAtNanos, counts[0], counts[1], counts[2], counts[3])
        return true
    }

    /** Rows changed: a whole-table [FamilyDelta.full], else delete every touched key and re-insert the live ones. */
    private fun <K> applyFamily(
        conn: Connection,
        family: FamilyDelta<K>,
        table: String,
        writeFull: (Connection, Map<K, Long>) -> Unit,
        deleteSql: String,
        insertSql: String,
        bindKey: (PreparedStatement, K) -> Int,
    ): Int = applyFamily(
        conn, family, { c -> c.createStatement().use { it.executeUpdate("DELETE FROM $table") } },
        writeFull, deleteSql, insertSql, bindKey,
    )

    private fun <K> applyFamily(
        conn: Connection,
        family: FamilyDelta<K>,
        clear: (Connection) -> Unit,
        writeFull: (Connection, Map<K, Long>) -> Unit,
        deleteSql: String,
        insertSql: String,
        bindKey: (PreparedStatement, K) -> Int,
    ): Int {
        family.full?.let { full ->
            clear(conn)
            writeFull(conn, full)
            return full.size
        }
        if (family.touched.isEmpty()) return 0
        conn.prepareStatement(deleteSql).use { ps ->
            var batched = 0
            for (key in family.touched.keys) {
                bindKey(ps, key)
                ps.addBatch()
                if (++batched % 10_000 == 0) ps.executeBatch()
            }
            ps.executeBatch()
        }
        conn.prepareStatement(insertSql).use { ps ->
            var batched = 0
            for ((key, id) in family.touched) {
                if (id == null) continue
                ps.setLong(bindKey(ps, key), id)
                ps.addBatch()
                if (++batched % 10_000 == 0) ps.executeBatch()
            }
            ps.executeBatch()
        }
        return family.touched.size
    }

    private fun deleteWhere(conn: Connection, sql: String, bind: (PreparedStatement) -> Unit) {
        conn.prepareStatement(sql).use { ps ->
            bind(ps)
            ps.executeUpdate()
        }
    }

    /** InMemoryIdAllocator's orphan GC, in SQL, for the families a lookups-only load left on disk. */
    private fun pruneUnloadedOrphans(conn: Connection) {
        conn.createStatement().use { st ->
            val lines = st.executeUpdate("DELETE FROM id_line WHERE book_id NOT IN (SELECT id FROM id_book)")
            val tocs = st.executeUpdate("DELETE FROM id_toc_entry WHERE book_id NOT IN (SELECT id FROM id_book)")
            val structures =
                st.executeUpdate("DELETE FROM id_alt_toc_structure WHERE book_id NOT IN (SELECT id FROM id_book)")
            val entries = st.executeUpdate(
                "DELETE FROM id_alt_toc_entry WHERE structure_id NOT IN (SELECT id FROM id_alt_toc_structure)",
            )
            val links = st.executeUpdate(
                "DELETE FROM id_link WHERE src_line_id NOT IN (SELECT id FROM id_line) " +
                    "OR tgt_line_id NOT IN (SELECT id FROM id_line)",
            )
            if (lines + tocs + structures + entries + links > 0) {
                logger.i {
                    "Phase-8 GC pruned orphan entries on disk: lines=$lines, tocEntries=$tocs, " +
                        "altStructures=$structures, altEntries=$entries, links=$links"
                }
            }
        }
    }

    private fun pragma(conn: Connection, name: String): Long =
        conn.createStatement().use { st -> st.executeQuery("PRAGMA $name").use { rs -> rs.next(); rs.getLong(1) } }

    private fun countRows(conn: Connection, table: String): Int =
        conn.createStatement().use { st ->
            st.executeQuery("SELECT COUNT(*) FROM $table").use { rs -> rs.next(); rs.getInt(1) }
        }

    // The elapsed time goes BEFORE the counter list on purpose: the pipeline
    // monitor's phase splitter anchors this line on `links=<N>)` at
    // end-of-line (pipeline-monitor/generate_phases.sh, marker
    // `buildstate_write_2`), so nothing may be appended after it.
    // Five of these run per build (one per generator stage, each in its own
    // JVM, each seeding the next stage's IdAllocator) and together they were
    // 546 s / 26% of the step — a cost that was previously invisible because
    // the write reported no duration at all.
    private fun logWritten(target: Path, startedAtNanos: Long, books: Int, lines: Int, tocEntries: Int, links: Int) {
        val elapsedSeconds = elapsedSecondsSince(startedAtNanos)
        logger.i {
            "build_state.db snapshot written to $target in ${elapsedSeconds}s (" +
                "books=$books, lines=$lines, tocEntries=$tocEntries, links=$links)"
        }
    }

    /** `113.2` — one decimal, integer arithmetic so the runner's locale cannot change it. */
    private fun elapsedSecondsSince(startedAtNanos: Long): String {
        val tenths = (System.nanoTime() - startedAtNanos) / 100_000_000L
        return "${tenths / 10}.${tenths % 10}"
    }

    private fun applyDdl(conn: Connection) {
        conn.createStatement().use { st ->
            BuildStateSchema.statements.forEach { st.executeUpdate(it) }
        }
    }

    private fun writeAll(conn: Connection, snapshot: BuildStateSnapshot) {
        writeMeta(conn, snapshot.schemaVersion, snapshot.meta)
        writeCounters(conn, snapshot.counters)
        writeLookups(conn, snapshot.lookups)
        writeBooks(conn, snapshot.books)
        writeLines(conn, snapshot.lines)
        writeTocEntries(conn, snapshot.tocEntries)
        writeAltTocStructures(conn, snapshot.altTocStructures)
        writeAltTocEntries(conn, snapshot.altTocEntries)
        writeLinks(conn, snapshot.links)
        writeAliases(conn, snapshot.bookAliases)
        writeSourceHashes(conn, snapshot.sourceHashes)
    }

    private fun writeSourceHashes(conn: Connection, hashes: Map<BookKey, BookSourceHash>) {
        if (hashes.isEmpty()) return
        conn.prepareStatement(
            """
            INSERT INTO book_source_hashes(
                source_name, canonical_he_title, source_hash, last_seen_version
            ) VALUES (?, ?, ?, ?)
            """.trimIndent(),
        ).use { ps ->
            for ((key, hash) in hashes) {
                ps.setString(1, key.sourceName)
                ps.setString(2, key.canonicalHeTitle)
                ps.setBytes(3, hash.hash)
                ps.setInt(4, hash.lastSeenVersion)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    private fun writeMeta(conn: Connection, schemaVersion: Int, meta: Map<String, String>) {
        conn.prepareStatement("INSERT INTO meta(key, value) VALUES (?, ?)").use { ps ->
            ps.setString(1, "schema_version")
            ps.setString(2, schemaVersion.toString())
            ps.executeUpdate()
            for ((k, v) in meta) {
                if (k == "schema_version") continue
                ps.setString(1, k)
                ps.setString(2, v)
                ps.executeUpdate()
            }
        }
    }

    private fun writeCounters(conn: Connection, counters: Map<IdTable, Long>) {
        conn.prepareStatement(
            "INSERT INTO id_counters(table_name, next_id) VALUES (?, ?)",
        ).use { ps ->
            for ((table, next) in counters) {
                ps.setString(1, table.tableName)
                ps.setLong(2, next)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    private fun writeLookups(conn: Connection, lookups: Map<IdTable, Map<String, Long>>) {
        conn.prepareStatement(
            "INSERT INTO id_lookup(kind, natural_key, id) VALUES (?, ?, ?)",
        ).use { ps ->
            for ((table, map) in lookups) {
                val kind = table.lookupKind ?: continue
                for ((key, id) in map) {
                    ps.setString(1, kind)
                    ps.setString(2, key)
                    ps.setLong(3, id)
                    ps.addBatch()
                }
            }
            ps.executeBatch()
        }
    }

    private fun writeBooks(conn: Connection, books: Map<BookKey, Long>) {
        conn.prepareStatement(
            "INSERT INTO id_book(source_name, canonical_he_title, id) VALUES (?, ?, ?)",
        ).use { ps ->
            for ((key, id) in books) {
                ps.setString(1, key.sourceName)
                ps.setString(2, key.canonicalHeTitle)
                ps.setLong(3, id)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    private fun writeLines(conn: Connection, lines: Map<LineKey, Long>) {
        conn.prepareStatement(
            "INSERT INTO id_line(book_id, content_hash, occurrence_idx, id) VALUES (?, ?, ?, ?)",
        ).use { ps ->
            var batched = 0
            for ((key, id) in lines) {
                ps.setLong(1, key.bookId)
                ps.setBytes(2, key.contentHash)
                ps.setInt(3, key.occurrenceIdx)
                ps.setLong(4, id)
                ps.addBatch()
                if (++batched % 10_000 == 0) ps.executeBatch()
            }
            ps.executeBatch()
        }
    }

    private fun writeTocEntries(conn: Connection, entries: Map<TocEntryKey, Long>) {
        conn.prepareStatement(
            "INSERT INTO id_toc_entry(book_id, ancestor_path, id) VALUES (?, ?, ?)",
        ).use { ps ->
            for ((key, id) in entries) {
                ps.setLong(1, key.bookId)
                ps.setString(2, key.ancestorPath)
                ps.setLong(3, id)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    private fun writeAltTocStructures(conn: Connection, m: Map<AltTocStructureKey, Long>) {
        conn.prepareStatement(
            "INSERT INTO id_alt_toc_structure(book_id, key, id) VALUES (?, ?, ?)",
        ).use { ps ->
            for ((key, id) in m) {
                ps.setLong(1, key.bookId)
                ps.setString(2, key.key)
                ps.setLong(3, id)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    private fun writeAltTocEntries(conn: Connection, m: Map<AltTocEntryKey, Long>) {
        conn.prepareStatement(
            "INSERT INTO id_alt_toc_entry(structure_id, ancestor_path, id) VALUES (?, ?, ?)",
        ).use { ps ->
            for ((key, id) in m) {
                ps.setLong(1, key.structureId)
                ps.setString(2, key.ancestorPath)
                ps.setLong(3, id)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    private fun writeLinks(conn: Connection, links: Map<LinkKey, Long>) {
        conn.prepareStatement(
            "INSERT INTO id_link(src_line_id, tgt_line_id, connection_type_id, id) VALUES (?, ?, ?, ?)",
        ).use { ps ->
            var batched = 0
            for ((key, id) in links) {
                ps.setLong(1, key.srcLineId)
                ps.setLong(2, key.tgtLineId)
                ps.setLong(3, key.connectionTypeId)
                ps.setLong(4, id)
                ps.addBatch()
                if (++batched % 10_000 == 0) ps.executeBatch()
            }
            ps.executeBatch()
        }
    }

    private fun writeAliases(conn: Connection, aliases: List<BookAlias>) {
        if (aliases.isEmpty()) return
        conn.prepareStatement(
            """
            INSERT INTO book_aliases(
                old_source_name, old_canonical_he_title,
                new_source_name, new_canonical_he_title,
                detected_at_version
            ) VALUES (?, ?, ?, ?, ?)
            """.trimIndent(),
        ).use { ps ->
            for (a in aliases) {
                ps.setString(1, a.oldKey.sourceName)
                ps.setString(2, a.oldKey.canonicalHeTitle)
                ps.setString(3, a.newKey.sourceName)
                ps.setString(4, a.newKey.canonicalHeTitle)
                ps.setInt(5, a.detectedAtVersion)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }
}
