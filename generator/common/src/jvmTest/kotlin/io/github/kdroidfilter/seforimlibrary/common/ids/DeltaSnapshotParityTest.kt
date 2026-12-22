package io.github.kdroidfilter.seforimlibrary.common.ids

import co.touchlab.kermit.LogWriter
import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import co.touchlab.kermit.StaticConfig
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BookKey
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BookSourceHash
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateReader
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateWriter
import io.github.kdroidfilter.seforimlibrary.common.buildstate.IdTable
import io.github.kdroidfilter.seforimlibrary.common.buildstate.LineKey
import io.github.kdroidfilter.seforimlibrary.common.buildstate.LinkKey
import io.github.kdroidfilter.seforimlibrary.common.buildstate.TocEntryKey
import org.junit.Assume.assumeTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermission
import java.nio.file.attribute.PosixFilePermissions
import java.sql.DriverManager
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * #183 T05: snapshotTo over a loaded build_state writes only what changed, and the
 * result must hold exactly the tables the full rewrite of the same allocator holds.
 */
class DeltaSnapshotParityTest {

    @JvmField @Rule
    val tmp = TemporaryFolder()

    private class Capture : LogWriter() {
        val lines = mutableListOf<String>()
        override fun log(severity: Severity, message: String, tag: String, throwable: Throwable?) {
            synchronized(lines) { lines += message }
        }
    }

    private val meta = mapOf("generator" to "test", "generated_at" to "2026-12-03T00:00:00Z")

    private fun hash(text: String): ByteArray = IdAllocatorBindings.lineNaturalKeyHash(text)

    private fun sourceHash(seed: Int) = BookSourceHash(ByteArray(32) { seed.toByte() }, seed)

    /** Three books with lines, tocs, an alt toc and links, one alias and source hashes. */
    private fun base(): Path {
        val path = tmp.newFolder().toPath().resolve("seforim.db.buildstate")
        val a = InMemoryIdAllocator.load(null)
        a.sourceId("Sefaria")
        a.authorId("author")
        a.categoryId("c1")
        a.categoryId("c2")
        a.tocTextId("t1")
        ConnectionTypeSeed.forEach { a.connectionTypeId(it) }
        val lineIds = HashMap<String, Long>()
        for (title in listOf("A", "B", "C")) {
            val source = if (title == "C") "Otzaria" else "Sefaria"
            val book = a.bookId(source, title)
            repeat(3) { i -> lineIds["$title$i"] = a.lineId(book, hash("$title line $i"), 0) }
            a.tocEntryId(book, "1")
            a.tocEntryId(book, "1/2")
            a.altTocEntryId(a.altTocStructureId(book, "Seifim"), "1")
            a.recordSourceHash(BookKey(source, title), sourceHash(title[0].code))
        }
        val commentary = a.connectionTypeId("COMMENTARY")
        a.linkId(lineIds.getValue("A0"), lineIds.getValue("B0"), commentary)
        a.linkId(lineIds.getValue("B1"), lineIds.getValue("C1"), commentary)
        a.linkId(lineIds.getValue("C2"), lineIds.getValue("A2"), commentary)
        a.bookId("Sefaria", "Old")
        a.registerBookAlias(BookKey("Sefaria", "Old"), BookKey("Sefaria", "Renamed"), 1)
        a.snapshotTo(path, mapOf("generator" to "seed"))
        return path
    }

    private fun copyOf(path: Path): Path {
        val copy = tmp.newFolder().toPath().resolve(path.fileName)
        Files.copy(path, copy)
        return copy
    }

    /** Every table and schema row, values typed and sorted, so two files compare by content. */
    private fun dump(path: Path): Map<String, List<String>> =
        DriverManager.getConnection("jdbc:sqlite:$path").use { conn ->
            val out = sortedMapOf<String, List<String>>()
            val tables = conn.createStatement().use { st ->
                st.executeQuery("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").use { rs ->
                    buildList { while (rs.next()) add(rs.getString(1)) }
                }
            }
            out["sqlite_master"] = conn.createStatement().use { st ->
                st.executeQuery("SELECT type, name, tbl_name, sql FROM sqlite_master").use { rs ->
                    buildList { while (rs.next()) add((1..4).joinToString("|") { rs.getString(it) ?: "null" }) }
                }
            }.sorted()
            for (table in tables) {
                out[table] = conn.createStatement().use { st ->
                    st.executeQuery("SELECT * FROM $table").use { rs ->
                        val n = rs.metaData.columnCount
                        buildList {
                            while (rs.next()) {
                                add((1..n).joinToString("|") { i ->
                                    when (val v = rs.getObject(i)) {
                                        is ByteArray -> "blob:" + v.joinToString("") { "%02x".format(it) }
                                        null -> "null"
                                        else -> "${v.javaClass.simpleName}:$v"
                                    }
                                })
                            }
                        }
                    }
                }.sorted()
            }
            out
        }

    private class Run(val path: Path, val log: List<String>)

    /** Applies [mutate] through the delta path and through the reference full rewrite; both files must match. */
    private fun assertParity(base: Path, mutate: (InMemoryIdAllocator) -> Unit): Run {
        val deltaPath = copyOf(base)
        val fullPath = copyOf(base)
        val capture = Capture()
        val logger = Logger(StaticConfig(Severity.Verbose, listOf(capture)), "test")

        val delta = InMemoryIdAllocator.load(deltaPath, logger)
        mutate(delta)
        delta.snapshotTo(deltaPath, meta)

        val full = InMemoryIdAllocator.fromSnapshot(BuildStateReader().read(fullPath))
        mutate(full)
        full.snapshotTo(fullPath, meta)

        assertEquals(dump(fullPath), dump(deltaPath))
        assertTrue(capture.lines.any { it.startsWith("build_state delta over ") }, "delta path not taken: ${capture.lines}")
        return Run(deltaPath, capture.lines)
    }

    private fun deltaLine(run: Run) = run.log.single { it.startsWith("build_state delta over ") }

    private fun rows(path: Path, sql: String): List<String> =
        DriverManager.getConnection("jdbc:sqlite:$path").use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery(sql).use { rs ->
                    val n = rs.metaData.columnCount
                    buildList { while (rs.next()) add((1..n).joinToString("|") { rs.getObject(it).toString() }) }
                }
            }
        }

    @Test
    fun `a stage that changes nothing rewrites only meta and counters`() {
        val base = base()
        val rowidsBefore = rows(base, "SELECT rowid, book_id, occurrence_idx, id FROM id_line ORDER BY rowid")
        val run = assertParity(base) { a ->
            a.sourceId("Sefaria")
            a.bookId("Sefaria", "A")
            a.connectionTypeId("COMMENTARY")
        }
        assertTrue(deltaLine(run).endsWith("no id rows changed"), deltaLine(run))
        // Untouched rows are the base's own rows, not re-inserted copies.
        assertEquals(rowidsBefore, rows(run.path, "SELECT rowid, book_id, occurrence_idx, id FROM id_line ORDER BY rowid"))
        assertEquals(meta["generated_at"], rows(run.path, "SELECT value FROM meta WHERE key = 'generated_at'").single())
    }

    @Test
    fun `fresh lookup ids and a category reallocation`() {
        val run = assertParity(base()) { a ->
            a.pubPlaceId("Vilna")
            a.pubDateId("1880")
            a.reallocateCategoryId("c1")
            a.pointCategoryKey("c2", 77)
        }
        assertEquals("build_state delta over seforim.db.buildstate: pub_place=1, pub_date=1, category=2", deltaLine(run))
    }

    @Test
    fun `a new book with lines, tocs, alt toc and links`() {
        val run = assertParity(base()) { a ->
            val book = a.bookId("Sefaria", "D")
            val l0 = a.lineId(book, hash("D line 0"), 0)
            val l1 = a.lineId(book, hash("D line 0"), 1)
            a.tocEntryId(book, "1")
            a.altTocEntryId(a.altTocStructureId(book, "Seifim"), "1")
            a.linkId(l0, l1, a.connectionTypeId("COMMENTARY"))
            a.recordSourceHash(BookKey("Sefaria", "D"), sourceHash(9))
        }
        assertEquals(
            "build_state delta over seforim.db.buildstate: book=1, line=2, tocEntry=1, " +
                "alt_toc_structure=1, alt_toc_entry=1, link=1, book_source_hashes=4",
            deltaLine(run),
        )
    }

    @Test
    fun `one new link id among existing ones`() {
        // Havrouta's shape: links between existing lines, no lineId call (that would re-process the books).
        val run = assertParity(base()) { a -> a.linkId(6, 7, a.connectionTypeId("COMMENTARY")) }
        assertEquals("build_state delta over seforim.db.buildstate: link=1", deltaLine(run))
    }

    @Test
    fun `a rename moves the book key and rewrites the aliases`() {
        assertParity(base()) { a ->
            a.registerBookAlias(BookKey("Sefaria", "A"), BookKey("Sefaria", "A2"), 3)
            a.recordSourceHash(BookKey("Sefaria", "A2"), sourceHash(5))
        }
        assertParity(base()) { a -> a.dropBookAlias(BookKey("Sefaria", "Old")) }
    }

    @Test
    fun `a retired book is pruned with its lines, tocs, alt tocs, links and source hash`() {
        val run = assertParity(base()) { a -> a.retireBookKey(BookKey("Otzaria", "C")) }
        assertTrue(run.log.any { it.startsWith("Phase-8 GC pruned orphan entries: lines=3") }, run.log.toString())
        assertEquals(emptyList(), rows(run.path, "SELECT * FROM id_book WHERE canonical_he_title = 'C'"))
    }

    @Test
    fun `a few free pages are left alone and many are vacuumed`() {
        val path = tmp.newFolder().toPath().resolve("seforim.db.buildstate")
        val seed = InMemoryIdAllocator.load(null)
        for ((title, lines) in listOf("Large" to 30_000, "Other" to 30_000, "Small" to 400)) {
            val book = seed.bookId("Sefaria", title)
            repeat(lines) { seed.lineId(book, hash("$title $it"), 0) }
        }
        seed.snapshotTo(path)

        val small = assertParity(path) { a -> a.retireBookKey(BookKey("Sefaria", "Small")) }
        assertTrue(rows(small.path, "PRAGMA freelist_count").single().toLong() > 0, "premise: the book left free pages")
        assertTrue("vacuumed" !in deltaLine(small), deltaLine(small))

        val large = assertParity(path) { a -> a.retireBookKey(BookKey("Sefaria", "Large")) }
        assertTrue("vacuumed" in deltaLine(large), deltaLine(large))
        assertEquals("0", rows(large.path, "PRAGMA freelist_count").single())
    }

    @Test
    fun `a re-processed book drops its stale line keys and their links`() {
        assertParity(base()) { a ->
            val book = a.bookId("Sefaria", "A")
            a.lineId(book, hash("A line 0"), 0)
            a.lineId(book, hash("A line 1 edited"), 0)
            a.lineId(book, hash("A line 2"), 0)
        }
    }

    @Test
    fun `a legacy line key moves its id to the new key`() {
        val path = tmp.newFolder().toPath().resolve("seforim.db.buildstate")
        val seed = InMemoryIdAllocator.load(null)
        val book = seed.bookId("Sefaria", "A")
        seed.lineId(book, LegacyLineKey.hash("text", "A 1:1"), 0)
        seed.lineId(book, hash("other"), 0)
        seed.snapshotTo(path)
        assertParity(path) { a ->
            a.lineId(book, hash("text"), 0, LegacyLineKey(LegacyLineKey.hash("text", "A 1:1"), 0))
            a.lineId(book, hash("other"), 0, LegacyLineKey(LegacyLineKey.hash("other", null), 0))
        }
    }

    @Test
    fun `counters, source hashes and meta alone`() {
        val run = assertParity(base()) { a ->
            a.ensureCounterAtLeast(IdTable.LINK, 10_000)
            a.recordSourceHash(BookKey("Sefaria", "A"), sourceHash(42))
        }
        assertEquals("build_state delta over seforim.db.buildstate: book_source_hashes=3", deltaLine(run))
        assertEquals("10000", rows(run.path, "SELECT next_id FROM id_counters WHERE table_name = 'link'").single())
    }

    @Test
    fun `a family touched past its tracking limit is written whole`() {
        val run = assertParity(base()) { a -> repeat(70_000) { a.tocTextId("text $it") } }
        assertTrue(deltaLine(run).contains("toc_text=70001"), deltaLine(run))
    }

    @Test
    fun `a lookups-only load keeps line and link keys and prunes their orphans on disk`() {
        val path = tmp.newFolder().toPath().resolve("seforim.db.buildstate")
        val loaded = BuildStateReader().read(base())
        // Orphans an in-place stage could leave: a line of a gone book, links to gone lines.
        val orphanLine = LineKey(999, hash("orphan"), 0)
        BuildStateWriter().write(
            loaded.copy(
                lines = loaded.lines + (orphanLine to 500L),
                links = loaded.links + (LinkKey(500, 1, 1) to 900L) + (LinkKey(1, 12345, 1) to 901L),
                tocEntries = loaded.tocEntries + (TocEntryKey(999, "1") to 800L),
            ),
            path,
        )
        val deltaPath = copyOf(path)
        val fullPath = copyOf(path)
        val capture = Capture()
        val logger = Logger(StaticConfig(Severity.Verbose, listOf(capture)), "test")

        val lookups = InMemoryIdAllocator.loadForLookups(deltaPath, logger)
        lookups.pubPlaceId("Vilna")
        assertFailsWith<IllegalStateException> { lookups.lineId(1, hash("x"), 0) }
        assertFailsWith<IllegalStateException> { lookups.linkId(1, 2, 1) }
        lookups.snapshotTo(deltaPath, meta)

        val full = InMemoryIdAllocator.fromSnapshot(BuildStateReader().read(fullPath))
        full.pubPlaceId("Vilna")
        full.snapshotTo(fullPath, meta)

        assertEquals(dump(fullPath), dump(deltaPath))
        assertTrue(
            capture.lines.any { it == "Phase-8 GC pruned orphan entries on disk: lines=1, tocEntries=1, altStructures=0, altEntries=0, links=2" },
            capture.lines.toString(),
        )
        assertTrue(capture.lines.any { it.endsWith("(books=4, lines=9, tocEntries=6, links=3)") }, capture.lines.toString())
        // Counters stay ahead of the ids the lookups-only load never read.
        assertEquals("902", rows(deltaPath, "SELECT next_id FROM id_counters WHERE table_name = 'link'").single())
    }

    @Test
    fun `a base changed after load is rewritten whole, or refused when its keys were not loaded`() {
        val base = base()
        val deltaPath = copyOf(base)
        val fullPath = copyOf(base)
        val a = InMemoryIdAllocator.load(deltaPath)
        a.pubPlaceId("Vilna")
        DriverManager.getConnection("jdbc:sqlite:$deltaPath").use { conn ->
            conn.createStatement().use { it.executeUpdate("INSERT INTO id_lookup(kind, natural_key, id) VALUES ('author', 'late', 99)") }
        }
        a.snapshotTo(deltaPath, meta)
        val full = InMemoryIdAllocator.fromSnapshot(BuildStateReader().read(fullPath))
        full.pubPlaceId("Vilna")
        full.snapshotTo(fullPath, meta)
        assertEquals(dump(fullPath), dump(deltaPath))

        val lookups = InMemoryIdAllocator.loadForLookups(fullPath)
        DriverManager.getConnection("jdbc:sqlite:$fullPath").use { conn ->
            conn.createStatement().use { it.executeUpdate("DELETE FROM id_link") }
        }
        assertFailsWith<IllegalStateException> { lookups.snapshotTo(fullPath, meta) }
    }

    @Test
    fun `a read-only base is rewritten through a writable copy`() {
        // The runner's input cache hands the seed out read-only; the release run of 2026-12-10 died on SQLITE_READONLY.
        assumeTrue("posix" in FileSystems.getDefault().supportedFileAttributeViews())
        val base = base()
        val deltaPath = copyOf(base)
        val fullPath = copyOf(base)
        Files.setPosixFilePermissions(deltaPath, PosixFilePermissions.fromString("r--r--r--"))
        val capture = Capture()
        InMemoryIdAllocator.load(deltaPath, Logger(StaticConfig(Severity.Verbose, listOf(capture)), "test"))
            .apply { pubPlaceId("Vilna") }.snapshotTo(deltaPath, meta)
        InMemoryIdAllocator.fromSnapshot(BuildStateReader().read(fullPath)).apply { pubPlaceId("Vilna") }
            .snapshotTo(fullPath, meta)
        assertEquals(dump(fullPath), dump(deltaPath))
        assertTrue(capture.lines.any { it.startsWith("build_state delta over ") }, "delta path not taken: ${capture.lines}")
        // Phase-2's DiskBackedLinkIdAllocator writes the result in place.
        assertTrue(PosixFilePermission.OWNER_WRITE in Files.getPosixFilePermissions(deltaPath))
    }

    @Test
    fun `leftovers of a crashed earlier write do not leak into the copy`() {
        val base = base()
        val deltaPath = copyOf(base)
        val fullPath = copyOf(base)
        val tmpFile = deltaPath.resolveSibling("${deltaPath.fileName}.tmp")
        // A crash mid-transaction leaves the copy and its journal behind.
        Files.copy(base, tmpFile)
        DriverManager.getConnection("jdbc:sqlite:$tmpFile").use { conn ->
            conn.createStatement().use { it.executeUpdate("DELETE FROM id_line") }
        }
        val journal = tmpFile.resolveSibling("${tmpFile.fileName}-journal")
        Files.write(journal, ByteArray(4096) { 7 })

        InMemoryIdAllocator.load(deltaPath).apply { pubPlaceId("Vilna") }.snapshotTo(deltaPath, meta)
        InMemoryIdAllocator.fromSnapshot(BuildStateReader().read(fullPath)).apply { pubPlaceId("Vilna") }
            .snapshotTo(fullPath, meta)
        assertEquals(dump(fullPath), dump(deltaPath))
        assertTrue(Files.notExists(journal) && Files.notExists(tmpFile))
        assertEquals(9, rows(deltaPath, "SELECT COUNT(*) FROM id_line").single().toInt())
    }

    @Test
    fun `a base the reader would not round-trip is rewritten whole`() {
        val base = base()
        DriverManager.getConnection("jdbc:sqlite:$base").use { conn ->
            conn.createStatement().use { it.executeUpdate("INSERT INTO id_lookup(kind, natural_key, id) VALUES ('retired_kind', 'x', 1)") }
        }
        val deltaPath = copyOf(base)
        val fullPath = copyOf(base)
        val capture = Capture()
        InMemoryIdAllocator.load(deltaPath, Logger(StaticConfig(Severity.Verbose, listOf(capture)), "test"))
            .snapshotTo(deltaPath, meta)
        InMemoryIdAllocator.fromSnapshot(BuildStateReader().read(fullPath)).snapshotTo(fullPath, meta)
        assertEquals(dump(fullPath), dump(deltaPath))
        assertTrue(capture.lines.none { it.startsWith("build_state delta over ") })
        assertEquals(emptyList(), rows(deltaPath, "SELECT * FROM id_lookup WHERE kind = 'retired_kind'"))
        // A lookups-only load of such a file loads it whole instead.
        val lookups = InMemoryIdAllocator.loadForLookups(base)
        assertEquals(1L, lookups.lineId(lookups.bookId("Sefaria", "A"), hash("A line 0"), 0))
    }

    private companion object {
        val ConnectionTypeSeed = listOf("COMMENTARY", "TARGUM", "REFERENCE")
    }
}
