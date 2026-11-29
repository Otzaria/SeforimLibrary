package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateSnapshot
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateWriter
import io.github.kdroidfilter.seforimlibrary.common.buildstate.IdTable
import io.github.kdroidfilter.seforimlibrary.common.linker.LinkerInputView
import io.github.kdroidfilter.seforimlibrary.common.patch.LogicalContentHasher
import io.github.kdroidfilter.seforimlibrary.common.patch.PatchApplier
import io.github.kdroidfilter.seforimlibrary.common.patch.PatchDbProducer
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.lang.reflect.InvocationTargetException
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Exercises the actual Phase-2 entry point, stable allocator and delta transport for otzaria#6110. */
class SefariaTurSeifLinksIntegrationTest {
    private data class Row(
        val id: Long,
        val book: Long,
        val index: Int,
        val ref: String,
        val heRef: String,
        val content: String,
    ) {
        val path: String get() = "fixture/book-$book"
        fun entry() = RefEntry(ref, heRef, path, index + 1)
    }

    private data class Anchor(
        val link: Long,
        val source: Long,
        val target: Long,
        val targetIndex: Int,
        val start: Int,
        val end: Int,
    )

    private val marker = """<b data-otzaria-tur-seif="true">[סעיף א]</b>"""
    private val titles = mapOf(
        1L to "טור", 2L to "שולחן ערוך, אורח חיים", 3L to "שולחן ערוך, חושן משפט",
        4L to "בדיקה", 5L to "בראשית",
    )

    private fun rows() = listOf(
        Row(100, 1, 0, "Tur, Orach Chayim 676:1", "טור, אורח חיים, תרעו, א", "$marker נוסח הטור"),
        Row(101, 1, 1, "Tur, Choshen Mishpat 76:1", "טור, חושן משפט, עו, א", "$marker נוסח הטור"),
        Row(200, 2, 0, "Shulchan Arukh, Orach Chayim 676:1", "שולחן ערוך, אורח חיים, תרעו, א", "הסעיף הנכון"),
        Row(201, 2, 1, "Shulchan Arukh, Orach Chayim 676:2", "שולחן ערוך, אורח חיים, תרעו, ב", "הסעיף השני"),
        Row(202, 2, 2, "Shulchan Arukh, Orach Chayim 672:1", "שולחן ערוך, אורח חיים, תרעב, א", "היעד השגוי"),
        Row(300, 3, 0, "Shulchan Arukh, Choshen Mishpat 76:1", "שולחן ערוך, חושן משפט, עו, א", "הסעיף הנכון"),
        Row(301, 3, 1, "Shulchan Arukh, Choshen Mishpat 69:1", "שולחן ערוך, חושן משפט, סט, א", "היעד השגוי"),
        Row(400, 4, 0, "Fixture 1", "בדיקה א", "ראו Genesis 1:1"),
        Row(500, 5, 0, "Genesis 1:1", "בראשית א א", "תחילת הספר"),
    )

    @Test
    fun `both reported wrong targets are replaced and a second import preserves IDs`() {
        Fixture(rows()).use { f ->
            f.seedWrongLinks()
            f.artifact("tur.jsonl", listOf(
                f.record(100, "סעיף א", "Shulchan Arukh, Orach Chayim 672:1"),
                f.record(101, "סעיף א", "Shulchan Arukh, Choshen Mishpat 69:1"),
            ).joinToString("\n"))
            assertNull(f.run(strict = true))
            assertEquals(listOf(200L), f.anchors(100).map { it.target })
            assertEquals(listOf(300L), f.anchors(101).map { it.target })
            assertEquals(listOf("סעיף א"), f.anchors(100).map(f::anchorText))
            assertEquals(listOf("סעיף א"), f.anchors(101).map(f::anchorText))
            assertEquals(0L, f.scalar("SELECT COUNT(*) FROM link WHERE id IN (700, 701)"))
            assertEquals(1L, f.scalar("SELECT COUNT(*) FROM link WHERE id = 600"), "commentary survives the LINKER rebuild")
            assertTrue(f.query("PRAGMA foreign_key_check").isEmpty())
            val first = f.anchors()
            assertNull(f.run(strict = true))
            assertEquals(first, f.anchors(), "the persisted allocator and composite anchor key are idempotent")
        }
    }

    @Test
    fun `markers are generated even when there is no Tur artifact file`() {
        Fixture(rows()).use { f ->
            assertFalse(Files.exists(f.artifacts.resolve("tur.jsonl")))
            assertNull(f.run(strict = true))
            assertEquals(listOf(200L), f.anchors(100).map { it.target })
            assertEquals(listOf(300L), f.anchors(101).map { it.target })
        }
    }

    @Test
    fun `grouped markers link each numeral to its own seif`() {
        val grouped = """<b data-otzaria-tur-seif="true">[סעיפים א, ב]</b> נוסח הטור"""
        Fixture(rows().map { if (it.id == 100L) it.copy(content = grouped) else it }).use { f ->
            assertNull(f.run(strict = true))
            val anchors = f.anchors(100)
            assertEquals(listOf(200L, 201L), anchors.map { it.target })
            assertEquals(listOf("א", "ב"), anchors.map(f::anchorText))
            assertTrue(anchors[0].end <= anchors[1].start)
        }
    }

    @Test
    fun `a real citation to the same target keeps its own correctly positioned anchor`() {
        val content = "ברכה &amp; דין $marker וראה שו״ע תרעו א"
        Fixture(rows().map { if (it.id == 100L) it.copy(content = content) else it }).use { f ->
            f.artifact("tur.jsonl", f.record(100, "שו״ע תרעו א", "Shulchan Arukh, Orach Chayim 676:1", masked = true))
            assertNull(f.run(strict = true))
            val anchors = f.anchors(100)
            assertEquals(2, anchors.size)
            assertEquals(1, anchors.map { it.link }.distinct().size)
            assertEquals(listOf("סעיף א", "שו״ע תרעו א"), anchors.map(f::anchorText))
            assertTrue(anchors.all { it.target == 200L && it.targetIndex == 0 })
        }
    }

    @Test
    fun `missing ambiguous or mismatched target identity never falls back to another siman`() {
        for (mode in listOf("missing", "ambiguous", "mismatched")) {
            val base = rows()
            val all = if (mode == "ambiguous") {
                base + base.single { it.id == 200L }.copy(id = 250, index = 7)
            } else base
            Fixture(all).use { f ->
                if (mode == "missing") f.sidecar(all.filterNot { it.id == 200L })
                if (mode == "mismatched") f.execute("UPDATE line SET heRef = 'wrong identity' WHERE id = 200")
                assertNull(f.run(), mode)
                assertTrue(f.anchors(100).isEmpty(), mode)
                assertEquals(listOf(300L), f.anchors(101).map { it.target }, "unaffected section: $mode")
            }
        }
    }

    @Test
    fun `missing ambiguous or mismatched source identity does not invent a siman`() {
        for (mode in listOf("missing", "ambiguous", "mismatched")) {
            val base = rows()
            val all = if (mode == "ambiguous") {
                base + base.single { it.id == 100L }.copy(id = 110, index = 7)
            } else base
            Fixture(all).use { f ->
                if (mode == "missing") f.sidecar(all.filterNot { it.id == 100L })
                if (mode == "mismatched") f.execute("UPDATE line SET heRef = 'wrong identity' WHERE id = 100")
                assertNull(f.run(), mode)
                assertTrue(f.anchors(100).isEmpty(), mode)
                assertTrue(f.anchors(110).isEmpty(), mode)
                assertEquals(listOf(300L), f.anchors(101).map { it.target }, "unaffected section: $mode")
            }
        }
    }

    @Test
    fun `a Tur title from another source and malformed source addresses remain unlinked`() {
        Fixture(rows(), turSourceName = "Personal").use { f ->
            assertNull(f.run())
            assertTrue(f.anchors(100).isEmpty())
            assertTrue(f.anchors(101).isEmpty())
        }
        for (badRef in listOf("Tur, Orach Chayim 676", "Tur, Orach Chayim 0:1", "Other, Orach Chayim 676:1")) {
            Fixture(rows().map { if (it.id == 100L) it.copy(ref = badRef) else it }).use { f ->
                assertNull(f.run(), badRef)
                assertTrue(f.anchors(100).isEmpty(), badRef)
            }
        }
    }

    @Test
    fun `historical untagged markers lose stale NER links without guessing a deterministic target`() {
        val legacy = rows().map {
            if (it.id == 100L) it.copy(content = "<b>[סעיף א]</b> נוסח הטור") else it
        }
        Fixture(legacy).use { f ->
            f.seedWrongLinks()
            f.artifact("tur.jsonl", f.record(100, "סעיף א", "Shulchan Arukh, Orach Chayim 672:1"))
            assertNull(f.run(strict = true))
            assertTrue(f.anchors(100).isEmpty(), "Phase-1 must regenerate provenance before deterministic linking")
            assertEquals(0L, f.scalar("SELECT COUNT(*) FROM link WHERE id = 700"))
        }
    }

    @Test
    fun `deterministic markers cannot make an empty NER payload pass strict mode`() {
        Fixture(rows()).use { f ->
            f.artifact("background.jsonl", "")
            val failure = f.run(strict = true)
            assertTrue(failure is IllegalStateException, "unexpected failure: $failure")
            assertTrue(failure.message.orEmpty().contains("0 LINKER links written from 0 records"))
        }
    }

    @Test
    fun `delta removes old wrong links and transports corrected anchors with the same logical hash`() {
        Fixture(rows(), splitContent = true).use { f ->
            f.seedWrongLinks()
            // Existing installations have the visible labels but no provenance attribute.
            // A normal Phase-1 rebuild changes the HTML while keeping the line identities.
            f.execute("""UPDATE line_content SET content = replace(content, ' data-otzaria-tur-seif="true"', '') WHERE id IN (100, 101)""")
            val before = f.snapshot("before.db")
            f.execute("""UPDATE line_content SET content = replace(content, '<b>', '<b data-otzaria-tur-seif="true">') WHERE id IN (100, 101)""")
            assertNull(f.run(strict = true))
            f.execute("UPDATE schema_meta SET value = '2' WHERE key = 'db_version'")
            val expected = f.anchors()
            val after = f.snapshot("after.db")
            val patch = f.directory.resolve("patch.db")
            val produced = PatchDbProducer().produce(before, after, patch, fromVersion = 1, toVersion = 2)
            assertEquals(2, produced.deleteCounts.getValue("link"))
            assertEquals(2, produced.deleteCounts.getValue("link_anchor"))
            assertEquals(2, produced.upsertCounts.getValue("line_content"))
            assertTrue(produced.upsertCounts.getValue("link_anchor") >= 3)
            val expectedHash = DriverManager.getConnection("jdbc:sqlite:$after").use {
                LogicalContentHasher.forSchemaVersion(7).compute(it)
            }
            DriverManager.getConnection("jdbc:sqlite:$before").use { c ->
                c.createStatement().use { it.execute("PRAGMA foreign_keys = ON") }
                PatchApplier().apply(c, patch, expectedToContentHash = expectedHash, expectedToSchemaVersion = 7)
                assertEquals(expectedHash, LogicalContentHasher.forSchemaVersion(7).compute(c))
                c.createStatement().use { st ->
                    st.executeQuery("PRAGMA foreign_key_check").use { assertFalse(it.next()) }
                    st.executeQuery("SELECT COUNT(*) FROM link WHERE id IN (700, 701)").use {
                        assertTrue(it.next()); assertEquals(0L, it.getLong(1))
                    }
                }
            }
            assertEquals(expected, f.anchors(before))
        }
    }

    private inner class Fixture(
        val rows: List<Row>,
        splitContent: Boolean = false,
        turSourceName: String = "Sefaria",
    ) : AutoCloseable {
        val directory: Path = Files.createTempDirectory("tur-seif-links")
        val artifacts: Path = Files.createDirectory(directory.resolve("artifacts"))
        val db: Path = directory.resolve("seforim.db")
        private val buildState = directory.resolve("seforim.db.buildstate")
        private val sidecarPath = directory.resolve("sidecar.tsv")
        private val linkerTypeId: Long

        init {
            val driver = JdbcSqliteDriver(url = "jdbc:sqlite:$db")
            val repo = SeforimRepository(db.toString(), driver)
            try {
                runBlocking {
                    val sefaria = repo.insertSource("Sefaria")
                    val turSource = if (turSourceName == "Sefaria") sefaria else repo.insertSource(turSourceName)
                    val category = repo.insertCategory(Category(0, null, "Fixture", level = 0, order = 1))
                    for ((id, title) in titles) {
                        repo.insertBook(Book(id = id, categoryId = category, sourceId = if (id == 1L) turSource else sefaria,
                            title = title, heRef = title))
                    }
                    repo.insertLinesBatch(rows.map {
                        Line(id = it.id, bookId = it.book, lineIndex = it.index, content = it.content, heRef = it.heRef)
                    })
                    repo.executeRawQuery("INSERT OR IGNORE INTO connection_type(name) VALUES ('LINKER'), ('COMMENTARY')")
                }
            } finally {
                repo.close()
            }
            linkerTypeId = scalar("SELECT id FROM connection_type WHERE name = 'LINKER'")
            execute("INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('db_version', '1'), ('db_schema_version', '7')")
            if (splitContent) {
                execute("CREATE TABLE line_content (id INTEGER PRIMARY KEY NOT NULL, content TEXT NOT NULL)")
                execute("INSERT INTO line_content SELECT id, content FROM line")
                execute("ALTER TABLE line DROP COLUMN content")
            }
            BuildStateWriter().write(
                BuildStateSnapshot.empty().copy(lookups = mapOf(
                    IdTable.CONNECTION_TYPE to mapOf(ConnectionType.LINKER.name to linkerTypeId),
                )), buildState,
            )
            sidecar(rows)
            artifact("background.jsonl", record(400, "Genesis 1:1", "Genesis 1:1"))
        }

        fun sidecar(entries: List<Row>) = writeLinkerSidecar(
            sidecarPath.toString(), entries.map(Row::entry),
            entries.associate { (it.path to it.index) to it.id },
            entries.associate { it.path to titles.getValue(it.book) }, "Sefaria",
        )

        fun artifact(name: String, text: String) { Files.writeString(artifacts.resolve(name), text) }

        fun record(sourceId: Long, needle: String, target: String, masked: Boolean = false): String {
            val source = rows.single { it.id == sourceId }
            val content = if (masked) LinkerInputView.linkerContent(LinkerInputView.Mode.PLAIN, source.content) else source.content
            val start = content.indexOf(needle)
            check(start >= 0)
            return buildJsonObject {
                put("book_key", buildJsonObject {
                    put("source_name", "Sefaria")
                    put("canonical_he_title", titles.getValue(source.book))
                })
                put("line_index", source.index); put("line_index_base", 0)
                put("start", start); put("end", start + needle.length)
                put("target_ref", target); put("source_hash", linkerContentHash(content))
            }.toString()
        }

        fun seedWrongLinks() {
            execute("""
                INSERT INTO link(id, sourceBookId, targetBookId, sourceLineId, targetLineId,
                                 targetLineIndex, targetBookOrderIndex, connectionTypeId)
                VALUES (700, 1, 2, 100, 202, 2, 0, $linkerTypeId),
                       (701, 1, 3, 101, 301, 1, 0, $linkerTypeId),
                       (600, 1, 5, 100, 500, 0, 0, (SELECT id FROM connection_type WHERE name='COMMENTARY'))
            """.trimIndent())
            execute("INSERT INTO link_anchor(linkId, side, charStart, charEnd) VALUES (700, 0, 1, 7), (701, 0, 1, 7)")
            execute("INSERT INTO link_range(linkId, side, endLineId, endLineIndex) VALUES (700, 1, 202, 2)")
            execute("INSERT INTO link_coverage(lineId, linkId, side) VALUES (101, 700, 0)")
        }

        fun run(strict: Boolean = false): Throwable? {
            val properties = mapOf(
                "seforimDb" to db.toString(), "linkerArtifacts" to artifacts.toString(),
                "linkerSidecar" to sidecarPath.toString(), "buildStatePath" to buildState.toString(),
                "linkerStrict" to strict.toString(),
            )
            val saved = properties.keys.associateWith(System::getProperty)
            val severity = Logger.config.minSeverity
            return try {
                properties.forEach { (key, value) -> System.setProperty(key, value) }
                val main = Class.forName("io.github.kdroidfilter.seforimlibrary.sefariasqlite.GenerateLinkerLinksKt")
                    .getMethod("main", Array<String>::class.java)
                runCatching { main.invoke(null, arrayOf<String>() as Any) }.exceptionOrNull()
                    ?.let { (it as? InvocationTargetException)?.cause ?: it }
            } finally {
                saved.forEach { (key, value) ->
                    if (value == null) System.clearProperty(key) else System.setProperty(key, value)
                }
                Logger.setMinSeverity(severity)
            }
        }

        private fun <T> connection(path: Path = db, block: (Connection) -> T): T =
            DriverManager.getConnection("jdbc:sqlite:$path").use(block)

        fun execute(sql: String) { connection { c -> c.createStatement().use { it.execute(sql) } } }

        fun scalar(sql: String): Long = connection { c ->
            c.createStatement().use { st -> st.executeQuery(sql).use { check(it.next()); it.getLong(1) } }
        }

        fun query(sql: String): List<List<String?>> = connection { c ->
            c.createStatement().use { st -> st.executeQuery(sql).use { rs ->
                buildList { while (rs.next()) add((1..rs.metaData.columnCount).map { rs.getString(it) }) }
            } }
        }

        fun anchors(source: Long): List<Anchor> = anchors().filter { it.source == source }

        fun anchors(path: Path = db): List<Anchor> = connection(path) { c ->
            c.createStatement().use { st -> st.executeQuery("""
                SELECT l.id, l.sourceLineId, l.targetLineId, l.targetLineIndex, a.charStart, a.charEnd
                FROM link l JOIN connection_type ct ON ct.id=l.connectionTypeId
                JOIN link_anchor a ON a.linkId=l.id
                WHERE ct.name='LINKER' AND a.side=0
                ORDER BY l.sourceLineId, a.charStart, l.targetLineId, l.id
            """.trimIndent()).use { rs ->
                buildList { while (rs.next()) add(Anchor(rs.getLong(1), rs.getLong(2), rs.getLong(3),
                    rs.getInt(4), rs.getInt(5), rs.getInt(6))) }
            } }
        }

        fun anchorText(anchor: Anchor): String {
            val visible = rows.single { it.id == anchor.source }.content.replace(Regex("<[^>]*>"), "").replace("&amp;", "&")
            return visible.substring(anchor.start, anchor.end)
        }

        fun snapshot(name: String): Path {
            execute("PRAGMA wal_checkpoint(TRUNCATE)")
            return Files.copy(db, directory.resolve(name))
        }

        override fun close() { directory.toFile().deleteRecursively() }
    }
}
