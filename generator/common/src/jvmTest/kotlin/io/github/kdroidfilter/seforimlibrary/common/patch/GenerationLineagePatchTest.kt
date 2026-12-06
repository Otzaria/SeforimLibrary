package io.github.kdroidfilter.seforimlibrary.common.patch

import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class GenerationLineagePatchTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    @Test
    fun `alignment fixes the release collision and preserves retired identities through patch chains`() {
        val legacy = listOf("אחרונים", "ראשונים", "חז\"ל", "מחברי זמננו", "תורה שבכתב")
        val v41 = database(41, legacy)
        val v42 = database(42, legacy.take(4) + listOf("גאונים", "תורה שבכתב"))
        assertFailsWith<IllegalStateException> {
            PatchDbProducer().produce(v41, v42, path("unaligned.db"), 41, 42)
        }
        align(v42, v41)
        assertEquals(5L, ids(v42).getValue("תורה שבכתב"))
        assertEquals(6L, ids(v42).getValue("גאונים"))
        verifyPatch(v41, v42, 41, 42)

        val v43 = database(43, listOf("דור חדש") + legacy.take(4))
        align(v43, v42)
        assertEquals(7L, ids(v43).getValue("דור חדש"))
        verifyPatch(v42, v43, 42, 43)
        val v44 = database(44, listOf("דור נוסף", "תורה שבכתב", "גאונים", "דור חדש") + legacy.take(4))
        align(v44, v43)
        assertEquals(5L, ids(v44).getValue("תורה שבכתב"))
        assertEquals(6L, ids(v44).getValue("גאונים"))
        assertEquals(7L, ids(v44).getValue("דור חדש"))
        assertEquals(8L, ids(v44).getValue("דור נוסף"))
        for ((version, previous) in listOf(41 to v41, 42 to v42, 43 to v43)) {
            verifyPatch(previous, v44, version, 44)
        }
        val before = Files.readAllBytes(v44)
        align(v44, v43)
        assertTrue(before.contentEquals(Files.readAllBytes(v44)), "repeat alignment must be a byte-for-byte no-op")
    }

    @Test
    fun `first adoption backfills a retired identity from an older active anchor`() {
        val older = database(40, listOf("a", "b"))
        val latest = database(41, listOf("a"))
        val generated = database(42, listOf("c", "b", "a"))
        align(generated, latest, older)
        assertEquals(mapOf("a" to 1L, "b" to 2L, "c" to 3L), ids(generated))
        verifyPatch(older, generated, 40, 42)
        verifyPatch(latest, generated, 41, 42)
    }

    private fun align(db: Path, anchor: Path, vararg older: Path) {
        val script = generateSequence(Path.of("").toAbsolutePath()) { it.parent }
            .map { it.resolve(".github/scripts/align_generation_ids.py") }.first { Files.isRegularFile(it) }
        val log = path("alignment.log")
        val command = listOf("python3", script.toString(), "--db", db.toString(), "--anchor", anchor.toString()) +
            older.flatMap { listOf("--history-anchor", it.toString()) }
        val process = ProcessBuilder(command)
            .redirectErrorStream(true).redirectOutput(log.toFile()).start()
        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor()
            error("generation alignment timed out: ${Files.readString(log)}")
        }
        assertEquals(0, process.exitValue(), Files.readString(log))
    }

    private fun verifyPatch(prev: Path, next: Path, from: Int, to: Int) {
        val patch = path("patch-$from-$to.db")
        PatchDbProducer().produce(prev, next, patch, from, to)
        val target = path("verify-$from-$to.db")
        Files.copy(prev, target)
        val expected = DriverManager.getConnection("jdbc:sqlite:$next").use {
            LogicalContentHasher.forSchemaVersion(CURRENT_DB_SCHEMA_VERSION).computeReport(it)
        }
        DriverManager.getConnection("jdbc:sqlite:$target").use { conn ->
            conn.createStatement().use { it.execute("PRAGMA foreign_keys=ON") }
            val applied = PatchApplier().apply(conn, patch, expected.wholeHash, CURRENT_DB_SCHEMA_VERSION, expected.tableHashes)
            assertEquals(expected, applied.verifiedReport)
            conn.createStatement().use { st ->
                st.executeQuery("PRAGMA foreign_key_check").use { rs -> assertFalse(rs.next()) }
            }
        }
    }

    private fun database(version: Int, names: List<String>): Path {
        val db = path("v$version.db")
        DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE schema_meta(key TEXT PRIMARY KEY NOT NULL,value TEXT NOT NULL)")
                st.execute("INSERT INTO schema_meta VALUES ('db_version','$version'),('db_schema_version','$CURRENT_DB_SCHEMA_VERSION')")
                st.execute("CREATE TABLE book(id INTEGER PRIMARY KEY NOT NULL,title TEXT NOT NULL)")
                st.execute("INSERT INTO book VALUES (1,'one'),(2,'two')")
                st.execute("CREATE TABLE generation(id INTEGER PRIMARY KEY NOT NULL,name TEXT NOT NULL UNIQUE)")
                st.execute("CREATE TABLE book_generation(bookId INTEGER NOT NULL REFERENCES book(id),generationId INTEGER NOT NULL REFERENCES generation(id),PRIMARY KEY(bookId,generationId))")
            }
            conn.prepareStatement("INSERT INTO generation(name) VALUES (?)").use { ps ->
                for (name in names) {
                    ps.setString(1, name)
                    ps.executeUpdate()
                }
            }
            conn.createStatement().use {
                it.execute("INSERT INTO book_generation SELECT 1,id FROM generation")
                it.execute("INSERT INTO book_generation VALUES (2,1)")
            }
        }
        return db
    }

    private fun ids(db: Path): Map<String, Long> =
        DriverManager.getConnection("jdbc:sqlite:$db").use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT name,id FROM generation").use { rs ->
                    buildMap { while (rs.next()) put(rs.getString(1), rs.getLong(2)) }
                }
            }
        }

    private fun path(name: String): Path = tmp.root.toPath().resolve(name)
}
