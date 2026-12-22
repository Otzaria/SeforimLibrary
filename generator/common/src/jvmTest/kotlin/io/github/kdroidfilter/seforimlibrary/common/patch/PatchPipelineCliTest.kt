package io.github.kdroidfilter.seforimlibrary.common.patch

import com.github.luben.zstd.ZstdInputStream
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertFalse

/** One anchor through the real entry point: what it publishes, and what it leaves on disk. */
class PatchPipelineCliTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    private val prev by lazy { db("prev.db", charCount = 30) }
    private val next by lazy { db("next.db", charCount = 18) }
    private val patch get() = path("patch.db")
    private val published get() = path("patch.db.zst")

    @Test
    fun `the manifest names both databases and the previous one is untouched`() {
        val before = Files.readAllBytes(prev)
        val from = report(prev)
        run()
        assertManifest(from)
        assertContentEquals(before, Files.readAllBytes(prev))
        assertFalse(Files.exists(path("verify-patch.db")))
    }

    @Test
    fun `a consumed previous database is verified in place and removed`() {
        val from = report(prev)
        run("consumePrev" to "true")
        assertManifest(from)
        assertFalse(Files.exists(prev))
        assertFalse(Files.exists(path("verify-patch.db")))
    }

    @Test
    fun `a patch that fails verification gets no manifest`() {
        run() // a previous successful attempt at the same output path
        val real = TargetHashReport.compute(next, 7)
        val tampered = LinkedHashMap(real.report.tableHashes).apply { put("line", "0".repeat(64)) }
        real.copy(report = LogicalContentHasher.Report(real.report.wholeHash, tampered)).write(path("report.json"))
        assertFails { run("targetReport" to path("report.json").toString()) }
        assertFalse(Files.exists(path("patch.db.zst.manifest.json")))
    }

    @Test
    fun `consuming a previous database that aliases the new database is refused before writes`() {
        val before = Files.readAllBytes(next)
        Files.delete(prev)
        Files.createLink(prev, next)
        assertFails { run("consumePrev" to "true") }
        assertContentEquals(before, Files.readAllBytes(next))
        assertContentEquals(before, Files.readAllBytes(prev))
        assertFalse(Files.exists(patch))
    }

    private fun assertManifest(from: LogicalContentHasher.Report) {
        val to = report(next)
        val manifest = Json.parseToJsonElement(Files.readString(path("patch.db.zst.manifest.json"))).jsonObject
        assertEquals(from.wholeHash, manifest.getValue("fromContentHash").jsonPrimitive.content)
        assertEquals(to.wholeHash, manifest.getValue("toContentHash").jsonPrimitive.content)
        assertEquals(from.tableHashes.toMap(), tables(manifest, "fromTableContentHashes"))
        assertEquals(to.tableHashes.toMap(), tables(manifest, "toTableContentHashes"))
        val unpacked = ZstdInputStream(Files.newInputStream(published)).use { it.readBytes() }
        assertContentEquals(Files.readAllBytes(patch), unpacked)
    }

    private fun tables(manifest: JsonObject, key: String): Map<String, String> =
        manifest.getValue(key).jsonObject.mapValues { it.value.jsonPrimitive.content }

    private fun run(vararg options: Pair<String, String>) {
        // The fixture is a few pages, so its delta is large next to it.
        val properties = mapOf(
            "fromVersion" to "1", "toVersion" to "2", "fromSchemaVersion" to "7", "toSchemaVersion" to "7",
            "zstdLevel" to "3", "maxDeltaUncompressedRatio" to "1000",
        ) + options
        val saved = properties.mapValues { System.getProperty(it.key) }
        try {
            properties.forEach { (key, value) -> System.setProperty(key, value) }
            // By class: every CLI of this package declares a main.
            Class.forName("${javaClass.packageName}.PatchPipelineCliKt").getMethod("main", Array<String>::class.java)
                .invoke(null, arrayOf(prev.toString(), next.toString(), patch.toString()))
        } finally {
            saved.forEach { (key, value) -> if (value == null) System.clearProperty(key) else System.setProperty(key, value) }
        }
    }

    private fun db(name: String, charCount: Int): Path = path(name).also { file ->
        DriverManager.getConnection("jdbc:sqlite:$file").use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE book (id INTEGER PRIMARY KEY NOT NULL, title TEXT NOT NULL)")
                st.execute("INSERT INTO book VALUES (1, 'א'), (2, 'ב')")
                st.execute("CREATE TABLE line (id INTEGER PRIMARY KEY NOT NULL, bookId INTEGER NOT NULL, charCount INTEGER NOT NULL)")
                st.execute("INSERT INTO line VALUES (10, 1, $charCount), (11, 1, 5), (12, 2, 7)")
            }
        }
    }

    private fun report(db: Path): LogicalContentHasher.Report =
        DriverManager.getConnection("jdbc:sqlite:$db").use { LogicalContentHasher.forSchemaVersion(7).computeReport(it) }

    private fun path(name: String): Path = tmp.root.toPath().resolve(name)
}
