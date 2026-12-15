package io.github.kdroidfilter.seforimlibrary.common.patch

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.sql.DriverManager
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class FixedPageFontPatchTest {
    @get:Rule
    val temporary = TemporaryFolder()

    @Test
    fun `a legacy database receives exact font bytes and bold mappings for every edition`() {
        val previous = database(null)
        val target = database(listOf(
            Font("first", "Regular", "Bold", ByteArray(1024 * 1024) { it.toByte() }),
            Font("first", "Bold", null, ByteArray(256) { it.toByte() }),
            Font("second", "Other", null, byteArrayOf(0, 39, -1, -128)),
        ))
        assertEquals(hash(previous), hash(target), "Fonts must remain outside the signed hash")
        val patch = produce(previous, target)
        connection(patch).use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT max(length(sql)) FROM migrations").use { rs ->
                    assertTrue(rs.next() && rs.getInt(1) < 4096, "Font bytes must not be in SQL literals")
                }
            }
        }
        val applied = apply(previous, patch)
        assertEquals(rows(target), rows(applied))
        assertEquals(blobRows(target), blobRows(applied))
        connection(applied).use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT 1 FROM sqlite_master WHERE name IN ('snapshot_fixed_page_font','snapshot_fixed_page_font_data')").use { rs ->
                    assertTrue(!rs.next(), "Snapshot transport belongs only in the patch")
                }
            }
        }
        // Reapplying the snapshot to a client with the table is safe too.
        assertEquals(rows(target), rows(apply(target, patch)))
        assertFalse(hasTable(patch, "snapshot_fixed_page_font"), "Bindings must use ordinary SQL")
        assertTrue(hasTable(patch, "snapshot_fixed_page_font_data"))
    }

    @Test
    fun `font replacement and withdrawal converge with a full download`() {
        val previous = database(listOf(
            Font("first", "Regular", "Bold", byteArrayOf(1, 2)),
            Font("first", "Bold", null, byteArrayOf(3)),
            Font("retired", "Removed", null, byteArrayOf(4)),
        ))
        val target = database(listOf(Font("first", "Regular", null, byteArrayOf(0, -1, 39))))
        val applied = apply(previous, produce(previous, target))
        assertEquals(rows(target), rows(applied))
        assertEquals(blobRows(target), blobRows(applied))
        val empty = database(emptyList())
        val cleared = apply(applied, produce(target, empty))
        assertEquals(emptyList(), rows(cleared))
        assertEquals(emptyList(), blobRows(cleared))
    }

    @Test
    fun `unchanged font bytes ship no migrations even when row order differs`() {
        val fonts = listOf(Font("first", "Regular", null, byteArrayOf(1)),
            Font("second", "Regular", null, byteArrayOf(2)))
        val patch = produce(database(fonts), database(fonts.reversed()))
        connection(patch).use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT count(*) FROM migrations").use { rs ->
                    assertTrue(rs.next())
                    assertEquals(0, rs.getInt(1))
                }
            }
        }
    }

    @Test
    fun `legacy schema eight fonts migrate to shared bytes without duplication`() {
        val data = byteArrayOf(0, 39, -1, -128)
        val fonts = listOf(Font("first", "Regular", "Bold", data),
            Font("first", "Bold", null, byteArrayOf(3)), Font("second", "Other", null, data))
        val previous = database(fonts, legacy = true)
        val target = database(fonts)
        val patch = produce(previous, target)
        val applied = apply(previous, patch)
        assertEquals(hash(previous), hash(target))
        assertEquals(rows(previous), rows(applied))
        assertEquals(rows(target), rows(applied))
        assertEquals(blobRows(target), blobRows(applied))
        assertEquals(2, blobRows(applied).size, "Identical files occupy one global blob")
        connection(applied).use { conn ->
            assertEquals(listOf("editionId", "name", "sha256", "boldName"),
                PatchDbSchema.readTableInfo(conn, "main", "fixed_page_font").map { it.name })
        }
        assertFalse(hasTable(patch, "snapshot_fixed_page_font"))
    }

    @Test
    fun `new bindings reuse bytes and replacement preserves bytes still used by another edition`() {
        val font = Font("first", "Regular", null, byteArrayOf(1, 2))
        val previous = database(listOf(font))
        val shared = database(listOf(font, font.copy(edition = "second")))
        val bindingPatch = produce(previous, shared)
        assertFalse(hasTable(bindingPatch, "snapshot_fixed_page_font_data"))
        assertFalse(hasTable(bindingPatch, "snapshot_fixed_page_font"))
        val sharedApplied = apply(previous, bindingPatch)
        assertEquals(rows(shared), rows(sharedApplied))
        assertEquals(1, blobRows(sharedApplied).size)
        val changed = database(listOf(font.copy(data = byteArrayOf(0, -1, 39)), font.copy(edition = "second")))
        val applied = apply(sharedApplied, produce(shared, changed))
        assertEquals(rows(changed), rows(applied))
        assertEquals(blobRows(changed), blobRows(applied))
        assertEquals(2, blobRows(applied).size)
        val withdrawn = database(listOf(font.copy(data = byteArrayOf(0, -1, 39))))
        val cleared = apply(applied, produce(changed, withdrawn))
        assertEquals(rows(withdrawn), rows(cleared))
        assertEquals(blobRows(withdrawn), blobRows(cleared))
        assertEquals(1, blobRows(cleared).size)
    }

    @Test
    fun `legacy targets still transport blobs without long SQL literals`() {
        val target = database(listOf(Font("first", "Regular", null,
            ByteArray(1024 * 1024) { it.toByte() })), legacy = true)
        val previous = database(null)
        val patch = produce(previous, target)
        assertTrue(hasTable(patch, "snapshot_fixed_page_font"))
        assertFalse(hasTable(patch, "snapshot_fixed_page_font_data"))
        connection(patch).use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT max(length(sql)) FROM migrations").use { rs ->
                    assertTrue(rs.next() && rs.getInt(1) < 4096)
                }
            }
        }
        val applied = apply(previous, patch)
        assertEquals(rows(target), rows(applied))
        assertFalse(hasTable(applied, "fixed_page_font_data"))
    }

    private data class Font(val edition: String, val name: String, val bold: String?, val data: ByteArray) {
        val sha: String get() = MessageDigest.getInstance("SHA-256").digest(data)
            .joinToString("") { "%02x".format(it) }
    }

    private fun connection(path: Path) = DriverManager.getConnection("jdbc:sqlite:$path")
    private fun path() = temporary.newFolder().toPath().resolve("data.db")

    private fun database(fonts: List<Font>?, legacy: Boolean = false): Path = path().also { path ->
        connection(path).use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE category(id INTEGER PRIMARY KEY, parentId INTEGER, title TEXT, level INTEGER, orderIndex INTEGER)")
                st.execute("INSERT INTO category VALUES(1,NULL,'test',0,1)")
                if (fonts != null) {
                    if (legacy) {
                        st.execute("CREATE TABLE fixed_page_font (editionId TEXT NOT NULL, name TEXT NOT NULL, sha256 TEXT NOT NULL CHECK(length(sha256)=64), boldName TEXT CHECK(boldName IS NULL OR boldName<>name), data BLOB NOT NULL, PRIMARY KEY(editionId,name))")
                    } else {
                        val schema = Json.parseToJsonElement(checkNotNull(javaClass.getResource("/fixed-page-schema.json")).readText()).jsonObject
                        schema.getValue("tables").jsonArray.filter {
                            it.jsonObject.getValue("name").jsonPrimitive.content in setOf("fixed_page_font", "fixed_page_font_data")
                        }.forEach { st.execute(it.jsonObject.getValue("ddl").jsonPrimitive.content) }
                    }
                }
            }
            if (fonts != null) conn.prepareStatement(if (legacy) "INSERT INTO fixed_page_font VALUES(?,?,?,?,?)"
                else "INSERT INTO fixed_page_font VALUES(?,?,?,?)").use { ps ->
                for (font in fonts) {
                    ps.setString(1, font.edition)
                    ps.setString(2, font.name)
                    ps.setString(3, font.sha)
                    ps.setString(4, font.bold)
                    if (legacy) ps.setBytes(5, font.data)
                    ps.executeUpdate()
                }
            }
            if (fonts != null && !legacy) conn.prepareStatement("INSERT INTO fixed_page_font_data VALUES(?,?)").use { ps ->
                for (font in fonts.distinctBy { it.sha }) {
                    ps.setString(1, font.sha)
                    ps.setBytes(2, font.data)
                    ps.executeUpdate()
                }
            }
        }
    }

    private fun produce(previous: Path, target: Path): Path = path().also {
        PatchDbProducer().produce(previous, target, it, fromVersion = 1, toVersion = 2)
    }

    private fun apply(source: Path, patch: Path): Path = path().also { target ->
        Files.copy(source, target)
        connection(target).use { PatchApplier().apply(it, patch) }
    }

    private fun rows(path: Path): List<List<String?>> = connection(path).use { conn ->
        val legacy = PatchDbSchema.readTableInfo(conn, "main", "fixed_page_font").any { it.name == "data" }
        val join = if (legacy) "" else " LEFT JOIN fixed_page_font_data d ON d.sha256=f.sha256"
        conn.createStatement().use { st ->
            // SQLite's hex(), independent of the producer's encoder, compares every byte.
            st.executeQuery("SELECT editionId,name,f.sha256,boldName,typeof(data),hex(data) FROM fixed_page_font f$join ORDER BY editionId,name").use { rs ->
                buildList { while (rs.next()) add((1..6).map { rs.getString(it) }) }
            }
        }
    }

    private fun blobRows(path: Path): List<List<String?>> = connection(path).use { conn ->
        conn.createStatement().use { st ->
            st.executeQuery("SELECT sha256,typeof(data),hex(data) FROM fixed_page_font_data ORDER BY sha256").use { rs ->
                buildList { while (rs.next()) add((1..3).map { rs.getString(it) }) }
            }
        }
    }

    private fun hasTable(path: Path, name: String): Boolean = connection(path).use { conn ->
        conn.createStatement().use { st ->
            st.executeQuery("SELECT 1 FROM sqlite_master WHERE type='table' AND name='$name'").use { it.next() }
        }
    }

    private fun hash(path: Path): String = connection(path).use {
        LogicalContentHasher.forSchemaVersion(CURRENT_DB_SCHEMA_VERSION).compute(it)
    }
}
