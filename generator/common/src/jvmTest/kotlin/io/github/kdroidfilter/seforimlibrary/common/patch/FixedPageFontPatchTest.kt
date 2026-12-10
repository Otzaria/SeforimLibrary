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
import java.sql.DriverManager
import kotlin.test.assertEquals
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
        connection(applied).use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT 1 FROM sqlite_master WHERE name='snapshot_fixed_page_font'").use { rs ->
                    assertTrue(!rs.next(), "Snapshot transport belongs only in the patch")
                }
            }
        }
        // Reapplying the snapshot to a client with the table is safe too.
        assertEquals(rows(target), rows(apply(target, patch)))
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
        val empty = database(emptyList())
        assertEquals(emptyList(), rows(apply(applied, produce(target, empty))))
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

    private data class Font(val edition: String, val name: String, val bold: String?, val data: ByteArray)

    private fun connection(path: Path) = DriverManager.getConnection("jdbc:sqlite:$path")
    private fun path() = temporary.newFolder().toPath().resolve("data.db")

    private fun database(fonts: List<Font>?): Path = path().also { path ->
        connection(path).use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE category(id INTEGER PRIMARY KEY, parentId INTEGER, title TEXT, level INTEGER, orderIndex INTEGER)")
                st.execute("INSERT INTO category VALUES(1,NULL,'test',0,1)")
                if (fonts != null) {
                    val schema = Json.parseToJsonElement(checkNotNull(javaClass.getResource("/fixed-page-schema.json")).readText()).jsonObject
                    val table = schema.getValue("tables").jsonArray.single {
                        it.jsonObject.getValue("name").jsonPrimitive.content == "fixed_page_font"
                    }
                    st.execute(table.jsonObject.getValue("ddl").jsonPrimitive.content)
                }
            }
            if (fonts != null) conn.prepareStatement("INSERT INTO fixed_page_font VALUES(?,?,?,?,?)").use { ps ->
                for (font in fonts) {
                    ps.setString(1, font.edition)
                    ps.setString(2, font.name)
                    ps.setString(3, "a".repeat(64))
                    ps.setString(4, font.bold)
                    ps.setBytes(5, font.data)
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
        conn.createStatement().use { st ->
            // SQLite's hex(), independent of the producer's encoder, compares every byte.
            st.executeQuery("SELECT editionId,name,sha256,boldName,typeof(data),hex(data) FROM fixed_page_font ORDER BY editionId,name").use { rs ->
                buildList { while (rs.next()) add((1..6).map { rs.getString(it) }) }
            }
        }
    }

    private fun hash(path: Path): String = connection(path).use {
        LogicalContentHasher.forSchemaVersion(CURRENT_DB_SCHEMA_VERSION).compute(it)
    }
}
