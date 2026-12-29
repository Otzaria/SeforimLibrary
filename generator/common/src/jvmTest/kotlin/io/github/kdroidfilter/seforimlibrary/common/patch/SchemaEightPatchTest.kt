package io.github.kdroidfilter.seforimlibrary.common.patch

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.sql.DriverManager
import kotlin.test.assertEquals
import kotlin.test.assertContentEquals
import kotlin.test.assertTrue

class SchemaEightPatchTest {
    @get:Rule
    val temporary = TemporaryFolder()

    private fun connection(path: Path) = DriverManager.getConnection("jdbc:sqlite:$path")
    private fun create(path: Path, schema: Int) {
        val fixturePath = if (schema == 6) "/logical_hash_contract.json" else "/logical_hash_contract_schema_$schema.json"
        val fixture = Json.parseToJsonElement(checkNotNull(javaClass.getResource(fixturePath)).readText()).jsonObject
        connection(path).use { conn ->
            conn.createStatement().use { st ->
                fixture.getValue("setupSql").jsonArray.forEach { st.execute(it.jsonPrimitive.content) }
                if (schema == 8) {
                    createFixedPageSchema(conn)
                    // Schema 8 adds book.leadsShelf and book.unlisted (SCHEMA_8_COLUMNS) to the oracle's book table.
                    st.execute("ALTER TABLE book ADD COLUMN leadsShelf INTEGER NOT NULL DEFAULT 0")
                    st.execute("UPDATE book SET leadsShelf = 1 WHERE id = 10")
                    st.execute("ALTER TABLE book ADD COLUMN unlisted INTEGER NOT NULL DEFAULT 0")
                    st.execute("UPDATE book SET unlisted = 2 WHERE id = 10")
                }
                st.execute("UPDATE schema_meta SET value='$schema' WHERE key='db_version'")
            }
        }
    }

    @Test
    fun `schema 6 and 7 to 8 and page replacement deltas reproduce the signed target`() {
        val directory = System.getenv("SCHEMA8_CROSS_OUTPUT")?.let { Path.of(it).also { path -> Files.createDirectories(path) } }
            ?: temporary.newFolder("schema8-cross").toPath()
        val oldest = directory.resolve("v6.db")
        val prev = directory.resolve("v7.db")
        val next = directory.resolve("v8.db")
        val changed = directory.resolve("v8b.db")
        listOf(oldest, prev, next, changed).forEach(Files::deleteIfExists)
        create(oldest, 6)
        create(prev, 7)
        create(next, 8)
        connection(next).use { conn ->
            val bytes = ByteArray(256) { it.toByte() }
            val sha = sha256(bytes)
            conn.prepareStatement("INSERT INTO fixed_page_font VALUES ('rambam','Mekorot-Medium',?,NULL)").use { ps ->
                ps.setString(1, sha)
                ps.executeUpdate()
            }
            conn.prepareStatement("INSERT INTO fixed_page_font_data VALUES (?,?)").use { ps ->
                ps.setString(1, sha)
                ps.setBytes(2, bytes)
                ps.executeUpdate()
            }
        }
        Files.copy(next, changed)
        connection(changed).use { conn ->
            conn.createStatement().use { st ->
                st.execute("DELETE FROM fixed_page_page WHERE page='ב'")
                // A format 2 page replaces a format 1 page: its payload becomes a Zstd frame (BLOB).
                st.execute("UPDATE fixed_page_page SET payload=X'28B52FFD00FF1F02',payloadSha256='replacement-hash' WHERE page='א'")
                st.execute("UPDATE fixed_page_edition SET formatVersion=2 WHERE id='rambam'")
                st.execute("UPDATE fixed_page_page SET ordinal=1 WHERE page='א'")
                st.execute("INSERT INTO fixed_page_page VALUES ('rambam','תשובה','מבוא',0,'[]','intro-hash','introduction')")
                st.execute("UPDATE fixed_page_edition SET inputHash='new-input',builtInputHash=NULL")
                st.execute("UPDATE schema_meta SET value='9' WHERE key='db_version'")
                // leadsShelf flips both ways: book 10 1 -> 0, book 3 0 -> 1.
                st.execute("UPDATE book SET leadsShelf = CASE id WHEN 10 THEN 0 WHEN 3 THEN 1 ELSE leadsShelf END")
                st.execute("UPDATE book SET unlisted = CASE id WHEN 10 THEN 0 WHEN 3 THEN 1 ELSE unlisted END")
            }
            // A realistic font must not expand into a migration longer than the
            // released SQLite driver's SQL limit. Export it for the Dart round trip too.
            val bytes = ByteArray(1024 * 1024) { it.toByte() }
            val sha = sha256(bytes)
            conn.createStatement().use { it.execute("DELETE FROM fixed_page_font_data") }
            conn.prepareStatement("INSERT INTO fixed_page_font_data VALUES (?,?)").use { ps ->
                ps.setString(1, sha)
                ps.setBytes(2, bytes)
                ps.executeUpdate()
            }
            conn.prepareStatement("UPDATE fixed_page_font SET sha256=? WHERE name='Mekorot-Medium'").use { ps ->
                ps.setString(1, sha)
                ps.executeUpdate()
            }
        }
        for ((from, to, source, target, name) in listOf(
            Step(6, 8, oldest, next, "6to8"), Step(7, 8, prev, next, "7to8"), Step(8, 8, next, changed, "8to8"),
        )) {
            val patch = directory.resolve("$name.patch.db")
            val fromVersion = from
            val toVersion = if (name == "8to8") 9 else 8
            PatchDbProducer().produce(source, target, patch, fromVersion, toVersion,
                fromSchemaVersion=from, toSchemaVersion=to)
            val addLeads = "ALTER TABLE \"book\" ADD COLUMN \"leadsShelf\" INTEGER NOT NULL DEFAULT 0"
            val migrations = connection(patch).use { conn ->
                conn.createStatement().use { st ->
                    st.executeQuery("SELECT sql FROM migrations ORDER BY version").use { rs ->
                        buildList { while (rs.next()) add(rs.getString(1)) }
                    }
                }
            }
            assertEquals(from < 8, addLeads in migrations, "leadsShelf migration in $name: $migrations")
            val addUnlisted = "ALTER TABLE \"book\" ADD COLUMN \"unlisted\" INTEGER NOT NULL DEFAULT 0"
            assertEquals(from < 8, addUnlisted in migrations, "unlisted migration in $name: $migrations")
            val upsertedBooks = connection(patch).use { conn ->
                conn.createStatement().use { st ->
                    st.executeQuery("SELECT group_concat(id) FROM (SELECT id FROM upsert_book ORDER BY id)").use {
                        it.next(); it.getString(1)
                    }
                }
            }
            // 6/7 -> 8: ADD COLUMN back-fills 0, so only the book with 1 is shipped.
            assertEquals(if (name == "8to8") "3,10" else "10", upsertedBooks, "upsert_book of $name")
            val fromHash = connection(source).use { LogicalContentHasher.forSchemaVersion(from).compute(it) }
            val toHash = connection(target).use { LogicalContentHasher.forSchemaVersion(to).compute(it) }
            val applied = directory.resolve("$name.applied.db")
            Files.copy(source, applied, StandardCopyOption.REPLACE_EXISTING)
            connection(applied).use { conn ->
                PatchApplier().apply(conn, patch, expectedToContentHash=toHash, expectedToSchemaVersion=to)
                assertEquals(toHash, LogicalContentHasher.forSchemaVersion(to).compute(conn))
                conn.createStatement().use { st ->
                    st.executeQuery("SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_fixed_page_read_order'").use {
                        assertTrue(it.next(), "Missing page-order index after $name")
                    }
                    st.executeQuery("SELECT typeof(data),data FROM fixed_page_font f JOIN fixed_page_font_data d ON d.sha256=f.sha256 WHERE name='Mekorot-Medium'").use {
                        assertTrue(it.next() && it.getString(1) == "blob", "Edition font is missing after $name")
                        val size = if (name == "8to8") 1024 * 1024 else 256
                        assertContentEquals(ByteArray(size) { it.toByte() }, it.getBytes(2))
                    }
                    if (name == "8to8") {
                        st.executeQuery("SELECT typeof(payload) FROM fixed_page_page WHERE page='א'").use {
                            assertTrue(it.next() && it.getString(1) == "blob", "Format 2 payload is not a BLOB after $name")
                        }
                    }
                    st.executeQuery("SELECT group_concat(id) FROM (SELECT id FROM book WHERE leadsShelf = 1 ORDER BY id)").use {
                        assertTrue(it.next())
                        assertEquals(if (name == "8to8") "3" else "10", it.getString(1), "leadsShelf after $name")
                    }
                    st.executeQuery("SELECT group_concat(id || ':' || unlisted) FROM book WHERE unlisted <> 0").use {
                        assertTrue(it.next())
                        assertEquals(if (name == "8to8") "3:1" else "10:2", it.getString(1), "unlisted after $name")
                    }
                }
            }
            Files.writeString(directory.resolve("$name.json"), buildJsonObject {
                put("fromSchemaVersion", from); put("toSchemaVersion", to)
                put("fromVersion", fromVersion); put("toVersion", toVersion)
                put("fromContentHash", fromHash); put("toContentHash", toHash)
            }.toString())
        }
    }
    private fun sha256(bytes: ByteArray): String = MessageDigest.getInstance("SHA-256").digest(bytes)
        .joinToString("") { "%02x".format(it) }

    private data class Step(val from: Int, val to: Int, val source: Path, val target: Path, val name: String)
}
