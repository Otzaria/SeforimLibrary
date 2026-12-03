package io.github.kdroidfilter.seforimlibrary.common.patch

import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** The fan's shared target report: computed once, accepted only for the exact file and contract it describes. */
class TargetHashReportTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    @Test
    fun `the report is the hasher's own report and survives a write and read`() {
        val db = db("target.db")
        val computed = TargetHashReport.compute(db, 7)
        assertEquals(connect(db).use { LogicalContentHasher.forSchemaVersion(7).computeReport(it) }, computed.report)
        assertEquals(Files.size(db), computed.fileSize)
        assertEquals(sha256(db), computed.fileSha256)

        val file = path("report.json")
        computed.write(file)
        val read = TargetHashReport.read(file)
        assertEquals(computed, read)
        assertEquals(LogicalContentHasher.tablesForSchemaVersion(7), read.report.tableHashes.keys.toList())
        assertEquals(computed.report, read.reportFor(db, 7))
    }

    @Test
    fun `a report is refused for any other bytes, even with the same logical content`() {
        val db = db("target.db")
        val report = TargetHashReport.compute(db, 7)
        val other = db("other.db", charCount = 31)
        assertTrue(assertFailsWith<IllegalStateException> { report.reportFor(other, 7) }.message!!.contains("sha256"))

        val sameContent = path("same.db").also { Files.copy(db, it) }
        connect(sameContent).use { conn -> conn.createStatement().use { it.execute("VACUUM") } }
        connect(sameContent).use { conn -> conn.createStatement().use { it.execute("PRAGMA user_version = 5") } }
        assertEquals(report.report, TargetHashReport.compute(sameContent, 7).report)
        assertFailsWith<IllegalStateException> { report.reportFor(sameContent, 7) }
    }

    @Test
    fun `a report is refused under another schema or hash contract`() {
        val db = db("target.db")
        val report = TargetHashReport.compute(db, 7)
        assertTrue(assertFailsWith<IllegalStateException> { report.reportFor(db, 6) }.message!!.contains("schema 7"))

        val schemaSix = TargetHashReport.compute(db, 6)
        val relabelled = schemaSix.copy(schemaVersion = 7)
        assertFailsWith<IllegalStateException> { relabelled.reportFor(db, 7) }

        val reordered = report.copy(hashRowOrder = report.hashRowOrder!!.mapValues { (_, pk) -> pk.reversed() })
        assertFailsWith<IllegalStateException> { reordered.reportFor(db, 7) }
    }

    @Test
    fun `a malformed report file is refused`() {
        val db = db("target.db")
        val file = path("report.json")
        TargetHashReport.compute(db, 7).write(file)
        val text = Files.readString(file)

        Files.writeString(file, text.replace("\"format\": 1", "\"format\": 2"))
        assertFailsWith<IllegalStateException> { TargetHashReport.read(file) }

        Files.writeString(file, text.replace("\"format\": 1,", "\"format\": 1, \"extra\": 0,"))
        assertFailsWith<IllegalStateException> { TargetHashReport.read(file) }

        Files.writeString(file, text.replace("\"schema_meta\":", "\"schema_meta_x\":"))
        assertFailsWith<IllegalArgumentException> { TargetHashReport.read(file) }
    }

    private fun db(name: String, charCount: Int = 30): Path {
        val p = path(name)
        connect(p).use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE book (id INTEGER PRIMARY KEY NOT NULL, title TEXT NOT NULL)")
                st.execute("INSERT INTO book VALUES (1, 'א'), (2, 'ב')")
                st.execute("CREATE TABLE line (id INTEGER PRIMARY KEY NOT NULL, bookId INTEGER NOT NULL, charCount INTEGER NOT NULL)")
                st.execute("INSERT INTO line VALUES (10, 1, $charCount), (11, 1, 5), (12, 2, 7)")
            }
        }
        return p
    }

    private fun sha256(p: Path): String =
        MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p)).joinToString("") { "%02x".format(it) }

    private fun path(name: String): Path = tmp.root.toPath().resolve(name)

    private fun connect(db: Path): Connection = DriverManager.getConnection("jdbc:sqlite:${db.toAbsolutePath()}")
}
