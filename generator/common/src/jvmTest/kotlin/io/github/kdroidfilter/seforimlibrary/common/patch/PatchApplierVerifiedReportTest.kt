package io.github.kdroidfilter.seforimlibrary.common.patch

import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** [PatchApplier] hands back the report it verified before commit, so no caller has to hash again. */
class PatchApplierVerifiedReportTest {
    @JvmField @Rule
    val tmp = TemporaryFolder()

    @Test
    fun `the verified report is the target's report and the committed DB's`() {
        val (prev, next, patch) = fixture()
        val expected = report(next)
        val target = copy(prev)
        val result = connect(target).use {
            PatchApplier().apply(
                it, patch,
                expectedToContentHash = expected.wholeHash,
                expectedToSchemaVersion = 7,
                expectedToTableContentHashes = expected.tableHashes,
            )
        }
        assertEquals(expected, result.verifiedReport)
        assertEquals(expected, report(target))
    }

    @Test
    fun `a per-table mismatch rolls back before commit`() {
        val (prev, next, patch) = fixture()
        val expected = report(next)
        val tampered = LinkedHashMap(expected.tableHashes).apply { put("line", "0".repeat(64)) }
        val target = copy(prev)
        val error = assertFailsWith<IllegalStateException> {
            connect(target).use {
                PatchApplier().apply(
                    it, patch,
                    expectedToContentHash = expected.wholeHash,
                    expectedToSchemaVersion = 7,
                    expectedToTableContentHashes = tampered,
                )
            }
        }
        assertTrue("line" in error.message.orEmpty(), error.message)
        assertEquals(report(prev), report(target), "nothing may be committed")
    }

    @Test
    fun `a table the expectation lacks is a mismatch too`() {
        val (prev, next, patch) = fixture()
        val expected = report(next)
        val partial = LinkedHashMap(expected.tableHashes).apply { remove("book") }
        val target = copy(prev)
        assertFailsWith<IllegalStateException> {
            connect(target).use {
                PatchApplier().apply(it, patch, expected.wholeHash, 7, partial)
            }
        }
        assertEquals(report(prev), report(target))
    }

    @Test
    fun `no expected hash means no report and table hashes alone are refused`() {
        val (prev, next, patch) = fixture()
        assertNull(connect(copy(prev)).use { PatchApplier().apply(it, patch) }.verifiedReport)
        val withHash = connect(copy(prev)).use { PatchApplier().apply(it, patch, report(next).wholeHash, 7) }
        assertNotNull(withHash.verifiedReport)
        assertFailsWith<IllegalArgumentException> {
            connect(copy(prev)).use {
                PatchApplier().apply(it, patch, expectedToTableContentHashes = report(next).tableHashes)
            }
        }
    }

    private fun fixture(): Triple<Path, Path, Path> {
        val prev = db("prev.db", charCount = 30)
        val next = db("next.db", charCount = 18)
        val patch = path("patch.db")
        PatchDbProducer().produce(prev, next, patch, fromVersion = 1, toVersion = 2, fromSchemaVersion = 7, toSchemaVersion = 7)
        return Triple(prev, next, patch)
    }

    private fun db(name: String, charCount: Int): Path {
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

    private fun report(db: Path): LogicalContentHasher.Report =
        connect(db).use { LogicalContentHasher.forSchemaVersion(7).computeReport(it) }

    private var copies = 0
    private fun copy(db: Path): Path = path("copy-${copies++}.db").also { Files.copy(db, it) }

    private fun path(name: String): Path = tmp.root.toPath().resolve(name)

    private fun connect(db: Path): Connection = DriverManager.getConnection("jdbc:sqlite:${db.toAbsolutePath()}")
}
