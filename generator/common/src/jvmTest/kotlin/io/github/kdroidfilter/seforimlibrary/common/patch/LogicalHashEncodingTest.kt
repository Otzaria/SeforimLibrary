package io.github.kdroidfilter.seforimlibrary.common.patch

import java.io.ByteArrayOutputStream
import java.security.MessageDigest
import java.sql.DriverManager
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals

/** Pins the exact byte stream the logical hash feeds to sha256, for every cell type and edge value. */
class LogicalHashEncodingTest {

    @Test
    fun `every cell type and edge value hashes to the pinned byte stream`() {
        val rows = listOf(
            // id, i (INTEGER), r (REAL), t (TEXT), b (BLOB)
            "(1, NULL, NULL, NULL, NULL)",
            "(2, 0, 0.0, '', x'')",
            "(3, -1, -0.0, 'a', x'00')",
            "(4, 2147483647, 1.5, 'שלום', x'ff1f00')",
            "(5, -2147483648, 1e300, '😀 x', x'01')",
            "(6, 2147483648, 1.0E-5, char(31, 255), x'0203')",
            "(7, -2147483649, 123456789.0, ' ', x'')",
            "(8, 9223372036854775807, 9e999, '0', NULL)",
            "(9, -9223372036854775808, -9e999, '-1', x'00ff')",
            "(10, 10, 100.0, char(945, 0, 946), NULL)",
        )
        val expectedCells = listOf(
            listOf(int(1), nul(), nul(), nul(), nul()),
            listOf(int(2), int(0), num("0.0"), text(""), blob()), // an empty BLOB is not NULL
            listOf(int(3), int(-1), num("0.0"), text("a"), blob(0x00)), // SQLite stores -0.0 as 0
            listOf(int(4), num("2147483647"), num("1.5"), text("שלום"), blob(0xFF, 0x1F, 0x00)),
            listOf(int(5), num("-2147483648"), num("1.0E300"), text("😀 x"), blob(0x01)),
            listOf(int(6), num("2147483648"), num("1.0E-5"), text("\u001Fÿ"), blob(0x02, 0x03)),
            listOf(int(7), num("-2147483649"), num("1.23456789E8"), text(" "), blob()),
            listOf(int(8), num("9223372036854775807"), num("Infinity"), text("0"), nul()),
            listOf(int(9), num("-9223372036854775808"), num("-Infinity"), text("-1"), blob(0x00, 0xFF)),
            listOf(int(10), num("10"), num("100.0"), text("α\u0000β"), nul()),
        )
        val stream = ByteArrayOutputStream()
        stream.write(" table:t ".toByteArray(Charsets.UTF_8))
        stream.write("cols:b,i,id,r,t".toByteArray(Charsets.UTF_8))
        stream.write(0x00)
        for (cells in expectedCells) {
            // canonical column order b, i, id, r, t
            for (cell in listOf(cells[4], cells[1], cells[0], cells[2], cells[3])) {
                stream.write(cell)
                stream.write(0x1F)
            }
            stream.write(0xFF)
        }
        val expected = sha256(stream.toByteArray())

        val actual = DriverManager.getConnection("jdbc:sqlite::memory:").use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, r REAL, t TEXT, b BLOB)")
                st.execute("INSERT INTO t VALUES ${rows.joinToString(",")}")
            }
            LogicalContentHasher(listOf("t", "absent"), mapOf("t" to listOf("id"), "absent" to listOf("id")))
                .computeReport(conn)
        }
        assertEquals(expected, actual.tableHashes["t"])
        assertEquals(sha256(" table:absent ".toByteArray()), actual.tableHashes["absent"])
        assertEquals(sha256(stream.toByteArray() + " table:absent ".toByteArray()), actual.wholeHash)
    }

    @Test
    fun `decimals are exactly toString for every long edge and many random values`() {
        val values = listOf(0L, 1L, -1L, 9L, 10L, -10L, 99L, 100L, Int.MAX_VALUE.toLong(), Int.MIN_VALUE.toLong(),
            Int.MAX_VALUE + 1L, Int.MIN_VALUE - 1L, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1) +
            (1..18).flatMap { e -> val p = Math.pow(10.0, e.toDouble()).toLong(); listOf(p, p - 1, -p, -p + 1) } +
            List(20_000) { Random(183).nextLong() }.let { r -> r + r.map { it shr 20 } + r.map { it shr 40 } }
        val expected = ByteArrayOutputStream()
        val sink = sinkInto()
        for (v in values) {
            expected.write(v.toString().toByteArray())
            sink.digest.putDecimal(v)
        }
        assertEquals(sha256(expected.toByteArray()), sink.finish())
    }

    @Test
    fun `chunks larger than, equal to and straddling the buffer reach the digest unchanged`() {
        val random = Random(25)
        val pieces = listOf(0, 1, 65_535, 65_536, 65_537, 3, 200_000, 65_534, 2, 1 shl 20).map { random.nextBytes(it) }
        val expected = ByteArrayOutputStream()
        val sink = sinkInto()
        for ((i, p) in pieces.withIndex()) {
            expected.write(i); sink.digest.put(i)
            expected.write(p); sink.digest.put(p)
            expected.write(Long.MIN_VALUE.toString().toByteArray()); sink.digest.putDecimal(Long.MIN_VALUE)
        }
        assertEquals(sha256(expected.toByteArray()), sink.finish())
    }

    private class Sink(val whole: MessageDigest, val table: MessageDigest) {
        val digest = LogicalContentHasher.DualDigest(whole, table)
        fun finish(): String {
            digest.flush()
            val w = hex(whole.digest())
            check(w == hex(table.digest())) { "the two digests diverged" }
            return w
        }
    }

    private fun sinkInto() = Sink(MessageDigest.getInstance("SHA-256"), MessageDigest.getInstance("SHA-256"))

    private fun nul() = byteArrayOf(0)
    private fun blob(vararg b: Int) = byteArrayOf(1) + b.map { it.toByte() }.toByteArray()
    private fun int(v: Long) = num(v.toString())
    private fun int(v: Int) = int(v.toLong())
    private fun num(s: String) = byteArrayOf(2) + s.toByteArray(Charsets.US_ASCII)
    private fun text(s: String) = byteArrayOf(3) + s.toByteArray(Charsets.UTF_8)

    private fun sha256(bytes: ByteArray): String = hex(MessageDigest.getInstance("SHA-256").digest(bytes))

    private companion object {
        fun hex(d: ByteArray) = d.joinToString("") { "%02x".format(it) }
    }
}
