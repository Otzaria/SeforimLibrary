package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertSame

class SidecarLineMetaTest {
    private val refs = listOf(
        RefEntry("A 1:1", "א א", "A", 1),
        RefEntry("A 1:1 alias", "א א", "A", 1),
        RefEntry("A 1:2", "א ב", "A", 2),
        RefEntry("B 1:1", "ב א", "B", 1),
    )
    private val lineIds = mapOf(("A" to 1) to 30L, ("A" to 2) to 10L, ("B" to 1) to 20L)
    private val dbRows = listOf(
        Row(5, 1, 0, null), Row(10, 1, 1, "א ב"), Row(20, 2, 0, "other"), Row(25, 2, 1, "x"), Row(30, 1, 0, "א א"),
    )

    private data class Row(val id: Long, val bookId: Long, val lineIndex: Int, val heRef: String?)

    private fun load() = SidecarLineMeta.load(refs, { path, index -> lineIds[path to index] }) { row ->
        dbRows.forEach { row.visit(it.id, it.bookId, it.lineIndex, it.heRef?.let { h -> StringBuilder(h).toString() }) }
    }

    @Test fun `sidecar lines get their exact DB identity`() {
        val meta = load()
        assertEquals(3, meta.size)
        assertEquals(TargetLineMeta(1, 0, "א א"), meta[30])
        assertEquals(TargetLineMeta(1, 1, "א ב"), meta[10])
        assertEquals(TargetLineMeta(2, 0, "other"), meta[20])
    }

    @Test fun `lines outside the sidecar or missing from the DB have none`() {
        val meta = load()
        assertNull(meta[5])
        assertNull(meta[25])
        val missing = SidecarLineMeta.load(refs, { path, index -> lineIds[path to index] }) { row -> row.visit(10, 1, 1, "א ב") }
        assertEquals(1, missing.size)
        assertNull(meta[11])
        assertNull(missing[30])
    }

    @Test fun `an equal DB heRef shares the sidecar String`() {
        assertSame(refs[2].heRef, load()[10]!!.heRef)
    }
}
