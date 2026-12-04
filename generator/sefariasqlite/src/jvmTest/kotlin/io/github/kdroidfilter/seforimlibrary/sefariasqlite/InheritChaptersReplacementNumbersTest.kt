package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class InheritChaptersReplacementNumbersTest {
    @Test
    fun `an unnumbered replacement does not inherit the deleted native number`() {
        assertNull(replacementNumber(null))
    }

    @Test
    fun `a numbered replacement keeps the donor number`() {
        assertEquals(3, replacementNumber(3))
    }

    // Seed the attached allocator too: production reuses the native structure
    // and entry IDs, so an orphan-only number cleanup after writing is too late.
    private fun replacementNumber(donorNumber: Int?): Int? =
        DriverManager.getConnection("jdbc:sqlite::memory:").use { conn ->
            conn.createStatement().use { st ->
                listOf(
                    "CREATE TABLE book (id INTEGER PRIMARY KEY, hasAltStructures INTEGER)",
                    "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
                    "CREATE TABLE line (id INTEGER PRIMARY KEY, bookId INTEGER, lineIndex INTEGER)",
                    "CREATE TABLE tocText (id INTEGER PRIMARY KEY, text TEXT)",
                    "CREATE TABLE alt_toc_structure (id INTEGER PRIMARY KEY, bookId INTEGER, key TEXT, title TEXT, heTitle TEXT)",
                    "CREATE TABLE alt_toc_entry (id INTEGER PRIMARY KEY, structureId INTEGER, parentId INTEGER, textId INTEGER, level INTEGER, lineId INTEGER, isLastChild INTEGER, hasChildren INTEGER)",
                    "CREATE TABLE alt_toc_entry_number (altTocEntryId INTEGER PRIMARY KEY, number INTEGER)",
                    "CREATE TABLE line_alt_toc (lineId INTEGER, structureId INTEGER, altTocEntryId INTEGER)",
                    "INSERT INTO book VALUES (1, 1)",
                    "INSERT INTO line VALUES (1, 1, 0)",
                    "INSERT INTO tocText VALUES (1, 'old'), (2, 'new')",
                    "INSERT INTO alt_toc_structure VALUES (10, 1, 'Chapters', 'native', NULL)",
                    "INSERT INTO alt_toc_entry VALUES (100, 10, NULL, 1, 0, 1, 1, 0)",
                    "INSERT INTO alt_toc_entry_number VALUES (100, 7)",
                    "ATTACH DATABASE ':memory:' AS seifim_state",
                    "CREATE TABLE seifim_state.id_alt_toc_structure (book_id INTEGER, key TEXT, id INTEGER)",
                    "CREATE TABLE seifim_state.id_alt_toc_entry (structure_id INTEGER, ancestor_path TEXT, id INTEGER)",
                    "INSERT INTO seifim_state.id_alt_toc_structure VALUES (1, 'Chapters', 10)",
                    "INSERT INTO seifim_state.id_alt_toc_entry VALUES (10, '1', 100)",
                ).forEach(st::execute)
            }
            val snapshot = InheritChaptersSnapshot(
                bookId = 1, title = "target", baseId = 2, rule = ChaptersBaseRule.LINKS,
                anchors = listOf(ChapterAnchor(BaseChapter("new", 0, null, donorNumber), 0, 0)),
                replacesNative = true,
            )
            synthesizeInheritedChapters(conn, listOf(snapshot), AttachedBuildStateIds(conn))
            conn.createStatement().use { st ->
                st.executeQuery("SELECT number FROM alt_toc_entry_number WHERE altTocEntryId = 100").use { rs ->
                    if (rs.next()) rs.getInt(1) else null
                }
            }
        }
}
