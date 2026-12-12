package io.github.kdroidfilter.seforimlibrary.common.fordb

import co.touchlab.kermit.Logger
import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals

class EraCategoryOrderTest {
    private val logger = Logger.withTag("EraCategoryOrderTest")

    private fun era(id: Long, title: String, order: Int = UNORDERED_CATEGORY) = EraCategory(id, title, order)

    @Test
    fun unorderedGeonimGoesBeforeTheOrderedRishonimAndModernAuthorsAfterTheAcharonim() {
        // מחשבת ישראל in v42: ראשונים 5, אחרונים 10, גאונים and מחברי זמננו unordered.
        val plan = planEraCategoryOrder(
            listOf(
                era(549, "ראשונים", 5),
                era(552, "אחרונים", 10),
                era(1591, "מחברי זמננו"),
                era(1643, "גאונים"),
            ),
        )
        assertEquals(mapOf(1643L to 4, 1591L to 11), plan)
    }

    @Test
    fun unorderedModernAuthorsSitRightAfterTheAcharonim() {
        // שו״ת in v42: גאונים 5, ראשונים 10, אחרונים 15, מחברי זמננו unordered.
        val plan = planEraCategoryOrder(
            listOf(era(1154, "גאונים", 5), era(1151, "ראשונים", 10), era(1155, "אחרונים", 15), era(1381, "מחברי זמננו")),
        )
        assertEquals(mapOf(1381L to 16), plan)
    }

    @Test
    fun anUnorderedEraBetweenTwoOrderedOnesTakesTheSlotBelowTheLaterOne() {
        val plan = planEraCategoryOrder(listOf(era(1, "גאונים", 5), era(2, "ראשונים"), era(3, "אחרונים", 15)))
        assertEquals(mapOf(2L to 14), plan)
    }

    @Test
    fun severalUnorderedErasInARunKeepTheirEraOrder() {
        val plan = planEraCategoryOrder(listOf(era(1, "גאונים"), era(2, "ראשונים"), era(3, "אחרונים", 10)))
        assertEquals(mapOf(1L to 8, 2L to 9), plan)
    }

    @Test
    fun fullyOrderedErasAreNotTouched() {
        val plan = planEraCategoryOrder(listOf(era(1, "ראשונים", 70), era(2, "אחרונים", 75), era(3, "מחברי זמננו", 80)))
        assertEquals(emptyMap(), plan)
    }

    @Test
    fun aSingleEraOrErasWithNoOrderedAnchorAreLeftAlone() {
        assertEquals(emptyMap(), planEraCategoryOrder(listOf(era(1, "אחרונים"), era(2, "ספרי קבלה נוספים", 60))))
        assertEquals(emptyMap(), planEraCategoryOrder(listOf(era(1, "אחרונים"), era(2, "ראשונים"))))
    }

    @Test
    fun noFreeIntegerBetweenNeighboursLeavesTheEraUnplaced() {
        // An unordered ראשונים between גאונים 5 and אחרונים 6 has no integer slot.
        val plan = planEraCategoryOrder(listOf(era(1, "גאונים", 5), era(2, "ראשונים"), era(3, "אחרונים", 6)))
        assertEquals(emptyMap(), plan)
    }

    @Test
    fun theDatabasePassOrdersEachParentSeparatelyAndIsIdempotent() = withDatabase { conn ->
        conn.createStatement().use {
            it.execute(
                """
                INSERT INTO category(id, parentId, title, orderIndex) VALUES
                  (546, NULL, 'מחשבת ישראל', 40),
                  (549, 546, 'ראשונים', 5), (552, 546, 'אחרונים', 10), (547, 546, 'מורה נבוכים', 30),
                  (1591, 546, 'מחברי זמננו', 999), (1643, 546, 'גאונים', 999),
                  (43, NULL, 'הלכה', 25),
                  (716, 43, 'ראשונים', 70), (1148, 43, 'אחרונים', 75), (667, 43, 'מחברי זמננו', 80)
                """.trimIndent(),
            )
        }
        assertEquals(2, normalizeEraCategoryOrder(conn, logger))
        assertEquals(
            listOf("גאונים", "ראשונים", "אחרונים", "מחברי זמננו"),
            conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT title FROM category WHERE parentId = 546 AND title <> 'מורה נבוכים' ORDER BY orderIndex, title, id",
                ).use { rs -> buildList { while (rs.next()) add(rs.getString(1)) } }
            },
        )
        assertEquals(70, orderOf(conn, 716))
        assertEquals(0, normalizeEraCategoryOrder(conn, logger))
    }

    @Test
    fun theFileEntryPointCommitsTheChange() {
        val file = Files.createTempFile("era-order", ".db")
        try {
            DriverManager.getConnection("jdbc:sqlite:$file").use { conn ->
                createSchema(conn)
                conn.createStatement().use {
                    it.execute(
                        "INSERT INTO category(id, parentId, title, orderIndex) VALUES " +
                            "(1, NULL, 'שו״ת', 60), (2, 1, 'גאונים', 5), (3, 1, 'ראשונים', 10), (4, 1, 'מחברי זמננו', 999)",
                    )
                }
            }
            assertEquals(1, normalizeEraCategoryOrderInDatabase(file, logger))
            DriverManager.getConnection("jdbc:sqlite:$file").use { assertEquals(11, orderOf(it, 4)) }
        } finally {
            Files.deleteIfExists(file)
        }
    }

    private fun orderOf(conn: Connection, id: Long): Int =
        conn.createStatement().use { st ->
            st.executeQuery("SELECT orderIndex FROM category WHERE id = $id").use { rs -> rs.next(); rs.getInt(1) }
        }

    private fun createSchema(conn: Connection) {
        conn.createStatement().use {
            it.execute(
                "CREATE TABLE category (id INTEGER PRIMARY KEY, parentId INTEGER, title TEXT NOT NULL, " +
                    "orderIndex INTEGER NOT NULL DEFAULT 999)",
            )
        }
    }

    private fun withDatabase(block: (Connection) -> Unit) {
        DriverManager.getConnection("jdbc:sqlite::memory:").use { conn ->
            createSchema(conn)
            block(conn)
        }
    }
}
