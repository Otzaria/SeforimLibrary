package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import java.sql.Connection
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class HavroutaSandwichRunsTest {
    private val logger = Logger.withTag("HavroutaSandwichRunsTest")

    // Yevamot 95b in library v41/v42: lines 15631 and 15638 quote "יבמות, צה:, ד" and the six
    // paragraphs of the introduction between them had no link (otzaria#6604).
    @Test
    fun paragraphsBetweenTwoQuotesOfOneLineGetThatLinkAsARange() = fixture(
        listOf("ציטוט א", "הקדמה 1", "הקדמה 2", "ציטוט א שוב"),
        links = listOf(0 to 10, 3 to 10),
    ) { conn ->
        assertEquals(2, extendHavroutaSandwichRuns(conn, logger))
        assertEquals(listOf("1|1|102|2"), rows(conn, "SELECT linkId, side, endLineId, endLineIndex FROM link_range"))
        assertEquals(listOf("101|1|1", "102|1|1"), rows(conn, "SELECT lineId, linkId, side FROM link_coverage ORDER BY lineId"))
        // A second run changes nothing.
        assertEquals(0, extendHavroutaSandwichRuns(conn, logger))
        assertEquals(2L, count(conn, "link_coverage"))
    }

    @Test
    fun neighboursOnDifferentLinesLeaveTheRunAlone() = fixture(
        listOf("ציטוט א", "שנינו במשנתנו", "ציטוט ב"),
        links = listOf(0 to 10, 2 to 11),
    ) { conn -> assertNothingExtended(conn) }

    @Test
    fun runsAtTheEdgesOfTheBookAreLeftAlone() = fixture(
        listOf("פתיחה", "ציטוט א", "סיום"),
        links = listOf(1 to 10),
    ) { conn -> assertNothingExtended(conn) }

    @Test
    fun aHeadingOrASectionLabelInsideTheRunLeavesItAlone() {
        for (label in listOf("<h3>דף צה:</h3>", "<b>מתניתין:</b>", "מַתְנִי׳", "משנה:", "<big><b>גמרא:</b></big>")) fixture(
            listOf("ציטוט א", "הסבר", label, "ציטוט א שוב"),
            links = listOf(0 to 10, 3 to 10),
        ) { conn -> assertNothingExtended(conn, label) }
    }

    @Test
    fun differentTargetSetsOrAnExistingRangeLeaveTheRunAlone() {
        fixture(listOf("ציטוט", "הסבר", "ציטוט"), links = listOf(0 to 10, 0 to 11, 2 to 10)) { conn ->
            assertNothingExtended(conn)
        }
        fixture(listOf("ציטוט", "הסבר", "ציטוט", "עוד"), links = listOf(0 to 10, 2 to 10)) { conn ->
            conn.createStatement().use { it.execute("INSERT INTO link_range VALUES (1, 1, 101, 1)") }
            assertEquals(0, extendHavroutaSandwichRuns(conn, logger))
            assertEquals(0L, count(conn, "link_coverage"))
        }
    }

    @Test
    fun linkerCitationsDoNotCountAsAnExplanation() = fixture(
        listOf("ציטוט א", "הסבר עם מראה מקום", "ציטוט א שוב"),
        links = listOf(0 to 10, 2 to 10),
    ) { conn ->
        conn.createStatement().use { st ->
            st.execute(
                "INSERT INTO link(id, sourceBookId, targetBookId, sourceLineId, targetLineId, targetLineIndex, " +
                    "targetBookOrderIndex, connectionTypeId) VALUES (50, 2, 1, 101, 11, 1, 0, 2)",
            )
        }
        assertEquals(1, extendHavroutaSandwichRuns(conn, logger))
    }

    @Test
    fun existingBaseMappingsInEitherDirectionTakePrecedence() {
        for (reverse in listOf(false, true)) fixture(
            listOf("ציטוט", "הסבר עם קישור קיים", "ציטוט"),
            links = listOf(0 to 10, 2 to 10),
        ) { conn ->
            conn.createStatement().use { st ->
                st.execute("INSERT INTO connection_type(id, name) VALUES (3, 'REFERENCE')")
                val endpoints = if (reverse) "2, 1, 101, 11" else "1, 2, 11, 101"
                st.execute(
                    "INSERT INTO link(id, sourceBookId, targetBookId, sourceLineId, targetLineId, " +
                        "targetLineIndex, targetBookOrderIndex, connectionTypeId) VALUES (50, $endpoints, 1, 0, 3)",
                )
            }
            assertNothingExtended(conn)
        }
    }

    @Test
    fun missingLineIndicesDoNotCreateARangeOverUnseenText() = fixture(
        listOf("ציטוט", "הסבר", "ציטוט"), links = listOf(0 to 10, 2 to 10),
    ) { conn ->
        conn.createStatement().use { it.execute("UPDATE line SET lineIndex = lineIndex + 10 WHERE id >= 101") }
        assertNothingExtended(conn)
    }

    @Test
    fun neighboursWithDifferentBaseRangesAreNotEquivalent() = fixture(
        listOf("ציטוט", "הסבר", "ציטוט"), links = listOf(0 to 10, 2 to 10),
    ) { conn ->
        conn.createStatement().use { it.execute("INSERT INTO link_range VALUES (2, 0, 11, 1)") }
        assertEquals(0, extendHavroutaSandwichRuns(conn, logger))
        assertEquals(1L, count(conn, "link_range"))
        assertEquals(0L, count(conn, "link_coverage"))
    }

    @Test
    fun failedCoverageInsertionRollsBackTheWholeExtension() = fixture(
        listOf("ציטוט", "הסבר", "ציטוט"), links = listOf(0 to 10, 2 to 10),
    ) { conn ->
        conn.createStatement().use {
            it.execute("CREATE TRIGGER reject_coverage BEFORE INSERT ON link_coverage BEGIN SELECT RAISE(ABORT, 'test failure'); END")
        }
        assertFailsWith<java.sql.SQLException> { extendHavroutaSandwichRuns(conn, logger) }
        assertEquals(0L, count(conn, "link_range"))
        assertEquals(0L, count(conn, "link_coverage"))
        assertTrue(conn.autoCommit)
    }

    @Test
    fun mappedLinesAreReadThroughTheBooksOwnLinksWithoutPlannerStatistics() = fixture(emptyList(), emptyList()) { conn ->
        val plan = conn.prepareStatement("EXPLAIN QUERY PLAN $HAVROUTA_BASE_MAPPED_LINES_SQL").use { st ->
            for (parameter in 1..4) st.setLong(parameter, 2)
            st.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.getString(4)) } }
        }.joinToString("\n")
        assertTrue("idx_link_target_book" in plan && "idx_link_source_book" in plan, plan)
        assertTrue("idx_link_type_" !in plan, plan)
    }

    private fun assertNothingExtended(conn: Connection, message: String? = null) {
        assertEquals(0, extendHavroutaSandwichRuns(conn, logger), message)
        assertEquals(0L, count(conn, "link_range"), message)
        assertEquals(0L, count(conn, "link_coverage"), message)
    }

    /** Book 1 = the tractate (lines 10, 11), book 2 = its Havrouta (lines 100+i). [links]: (Havrouta index, Talmud line). */
    private fun fixture(commentary: List<String>, links: List<Pair<Int, Int>>, check: (Connection) -> Unit) {
        JdbcSqliteDriver("jdbc:sqlite::memory:").use { driver ->
            SeforimDb.Schema.create(driver)
            val conn = driver.getConnection()
            conn.createStatement().use { st ->
                st.execute("INSERT INTO source(id, name) VALUES (1, 'Sefaria'), (2, 'ToratEmet')")
                st.execute("INSERT INTO category(id, title) VALUES (1, 'תלמוד')")
                st.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (1, 1, 1, 'יבמות'), (2, 1, 2, 'חברותא על יבמות')")
                st.execute("INSERT INTO connection_type(id, name) VALUES (1, 'COMMENTARY'), (2, 'LINKER')")
                st.execute("INSERT INTO line(id, bookId, lineIndex, content) VALUES (10, 1, 0, 'שורה א'), (11, 1, 1, 'שורה ב')")
            }
            conn.prepareStatement("INSERT INTO line(id, bookId, lineIndex, content) VALUES (?, 2, ?, ?)").use { st ->
                commentary.forEachIndexed { i, text ->
                    st.setLong(1, 100L + i); st.setInt(2, i); st.setString(3, text); st.addBatch()
                }
                st.executeBatch()
            }
            conn.createStatement().use { st ->
                links.forEachIndexed { n, (index, base) ->
                    st.execute(
                        "INSERT INTO link(id, sourceBookId, targetBookId, sourceLineId, targetLineId, targetLineIndex, " +
                            "targetBookOrderIndex, connectionTypeId) VALUES (${n + 1}, 1, 2, $base, ${100 + index}, $index, 0, 1)",
                    )
                }
            }
            check(conn)
        }
    }

    private fun rows(conn: Connection, sql: String): List<String> = conn.createStatement().use { st ->
        st.executeQuery(sql).use { rs ->
            val columns = rs.metaData.columnCount
            buildList { while (rs.next()) add((1..columns).joinToString("|") { rs.getString(it) }) }
        }
    }

    private fun count(conn: Connection, table: String): Long = conn.createStatement().use { st ->
        st.executeQuery("SELECT COUNT(*) FROM $table").use { rs -> rs.next(); rs.getLong(1) }
    }
}
