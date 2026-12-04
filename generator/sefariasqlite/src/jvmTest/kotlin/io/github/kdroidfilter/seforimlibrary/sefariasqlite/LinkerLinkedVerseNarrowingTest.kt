package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateSnapshot
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateWriter
import io.github.kdroidfilter.seforimlibrary.common.buildstate.IdTable
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.lang.reflect.InvocationTargetException
import java.nio.file.Files
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** otzaria#4484: narrowing needs exact occurrence evidence, not a paragraph-level guess. */
class LinkerLinkedVerseNarrowingTest {
    private val ranText = "רקם וחגר. תרגום (בראשית טז) קדש וברד"
    private val citationStart = ranText.indexOf("בראשית טז")
    private val citationEnd = citationStart + "בראשית טז".length
    private val otherStart = ranText.indexOf("קדש")
    private val otherEnd = otherStart + "קדש".length

    private data class Hit(val book: Long, val index: Int, val start: Int, val end: Int, val rangeEnd: Int?)
    private data class SefariaLink(
        val verse: Pair<Int, Int>,
        val bibleIsSource: Boolean = true,
        val range: Boolean = false,
        val anchored: Boolean = true,
    )

    // Books: 1 Genesis, 2 Onkelos Genesis, 3 the Ran. Chapter 15 has 2 verses, chapter 16 has 16.
    private val chapters = listOf(15 to 2, 16 to 16)
    private val verseIndexes = chapters.flatMap { (chapter, count) -> (1..count).map { chapter to it } }
        .withIndex().associate { (index, verse) -> verse to index }
    private val ranAnchor = countVisibleCharsOf(citationStart) to countVisibleCharsOf(citationEnd)
    private fun countVisibleCharsOf(offset: Int) = countVisibleChars(ranText, offset)
    private fun index(chapter: Int, verse: Int) = verseIndexes.getValue(chapter to verse)

    @Test
    fun ranCitationOfTargumNarrowsToOnkelosVerseWithTheSameAnchor() {
        Fixture("Onkelos Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
            assertNull(fixture.run())
            assertEquals(listOf(Hit(2, index(16, 14), ranAnchor.first, ranAnchor.second, null)), fixture.hits())
            assertEquals(1, fixture.sefariaLinks(), "the separate Sefaria link stays as it was")
        }
    }

    @Test
    fun plainChapterCitationNarrowsToTheLinkedBibleVerseInEitherLinkDirection() {
        for (bibleIsSource in listOf(true, false)) {
            Fixture("Genesis 16", listOf(SefariaLink(16 to 14, bibleIsSource))).use { fixture ->
                assertNull(fixture.run())
                assertEquals(listOf(Hit(1, index(16, 14), ranAnchor.first, ranAnchor.second, null)), fixture.hits())
            }
        }
    }

    @Test
    fun ambiguousOrOutsideEvidenceKeepsTheChapter() {
        val chapter = Hit(1, index(16, 1), ranAnchor.first, ranAnchor.second, index(16, 16))
        for (links in listOf(
            emptyList(),
            listOf(SefariaLink(16 to 14), SefariaLink(16 to 15)),
            listOf(SefariaLink(15 to 2)),
            listOf(SefariaLink(16 to 14, range = true)),
            listOf(SefariaLink(16 to 14, bibleIsSource = false, range = true)),
            // A whole-chapter Sefaria link is stored at verse 1 without a range.
            listOf(SefariaLink(16 to 1)),
            listOf(SefariaLink(16 to 1), SefariaLink(16 to 14)),
        )) {
            Fixture("Genesis 16", links).use { fixture ->
                assertNull(fixture.run())
                assertEquals(listOf(chapter), fixture.hits(), links.toString())
            }
        }
    }

    @Test
    fun anotherCitationOfTheSameChapterOnTheLineKeepsTheChapter() {
        for (other in listOf("Genesis 16", "Onkelos Genesis 16:14", "Genesis 16:2-5", "Genesis 15:2-16:15")) {
            Fixture("Onkelos Genesis 16", listOf(SefariaLink(16 to 14)), otherTargetRef = other).use { fixture ->
                assertNull(fixture.run())
                assertEquals(Hit(2, index(16, 1), ranAnchor.first, ranAnchor.second, index(16, 16)), fixture.hits().first(), other)
            }
        }
        Fixture("Onkelos Genesis 16", listOf(SefariaLink(16 to 14)), otherTargetRef = "Genesis 15:2").use { fixture ->
            assertNull(fixture.run())
            assertEquals(Hit(2, index(16, 14), ranAnchor.first, ranAnchor.second, null), fixture.hits().first())
        }
    }

    @Test
    fun evidenceOnABibleLineOutsideTheSidecarIsReadFromTheDb() {
        // A heading-like Genesis line beyond the chapter, absent from the sidecar: outside evidence, not a veto.
        Fixture("Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
            fixture.addOffSidecarBibleEvidence(lineIndex = 40)
            assertNull(fixture.run())
            assertEquals(listOf(Hit(1, index(16, 14), ranAnchor.first, ranAnchor.second, null)), fixture.hits())
        }
    }

    @Test
    fun twoLinksToTheSameVerseStillNameOneVerse() {
        Fixture("Genesis 16", listOf(SefariaLink(16 to 14), SefariaLink(16 to 14, bibleIsSource = false))).use { fixture ->
            assertNull(fixture.run())
            assertEquals(listOf(Hit(1, index(16, 14), ranAnchor.first, ranAnchor.second, null)), fixture.hits())
        }
    }

    @Test
    fun aVerseLevelTargetIsNeverChanged() {
        Fixture("Genesis 16:3", listOf(SefariaLink(16 to 14))).use { fixture ->
            assertNull(fixture.run())
            assertEquals(listOf(Hit(1, index(16, 3), ranAnchor.first, ranAnchor.second, null)), fixture.hits())
        }
    }

    @Test
    fun reimportIsIdempotent() {
        Fixture("Onkelos Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
            assertNull(fixture.run())
            val hits = fixture.hits()
            val ids = fixture.linkerIds()
            assertNull(fixture.run())
            assertEquals(hits, fixture.hits())
            assertEquals(ids, fixture.linkerIds())
            assertEquals(1, fixture.sefariaLinks())
        }
    }

    @Test
    fun paragraphRelationAloneDoesNotIdentifyTheCitationOccurrence() {
        for (bibleIsSource in listOf(true, false)) {
            Fixture("Genesis 16", listOf(SefariaLink(16 to 14, bibleIsSource, anchored = false))).use { fixture ->
                assertNull(fixture.run())
                assertEquals(listOf(chapterHit()), fixture.hits())
            }
        }
    }

    @Test
    fun pointPartialNearbyLabelledOrWrongSideAnchorsCannotProveTheOccurrence() {
        for (sql in listOf(
            "UPDATE link_anchor SET charEnd = NULL",
            "UPDATE link_anchor SET charEnd = charStart",
            "UPDATE link_anchor SET charStart = charStart + 1",
            "UPDATE link_anchor SET charEnd = charEnd + 1",
            "UPDATE link_anchor SET charStart = charStart + 10, charEnd = charEnd + 10",
            "UPDATE link_anchor SET side = 0",
            "UPDATE link_anchor SET label = 'א'",
        )) {
            Fixture("Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
                fixture.execute(sql)
                assertNull(fixture.run(), sql)
                assertEquals(listOf(chapterHit()), fixture.hits(), sql)
            }
        }
    }

    @Test
    fun aHashlessLegacyCitationKeepsTheChapterEvenWithAnExactAnchor() {
        Fixture("Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
            fixture.editArtifacts { it.replace(",\"source_hash\":\"${linkerContentHash(ranText)}\"", "") }
            assertNull(fixture.run())
            assertEquals(listOf(chapterHit()), fixture.hits())
        }
    }

    @Test
    fun sourceRangeDoesNotProveWhichParagraphCitesTheVerse() {
        for (bibleIsSource in listOf(true, false)) {
            Fixture("Genesis 16", listOf(SefariaLink(16 to 14, bibleIsSource))).use { fixture ->
                fixture.execute("INSERT INTO line(id, bookId, lineIndex, content) VALUES (101, 3, 6, 'next paragraph')")
                fixture.execute("INSERT INTO link_range(linkId, side, endLineId, endLineIndex) VALUES " +
                    "(1, ${if (bibleIsSource) 1 else 0}, 101, 6)")
                assertNull(fixture.run())
                assertEquals(listOf(chapterHit()), fixture.hits())
            }
        }
    }

    @Test
    fun coveredSourceParagraphContributesAmbiguityInEitherDirection() {
        for (bibleIsSource in listOf(true, false)) {
            Fixture("Genesis 16", listOf(SefariaLink(16 to 14), SefariaLink(16 to 15, bibleIsSource))).use { fixture ->
                fixture.execute("INSERT INTO line(id, bookId, lineIndex, content) VALUES (99, 3, 4, 'previous paragraph')")
                if (bibleIsSource) fixture.execute("UPDATE link SET targetLineId=99, targetLineIndex=4 WHERE id=2")
                else fixture.execute("UPDATE link SET sourceLineId=99 WHERE id=2")
                val side = if (bibleIsSource) 1 else 0
                fixture.execute("INSERT INTO link_range(linkId, side, endLineId, endLineIndex) VALUES (2, $side, 100, 5)")
                fixture.execute("INSERT INTO link_coverage(lineId, linkId, side) VALUES (100, 2, $side)")
                assertNull(fixture.run())
                assertEquals(listOf(chapterHit()), fixture.hits())
            }
        }
    }

    @Test
    fun bibleRangeBeginningBeforeTheChapterStillContributesAmbiguity() {
        for (bibleIsSource in listOf(true, false)) {
            Fixture("Genesis 16", listOf(SefariaLink(16 to 14), SefariaLink(15 to 2, bibleIsSource, range = true))).use { fixture ->
                fixture.execute("UPDATE link_range SET endLineId=${1000 + index(16, 15)}, " +
                    "endLineIndex=${index(16, 15)} WHERE linkId=2")
                assertNull(fixture.run())
                assertEquals(listOf(chapterHit()), fixture.hits())
            }
        }
    }

    @Test
    fun staleBibleSidecarIdentityCannotNarrowAnIndependentlyValidTargumTarget() {
        Fixture("Onkelos Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
            fixture.execute("UPDATE line SET heRef = 'Genesis 16:15' WHERE id = ${1000 + index(16, 14)}")
            assertNull(fixture.run())
            assertEquals(listOf(chapterHit().copy(book = 2)), fixture.hits())
        }
    }

    @Test
    fun evidenceLookupUsesLineIndexesEvenWithoutPlannerStatistics() {
        Fixture("Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
            val plan = fixture.evidenceQueryPlan().joinToString("\n")
            assertTrue("idx_link_source_targetorder" in plan, plan)
            assertTrue("idx_link_target_line" in plan, plan)
            assertTrue("idx_link_target_book" !in plan && "idx_link_source_book" !in plan, plan)
            assertTrue("SCAN l" !in plan, plan)
        }
    }

    @Test
    fun prefixStrippingMapsOccurrenceEvidenceIntoTheStoredVisibleCoordinates() {
        for (prefix in listOf("(א) ", "<b>(א)</b> ")) {
            Fixture("Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
                fixture.setSourceContent(prefix + ranText)
                val visibleShift = countVisibleChars(prefix, prefix.length)
                fixture.execute("UPDATE link_anchor SET charStart=charStart+$visibleShift, charEnd=charEnd+$visibleShift")
                assertNull(fixture.run())
                assertEquals(listOf(Hit(1, index(16, 14), ranAnchor.first + visibleShift,
                    ranAnchor.second + visibleShift, null)), fixture.hits())
            }
        }
    }

    @Test
    fun oldLinkerAnchorsCannotReinforceNarrowingAfterSupportingEvidenceDisappears() {
        Fixture("Genesis 16", listOf(SefariaLink(16 to 14, anchored = false))).use { fixture ->
            assertNull(fixture.run())
            val chapterIds = fixture.linkerIds()
            assertEquals(listOf(chapterHit()), fixture.hits())
            fixture.execute("INSERT INTO link_anchor(linkId, side, charStart, charEnd) VALUES " +
                "(1, 1, ${ranAnchor.first}, ${ranAnchor.second})")
            assertNull(fixture.run())
            assertEquals(listOf(Hit(1, index(16, 14), ranAnchor.first, ranAnchor.second, null)), fixture.hits())
            fixture.execute("DELETE FROM link_anchor WHERE linkId=1")
            assertNull(fixture.run())
            assertEquals(listOf(chapterHit()), fixture.hits())
            assertEquals(chapterIds, fixture.linkerIds(), "fallback restores the original stable chapter link id")
        }
    }

    @Test
    fun occurrenceProofWorksWithSplitLineContent() {
        Fixture("Genesis 16", listOf(SefariaLink(16 to 14)), splitContent = true).use { fixture ->
            assertNull(fixture.run())
            assertEquals(listOf(Hit(1, index(16, 14), ranAnchor.first, ranAnchor.second, null)), fixture.hits())
        }
    }

    @Test
    fun narrowingToSelfDoesNotDeleteAnExistingChapterCitation() {
        Fixture("Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
            val verseLine = 1000 + index(16, 14)
            fixture.setSourceContent(ranText, verseLine.toLong())
            fixture.execute("UPDATE link SET targetLineId=$verseLine, targetBookId=1, " +
                "targetLineIndex=${index(16, 14)} WHERE id=1")
            fixture.editRecords { it.copy(book_key = ArtifactBookKey("Sefaria", "בראשית"), line_index = index(16, 14)) }
            assertNull(fixture.run())
            assertEquals(listOf(chapterHit()), fixture.hits())
        }
    }

    @Test
    fun relationsFromOtherSourcesCannotBecomeSefariaOccurrenceProof() {
        Fixture("Genesis 16", listOf(SefariaLink(16 to 14))).use { fixture ->
            fixture.execute("INSERT INTO source(id, name) VALUES (99, 'MoreBooks')")
            fixture.execute("UPDATE book SET sourceId=99 WHERE id=3")
            fixture.editRecords { it.copy(book_key = it.book_key.copy(source_name = "MoreBooks")) }
            assertNull(fixture.run())
            assertEquals(listOf(chapterHit()), fixture.hits())
        }
    }

    private fun chapterHit() = Hit(1, index(16, 1), ranAnchor.first, ranAnchor.second, index(16, 16))

    @Test
    fun onlyChapterCitationsOfTanakhAndMirroredTargumsQualify() {
        assertEquals(BibleChapterCitation("Onkelos Genesis", "Genesis", 16), bibleChapterCitation("Onkelos Genesis 16"))
        assertEquals(BibleChapterCitation("I Samuel", "I Samuel", 2), bibleChapterCitation(" I Samuel  2 "))
        assertEquals(BibleChapterCitation("Targum Jonathan on Joshua", "Joshua", 5),
            bibleChapterCitation("Targum Jonathan on Joshua 5"))
        for (other in listOf("Genesis 16:14", "Genesis 16-17", "Onkelos Joshua 5", "Rashi on Genesis 16",
            "Berakhot 2", "Genesis", "Genesis 0", "Genesis 999999999999999999999")) assertNull(bibleChapterCitation(other), other)
        assertEquals("Genesis" to 16, citedBibleChapter("Onkelos Genesis 16:14-17:2"))
        assertNull(citedBibleChapter("Rashi on Genesis 16:14"))
        assertNull(citedBibleChapter("Genesis 999999999999999999999:14"))
        assertEquals("Genesis" to (15..17), citedBibleChapterScope("Onkelos Genesis 15:2-17:3"))
        assertEquals("Genesis" to (16..16), citedBibleChapterScope("Genesis 16:2-5"))
        assertEquals("Genesis" to (1..Int.MAX_VALUE), citedBibleChapterScope("Genesis 16:2-unknown"))
        val ran = BibleChapterCitation("Onkelos Genesis", "Genesis", 16)
        assertEquals("Onkelos Genesis 16:14", linkedVerseTargetRef(ran, listOf(14, 14)))
        assertNull(linkedVerseTargetRef(ran, emptyList()))
        assertNull(linkedVerseTargetRef(ran, listOf(14, 15)))
        assertNull(linkedVerseTargetRef(ran, listOf(14, null)))
    }

    private inner class Fixture(
        targetRef: String,
        sefariaLinks: List<SefariaLink>,
        otherTargetRef: String? = null,
        splitContent: Boolean = false,
    ) : AutoCloseable {
        private val directory = Files.createTempDirectory("linkerLinkedVerse")
        private val db = directory.resolve("seforim.db")
        private val artifacts = Files.createDirectory(directory.resolve("artifacts"))
        private val buildState = directory.resolve("seforim.db.buildstate")
        private val sidecar = directory.resolve("sidecar.tsv")
        private val linkerTypeId: Long
        private val ranLineId = 100L
        private fun lineId(book: Long, index: Int) = book * 1000 + index

        init {
            val bibleBooks = listOf(Triple(1L, "Genesis", "בראשית"), Triple(2L, "Onkelos Genesis", "תרגום אונקלוס על בראשית"))
            val repo = SeforimRepository(db.toString(), JdbcSqliteDriver(url = "jdbc:sqlite:$db"))
            try {
                runBlocking {
                    val sefaria = repo.insertSource("Sefaria")
                    val category = repo.insertCategory(Category(0, null, "Fixture", level = 0, order = 1))
                    for ((id, _, he) in bibleBooks + Triple(3L, "Ran on Gittin", "ר\"ן על גיטין")) {
                        repo.insertBook(Book(id = id, categoryId = category, sourceId = sefaria, title = he, heRef = he))
                    }
                    repo.insertLinesBatch(bibleBooks.flatMap { (book, en, _) ->
                        verseIndexes.map { (verse, index) ->
                            Line(id = lineId(book, index), bookId = book, lineIndex = index, content = "פסוק",
                                heRef = "$en ${verse.first}:${verse.second}")
                        }
                    } + Line(id = ranLineId, bookId = 3, lineIndex = 5, content = ranText, heRef = "Ran on Gittin 1a:3"))
                    repo.executeRawQuery("INSERT INTO connection_type(name) VALUES ('LINKER')")
                    repo.executeRawQuery("INSERT INTO connection_type(name) VALUES ('OTHER')")
                }
            } finally {
                repo.close()
            }
            linkerTypeId = scalar("SELECT id FROM connection_type WHERE name = 'LINKER'")
            val otherTypeId = scalar("SELECT id FROM connection_type WHERE name = 'OTHER'")
            sefariaLinks.forEachIndexed { i, link ->
                val verseLine = lineId(1, index(link.verse.first, link.verse.second))
                val verseIndex = index(link.verse.first, link.verse.second)
                val (source, target, targetIndex) = if (link.bibleIsSource) Triple(verseLine, ranLineId, 5)
                else Triple(ranLineId, verseLine, verseIndex)
                val (sourceBook, targetBook) = if (link.bibleIsSource) 1 to 3 else 3 to 1
                execute("INSERT INTO link(id, sourceBookId, targetBookId, sourceLineId, targetLineId, targetLineIndex, " +
                    "targetBookOrderIndex, connectionTypeId) VALUES (${i + 1}, $sourceBook, $targetBook, $source, $target, " +
                    "$targetIndex, 0, $otherTypeId)")
                if (link.range) {
                    execute("INSERT INTO link_range(linkId, side, endLineId, endLineIndex) VALUES " +
                        "(${i + 1}, ${if (link.bibleIsSource) 0 else 1}, ${verseLine + 1}, ${verseIndex + 1})")
                }
                if (link.anchored) {
                    execute("INSERT INTO link_anchor(linkId, side, charStart, charEnd) VALUES " +
                        "(${i + 1}, ${if (link.bibleIsSource) 1 else 0}, ${ranAnchor.first}, ${ranAnchor.second})")
                }
            }
            BuildStateWriter().write(BuildStateSnapshot.empty().copy(
                lookups = mapOf(IdTable.CONNECTION_TYPE to mapOf("LINKER" to linkerTypeId)),
            ), buildState)
            val refs = bibleBooks.flatMap { (_, en, _) ->
                verseIndexes.map { (verse, index) ->
                    val ref = "$en ${verse.first}:${verse.second}"
                    RefEntry(ref, ref, en, index + 1)
                }
            }
            writeLinkerSidecar(sidecar.toString(), refs,
                bibleBooks.flatMap { (book, en, _) -> verseIndexes.values.map { (en to it) to lineId(book, it) } }.toMap(),
                bibleBooks.associate { (_, en, he) -> en to he }, "Sefaria")
            val firstRecord =
                """{"book_key":{"source_name":"Sefaria","canonical_he_title":"ר\"ן על גיטין"},""" +
                    """"line_index":5,"start":$citationStart,"end":$citationEnd,"target_ref":"$targetRef",""" +
                    """"source_hash":"${linkerContentHash(ranText)}"}""" + "\n"
            val otherRecord = otherTargetRef?.let {
                """{"book_key":{"source_name":"Sefaria","canonical_he_title":"ר\"ן על גיטין"},""" +
                    """"line_index":5,"start":$otherStart,"end":$otherEnd,"target_ref":"$it",""" +
                    """"source_hash":"${linkerContentHash(ranText)}"}""" + "\n"
            }.orEmpty()
            Files.writeString(artifacts.resolve("ran.jsonl"), firstRecord + otherRecord)
            if (splitContent) {
                execute("CREATE TABLE line_content (id INTEGER PRIMARY KEY NOT NULL, content TEXT NOT NULL)")
                execute("INSERT INTO line_content SELECT id, content FROM line")
                execute("ALTER TABLE line DROP COLUMN content")
            }
        }

        fun run(): Throwable? {
            val properties = mapOf(
                "seforimDb" to db.toString(), "linkerArtifacts" to artifacts.toString(),
                "linkerSidecar" to sidecar.toString(), "buildStatePath" to buildState.toString(), "linkerStrict" to "false",
            )
            val saved = properties.keys.associateWith(System::getProperty)
            val severity = Logger.config.minSeverity
            return try {
                properties.forEach { (key, value) -> System.setProperty(key, value) }
                val main = Class.forName("io.github.kdroidfilter.seforimlibrary.sefariasqlite.GenerateLinkerLinksKt")
                    .getMethod("main", Array<String>::class.java)
                runCatching { main.invoke(null, arrayOf<String>() as Any) }.exceptionOrNull()
                    ?.let { (it as? InvocationTargetException)?.cause ?: it }
            } finally {
                saved.forEach { (key, value) ->
                    if (value == null) System.clearProperty(key) else System.setProperty(key, value)
                }
                Logger.setMinSeverity(severity)
            }
        }

        fun hits(): List<Hit> = query(
            "SELECT l.targetBookId, l.targetLineIndex, a.charStart, a.charEnd, r.endLineIndex FROM link l " +
                "JOIN link_anchor a ON a.linkId = l.id LEFT JOIN link_range r ON r.linkId = l.id AND r.side = 1 " +
                "WHERE l.connectionTypeId = $linkerTypeId ORDER BY a.charStart",
        ) { Hit(it.getLong(1), it.getInt(2), it.getInt(3), it.getInt(4), it.getObject(5)?.let { _ -> it.getInt(5) }) }

        fun linkerIds(): List<Long> = query("SELECT id FROM link WHERE connectionTypeId = $linkerTypeId ORDER BY id") { it.getLong(1) }

        fun sefariaLinks(): Long = scalar("SELECT COUNT(*) FROM link WHERE connectionTypeId <> $linkerTypeId")

        private fun <T> query(sql: String, row: (java.sql.ResultSet) -> T): List<T> =
            DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
                connection.createStatement().use { statement ->
                    statement.executeQuery(sql).use { result -> buildList { while (result.next()) add(row(result)) } }
                }
            }

        fun addOffSidecarBibleEvidence(lineIndex: Int) {
            val otherTypeId = scalar("SELECT id FROM connection_type WHERE name = 'OTHER'")
            val line = lineId(1, lineIndex)
            execute("INSERT INTO line(id, bookId, lineIndex, content, heRef) VALUES ($line, 1, $lineIndex, 'כותרת', NULL)")
            execute("INSERT INTO link(id, sourceBookId, targetBookId, sourceLineId, targetLineId, targetLineIndex, " +
                "targetBookOrderIndex, connectionTypeId) VALUES (900, 1, 3, $line, $ranLineId, 5, 0, $otherTypeId)")
        }

        fun editArtifacts(transform: (String) -> String) {
            val path = artifacts.resolve("ran.jsonl")
            Files.writeString(path, transform(Files.readString(path)))
        }

        fun editRecords(transform: (ArtifactRecord) -> ArtifactRecord) = editArtifacts { text ->
            text.lineSequence().filter { it.isNotBlank() }
                .joinToString("\n", postfix = "\n") { Json.encodeToString(transform(Json.decodeFromString<ArtifactRecord>(it))) }
        }

        fun setSourceContent(content: String, lineId: Long = 100) = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
            connection.prepareStatement("UPDATE line SET content = ? WHERE id = ?").use { statement ->
                statement.setString(1, content)
                statement.setLong(2, lineId)
                statement.executeUpdate()
            }
        }

        fun evidenceQueryPlan(): List<String> = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
            connection.prepareStatement("EXPLAIN QUERY PLAN $LINKED_VERSE_EVIDENCE_SQL").use { statement ->
                for (i in 1..11) statement.setLong(i, 1)
                statement.executeQuery().use { rows -> buildList { while (rows.next()) add(rows.getString(4)) } }
            }
        }

        fun execute(sql: String) = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
            connection.createStatement().use { it.execute(sql) }
        }

        private fun scalar(sql: String): Long = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery(sql).use { result -> check(result.next()); result.getLong(1) }
            }
        }

        override fun close() { directory.toFile().deleteRecursively() }
    }
}
