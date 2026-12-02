package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateSnapshot
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateWriter
import io.github.kdroidfilter.seforimlibrary.common.buildstate.IdTable
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.lang.reflect.InvocationTargetException
import java.nio.file.Files
import java.sql.DriverManager
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** The same pinned source/heading/record fixture is consumed by LinkerToOtzaria. */
class LocalLinkerHeadingIntegrationTest {
    private val corpus = Json.parseToJsonElement(checkNotNull(javaClass.getResource(
        "/linker/issue-4901-relative-targets.json",
    )).readText()).jsonObject
    private val sourceTitle = corpus.getValue("book_key").jsonObject.getValue("canonical_he_title").jsonPrimitive.content
    private val sourceContent = corpus.getValue("source_content").jsonPrimitive.content
    private val contextRef = corpus.getValue("context_ref").jsonPrimitive.content
    private val records = corpus.getValue("records").jsonArray.map { it.jsonObject }
    private val headings = corpus.getValue("headings").jsonArray.map {
        val row = it.jsonObject
        Heading(row.getValue("line_index").jsonPrimitive.int, row.getValue("content").jsonPrimitive.content)
    }
    private val targetHeading = headings.single { it.index == 220 }
    private val targetSection = corpus.getValue("target_section").jsonObject
    private val targetSectionEnd = targetSection.getValue("end_line_index").jsonPrimitive.int
    private val targetBodyLines = targetSection.getValue("lines").jsonArray.map {
        val row = it.jsonObject
        ContentLine(row.getValue("line_index").jsonPrimitive.int, row.getValue("content").jsonPrimitive.content)
    }.filterNot { line -> headings.any { it.index == line.index } }

    private data class Heading(val index: Int, val content: String, val id: Long = 1000L + index)
    private data class ContentLine(val index: Int, val content: String, val id: Long = 20000L + index)
    private data class Hit(val book: Long, val index: Int, val start: Int, val end: Int)
    private data class RangeHit(val book: Long, val start: Int, val end: Int)
    private val legacyHits = listOf(Hit(2, 0, 340, 351), Hit(2, 1, 740, 751), Hit(3, 0, 908, 918))

    private fun changedFirst(change: (MutableMap<String, JsonElement>) -> Unit): List<JsonObject> {
        val first = records.first().toMutableMap()
        change(first)
        return listOf(JsonObject(first)) + records.drop(1)
    }

    @Test
    fun issue4901ImportsSelfGemaraAndNamedCommentaryIntoTheirOwnBooks() {
        for (split in listOf(false, true)) {
            Fixture(splitContent = split).use { fixture ->
                assertNull(fixture.run(), "split content: $split")
                assertEquals(listOf(Hit(1, 220, 202, 211)) + legacyHits, fixture.hits())
                assertEquals(listOf(RangeHit(1, 220, targetSectionEnd)), fixture.ranges())
                assertEquals((220..232).toList(), fixture.localPreviewIndexes())
                val ids = fixture.linkIds()
                assertNull(fixture.run())
                assertEquals(ids, fixture.linkIds(), "deterministic LINKER rebuild")
            }
        }
    }

    @Test
    fun aHeadingCanMoveWithoutPuttingItsOldLineIndexInTheTargetRef() {
        val moved = headings.map { if (it.index == 220) it.copy(index = 221) else it }
        Fixture(bookHeadings = moved, bookLines = targetBodyLines.filterNot { it.index == 221 }).use { fixture ->
            assertNull(fixture.run())
            assertEquals(listOf(Hit(1, 221, 202, 211)) + legacyHits, fixture.hits())
            assertEquals(listOf(RangeHit(1, 221, targetSectionEnd)), fixture.ranges())
        }
    }

    @Test
    fun localPreviewIncludesSubheadingsButStopsBeforeAPeerOrHigherHeading() {
        for (boundary in listOf("<h2>דף ט.</h2>", "<h1>פרק אחר</h1>")) {
            Fixture(bookHeadings = listOf(targetHeading, Heading(222, "<h3>נושא</h3>"), Heading(225, boundary)),
                bookLines = listOf(ContentLine(221, "תחילה"), ContentLine(223, "גוף"),
                    ContentLine(224, "סוף"), ContentLine(226, "מחוץ לטווח"))).use { fixture ->
                assertNull(fixture.run())
                assertEquals(listOf(RangeHit(1, 220, 224)), fixture.ranges())
                assertEquals((220..224).toList(), fixture.localPreviewIndexes())
            }
        }
    }

    @Test
    fun aFinalHeadingEndsAtTheLastLineAndAnEmptySectionStaysOneLine() {
        Fixture(bookHeadings = listOf(targetHeading)).use { fixture ->
            assertNull(fixture.run())
            assertEquals(listOf(RangeHit(1, 220, 352)), fixture.ranges())
        }
        Fixture(bookHeadings = listOf(targetHeading, Heading(221, "<h2>דף ט.</h2>")),
            bookLines = emptyList()).use { fixture ->
            assertNull(fixture.run())
            assertEquals(emptyList(), fixture.ranges())
            assertEquals(listOf(220), fixture.localPreviewIndexes())
        }
    }

    @Test
    fun missingChangedAndDuplicateHeadingsDropOnlyTheLocalReference() {
        for (changed in listOf(
            headings.filterNot { it.index == 220 },
            headings.map { if (it.index == 220) it.copy(content = "<h2>דף ט.</h2>") else it },
            headings + targetHeading.copy(index = 3500, id = 4500),
        )) {
            Fixture(bookHeadings = changed).use { fixture ->
                assertNull(fixture.run())
                assertEquals(legacyHits, fixture.hits())
            }
        }
    }

    @Test
    fun identicalHeadingsInAnotherBookOrSourceDoNotProveTheRequestedBookKey() {
        val target = records.first().getValue("target_ref").jsonPrimitive.content
        val parts = target.split('/')
        val foreignRefs = listOf(
            target.replace("v1/DictaToOtzaria/", "v1/OtherSource/"),
            listOf(parts[0], parts[1], "OtherBook", parts[3]).joinToString("/"),
        )
        for (foreign in foreignRefs) {
            Fixture(artifactRecords = changedFirst { it["target_ref"] = JsonPrimitive(foreign) }).use { fixture ->
                assertNull(fixture.run())
                assertEquals(legacyHits, fixture.hits())
            }
        }
    }

    @Test
    fun localTargetsStillRequireSourceHashContextAndDirection() {
        val variants = listOf(
            changedFirst { it.remove("source_hash") },
            changedFirst { it["source_hash"] = JsonPrimitive("0".repeat(16)) },
            changedFirst { it["context_ref"] = JsonPrimitive("stale context") },
            changedFirst { it.remove("context_ref"); it.remove("relative_direction") },
            changedFirst { it["relative_direction"] = JsonPrimitive("below") },
        )
        for (variant in variants) {
            Fixture(artifactRecords = variant).use { fixture ->
                assertNull(fixture.run())
                assertEquals(legacyHits, fixture.hits())
            }
        }
    }

    @Test
    fun aMatchingHashOfOrdinaryTextOrAnIncompleteHeadingIsNotATarget() {
        for (content in listOf("דף ח:", "prefix <h2>דף ח:</h2>", "<h2>דף ח:</h3>")) {
            val changed = changedFirst {
                val prefix = it.getValue("target_ref").jsonPrimitive.content.substringBeforeLast('/')
                it["target_ref"] = JsonPrimitive("$prefix/${linkerContentHash(content)}")
            }
            Fixture(artifactRecords = changed,
                bookHeadings = headings.map { if (it.index == 220) it.copy(content = content) else it }).use { fixture ->
                assertNull(fixture.run())
                assertEquals(legacyHits, fixture.hits())
            }
        }
    }

    @Test
    fun anAmbiguousSourceBookKeyCannotChooseEitherIdenticalBook() {
        Fixture(artifactRecords = records.take(1), duplicateSourceBookKey = true).use { fixture ->
            assertNull(fixture.run())
            assertEquals(emptyList(), fixture.hits())
        }
    }

    @Test
    fun theLocalNamespaceRequiresCanonicalUtf8ComponentsAndAnExactVersion() {
        val valid = records.first().getValue("target_ref").jsonPrimitive.content
        assertEquals(LocalHeadingTarget("DictaToOtzaria", sourceTitle, "d3547c64d6f3c753"), parseLocalHeadingTarget(valid))
        assertEquals(LocalHeadingTarget("source /+?%~*", "title א 😀", "d3547c64d6f3c753"), parseLocalHeadingTarget(
            "otzaria-heading:v1/source%20%2F%2B%3F%25~%2A/title%20%D7%90%20%F0%9F%98%80/d3547c64d6f3c753"))
        for (invalid in listOf(
            "Yevamot 8b", valid.replace(":v1/", ":v2/"), "$valid/extra",
            valid.replace("%D7", "%d7"), valid.replace("%20", "+"),
            valid.replace("DictaToOtzaria", ""), valid.replace("DictaToOtzaria", "%FF"),
            valid.replace("DictaToOtzaria", "%Q0"), valid.dropLast(1), valid.dropLast(1) + "G",
        )) assertNull(parseLocalHeadingTarget(invalid), invalid)
    }

    @Test
    fun headingLevelsMatchTheProducerWithUnicodeWhitespace() {
        for (whitespace in listOf(" ", "\u00a0", "\u0085", "\u001c", "\u202f")) {
            assertEquals(2, localHeadingLevel("$whitespace<h2>דף ח:</h2>$whitespace"))
        }
        assertNull(localHeadingLevel("prefix <h2>דף ח:</h2>"))
        assertNull(localHeadingLevel("<h2>דף ח:</h3>"))
    }

    @Test
    fun unknownNamespaceVersionsAreSkippedWithoutBreakingOtherRecords() {
        Fixture(artifactRecords = changedFirst {
            it["target_ref"] = JsonPrimitive(it.getValue("target_ref").jsonPrimitive.content.replace(":v1/", ":v99/"))
        }).use { fixture ->
            assertNull(fixture.run())
            assertEquals(legacyHits, fixture.hits())
        }
    }

    @Test
    fun theLegacySefariaResolverDoesNotMisinterpretLocalTargetRefs() {
        val refs = listOf(RefEntry("Yevamot 39a", "Yevamot 39a", "Yevamot", 1))
        val byCanonical = refs.groupBy { canonicalCitation(it.ref) }
        val sections = SectionRefIndex.build(refs)
        assertNull(resolveLinkerTarget(records.first().getValue("target_ref").jsonPrimitive.content, byCanonical, sections))
        assertEquals(refs.single(), resolveLinkerTarget("Yevamot 39a", byCanonical, sections)?.first)
    }

    private inner class Fixture(
        artifactRecords: List<JsonObject> = records,
        bookHeadings: List<Heading> = headings,
        bookLines: List<ContentLine> = targetBodyLines,
        splitContent: Boolean = false,
        duplicateSourceBookKey: Boolean = false,
    ) : AutoCloseable {
        private val directory = Files.createTempDirectory("localLinkerHeading")
        private val db = directory.resolve("seforim.db")
        private val artifacts = Files.createDirectory(directory.resolve("artifacts"))
        private val buildState = directory.resolve("seforim.db.buildstate")
        private val sidecar = directory.resolve("sidecar.tsv")
        private val linkerTypeId: Long

        init {
            val repo = SeforimRepository(db.toString(), JdbcSqliteDriver(url = "jdbc:sqlite:$db"))
            try {
                runBlocking {
                    val ownSource = repo.insertSource("DictaToOtzaria")
                    val sefaria = repo.insertSource("Sefaria")
                    val otherSource = repo.insertSource("OtherSource")
                    val category = repo.insertCategory(Category(0, null, "Fixture", level = 0, order = 1))
                    val books = listOf(
                        Triple(1L, sourceTitle, ownSource),
                        Triple(2L, "יבמות", sefaria),
                        Triple(3L, "תוספות על יבמות", sefaria),
                        Triple(4L, "OtherBook", ownSource),
                        Triple(5L, sourceTitle, otherSource),
                    ) + if (duplicateSourceBookKey) listOf(Triple(6L, sourceTitle, ownSource)) else emptyList()
                    for ((id, title, source) in books) {
                        repo.insertBook(Book(id = id, categoryId = category, sourceId = source, title = title, heRef = title))
                    }
                    repo.insertLinesBatch(bookHeadings.map {
                        Line(id = it.id, bookId = 1, lineIndex = it.index, content = it.content, heRef = "$sourceTitle ${it.index + 1}")
                    } + bookLines.map {
                        Line(id = it.id, bookId = 1, lineIndex = it.index, content = it.content, heRef = "$sourceTitle ${it.index + 1}")
                    } + listOf(
                        Line(id = 100, bookId = 1, lineIndex = 352, content = sourceContent, heRef = contextRef),
                        Line(id = 5000, bookId = 2, lineIndex = 0, content = "target", heRef = "Yevamot 39a"),
                        Line(id = 5001, bookId = 2, lineIndex = 1, content = "target", heRef = "Yevamot 78a"),
                        Line(id = 6000, bookId = 3, lineIndex = 0, content = "target", heRef = "Tosafot on Yevamot 8b"),
                        Line(id = 7000, bookId = 4, lineIndex = 220, content = targetHeading.content, heRef = "OtherBook 221"),
                        Line(id = 8000, bookId = 5, lineIndex = 220, content = targetHeading.content, heRef = "$sourceTitle 221"),
                    ) + if (duplicateSourceBookKey) listOf(
                        Line(id = 9000, bookId = 6, lineIndex = 220, content = targetHeading.content, heRef = "$sourceTitle 221"),
                        Line(id = 9001, bookId = 6, lineIndex = 352, content = sourceContent, heRef = contextRef),
                    ) else emptyList())
                    repo.executeRawQuery("INSERT INTO connection_type(name) VALUES ('LINKER')")
                }
            } finally {
                repo.close()
            }
            linkerTypeId = scalar("SELECT id FROM connection_type WHERE name = 'LINKER'")
            if (splitContent) {
                execute("CREATE TABLE line_content (id INTEGER PRIMARY KEY NOT NULL, content TEXT NOT NULL)")
                execute("INSERT INTO line_content SELECT id, content FROM line")
                execute("ALTER TABLE line DROP COLUMN content")
            }
            BuildStateWriter().write(BuildStateSnapshot.empty().copy(
                lookups = mapOf(IdTable.CONNECTION_TYPE to mapOf("LINKER" to linkerTypeId)),
            ), buildState)
            val refs = listOf(
                RefEntry("Yevamot 39a", "Yevamot 39a", "Yevamot", 1),
                RefEntry("Yevamot 78a", "Yevamot 78a", "Yevamot", 2),
                RefEntry("Tosafot on Yevamot 8b", "Tosafot on Yevamot 8b", "Tosafot", 1),
            )
            writeLinkerSidecar(sidecar.toString(), refs,
                mapOf(("Yevamot" to 0) to 5000L, ("Yevamot" to 1) to 5001L, ("Tosafot" to 0) to 6000L),
                mapOf("Yevamot" to "יבמות", "Tosafot" to "תוספות על יבמות"), "Sefaria")
            Files.writeString(artifacts.resolve("source.jsonl"), artifactRecords.joinToString("\n", postfix = "\n"))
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

        fun hits(): List<Hit> = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery("SELECT l.targetBookId, l.targetLineIndex, a.charStart, a.charEnd " +
                    "FROM link l JOIN link_anchor a ON a.linkId = l.id WHERE l.connectionTypeId = $linkerTypeId ORDER BY a.charStart").use { result ->
                    buildList { while (result.next()) add(Hit(result.getLong(1), result.getInt(2), result.getInt(3), result.getInt(4))) }
                }
            }
        }

        fun linkIds(): List<Long> = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery("SELECT id FROM link WHERE connectionTypeId = $linkerTypeId ORDER BY id").use { result ->
                    buildList { while (result.next()) add(result.getLong(1)) }
                }
            }
        }

        fun ranges(): List<RangeHit> = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery("SELECT l.targetBookId, l.targetLineIndex, r.endLineIndex, e.bookId, e.lineIndex " +
                    "FROM link l JOIN link_range r ON r.linkId = l.id AND r.side = 1 JOIN line e ON e.id = r.endLineId " +
                    "WHERE l.connectionTypeId = $linkerTypeId ORDER BY l.id").use { result ->
                    buildList {
                        while (result.next()) {
                            assertEquals(result.getLong(1), result.getLong(4), "range end stays in target book")
                            assertEquals(result.getInt(3), result.getInt(5), "range end ID and index agree")
                            add(RangeHit(result.getLong(1), result.getInt(2), result.getInt(3)))
                        }
                    }
                }
            }
        }

        fun localPreviewIndexes(): List<Int> = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery("SELECT body.lineIndex FROM link l " +
                    "LEFT JOIN link_range r ON r.linkId = l.id AND r.side = 1 " +
                    "JOIN line body ON body.bookId = l.targetBookId AND body.lineIndex " +
                    "BETWEEN l.targetLineIndex AND COALESCE(r.endLineIndex, l.targetLineIndex) " +
                    "WHERE l.connectionTypeId = $linkerTypeId AND l.targetBookId = 1 ORDER BY body.lineIndex").use { result ->
                    buildList { while (result.next()) add(result.getInt(1)) }
                }
            }
        }

        private fun execute(sql: String) = DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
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
