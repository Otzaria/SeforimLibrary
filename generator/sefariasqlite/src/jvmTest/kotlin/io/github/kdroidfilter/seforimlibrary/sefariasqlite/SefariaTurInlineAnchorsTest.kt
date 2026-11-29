package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import java.util.BitSet
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Real Tur marker text and commentary schema, through the SQLite anchor pass (otzaria#6110). */
class SefariaTurInlineAnchorsTest {
    @Test
    fun reportedMarkersResolveWithRealParagraphSchemasAndKeepBothOccurrences() = runBlocking {
        Fixture().use { f ->
            val tur676 = SefariaTurSeifMarkers.apply(
                "טור", "טור, אורח חיים,  תרעו, א", snapshot("Tur, Orach Chayim 676")["text"]!!.jsonArray[0].jsonPrimitive.content,
                recordStats = false,
            )
            val tur2 = SefariaTurSeifMarkers.apply(
                "טור", "טור, אורח חיים,  ב, א", snapshot("Tur, Orach Chayim 2")["text"]!!.jsonArray[0].jsonPrimitive.content,
                recordStats = false,
            )
            f.addBook(
                SefariaInlineAnchors.BookInput(
                    bookId = 1, enTitle = "Tur", bookPath = "Tur", lines = listOf(tur676, tur2),
                    refsByLineIndex = mapOf(
                        0 to RefEntry("Tur, Orach Chayim 676:1", "טור תרעו", "Tur", 1),
                        1 to RefEntry("Tur, Orach Chayim 2:1", "טור ב", "Tur", 2),
                    ),
                ),
            )
            f.addBook(commentaryInput(2, "Bach", 676), declaredBases = setOf(1))
            // The real Beit Yosef schema has no base_text_titles. The reviewed pair is
            // admitted locally; the Sefaria-declared metadata remains empty.
            f.addBook(commentaryInput(3, "Beit Yosef", 676))
            f.addBook(commentaryInput(4, "Prisha", 2), declaredBases = setOf(1))

            val expected = listOf(
                Expected(10, "Bach", 1, 10, "א"),
                Expected(11, "Beit Yosef", 1, 10, "א"),
                Expected(12, "Bach", 2, 309, "ב"),
                Expected(13, "Beit Yosef", 2, 309, "ב"),
                Expected(14, "Bach", 3, 333, "ג"),
                Expected(15, "Beit Yosef", 3, 407, "ג"),
                Expected(16, "Bach", 4, 436, "ד"),
            )
            for (e in expected) f.link(e.link, "Tur, Orach Chayim 676:1", "${e.title}, Orach Chayim 676:${e.comment}:1")
            f.link(20, "Tur, Orach Chayim 2:1", "Prisha, Orach Chayim 2:3:1")

            suspend fun assertAnchors() {
                for (e in expected) assertEquals(listOf(e.offset to e.label), f.anchors(e.link), e.toString())
                assertEquals(listOf(367 to "ג", 888 to "ג"), f.anchors(20).sortedBy { it.first })
                assertEquals(9, f.anchorCount())
                assertTrue(f.metadata.getValue(3).sefariaDeclaredBaseTextBookIds.isEmpty())
            }
            f.generate()
            assertAnchors()
            f.generate() // Rebuilding the pass does not duplicate repeated markers.
            assertAnchors()
            f.repo.executeRawQuery("DELETE FROM link_anchor")
            f.generate(streaming = true)
            assertAnchors()
        }
    }

    @Test
    fun occurrenceTwoStillTargetsTheFirstParagraphWhenBothParagraphsHaveStoredLinks() = runBlocking {
        Fixture().use { f ->
            f.addSimpleBook(1, "Tur", "676:1", """אב<i data-commentator="Bach" data-order="3.2"></i>גד""")
            f.addBook(SefariaInlineAnchors.BookInput(
                2, "Bach", "Bach", listOf("ראשון", "שני"),
                mapOf(
                    0 to RefEntry("Bach, Orach Chayim 676:3:1", "ראשון", "Bach", 1),
                    1 to RefEntry("Bach, Orach Chayim 676:3:2", "שני", "Bach", 2),
                ),
                paragraphLineIndexes = BitSet().apply { set(0, 2) },
            ), declaredBases = setOf(1))
            f.link(30, "Tur, Orach Chayim 676:1", "Bach, Orach Chayim 676:3:1")
            f.link(31, "Tur, Orach Chayim 676:1", "Bach, Orach Chayim 676:3:2")
            f.generate()
            assertEquals(listOf(2 to "ג"), f.anchors(30))
            assertEquals(emptyList(), f.anchors(31))
        }
    }

    @Test
    fun reviewedPairDoesNotAdmitUnrelatedOrConflictingMetadata() = runBlocking {
        for ((title, declared) in listOf("Unrelated Commentary" to emptySet(), "Beit Yosef" to setOf(99L))) {
            Fixture().use { f ->
                f.addSimpleBook(1, "Tur", "676:1", """<i data-commentator="$title" data-order="1.1"></i>אב""")
                f.addSimpleBook(2, title, "676:1:1", "פירוש", declaredBases = declared, paragraph = true)
                f.link(40, "Tur, Orach Chayim 676:1", "$title, Orach Chayim 676:1:1")
                f.generate()
                assertEquals(0, f.anchorCount(), title)
            }
        }
    }

    @Test
    fun dottedMarkersRequireTurAStoredLinkAndAParagraphSchema() = runBlocking {
        for (case in listOf("foreign base", "missing link", "nonparagraph", "malformed order")) {
            Fixture().use { f ->
                val base = if (case == "foreign base") "Another Base" else "Tur"
                val order = if (case == "malformed order") "1.0" else "1.1"
                f.addSimpleBook(1, base, "676:1", """<i data-commentator="Bach" data-order="$order" data-label="א"></i>אב""")
                f.addSimpleBook(2, "Bach", "676:1:1", "פירוש", declaredBases = setOf(1), paragraph = case != "nonparagraph")
                if (case != "missing link") f.link(50, "$base, Orach Chayim 676:1", "Bach, Orach Chayim 676:1:1")
                f.generate()
                assertEquals(0, f.anchorCount(), case)
            }
        }
    }

    @Test
    fun ambiguousCollectiveTitleDoesNotChooseOneCommentary() = runBlocking {
        Fixture().use { f ->
            f.addSimpleBook(1, "Tur", "676:1", """<i data-commentator="Bach" data-order="1.1"></i>אב""")
            for ((id, title) in listOf(2L to "Bach", 3L to "Another Bach")) {
                f.addSimpleBook(id, title, "676:1:1", "פירוש", declaredBases = setOf(1), paragraph = true, collective = "Bach")
                f.link(60 + id, "Tur, Orach Chayim 676:1", "$title, Orach Chayim 676:1:1")
            }
            f.generate()
            assertEquals(0, f.anchorCount())
        }
    }

    @Test
    fun choshenMishpatMarkersUseTheUniqueContentOfTheirOwnSourceSeif() = runBlocking {
        Fixture().use { f ->
            val lines = snapshot("Tur, Choshen Mishpat 76").getValue("text").jsonArray.map { it.jsonPrimitive.content }
            f.addBook(turCmInput(lines))
            f.addBook(commentaryInput(2, "Bach", 76, "Choshen Mishpat"), declaredBases = setOf(1))
            f.addBook(commentaryInput(3, "Beit Yosef", 76, "Choshen Mishpat"))
            f.link(70, "Tur, Choshen Mishpat 76:1", "Bach, Choshen Mishpat 76:1:1")
            f.link(71, "Tur, Choshen Mishpat 76:2", "Bach, Choshen Mishpat 76:2:1")
            f.link(72, "Tur, Choshen Mishpat 76:1", "Beit Yosef, Choshen Mishpat 76:1:1")
            f.link(73, "Tur, Choshen Mishpat 76:2", "Beit Yosef, Choshen Mishpat 76:2:1")
            // Even an extra stored cross-reference cannot turn marker 2 into source seif 2.
            f.link(74, "Tur, Choshen Mishpat 76:1", "Bach, Choshen Mishpat 76:2:1")
            f.generate()
            assertEquals(listOf("א", "ב", "ג", "ד", "ה"), f.anchors(70).sortedBy { it.first }.map { it.second })
            assertEquals(listOf("ו", "ז"), f.anchors(71).sortedBy { it.first }.map { it.second })
            assertEquals(listOf("א"), f.anchors(72).map { it.second })
            assertEquals(listOf("ב"), f.anchors(73).map { it.second })
            assertEquals(emptyList(), f.anchors(74))
            assertEquals(9, f.anchorCount())
            f.repo.executeRawQuery("DELETE FROM link_anchor")
            f.generate(streaming = true)
            assertEquals(listOf("ו", "ז"), f.anchors(71).sortedBy { it.first }.map { it.second })
            assertEquals(9, f.anchorCount())
        }
    }

    @Test
    fun choshenMishpatGroupWithSeveralContentRowsDoesNotGuessTheFirstOne() = runBlocking {
        Fixture().use { f ->
            val content = snapshot("Tur, Choshen Mishpat 76").getValue("text").jsonArray[0].jsonPrimitive.content
            f.addBook(turCmInput(listOf(content)))
            // A changed edition splits the group. A marker's siman-wide printed letter
            // does not identify which child is intended, even when only one is linked.
            val text = JsonArray(listOf(JsonArray(listOf(JsonPrimitive("פירוש ראשון"), JsonPrimitive("פירוש נוסף")))))
            f.addBook(commentaryInput(2, "Bach", 76, "Choshen Mishpat", text), declaredBases = setOf(1))
            f.link(80, "Tur, Choshen Mishpat 76:1", "Bach, Choshen Mishpat 76:1:1")
            f.generate()
            assertEquals(0, f.anchorCount())
        }
    }

    private data class Expected(val link: Long, val title: String, val comment: Int, val offset: Int, val label: String)

    private fun turCmInput(lines: List<String>): SefariaInlineAnchors.BookInput {
        val schema = Json.parseToJsonElement("""{"nodes":[{
            "title":"Choshen Mishpat","heTitle":"חושן משפט","key":"Choshen Mishpat","depth":2,
            "sectionNames":["Siman","Seif"],"addressTypes":["Siman","Seif"],
            "index_offsets_by_depth":{"1":75}}]}""").jsonObject
        val text = buildJsonObject { put("Choshen Mishpat", JsonArray(listOf(JsonArray(lines.map(::JsonPrimitive))))) }
        val built = SefariaBookPayloadReader(Json, Logger.withTag("TurCmSourceTest"))
            .walkTextWithSchema(schema, text, "טור", "Tur")
        // The real reader includes commas/extra spaces in named-node refs. Both
        // the group key and the tests' lookups must use canonical citations.
        assertTrue(built.refs.all { it.ref.contains("Choshen Mishpat,") })
        return SefariaInlineAnchors.BookInput(1, "Tur", "Tur", built.lines, built.refs.associateBy { it.lineIndex - 1 })
    }

    private fun commentaryInput(
        id: Long, title: String, siman: Int, section: String = "Orach Chayim", textOverride: JsonElement? = null,
    ): SefariaInlineAnchors.BookInput {
        val source = snapshot("$title, $section $siman")
        val schema = buildJsonObject {
            put("nodes", JsonArray(listOf(buildJsonObject {
                put("title", section)
                put("heTitle", if (section == "Orach Chayim") "אורח חיים" else "חושן משפט")
                put("key", section)
                put("depth", 3)
                put("sectionNames", source.getValue("sectionNames"))
                put("addressTypes", source.getValue("addressTypes"))
                put("index_offsets_by_depth", buildJsonObject { put("1", siman - 1) })
            })))
        }
        val built = SefariaBookPayloadReader(Json, Logger.withTag("TurInlineSchemaTest")).walkTextWithSchema(
            schema,
            buildJsonObject { put(section, JsonArray(listOf(textOverride ?: source.getValue("text")))) },
            title, title,
        )
        if (section == "Choshen Mishpat") {
            assertTrue(built.turCmSeifLineIndexes.cardinality() > 0, "$title real Siman/Seif/Seif Katan schema")
            assertTrue(built.paragraphLineIndexes.isEmpty)
        } else {
            assertTrue(built.paragraphLineIndexes.cardinality() > 0, "$title real Seif Katan/Paragraph schema")
        }
        return SefariaInlineAnchors.BookInput(
            id, title, title, built.lines, built.refs.associateBy { it.lineIndex - 1 },
            paragraphLineIndexes = built.paragraphLineIndexes,
            turCmSeifLineIndexes = built.turCmSeifLineIndexes,
        )
    }

    private fun snapshot(ref: String): JsonObject = snapshots.getValue(ref).jsonObject

    private val snapshots by lazy {
        requireNotNull(javaClass.classLoader.getResourceAsStream("tur_inline_markers.json")).use {
            Json.parseToJsonElement(it.bufferedReader(Charsets.UTF_8).readText()).jsonObject.getValue("snapshots").jsonObject
        }
    }

    private class Fixture : AutoCloseable {
        val driver = JdbcSqliteDriver(url = "jdbc:sqlite::memory:")
        val repo: SeforimRepository
        val books = mutableListOf<SefariaInlineAnchors.BookInput>()
        val metadata = mutableMapOf<Long, BookMeta>()
        private var sourceId: Long = 0
        private var categoryId: Long = 0
        private val lineKeyToId = mutableMapOf<Pair<String, Int>, Long>()

        init {
            SeforimDb.Schema.create(driver)
            repo = SeforimRepository(":memory:", driver)
        }

        suspend fun addBook(input: SefariaInlineAnchors.BookInput, declaredBases: Set<Long> = emptySet(), collective: String? = null) {
            if (sourceId == 0L) {
                sourceId = repo.insertSource("Sefaria-Test")
                categoryId = repo.insertCategory(Category(0, null, "הלכה", level = 0, order = 1))
            }
            val id = input.bookId
            repo.insertBook(Book(
                id, categoryId, sourceId, input.enTitle, input.enTitle,
                authors = emptyList(), pubPlaces = emptyList(), pubDates = emptyList(), heShortDesc = null,
                notesContent = null, order = id.toFloat(), topics = emptyList(), isBaseBook = id == 1L,
                totalLines = input.lines.size, hasAltStructures = false, hasTeamim = false, hasNekudot = false,
            ))
            books += input
            metadata[id] = BookMeta(
                isBaseBook = id == 1L, categoryLevel = 0, priorityRank = null,
                dependence = if (id == 1L) null else Dependence.COMMENTARY,
                sefariaDeclaredBaseTextBookIds = declaredBases, collectiveTitleEn = collective,
            )
            repo.insertLinesBatch(input.lines.mapIndexed { index, content ->
                lineKeyToId[input.bookPath to index] = id * 1000 + index
                Line(id = id * 1000 + index, bookId = id, lineIndex = index, content = content, heRef = input.refsByLineIndex[index]?.heRef)
            })
        }

        suspend fun addSimpleBook(
            id: Long, title: String, address: String, content: String, declaredBases: Set<Long> = emptySet(),
            paragraph: Boolean = false, collective: String? = null,
        ) = addBook(
            SefariaInlineAnchors.BookInput(
                id, title, title, listOf(content), mapOf(0 to RefEntry("$title, Orach Chayim $address", address, title, 1)),
                paragraphLineIndexes = BitSet().apply { if (paragraph) set(0) },
            ), declaredBases, collective,
        )

        suspend fun link(id: Long, sourceRef: String, targetRef: String) {
            fun find(ref: String): Pair<SefariaInlineAnchors.BookInput, RefEntry> = books.flatMap { book ->
                book.refsByLineIndex.values.filter { canonicalCitation(it.ref) == canonicalCitation(ref) }.map { book to it }
            }.single()
            val (source, src) = find(sourceRef)
            val (target, tgt) = find(targetRef)
            repo.insertLinksBatch(listOf(Link(
                id = id, sourceBookId = source.bookId, targetBookId = target.bookId,
                sourceLineId = lineKeyToId.getValue(source.bookPath to (src.lineIndex - 1)),
                targetLineId = lineKeyToId.getValue(target.bookPath to (tgt.lineIndex - 1)),
                targetLineIndex = tgt.lineIndex - 1, connectionType = ConnectionType.COMMENTARY,
            )))
        }

        suspend fun generate(streaming: Boolean = false) {
            val refs = books.flatMap { b -> b.refsByLineIndex.values.map { it.copy(path = b.bookPath) } }
                .groupBy { canonicalCitation(it.ref) }
            val anchors = SefariaInlineAnchors(repo, Logger.withTag("TurInlineAnchorsTest"))
            if (streaming) anchors.generateFromImportedLines(
                books.map { b -> SefariaInlineAnchors.BookRef(
                    b.bookId, b.enTitle, b.bookPath,
                    inlineLines = SefariaInlineAnchors.collectInlineLines(b.lines, b.refsByLineIndex),
                    paragraphLineIndexes = b.paragraphLineIndexes,
                    turCmSeifLineIndexes = b.turCmSeifLineIndexes,
                ) }, metadata, refs, lineKeyToId,
            ) else anchors.generate(books, metadata, refs, lineKeyToId)
        }

        suspend fun anchors(link: Long): List<Pair<Int, String?>> = repo.getLinkAnchors(link).map { it.charStart to it.label }

        fun anchorCount(): Int = driver.getConnection().createStatement().use { statement ->
            statement.executeQuery("SELECT COUNT(*) FROM link_anchor").use { rows -> rows.next(); rows.getInt(1) }
        }

        override fun close() = driver.close()
    }
}
