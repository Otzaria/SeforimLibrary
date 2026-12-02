package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateSnapshot
import io.github.kdroidfilter.seforimlibrary.common.buildstate.BuildStateWriter
import io.github.kdroidfilter.seforimlibrary.common.buildstate.IdTable
import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.common.ids.InMemoryIdAllocator
import io.github.kdroidfilter.seforimlibrary.common.visibleUnits
import io.github.kdroidfilter.seforimlibrary.core.models.Book
import io.github.kdroidfilter.seforimlibrary.core.models.Category
import io.github.kdroidfilter.seforimlibrary.core.models.ConnectionType
import io.github.kdroidfilter.seforimlibrary.core.models.Line
import io.github.kdroidfilter.seforimlibrary.core.models.Link
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.*
import java.nio.file.Files
import java.sql.DriverManager
import java.util.Comparator
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

class SefariaKetubotSourceCompletionTest {
    private val title = "Shita Mekubetzet on Ketubot"
    private val heTitle = "שיטה מקובצת על כתובות"
    private val gap = "כאן חסר כמו שתי דפים"
    private val json = Json { ignoreUnknownKeys = true }
    private val original = json.parseToJsonElement(resource("original-segments.json")).jsonObject

    @Test
    fun fillsThePublishedGapAndMovesTheExistingTailToItsCorrectAmud() = withPayload { before, after ->
        val index8b = after.index("8b:3")
        val index9a = after.index("9a:1")
        val old8b = before.lines[index8b]
        val old9a = before.lines[index9a]
        assertTrue(gap in old8b)
        assertFalse(after.lines.any { gap in it })
        assertEquals(before.lines.size, after.lines.size)
        assertEquals(before.refs, after.refEntries)
        assertEquals(before.headings, after.headings)
        assertEquals(setOf(index8b, index9a), before.lines.indices.filter { before.lines[it] != after.lines[it] }.toSet())

        val originalPrefix = old8b.substringBefore(gap)
        val movedTail = old8b.substringAfter(gap)
        assertTrue(after.lines[index8b].startsWith(originalPrefix))
        assertFalse(movedTail in after.lines[index8b])
        assertTrue(after.lines[index9a].endsWith(movedTail + "<br>" + old9a))
        assertTrue("החזירו הדבר ליושנו" in after.lines[index8b])
        assertFalse("החזירו הדבר ליושנו" in after.lines[index9a])
        assertTrue(after.lines[index9a].startsWith("<b>אמר רבי אלעזר"))
    }

    @Test
    fun bothVerifiedSegmentHashesAreRequired() {
        for ((amud, index) in listOf("8b" to 2, "9a" to 0)) {
            val edited = original.toMutableMap()
            val segments = edited.getValue(amud).jsonArray.toMutableList()
            segments[index] = JsonPrimitive(segments[index].jsonPrimitive.content + " שינוי מקור")
            edited[amud] = JsonArray(segments)
            withPayload(segments = JsonObject(edited)) { before, after ->
                assertEquals(before.lines, after.lines)
                assertEquals("תיאור מקור", after.description)
                assertTrue(gap in after.lines[after.index("8b:3")])
            }
        }
    }

    @Test
    fun theSameTextInAnotherBookIsNotCompleted() = withPayload(bookTitle = "Other Commentary on Ketubot") { before, after ->
        assertEquals(before.lines, after.lines)
        assertEquals("תיאור מקור", after.description)
    }

    @Test
    fun missingOrAmbiguousAddressesDoNotPartiallyCompleteTheBook() = withPayload { before, _ ->
        val missing = before.copy(refs = before.refs.filterNot { it.ref.endsWith(" 9a:1") })
        assertSame(missing, SefariaKetubotSourceCompletion.apply(title, missing))
        val duplicate = before.copy(refs = before.refs + before.refs.single { it.ref.endsWith(" 8b:3") })
        assertSame(duplicate, SefariaKetubotSourceCompletion.apply(title, duplicate))
        val index9a = before.refs.single { it.ref.endsWith(" 9a:1") }.lineIndex - 1
        val previouslyCleaned = before.copy(cleanShifts = before.cleanShifts + (index9a to CLEAN_MODIFIED))
        assertSame(previouslyCleaned, SefariaKetubotSourceCompletion.apply(title, previouslyCleaned))
    }

    @Test
    fun completionIsIdempotentAndTheOriginal9aOffsetsRemainExact() = withPayload { before, after ->
        val completed = SefariaKetubotSourceCompletion.apply(title, before)
        assertSame(completed, SefariaKetubotSourceCompletion.apply(title, completed))
        val index8b = after.index("8b:3")
        val index9a = after.index("9a:1")
        assertTrue(lineWasModifiedByCleaning(after.cleanShiftByLineIndex.getValue(index8b)))
        val shift = after.cleanShiftByLineIndex.getValue(index9a)
        assertTrue(shift > 0)
        assertEquals(after.lines[index9a].length - before.lines[index9a].length, shift)
        assertEquals(before.lines[index9a], after.lines[index9a].substring(shift))
        assertEquals(title, after.singleVersionTitle)
    }

    @Test
    fun onlyTheTwoChangedLinesReceiveNewNaturalKeys() = withPayload { before, after ->
        val oldPayload = after.copy(
            lines = before.lines,
            cleanShiftByLineIndex = before.cleanShifts,
            lineKeyHashOverrides = before.lineKeyHashOverrides,
        ).precomputeLineData()
        val oldKeys = oldPayload.precomputed!!.lineKeyHashes!!
        val keys = after.precomputed!!.lineKeyHashes!!
        val changed = setOf(after.index("8b:3"), after.index("9a:1"))
        for (index in after.lines.indices) {
            if (index in changed) {
                assertFalse(oldKeys[index].contentEquals(keys[index]))
                assertContentEquals(IdAllocatorBindings.lineNaturalKeyHash(after.lines[index]), keys[index])
            } else {
                assertContentEquals(oldKeys[index], keys[index], "unchanged line $index")
            }
        }
    }

    @Test
    fun mainTextAttributionIdentifiesBothPinnedRevisionsAndTheirLicense() = withPayload { _, after ->
        val description = after.description!!
        assertTrue(description.startsWith("תיאור מקור<br><br>"))
        assertTrue("oldid=1055143" in description)
        assertTrue("oldid=1055144" in description)
        assertTrue("CC BY-SA 4.0" in description)
        assertEquals(description, SefariaKetubotSourceCompletion.withAttribution(description))
    }

    @Test
    fun charAnchorsStillSelectTheSameOriginal9aWordsAndDoNotGuessMoved8bOffsets() = withPayload { before, after ->
        withRepository(after) { repository, _ ->
            val index8b = after.index("8b:3")
            val index9a = after.index("9a:1")
            repository.insertLinesBatch(listOf(
                Line(id = 100, bookId = 2, lineIndex = 0, content = "מקור בקרה"),
                Line(id = 200, bookId = 1, lineIndex = index9a, content = after.lines[index9a]),
                Line(id = 201, bookId = 1, lineIndex = index8b, content = after.lines[index8b]),
            ))
            repository.insertLinksBatch(listOf(
                Link(id = 9, sourceBookId = 2, targetBookId = 1, sourceLineId = 100, targetLineId = 200,
                    targetLineIndex = index9a, connectionType = ConnectionType.QUOTATION),
                Link(id = 8, sourceBookId = 2, targetBookId = 1, sourceLineId = 100, targetLineId = 201,
                    targetLineIndex = index8b, connectionType = ConnectionType.QUOTATION),
            ))
            val exact = PendingCharLevelAnchor(
                path = "completion", lineIndex0 = index9a, srcLineId = 100, tgtLineId = 200, side = 1,
                startChar = 10, endChar = 30, versionTitle = title, language = "he", isWordBased = false,
            )
            val movedStart = before.lines[index8b].indexOf(gap) + gap.length + 5
            val moved = exact.copy(lineIndex0 = index8b, tgtLineId = 201, startChar = movedStart, endChar = movedStart + 15)
            val books = listOf(SefariaInlineAnchors.BookInput(
                bookId = 1, enTitle = title, bookPath = "completion", lines = after.lines,
                refsByLineIndex = after.refEntries.associateBy { it.lineIndex - 1 },
                singleVersionTitle = after.singleVersionTitle,
                cleanShiftByLineIndex = after.cleanShiftByLineIndex,
            ))
            SefariaCharLevelAnchors(repository, Logger.withTag("KetubotAnchors"))
                .generate(listOf(exact, moved, exact.copy(versionTitle = "Other edition", startChar = 40, endChar = 50)), books)
            val anchor = repository.getLinkAnchors(9).single()
            val anchorEnd = assertNotNull(anchor.charEnd)
            assertEquals(visibleUnits(before.lines[index9a].substring(10, 30)),
                visibleUnits(after.lines[index9a]).subList(anchor.charStart, anchorEnd))
            assertTrue(anchor.charStart > 10)
            assertTrue(repository.getLinkAnchors(8).isEmpty())
            assertEquals(listOf(8L), repository.getLinkIdsBetweenLines(100, 201), "only the unverified offset is omitted")
        }
    }

    @Test
    fun laterMetadataOverridesRetainCreditsOnlyForTheCompletedBook() = withPayload { _, after ->
        withRepository(after) { repository, bindings ->
            val logger = Logger.withTag("KetubotMetadata")
            val replacements = mapOf(
                heTitle to Description(longEdit = DescriptionEdit.Replace("תיאור מערכת")),
                "ספר בקרה" to Description(longEdit = DescriptionEdit.Replace("תיאור בקרה חדש")),
            )
            repeat(2) { applyMetadata(repository, bindings, emptyMap(), replacements, emptyList(), logger) }
            val expected = SefariaKetubotSourceCompletion.withAttribution("תיאור מערכת")
            assertEquals(expected, repository.getBookCore(1)?.heDesc)
            assertEquals("תיאור בקרה חדש", repository.getBookCore(2)?.heDesc)
            applyBookInfoExtensions(repository, bindings,
                mapOf(heTitle to BookInfoExtension(description = "תיאור ספר נוסף")), emptyList(), logger)
            assertEquals(SefariaKetubotSourceCompletion.withAttribution("תיאור ספר נוסף"), repository.getBookCore(1)?.heDesc)
            applyMetadata(repository, bindings, emptyMap(), mapOf(heTitle to Description(longEdit = DescriptionEdit.Clear)), emptyList(), logger)
            assertEquals(SefariaKetubotSourceCompletion.ATTRIBUTION, repository.getBookCore(1)?.heDesc)

            repository.updateBookMetadata(1, heShortDesc = null, heDesc = "תיאור ללא השלמת מקור")
            applyMetadata(repository, bindings, emptyMap(), replacements, emptyList(), logger)
            assertEquals("תיאור מערכת", repository.getBookCore(1)?.heDesc, "uncompleted input gets no source credit")
        }
    }

    @Test
    fun publishedLinkerCitationSurvivesThroughTheRealImporterAtItsShiftedWords() = withPayload { before, after ->
        val fixture = json.parseToJsonElement(resource("published-linker-10126626.json")).jsonObject
        val record = fixture.getValue("artifact_record").jsonObject
        val context = fixture.getValue("source_context_ref").jsonPrimitive.content
        val content = after.lines[after.index("9a:1")]
        val oldContent = before.lines[after.index("9a:1")]
        val oldAnchor = fixture.getValue("published_anchor").jsonObject
        val expectedWords = visibleUnits(oldContent).subList(
            oldAnchor.getValue("charStart").jsonPrimitive.int,
            oldAnchor.getValue("charEnd").jsonPrimitive.int,
        )
        assertEquals("bf773a7ea10ae12c", linkerContentHash(oldContent))
        val imported = importLinkerRecord(record, content, context)
        assertEquals(1, imported.size, "the published LINKER citation must survive completion")
        val anchor = imported.single()
        assertEquals(expectedWords, visibleUnits(content).subList(anchor.first, anchor.second))
        assertTrue(anchor.first > oldAnchor.getValue("charStart").jsonPrimitive.int)

        val shift = after.cleanShiftByLineIndex.getValue(after.index("9a:1"))
        val currentRecord = JsonObject(record.toMutableMap().also {
            it["source_hash"] = JsonPrimitive(linkerContentHash(content))
            it["start"] = JsonPrimitive(record.getValue("start").jsonPrimitive.int + shift)
            it["end"] = JsonPrimitive(record.getValue("end").jsonPrimitive.int + shift)
        })
        assertEquals(imported, importLinkerRecord(currentRecord, content, context), "fresh artifacts must not shift twice")
    }

    @Test
    fun linkerDoesNotAcceptAnotherBookContextTextOrUnverifiedHash() = withPayload { _, after ->
        val fixture = json.parseToJsonElement(resource("published-linker-10126626.json")).jsonObject
        val record = fixture.getValue("artifact_record").jsonObject
        val context = fixture.getValue("source_context_ref").jsonPrimitive.content
        val content = after.lines[after.index("9a:1")]
        fun recordWithKey(key: String, value: String): JsonObject = JsonObject(record.toMutableMap().also {
            it["book_key"] = JsonObject(record.getValue("book_key").jsonObject.toMutableMap().also { bookKey ->
                bookKey[key] = JsonPrimitive(value)
            })
        })
        for (wrongRecord in listOf(
            recordWithKey("source_name", "OtherSource"),
            recordWithKey("canonical_he_title", "ספר אחר"),
            JsonObject(record + ("source_hash" to JsonPrimitive(linkerContentHash("different text")))),
            JsonObject(record + ("source_hash" to JsonNull)),
        )) {
            assertTrue(importLinkerRecord(wrongRecord, content, context).isEmpty())
        }
        assertTrue(importLinkerRecord(record, content, "$heTitle, ט., ב").isEmpty())
        assertTrue(importLinkerRecord(record, "שינוי" + content, context).isEmpty())
        val prefixLetter = content.indexOfFirst { it in 'א'..'ת' }
        val changedLetter = if (content[prefixLetter] == 'א') "ב" else "א"
        val changedPrefix = content.replaceRange(prefixLetter, prefixLetter + 1, changedLetter)
        assertEquals(content.length, changedPrefix.length)
        assertTrue(importLinkerRecord(record, changedPrefix, context).isEmpty(), "an equal-length prefix change must not reuse the old suffix hash")
        assertTrue(importLinkerRecord(record, content.dropLast(1) + "ש", context).isEmpty())
    }

    @Test
    fun everySupplementParagraphPreservesThePinnedSourceWords() {
        val excerpts = json.parseToJsonElement(resource("wikisource-excerpts.json")).jsonObject
        for ((amud, file, count) in listOf(Triple("8b", "8b-tail.html", 15), Triple("9a", "9a-prefix.html", 28))) {
            val expected = excerpts.getValue(amud).jsonArray.map { it.jsonPrimitive.content }
            val actual = resource(file).trim().split("<br>")
            assertEquals(count, expected.size)
            assertEquals(count, actual.size)
            expected.zip(actual).forEachIndexed { index, (wiki, html) ->
                val plain = wiki.replace(Regex("<קטע[^>]*>"), "")
                    .replace(Regex("\\{\\{קטן\\|([^{}]*)\\}\\}")) { it.groupValues[1] }
                    .replace(Regex("\\[\\[([^\\[\\]]+)\\]\\]")) { it.groupValues[1].substringAfterLast('|') }
                    .replace("'''", "")
                assertEquals(plainWords(plain), plainWords(html), "$amud paragraph $index")
            }
        }
    }

    private fun plainWords(text: String): String = text.replace(Regex("<br\\s*/?>"), " ")
        .replace(Regex("<[^>]+>"), "")
        .replace(Regex("\\s+"), " ").trim()

    private fun resource(name: String): String = checkNotNull(javaClass.getResourceAsStream("/ketubot_source_completion/$name"))
        .bufferedReader(Charsets.UTF_8).use { it.readText() }

    private fun BookPayload.index(ref: String): Int = refEntries.single { it.ref == "$title $ref" }.lineIndex - 1

    private fun importLinkerRecord(record: JsonObject, content: String, context: String): List<Pair<Int, Int>> {
        val root = Files.createTempDirectory("ketubot-linker-completion")
        val properties = listOf("seforimDb", "linkerArtifacts", "linkerSidecar", "linkerStrict", "buildStatePath")
        val saved = properties.associateWith(System::getProperty)
        val severity = Logger.config.minSeverity
        try {
            val db = root.resolve("seforim.db")
            val state = root.resolve("buildstate.db")
            val sidecar = root.resolve("sidecar.tsv")
            val artifacts = Files.createDirectories(root.resolve("artifacts"))
            Files.writeString(artifacts.resolve("record.jsonl"), record.toString() + "\n")
            val bookKey = record.getValue("book_key").jsonObject
            val sourceName = bookKey.getValue("source_name").jsonPrimitive.content
            val sourceTitle = bookKey.getValue("canonical_he_title").jsonPrimitive.content
            val repository = SeforimRepository(db.toString(), JdbcSqliteDriver("jdbc:sqlite:$db"))
            runBlocking {
                try {
                    val sefaria = repository.insertSource("Sefaria")
                    val source = if (sourceName == "Sefaria") sefaria else repository.insertSource(sourceName)
                    val category = repository.insertCategory(Category(0, null, "בדיקה", level = 0, order = 1))
                    repository.insertBook(Book(id = 2818, categoryId = category, sourceId = source, title = sourceTitle))
                    repository.insertBook(Book(id = 115, categoryId = category, sourceId = sefaria, title = "יבמות"))
                    repository.insertLinesBatch(listOf(
                        Line(id = 20_000_001, bookId = 2818, lineIndex = 324, content = content, heRef = context),
                        Line(id = 6224344, bookId = 115, lineIndex = 746, content = "יעד בקרה", heRef = "יבמות, כד:, א"),
                    ))
                    repository.executeRawQuery("INSERT INTO connection_type(id,name) VALUES(15,'LINKER')")
                } finally {
                    repository.close()
                }
            }
            BuildStateWriter().write(BuildStateSnapshot.empty().copy(
                lookups = mapOf(IdTable.CONNECTION_TYPE to mapOf("LINKER" to 15L)),
            ), state)
            val target = RefEntry("Yevamot 24b:1", "יבמות, כד:, א", "fixture/Yevamot", 747)
            writeLinkerSidecar(sidecar.toString(), listOf(target),
                mapOf((target.path to 746) to 6224344L), mapOf(target.path to "יבמות"), "Sefaria")
            System.setProperty("seforimDb", db.toString())
            System.setProperty("linkerArtifacts", artifacts.toString())
            System.setProperty("linkerSidecar", sidecar.toString())
            System.setProperty("buildStatePath", state.toString())
            System.setProperty("linkerStrict", "false")
            Class.forName("io.github.kdroidfilter.seforimlibrary.sefariasqlite.GenerateLinkerLinksKt")
                .getMethod("main", Array<String>::class.java).invoke(null, emptyArray<String>() as Any)
            return DriverManager.getConnection("jdbc:sqlite:$db").use { connection ->
                connection.createStatement().use { statement ->
                    var linkCount = 0
                    statement.executeQuery("SELECT sourceLineId,targetLineId FROM link").use { rows ->
                        while (rows.next()) {
                            linkCount++
                            assertEquals(20_000_001L, rows.getLong(1))
                            assertEquals(6224344L, rows.getLong(2))
                        }
                    }
                    statement.executeQuery("SELECT charStart,charEnd FROM link_anchor ORDER BY charStart").use { rows ->
                        buildList { while (rows.next()) add(rows.getInt(1) to rows.getInt(2)) }.also {
                            assertEquals(linkCount, it.size, "the single-record fixture must reject both link and anchor")
                        }
                    }
                }
            }
        } finally {
            saved.forEach { (key, value) -> if (value == null) System.clearProperty(key) else System.setProperty(key, value) }
            Logger.setMinSeverity(severity)
            Files.walk(root).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
        }
    }

    private suspend fun withRepository(
        payload: BookPayload,
        check: suspend (SeforimRepository, IdAllocatorBindings) -> Unit,
    ) {
        val driver = JdbcSqliteDriver("jdbc:sqlite::memory:")
        SeforimDb.Schema.create(driver)
        val repository = SeforimRepository(":memory:", driver)
        try {
            val source = repository.insertSource("Sefaria")
            val category = repository.insertCategory(Category(0, null, "בדיקה", level = 0, order = 1))
            repository.insertBook(Book(id = 1, categoryId = category, sourceId = source, title = heTitle,
                heDesc = payload.description, totalLines = payload.lines.size))
            repository.insertBook(Book(id = 2, categoryId = category, sourceId = source, title = "ספר בקרה",
                heDesc = "תיאור בקרה", totalLines = 1))
            val allocator = InMemoryIdAllocator.fromSnapshot(BuildStateSnapshot.empty())
            check(repository, IdAllocatorBindings(allocator, repository))
        } finally {
            repository.close()
        }
    }

    internal fun withPayload(
        bookTitle: String = title,
        segments: JsonObject = original,
        check: suspend (SefariaBookPayloadReader.BuiltBookContent, BookPayload) -> Unit,
    ) = runBlocking {
        val root = Files.createTempDirectory("ketubot-source-completion")
        try {
            val schemas = Files.createDirectories(root.resolve("schemas"))
            val books = Files.createDirectories(root.resolve("json"))
            val book = Files.createDirectories(books.resolve("Shita"))
            fun strings(vararg values: String) = JsonArray(values.map(::JsonPrimitive))
            val node = buildJsonObject {
                put("title", bookTitle); put("heTitle", heTitle); put("depth", 2)
                put("addressTypes", strings("Talmud", "Integer"))
                put("sectionNames", strings("Daf", "Comment"))
                put("heSectionNames", strings("דף", "פירוש"))
            }
            val schema = buildJsonObject {
                put("title", bookTitle); put("heTitle", heTitle); put("heDesc", "תיאור מקור")
                put("schema", node); put("categories", strings("Talmud", "Bavli", "Rishonim on Talmud"))
                put("dependence", "Commentary"); put("base_text_titles", strings("Ketubot"))
            }
            Files.writeString(schemas.resolve("Shita.json"), schema.toString())
            Files.writeString(schemas.resolve("Ketubot.json"), buildJsonObject {
                put("title", "Ketubot"); put("heTitle", "כתובות")
                put("categories", strings("Talmud", "Bavli"))
                put("schema", buildJsonObject { put("title", "Ketubot"); put("heTitle", "כתובות") })
            }.toString())
            val text = JsonArray(List(15) { JsonArray(emptyList()) } + listOf(segments.getValue("8b"), segments.getValue("9a")))
            Files.writeString(book.resolve("merged.json"), buildJsonObject {
                put("title", bookTitle); put("heTitle", heTitle); put("language", "he")
                put("versions", JsonArray(listOf(strings(title, "https://www.sefaria.org"))))
                put("text", text)
            }.toString())
            val reader = SefariaBookPayloadReader(json, Logger.withTag("KetubotSourceCompletionTest"))
            val before = SefariaSameTractateRefs.apply(reader.walkTextWithSchema(node, text, heTitle, bookTitle), "כתובות")
            val after = reader.readBooksInParallel(books, schemas, reader.buildSchemaLookup(schemas)).single()
            check(before, after)
        } finally {
            Files.walk(root).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::deleteIfExists) }
        }
    }
}
