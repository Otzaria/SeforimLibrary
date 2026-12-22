package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import co.touchlab.kermit.Logger
import co.touchlab.kermit.LogWriter
import co.touchlab.kermit.Severity
import co.touchlab.kermit.StaticConfig
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import io.github.kdroidfilter.seforimlibrary.db.SeforimDb
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class SefariaBoundedInputTest {
    private fun payload(n: Int) = BookPayload(
        heTitle = "ספר $n",
        enTitle = "Book $n",
        categoriesHe = listOf("ספרים"),
        lines = listOf("Text $n"),
        refEntries = emptyList(),
        headings = emptyList(),
        authors = emptyList(),
        description = null,
        heShortDesc = null,
        pubDates = emptyList(),
        altStructures = emptyList(),
    )

    private fun fixture(count: Int, bytesPerFile: Int = 1): Pair<Path, List<SefariaBookDescriptor>> {
        val dir = Files.createTempDirectory("bounded-sefaria-")
        val descriptors = (0 until count).map { n ->
            val path = dir.resolve("$n-merged.json")
            Files.writeString(path, "x".repeat(bytesPerFile))
            SefariaBookDescriptor(path, "ספר $n", "Book $n", listOf("ספרים"))
        }
        return dir to descriptors
    }

    @Test
    fun preservesOrderAndProducerDoesNotRetainEntireCorpus() = runBlocking {
        val (dir, descriptors) = fixture(12)
        try {
            val release = CompletableDeferred<Unit>()
            val loadCount = AtomicInteger()
            val seen = mutableListOf<String>()
            val writer = launch {
                SefariaBoundedInput.consumeInOrder(
                    descriptors = descriptors,
                    load = { path ->
                        loadCount.incrementAndGet()
                        payload(path.fileName.toString().substringBefore('-').toInt())
                    },
                    logger = Logger.withTag("SefariaBoundedInputTest"),
                    budgetBytes = 1024L,
                ) { descriptor, book ->
                    descriptor.verify(book)
                    seen += book.heTitle
                    if (seen.size == 1) release.await()
                }
            }
            withTimeout(5_000) {
                while (seen.isEmpty()) delay(10)
                delay(100)
            }
            // One consumed and at most one producer-held pending send; no buffered third book.
            assertTrue(loadCount.get() <= 2, "read-ahead was not bounded: ${loadCount.get()}")
            release.complete(Unit)
            withTimeout(5_000) { writer.join() }
            assertEquals((0 until 12).map { "ספר $it" }, seen)
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun booksAreReadSideBySideAndConsumedInOrder() = runBlocking {
        val (dir, descriptors) = fixture(8)
        try {
            val together = CountDownLatch(2)
            val seen = mutableListOf<String>()
            SefariaBoundedInput.consumeInOrder(
                descriptors = descriptors,
                load = { path ->
                    val n = path.fileName.toString().substringBefore('-').toInt()
                    together.countDown()
                    check(together.await(5, TimeUnit.SECONDS)) { "book $n was read alone" }
                    // The later a book, the sooner it is ready.
                    Thread.sleep((8 - n) * 5L)
                    payload(n)
                },
                logger = Logger.withTag("SefariaBoundedInputTest"),
                budgetBytes = 1024L,
            ) { _, book -> seen += book.heTitle }
            assertEquals((0 until 8).map { "ספר $it" }, seen)
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun aBookOverTheWholeBudgetIsHeldAlone() = runBlocking<Unit> {
        val (dir, descriptors) = fixture(5)
        try {
            val held = AtomicInteger()
            val sizes = descriptors.mapIndexed { n, it -> it.copy(estimatedDecodedBytes = if (n == 2) 5000 else 100) }
            SefariaBoundedInput.consumeInOrder(
                descriptors = sizes,
                load = { path ->
                    val n = path.fileName.toString().substringBefore('-').toInt()
                    val others = held.getAndIncrement()
                    if (n == 2) check(others == 0) { "$others books were held beside the large one" }
                    payload(n)
                },
                logger = Logger.withTag("SefariaBoundedInputTest"),
                budgetBytes = 1024L,
            ) { _, book ->
                if (book.heTitle == "ספר 2") assertEquals(1, held.get())
                held.decrementAndGet()
            }
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun oversizedSourceIsLoadedOnlyByConsumer() = runBlocking {
        val (dir, descriptors) = fixture(3, bytesPerFile = 128)
        try {
            val loads = AtomicInteger()
            val stats = SefariaBoundedInput.consumeInOrder(
                descriptors,
                load = { path ->
                    loads.incrementAndGet()
                    payload(path.fileName.toString().substringBefore('-').toInt())
                },
                logger = Logger.withTag("SefariaBoundedInputTest"),
                budgetBytes = 16L,
            ) { descriptor, book -> descriptor.verify(book) }
            assertEquals(3, loads.get())
            assertEquals(3, stats.readOnConsumer)
            assertEquals(3, stats.booksWritten)
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun decodedBookExceedingBudgetIsReparsedOnTheConsumer() = runBlocking {
        val (dir, descriptors) = fixture(1)
        try {
            val calls = AtomicInteger()
            val text = "אבג".repeat(1000)
            val stats = SefariaBoundedInput.consumeInOrder(
                descriptors = descriptors,
                load = {
                    calls.incrementAndGet()
                    payload(0).copy(lines = listOf(text))
                },
                logger = Logger.withTag("SefariaBoundedInputTest"),
                budgetBytes = 1024L,
            ) { descriptor, book ->
                descriptor.verify(book)
                assertEquals(listOf(text), book.lines)
            }
            assertEquals(2, calls.get(), "large decoded content must not be retained in a queued item")
            assertEquals(1, stats.readOnConsumer)
            assertEquals(1, stats.booksWritten)
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun discoveryEstimateSendsExpandedBookDirectlyToConsumer() = runBlocking {
        val (dir, descriptors) = fixture(1)
        try {
            val calls = AtomicInteger()
            val text = "אבג".repeat(1000)
            val stats = SefariaBoundedInput.consumeInOrder(
                descriptors = descriptors.map { it.copy(estimatedDecodedBytes = text.length * 2L) },
                load = {
                    calls.incrementAndGet()
                    payload(0).copy(lines = listOf(text))
                },
                logger = Logger.withTag("SefariaBoundedInputTest"),
                budgetBytes = 1024L,
            ) { _, book -> assertEquals(listOf(text), book.lines) }
            assertEquals(1, calls.get())
            assertEquals(1, stats.readOnConsumer)
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun metadataOnlyVersionUsesTheSameMergedDocumentAsInsertedLines() = runBlocking {
        val root = Files.createTempDirectory("sefaria-version-snapshot")
        val driver = JdbcSqliteDriver("jdbc:sqlite::memory:")
        try {
            SeforimDb.Schema.create(driver)
            val repo = SeforimRepository(":memory:", driver)
            Files.writeString(root.resolve("table_of_contents.json"), "[]")
            val merged = Files.createDirectories(root.resolve("json/Fixture")).resolve("merged.json")
            val schema = Files.createDirectories(root.resolve("schemas")).resolve("Fixture.json")
            fun export(version: String) = """
                {"title":"Fixture","heTitle":"ספר בדיקה","text":["טקסט בדיקה"],"versions":[["$version","source"]]}
            """.trimIndent()
            Files.writeString(merged, export("Original"))
            Files.writeString(schema, """
                {"heCategories":["בדיקות"],"schema":{"title":"Fixture","heTitle":"ספר בדיקה",
                "nodeType":"JaggedArrayNode","depth":1,"sectionNames":["Paragraph"],
                "heSectionNames":["פסקה"],"addressTypes":["Integer"]}}
            """.trimIndent())

            var changed = false
            val editAfterInsert = object : LogWriter() {
                override fun log(severity: Severity, message: String, tag: String, throwable: Throwable?) {
                    if (message.startsWith("Inserted all books and lines")) {
                        Files.writeString(merged, export("Edited"))
                        changed = true
                    }
                }
            }
            val logger = Logger(StaticConfig(Severity.Info, listOf(editAfterInsert)), "version snapshot")
            SefariaDirectImporter(root, repo, logger = logger).import()

            assertTrue(changed)
            val book = repo.getAllBooks().single()
            val versions = SeforimDb(driver).bookVersionQueriesQueries.selectVersionsByBookId(book.id).executeAsList()
            assertEquals(listOf("Original"), versions.map { it.versionTitle })
        } finally {
            driver.close()
            root.toFile().deleteRecursively()
        }
    }

    @Test
    fun failedConsumerNeverContinuesToWriteFollowingBooks() {
        val (dir, descriptors) = fixture(8)
        try {
            val written = mutableListOf<String>()
            assertFailsWith<IllegalStateException> {
                runBlocking {
                    withTimeout(5_000) {
                        SefariaBoundedInput.consumeInOrder(
                            descriptors = descriptors,
                            load = { path ->
                                payload(path.fileName.toString().substringBefore('-').toInt())
                            },
                            logger = Logger.withTag("SefariaBoundedInputTest"),
                            budgetBytes = 1024L,
                        ) { _, book ->
                            written += book.heTitle
                            error("injected serial writer failure")
                        }
                    }
                }
            }
            assertEquals(listOf("ספר 0"), written)
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun refusesIdentityChangesBetweenDiscoveryAndInsert() {
        val (dir, descriptors) = fixture(1)
        try {
            assertFailsWith<IllegalStateException> {
                runBlocking {
                    SefariaBoundedInput.consumeInOrder(
                        descriptors,
                        load = { payload(99) },
                        logger = Logger.withTag("SefariaBoundedInputTest"),
                        budgetBytes = 1024L,
                    ) { _, _ -> }
                }
            }
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun metadataPriorityOrderingMatchesPayloadOrderingAndDuplicateRules() {
        val input = listOf(payload(2), payload(0), payload(1))
        val priority = listOf("ספרים/ספר 1", "ספרים/ספר 1", "missing")
        val (oldBooks, oldMissing) = applyPriorityOrdering(input, priority)
        val descriptors = input.map {
            SefariaBookDescriptor(Path.of(it.enTitle), it.heTitle, it.enTitle, it.categoriesHe)
        }
        val (newBooks, newMissing) = applyPriorityOrderingByPath(descriptors, priority) { it.normalizedPath }
        assertEquals(oldBooks.map { it.heTitle }, newBooks.map { it.heTitle })
        assertEquals(oldMissing, newMissing)
    }
}
