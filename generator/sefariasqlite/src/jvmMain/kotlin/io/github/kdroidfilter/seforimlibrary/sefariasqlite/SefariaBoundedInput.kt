package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.nio.file.Files
import java.nio.file.Path

/**
 * A book's stable discovery identity, without its (potentially enormous) text,
 * line hashes, TOC or edition overlays. Paths always refer to merged.json.
 */
internal data class SefariaBookDescriptor(
    val path: Path,
    val heTitle: String,
    val enTitle: String,
    val categoriesHe: List<String>,
    val estimatedDecodedBytes: Long = 0,
) {
    val normalizedPath: String get() = normalizedBookPath(categoriesHe, heTitle)

    fun verify(payload: BookPayload) {
        check(payload.heTitle == heTitle && payload.enTitle == enTitle &&
            payload.categoriesHe == categoriesHe) {
            "Sefaria input changed between discovery and import: $path"
        }
    }
}

internal data class SefariaBookScan(
    val books: List<SefariaBookDescriptor>,
    val blacklistResult: BlacklistFilterResult<*>,
)

/**
 * Discovery holds just metadata: the importer's own header reader (same JSON,
 * schema, preferred-version and author handling) and blacklist predicates.
 * The text is walked once, when the book is consumed.
 */
internal fun scanSefariaBooks(
    reader: SefariaBookPayloadReader,
    mergedFiles: List<Path>,
    schemaDir: Path,
    schemaLookup: Map<String, Path>,
    blacklists: SefariaBlacklists,
): SefariaBookScan {
    val books = ArrayList<SefariaBookDescriptor>()
    var skippedTotal = 0
    var skippedByBook = 0
    var skippedByAuthor = 0
    val skippedBookExamples = ArrayList<String>(5)
    val skippedAuthorExamples = ArrayList<String>(5)
    val skippedPaths = LinkedHashSet<String>()
    val skippedTitles = LinkedHashSet<String>()

    for (path in mergedFiles) {
        val payload = reader.readBookHeader(path, schemaDir, schemaLookup) ?: continue
        val filtered = filterBlacklistedPayloads(listOf(payload), blacklists)
        if (filtered.skippedTotal != 0) {
            skippedTotal += filtered.skippedTotal
            skippedByBook += filtered.skippedByBook
            skippedByAuthor += filtered.skippedByAuthor
            skippedPaths += filtered.skippedNormalizedPaths
            skippedTitles += filtered.skippedHeTitles
            if (skippedBookExamples.size < 5) {
                skippedBookExamples += filtered.skippedBookExamples.take(5 - skippedBookExamples.size)
            }
            if (skippedAuthorExamples.size < 5) {
                skippedAuthorExamples += filtered.skippedAuthorExamples.take(5 - skippedAuthorExamples.size)
            }
        } else {
            books += SefariaBookDescriptor(
                path, payload.heTitle, payload.enTitle, payload.categoriesHe, estimateDecodedBytes(payload.textElement),
            )
        }
    }
    return SefariaBookScan(
        books,
        BlacklistFilterResult(
            payloads = emptyList<SefariaBookIdentity>(),
            skippedTotal = skippedTotal,
            skippedByBook = skippedByBook,
            skippedByAuthor = skippedByAuthor,
            skippedBookExamples = skippedBookExamples,
            skippedAuthorExamples = skippedAuthorExamples,
            skippedNormalizedPaths = skippedPaths,
            skippedHeTitles = skippedTitles,
        ),
    )
}

/**
 * Books are read and precomputed on several workers and handed to the one sequential
 * SQLite consumer in descriptor order. A book starts only when its estimated text fits in
 * what is left of the budget, and gives its share back when the consumer is done with it;
 * a book over the whole budget waits until it is the only one. This bounds retained
 * BookPayload text, NOT total heap/RSS: reference indexes, source hashes, allocator state,
 * images and a single exceptionally large book still depend on corpus size.
 */
internal object SefariaBoundedInput {
    private const val DEFAULT_INPUT_MIB = 64L
    private const val BUDGET_SHARES = 64L
    private const val MAX_WORKERS = 6

    internal fun inputBudgetBytes(): Long {
        val raw = System.getProperty("seforim.sefaria.inputBufferMiB")
            ?: System.getenv("SEFORIM_SEFARIA_INPUT_BUFFER_MIB")
        val mib = raw?.toLongOrNull() ?: DEFAULT_INPUT_MIB
        require(mib in 1L..1024L && (raw == null || raw.toLongOrNull() != null)) {
            "Invalid Sefaria input budget '$raw' (expected 1..1024 MiB)"
        }
        return mib * 1024 * 1024
    }

    private class Pending<T, R>(val item: T, val shares: Int, val result: Deferred<R>)

    suspend fun consumeInOrder(
        descriptors: List<SefariaBookDescriptor>,
        load: (Path) -> BookPayload?,
        logger: Logger,
        budgetBytes: Long = inputBudgetBytes(),
        workers: Int = Runtime.getRuntime().availableProcessors().coerceAtMost(MAX_WORKERS),
        consume: suspend (SefariaBookDescriptor, BookPayload) -> Unit,
    ): Int {
        readAhead(
            items = descriptors,
            bytes = { maxOf(it.estimatedDecodedBytes, Files.size(it.path)) },
            read = { read(it, load) },
            budgetBytes = budgetBytes,
            workers = workers,
            consume = consume,
        )
        logger.i {
            "Sefaria bounded input: ${descriptors.size} books, $workers readers + one sequential writer; " +
                "input budget=${budgetBytes / (1024 * 1024)} MiB"
        }
        return descriptors.size
    }

    /** Runs [read] over [items] on the readers, and [consume] over the results one at a time, in order. */
    suspend fun <T, R> readAhead(
        items: List<T>,
        bytes: (T) -> Long,
        read: (T) -> R,
        budgetBytes: Long = inputBudgetBytes(),
        workers: Int = Runtime.getRuntime().availableProcessors().coerceAtMost(MAX_WORKERS),
        consume: suspend (T, R) -> Unit,
    ) = coroutineScope {
        require(budgetBytes > 0) { "Input budget must be positive" }
        val budget = Semaphore(BUDGET_SHARES.toInt())
        val readers = Dispatchers.IO.limitedParallelism(workers)
        val pending = Channel<Pending<T, R>>(Channel.UNLIMITED)
        launch(Dispatchers.IO) {
            for (item in items) {
                val shares = ((bytes(item) * BUDGET_SHARES + budgetBytes - 1) / budgetBytes)
                    .coerceIn(1L, BUDGET_SHARES).toInt()
                repeat(shares) { budget.acquire() }
                pending.send(Pending(item, shares, async(readers) { read(item) }))
            }
            pending.close()
        }
        for (next in pending) {
            consume(next.item, next.result.await())
            repeat(next.shares) { budget.release() }
        }
    }

    private fun read(descriptor: SefariaBookDescriptor, load: (Path) -> BookPayload?): BookPayload {
        val payload = load(descriptor.path)
            ?: error("Sefaria book failed to parse after its header passed discovery: ${descriptor.path}")
        descriptor.verify(payload)
        return payload.precomputeLineData()
    }
}

/** What a book holds once walked: every text string as one UTF-16 line with one ref. */
internal fun estimateDecodedBytes(text: JsonElement): Long = when (text) {
    is JsonPrimitive -> if (text.isString) text.content.length.toLong() * 2L + 160L else 0L
    is JsonArray -> text.sumOf { estimateDecodedBytes(it) }
    is JsonObject -> text.values.sumOf { estimateDecodedBytes(it) }
}
