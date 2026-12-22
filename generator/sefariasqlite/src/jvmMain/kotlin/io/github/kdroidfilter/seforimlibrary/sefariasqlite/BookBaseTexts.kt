package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository

/**
 * ForDB file declaring the base text of a book that does not come from Sefaria
 * (`bookName,baseBookName`), e.g. a MoreBooks commentary on the Shulchan Aruch.
 * Sefaria books declare theirs in `base_text_titles`; this fills `book_base_text`
 * for the others, so the stages that read it (Seifim alt-TOC, line_dh) treat them alike.
 */
internal const val BOOK_BASE_TEXTS_FILE = "book_base_texts.csv"

private val BOOK_BASE_TEXTS_HEADER = listOf("bookName", "baseBookName")

internal data class BookBaseTextRow(val bookName: String, val baseBookName: String)

internal data class BookBaseTextsResult(val inserted: Int, val skipped: Int, val unmatched: Int)

/** Parses [BOOK_BASE_TEXTS_FILE]; a bad header, width, blank or repeated pair fails the build. */
internal fun parseBookBaseTexts(lines: List<String>): List<BookBaseTextRow> {
    val records = parseForDbCsvRecords(lines.joinToString("\n"))
    require(records.firstOrNull() == BOOK_BASE_TEXTS_HEADER) {
        "$BOOK_BASE_TEXTS_FILE must start with the header ${BOOK_BASE_TEXTS_HEADER.joinToString(",")}"
    }
    val seen = HashSet<BookBaseTextRow>()
    return records.drop(1).mapIndexed { index, record ->
        val where = "$BOOK_BASE_TEXTS_FILE record ${index + 2}"
        require(record.size == BOOK_BASE_TEXTS_HEADER.size) { "$where must contain exactly two fields" }
        val row = BookBaseTextRow(record[0].trim(), record[1].trim())
        require(row.bookName.isNotEmpty() && row.baseBookName.isNotEmpty()) { "$where has an empty field" }
        require(row.bookName != row.baseBookName) { "$where declares '${row.bookName}' as its own base" }
        require(seen.add(row)) { "$where repeats '${row.bookName}' → '${row.baseBookName}'" }
        row
    }
}

/**
 * Writes the declared relations by exact title. A book that already has a declared
 * base (from Sefaria) keeps it and is skipped; a title that matches no book or more
 * than one is skipped with a warning, as the ForDB files cover the whole library.
 * The links from each declared base get provenance 2 ([markDeclaredBaseLinks]).
 * Idempotent: a pair already present is not inserted again, so a rerun changes nothing.
 */
internal suspend fun applyBookBaseTexts(
    repository: SeforimRepository,
    rows: List<BookBaseTextRow>,
    retitledBooks: List<RetitledBook>,
    logger: Logger,
    checkRestoredQuoteTitles: Boolean = false,
): BookBaseTextsResult {
    if (rows.isEmpty()) return BookBaseTextsResult(0, 0, 0)
    val bookIdsByTitle = repository.getAllBookTitleIds().groupBy({ it.second.trim() }, { it.first })
    requireForDbUsesDisplayTitles(
        BOOK_BASE_TEXTS_FILE,
        rows.flatMap { listOf(it.bookName, it.baseBookName) },
        bookIdsByTitle.keys,
        retitledBooks,
        checkRestoredQuoteTitles,
    )

    fun single(title: String): Long? {
        val ids = bookIdsByTitle[title] ?: return null
        if (ids.size > 1) logger.w { "$BOOK_BASE_TEXTS_FILE: '$title' has ${ids.size} matches; skipping" }
        return ids.singleOrNull()
    }

    val basesBefore = HashMap<Long, Set<Long>>()
    var inserted = 0
    var skipped = 0
    val unmatched = ArrayList<String>()
    for (row in rows) {
        val bookId = single(row.bookName)
        val baseId = single(row.baseBookName)
        if (bookId == null || baseId == null) {
            unmatched += "'${row.bookName}' → '${row.baseBookName}'"
            continue
        }
        // Sefaria's own declaration wins; rows of this file for the same book add up.
        val before = basesBefore.getOrPut(bookId) { repository.getBaseBooks(bookId).map { it.id }.toSet() }
        if (baseId !in before) {
            if (before.isNotEmpty()) {
                skipped++
                continue
            }
            repository.insertBookBaseText(bookId, baseId)
            inserted++
        }
        markDeclaredBaseLinks(repository, baseBookId = baseId, bookId = bookId)
    }
    if (skipped > 0) {
        logger.w { "$BOOK_BASE_TEXTS_FILE: $skipped row(s) name a book that already declares a base; kept it" }
    }
    if (unmatched.isNotEmpty()) {
        logger.w {
            "$BOOK_BASE_TEXTS_FILE: ${unmatched.size} row(s) matched no single book (skipped): " +
                unmatched.take(20).joinToString()
        }
    }
    logger.i { "$BOOK_BASE_TEXTS_FILE: inserted=$inserted skipped=$skipped unmatched=${unmatched.size}" }
    return BookBaseTextsResult(inserted, skipped, unmatched.size)
}

/**
 * Links from a declared base get the provenance that [computeBaseProvenance] gives a Sefaria
 * `base_text_titles` pair (2), keyed on the book pair in the same way. The Otzaria links of these
 * books are written with 0, so without this the app does not treat their base as declared and
 * leaves the se'if labels unlinked (Otzaria/otzaria#7850). Idempotent.
 */
private suspend fun markDeclaredBaseLinks(repository: SeforimRepository, baseBookId: Long, bookId: Long) {
    repository.executeRawQuery(
        "UPDATE link SET baseProvenance = 2 " +
            "WHERE sourceBookId = $baseBookId AND targetBookId = $bookId AND baseProvenance != 2",
    )
}
