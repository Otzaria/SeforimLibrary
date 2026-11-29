package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.dh.DhExtractor
import io.github.kdroidfilter.seforimlibrary.core.models.LinkAnchor
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository

/**
 * Word-level anchors from mongo's `links.charLevelData` (quotation finder),
 * shipped in the links CSVs as `Char Level Data 1/2` cells.
 *
 * The offsets were computed against a specific version's segment text, so an
 * anchor is imported only when it is provably exact:
 *  - the anchored book was merged from exactly ONE version whose title equals
 *    the cell's `versionTitle` (merged text == version text verbatim), and
 *  - `cleanSefariaLine` did not modify the segment (the stored line is the raw
 *    segment apart from known generated paragraph labels), and
 *  - the offsets are within the raw segment's bounds.
 * Word-based cells (startWord/endWord, Tanakh verse sides) are skipped —
 * Sefaria's word-splitting convention is not reproducible here exactly.
 * Everything skipped is counted and reported, never guessed.
 */
internal class SefariaCharLevelAnchors(
    private val repository: SeforimRepository,
    private val logger: Logger,
) {
    suspend fun generate(
        pending: Collection<PendingCharLevelAnchor>,
        books: List<SefariaInlineAnchors.BookInput>,
    ) {
        val byPath = books.associateBy { it.bookPath }
        generateCore(
            pending = pending,
            books = books.map {
                SefariaInlineAnchors.BookRef(
                    it.bookId, it.enTitle, it.bookPath, it.singleVersionTitle, it.cleanShiftByLineIndex,
                    generatedInsertionByLineIndex = it.generatedInsertionByLineIndex,
                )
            },
            lineContent = { book, entry -> byPath[book.bookPath]?.lines?.getOrNull(entry.lineIndex0) },
        )
    }

    /** Query only referenced line content; no need to retain every source book. */
    suspend fun generateFromDatabase(
        pending: Collection<PendingCharLevelAnchor>,
        books: List<SefariaInlineAnchors.BookRef>,
    ) {
        generateCore(
            pending = pending,
            books = books,
            lineContent = { book, entry ->
                val lineId = if (entry.side == 0) entry.srcLineId else entry.tgtLineId
                val content = repository.getLine(lineId)?.content
                if (content != null && book.boldedLineIndexes[entry.lineIndex0]) {
                    DhExtractor.sourceLineForIndex(content)
                } else {
                    content
                }
            },
        )
    }

    private suspend fun generateCore(
        pending: Collection<PendingCharLevelAnchor>,
        books: List<SefariaInlineAnchors.BookRef>,
        lineContent: suspend (SefariaInlineAnchors.BookRef, PendingCharLevelAnchor) -> String?,
    ) {
        if (pending.isEmpty()) return
        val booksByPath = books.associateBy { it.bookPath }

        val skipCounts = linkedMapOf<String, Int>()
        fun skip(reason: String) = skipCounts.merge(reason, 1, Int::plus)

        var inserted = 0L
        val batch = mutableListOf<LinkAnchor>()
        for (entry in pending) {
            if (entry.isWordBased) {
                skip("word-based offsets")
                continue
            }
            if (entry.language.isNotEmpty() && entry.language != "he") {
                skip("non-hebrew offsets")
                continue
            }
            val book = booksByPath[entry.path]
            if (book == null) {
                skip("book not imported")
                continue
            }
            if (book.singleVersionTitle == null) {
                skip("multi-version book")
                continue
            }
            if (book.singleVersionTitle != entry.versionTitle) {
                skip("version mismatch")
                continue
            }
            val shift = book.cleanShiftByLineIndex[entry.lineIndex0] ?: 0
            if (lineWasModifiedByCleaning(shift)) {
                skip("line modified by cleaning")
                continue
            }
            val content = lineContent(book, entry)
            if (content == null) {
                skip("line not found")
                continue
            }
            val insertion = book.generatedInsertionByLineIndex[entry.lineIndex0]
            // Bounds need only lengths. Do not copy an entire prefixed line for
            // every CSV quote; most quotes have no interior insertion at all.
            val rawLength = content.length - shift - (insertion?.length ?: 0)
            if (entry.startChar < 0 || entry.endChar > rawLength || entry.startChar >= entry.endChar) {
                skip("offsets out of bounds")
                continue
            }
            val incorrectSpan = entry.incorrectSpan
            if (incorrectSpan != null && rawSegmentForKey(content, shift, insertion).startsWith(incorrectSpan, entry.startChar)) {
                skip("known incorrect quotation offset")
                continue
            }
            val linkIds = repository.getLinkIdsBetweenLines(entry.srcLineId, entry.tgtLineId)
            if (linkIds.isEmpty()) {
                skip("no stored link")
                continue
            }
            if (insertion == null) {
                appendRange(batch, content, shift + entry.startChar, shift + entry.endChar, linkIds, entry.side)
            } else {
                for ((start, end) in insertion.mapRange(entry.startChar, entry.endChar, shift)) {
                    appendRange(batch, content, start, end, linkIds, entry.side, skipEmpty = true)
                }
            }
            if (batch.size >= SefariaImportTuning.LINK_BATCH_SIZE) {
                inserted += batch.size
                repository.insertLinkAnchorsBatch(batch)
                batch.clear()
            }
        }
        if (batch.isNotEmpty()) {
            inserted += batch.size
            repository.insertLinkAnchorsBatch(batch)
            batch.clear()
        }

        logger.i { "Char-level anchors: $inserted inserted from ${pending.size} CSV cells" }
        if (skipCounts.isNotEmpty()) {
            logger.i {
                "Char-level anchors skipped — " +
                    skipCounts.entries.joinToString("; ") { (r, c) -> "$r: $c" }
            }
        }
    }

    private fun appendRange(
        batch: MutableList<LinkAnchor>,
        content: String,
        start: Int,
        end: Int,
        linkIds: List<Long>,
        side: Int,
        skipEmpty: Boolean = false,
    ) {
        val charStart = countVisibleChars(content, start)
        val charEnd = countVisibleChars(content, end)
        // A piece containing only formatting tags is not a visible quote.
        if (skipEmpty && charStart == charEnd) return
        for (linkId in linkIds) {
            batch += LinkAnchor(linkId = linkId, side = side, charStart = charStart, charEnd = charEnd, label = null)
        }
    }

}
