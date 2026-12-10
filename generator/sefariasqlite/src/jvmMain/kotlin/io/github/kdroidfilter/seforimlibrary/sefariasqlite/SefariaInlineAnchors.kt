package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.core.models.LinkAnchor
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository

/**
 * Word-level link anchors from Sefaria's inline commentary markers (itags).
 *
 * Sefaria embeds `<i data-commentator="X" data-order="N" data-label="א"></i>`
 * tags inside base texts (Shulchan Arukh, Tur, Rif pages, Mishnah commentaries…)
 * at the exact word a printed commentary marker sits on. The semantics, verified
 * against Sefaria's client (TextRange.jsx) and data:
 *
 *  - `data-commentator` equals the commentary index's `collective_title.en`
 *    (falling back to the index title when no collective title exists, e.g.
 *    Mishnah Berurah).
 *  - `data-order="N"` addresses comment N of that commentary within the shared
 *    top-level section (siman/daf) — i.e. the last component of the commentary
 *    ref — counting Sefaria's empty comment slots.
 *  - Tur uses `data-order="N.occurrence"`: N is the printed letter's gematria,
 *    and occurrence distinguishes repetitions of that letter in the base text.
 *    Both occurrences address the same comment, never different paragraphs.
 *  - When `data-order` is absent, `data-label` carries the printed Hebrew
 *    letter (Mishnah Berurah). Its gematria is the segment number only while
 *    the section has no unlabeled segment before it, so the resolved comment
 *    must open with that same printed "(X)"; otherwise the nearest segment
 *    that does is used.
 *  - A decimal `data-label` ("2086", Notes by Rabbi Yehoshua Hartman on most
 *    Maharal books) is the printed "(2086)" of the comment. Those notes run on
 *    across a whole book, so within a section the label is the segment plus a
 *    fixed offset, read from the section's first comment.
 *
 * Every anchor is double-checked against the links table: an anchor row is only
 * written when Sefaria's own links CSV already connects the anchored base line
 * to the resolved comment line, so a mis-constructed ref can never invent a
 * connection. Unresolvable tags are counted and reported, never guessed.
 */
internal data class InlineItag(
    val commentator: String,
    val order: Int?,
    val label: String?,
    /** Visible-char offset of the tag in the line content (charCount convention). */
    val charStart: Int,
    /** Tur's repeated-marker ordinal, not a component of the commentary ref. */
    val occurrence: Int? = null,
    /** An explicit but unrecognised order must not fall back to guessing from its label. */
    val invalidOrder: Boolean = false,
)

private const val ITAG_MARKER = "<i data-commentator="

// Tolerates Sefaria's handful of malformed tags missing the opening quote
// (`data-commentator=Mishnah Berurah"`): the opening quote is optional, the
// closing quote is required.
private val COMMENTATOR_ATTR = Regex("""data-commentator="?([^"<>]+?)"""")
private val ORDER_ATTR = Regex("""data-order="(\d+)(?:\.(\d+))?"""")
private val LABEL_ATTR = Regex("""data-label="([^"]*)"""")

/**
 * Extracts the itags of [content] together with their visible-char offsets.
 *
 * The offset walk mirrors [io.github.kdroidfilter.seforimlibrary.common.countVisibleChars]
 * exactly (tags contribute nothing, each `&...;` entity counts as one char) so
 * `charStart` lives in the same coordinate space as `line.charCount`.
 */
internal fun parseInlineItags(content: String): List<InlineItag> {
    if (!content.contains(ITAG_MARKER)) return emptyList()
    val result = mutableListOf<InlineItag>()
    var visible = 0
    var i = 0
    val len = content.length
    while (i < len) {
        val c = content[i]
        when {
            c == '<' -> {
                val close = content.indexOf('>', i)
                if (close < 0) break // unterminated tag: nothing visible follows
                if (content.startsWith(ITAG_MARKER, i)) {
                    val tag = content.substring(i, close + 1)
                    val commentator = COMMENTATOR_ATTR.find(tag)?.groupValues?.get(1)?.trim()
                    if (!commentator.isNullOrEmpty()) {
                        val orderMatch = ORDER_ATTR.find(tag)
                        val order = orderMatch?.groupValues?.get(1)?.toIntOrNull()?.takeIf { it > 0 }
                        val occurrenceText = orderMatch?.groupValues?.get(2).orEmpty()
                        val occurrence = occurrenceText.toIntOrNull()?.takeIf { it > 0 }
                        val invalidOrder = tag.contains("data-order=") &&
                            (order == null || occurrenceText.isNotEmpty() && occurrence == null)
                        result += InlineItag(
                            commentator = commentator,
                            order = order.takeUnless { invalidOrder },
                            label = LABEL_ATTR.find(tag)?.groupValues?.get(1)?.takeIf { it.isNotBlank() },
                            charStart = visible,
                            occurrence = occurrence.takeUnless { invalidOrder },
                            invalidOrder = invalidOrder,
                        )
                    }
                }
                i = close + 1
            }
            c == '&' -> {
                val end = minOf(len, i + 10)
                var j = i + 1
                var terminated = false
                while (j < end) {
                    if (content[j] == ';') { terminated = true; break }
                    j++
                }
                visible++
                i = (if (terminated) j else i) + 1
            }
            else -> {
                visible++
                i++
            }
        }
    }
    return result
}

private val GEMATRIA_VALUES = mapOf(
    'א' to 1, 'ב' to 2, 'ג' to 3, 'ד' to 4, 'ה' to 5, 'ו' to 6, 'ז' to 7, 'ח' to 8, 'ט' to 9,
    'י' to 10, 'כ' to 20, 'ל' to 30, 'מ' to 40, 'נ' to 50, 'ס' to 60, 'ע' to 70, 'פ' to 80, 'צ' to 90,
    'ק' to 100, 'ר' to 200, 'ש' to 300, 'ת' to 400,
    'ך' to 20, 'ם' to 40, 'ן' to 50, 'ף' to 80, 'ץ' to 90,
)

private val GEMATRIA_IGNORED = setOf('"', '\'', '׳', '״', ' ')

/**
 * Additive gematria value of a printed marker letter ("א"=1 … "טו"=15 …).
 * Returns null when [label] contains anything but Hebrew letters and
 * geresh/gershayim punctuation — unresolvable labels must not be guessed.
 */
internal fun gematriaValue(label: String): Int? {
    var sum = 0
    var seen = false
    for (ch in label) {
        if (ch in GEMATRIA_IGNORED) continue
        val value = GEMATRIA_VALUES[ch] ?: return null
        sum += value
        seen = true
    }
    return if (seen) sum else null
}

internal class SefariaInlineAnchors(
    private val repository: SeforimRepository,
    private val logger: Logger,
) {
    internal data class BookInput(
        val bookId: Long,
        val enTitle: String,
        val bookPath: String,
        val lines: List<String>,
        /** 0-based lineIndex -> RefEntry (same map the line inserter used). */
        val refsByLineIndex: Map<Int, RefEntry>,
        /** See BookPayload.singleVersionTitle / cleanShiftByLineIndex. */
        val singleVersionTitle: String? = null,
        val cleanShiftByLineIndex: Map<Int, Int> = emptyMap(),
        /** Content lines belonging to schema-declared paragraphs inside a numbered comment. */
        val paragraphLineIndexes: java.util.BitSet = java.util.BitSet(),
        /** Reviewed Choshen Mishpat commentary content grouped by the source Tur seif. */
        val turCmSeifLineIndexes: java.util.BitSet = java.util.BitSet(),
        val generatedInsertionByLineIndex: Map<Int, GeneratedTextInsertion> = emptyMap(),
    )

    /** Lightweight per-book metadata retained across import phases. */
    internal data class BookRef(
        val bookId: Long,
        val enTitle: String,
        val bookPath: String,
        val singleVersionTitle: String? = null,
        val cleanShiftByLineIndex: Map<Int, Int> = emptyMap(),
        val inlineLines: List<InlineLine> = emptyList(),
        /** Indices whose stored text has a dash-dibbur wrapper added by this import. */
        val boldedLineIndexes: java.util.BitSet = java.util.BitSet(),
        /** Same per-node metadata as [BookInput.paragraphLineIndexes], retained after parsing. */
        val paragraphLineIndexes: java.util.BitSet = java.util.BitSet(),
        val turCmSeifLineIndexes: java.util.BitSet = java.util.BitSet(),
        val generatedInsertionByLineIndex: Map<Int, GeneratedTextInsertion> = emptyMap(),
    )

    internal data class InlineLine(val index: Int, val ref: String?, val itags: List<InlineItag>)

    companion object {
        fun collectInlineLines(lines: List<String>, refsByLineIndex: Map<Int, RefEntry>): List<InlineLine> =
            lines.mapIndexedNotNull { index, content ->
                val itags = parseInlineItags(content)
                if (itags.isEmpty()) null else InlineLine(index, refsByLineIndex[index]?.ref, itags)
            }
    }

    private val skipCounts = linkedMapOf<String, Int>()
    private val skipSamples = linkedMapOf<String, String>()

    private fun skip(reason: String, sample: () -> String) {
        skipCounts.merge(reason, 1, Int::plus)
        skipSamples.getOrPut(reason) { sample() }
    }

    suspend fun generate(
        books: List<BookInput>,
        bookMetaById: Map<Long, BookMeta>,
        refsByCanonical: Map<String, List<RefEntry>>,
        lineKeyToId: Map<Pair<String, Int>, Long>,
    ) {
        val linesByPath = books.associate { it.bookPath to it.lines }
        generateCore(
            books = books.map {
                BookRef(
                    it.bookId, it.enTitle, it.bookPath,
                    inlineLines = collectInlineLines(it.lines, it.refsByLineIndex),
                    paragraphLineIndexes = it.paragraphLineIndexes,
                    turCmSeifLineIndexes = it.turCmSeifLineIndexes,
                )
            },
            printedLabelValue = { entry, decimal ->
                linesByPath[entry.path]?.getOrNull(entry.lineIndex - 1)?.let { leadingPrintedLabel(it, decimal) }
            },
            bookMetaById = bookMetaById,
            refsByCanonical = refsByCanonical,
            lineKeyToId = lineKeyToId,
        )
    }

    /** Resolves the collected itags against stored links and commentary text. */
    suspend fun generateFromImportedLines(
        books: List<BookRef>,
        bookMetaById: Map<Long, BookMeta>,
        refsByCanonical: Map<String, List<RefEntry>>,
        lineKeyToId: Map<Pair<String, Int>, Long>,
    ) {
        val labels = object : java.util.LinkedHashMap<Pair<Long, Boolean>, Int?>(512, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Pair<Long, Boolean>, Int?>?): Boolean =
                size > 512
        }
        generateCore(
            books = books,
            printedLabelValue = label@{ entry, decimal ->
                val lineId = lineKeyToId[entry.path to (entry.lineIndex - 1)] ?: return@label null
                val key = lineId to decimal
                if (labels.containsKey(key)) {
                    labels[key]
                } else {
                    repository.getLine(lineId)?.content?.let { leadingPrintedLabel(it, decimal) }
                        .also { labels[key] = it }
                }
            },
            bookMetaById = bookMetaById,
            refsByCanonical = refsByCanonical,
            lineKeyToId = lineKeyToId,
        )
    }

    private suspend fun generateCore(
        books: List<BookRef>,
        printedLabelValue: suspend (RefEntry, Boolean) -> Int?,
        bookMetaById: Map<Long, BookMeta>,
        refsByCanonical: Map<String, List<RefEntry>>,
        lineKeyToId: Map<Pair<String, Int>, Long>,
    ) {
        // data-commentator value -> candidate commentary bookIds. The tag value
        // is the commentary's collective_title.en, or its index title when no
        // collective title exists (Sefaria's client falls back the same way).
        val candidatesByName = HashMap<String, MutableList<Long>>()
        for (book in books) {
            val collective = bookMetaById[book.bookId]?.collectiveTitleEn
            collective?.let { candidatesByName.getOrPut(it) { mutableListOf() }.add(book.bookId) }
            if (collective != book.enTitle) {
                candidatesByName.getOrPut(book.enTitle) { mutableListOf() }.add(book.bookId)
            }
        }
        val enTitleByBookId = books.associate { it.bookId to it.enTitle }
        val booksByPath = books.associateBy { it.bookPath }
        val booksById = books.associateBy { it.bookId }
        // CM commentaries are grouped by the Tur's seif, and a group may aggregate
        // several printed letters into one stored paragraph. Index each group once;
        // a group with multiple content rows is deliberately unresolved. Neither the
        // marker number nor its occurrence identifies a child in that schema.
        val turCmSeifEntries by lazy {
            val unique = HashMap<Pair<Long, String>, RefEntry?>()
            for (entries in refsByCanonical.values) for (entry in entries) {
                val commentary = booksByPath[entry.path] ?: continue
                if (!commentary.turCmSeifLineIndexes[entry.lineIndex - 1]) continue
                val sectionPrefix = canonicalCitation("${commentary.enTitle}, Choshen Mishpat") + " "
                if (!canonicalCitation(entry.ref).startsWith(sectionPrefix)) continue
                val group = commentary.bookId to canonicalCitation(entry.ref.substringBeforeLast(':'))
                if (!unique.containsKey(group)) {
                    unique[group] = entry
                } else {
                    val previous = unique[group]
                    if (previous?.path != entry.path || previous?.lineIndex != entry.lineIndex) unique[group] = null
                }
            }
            unique
        }

        var anchorsInserted = 0L
        var labelShiftsApplied = 0
        var linesWithItags = 0
        val batch = mutableListOf<LinkAnchor>()
        suspend fun flushIfFull() {
            if (batch.size >= SefariaImportTuning.LINK_BATCH_SIZE) {
                anchorsInserted += batch.size
                repository.insertLinkAnchorsBatch(batch)
                batch.clear()
            }
        }

        for (book in books) {
            for ((idx, baseRef, itags) in book.inlineLines) {
                linesWithItags++
                val srcLineId = lineKeyToId[book.bookPath to idx]
                if (baseRef == null || srcLineId == null) {
                    skip("base line without ref") { "${book.enTitle} line $idx" }
                    continue
                }

                for (itag in itags) {
                    if (itag.invalidOrder || itag.occurrence != null && book.enTitle != "Tur") {
                        skip("unsupported marker order") { "${itag.commentator} on $baseRef" }
                        continue
                    }
                    val decimalLabel = if (itag.order == null) itag.label?.let(::decimalLabelValue) else null
                    val order = itag.order ?: decimalLabel ?: itag.label?.let { gematriaValue(it) }
                    if (order == null) {
                        skip("tag without order/label") { "${itag.commentator} on $baseRef" }
                        continue
                    }
                    val candidates = candidatesByName[itag.commentator]
                        ?.filter { candidate ->
                            val declared = bookMetaById[candidate]?.sefariaDeclaredBaseTextBookIds ?: emptySet()
                            book.bookId in declared || declared.isEmpty() &&
                                bookMetaById[candidate]?.dependence == Dependence.COMMENTARY &&
                                isReviewedInlineBase(book.enTitle, enTitleByBookId[candidate])
                        }
                        .orEmpty()
                    val targetBookId = when {
                        candidates.isEmpty() -> {
                            skip("no commentary book for tag") { "${itag.commentator} on $baseRef" }
                            continue
                        }
                        candidates.size > 1 -> {
                            skip("ambiguous commentary for tag") {
                                "${itag.commentator} on $baseRef -> ${candidates.map { enTitleByBookId[it] }}"
                            }
                            continue
                        }
                        else -> candidates.single()
                    }

                    fun commentRef(segment: Int): String? {
                        val ref = buildCommentRef(
                            baseRef = baseRef,
                            baseEnTitle = book.enTitle,
                            commentaryEnTitle = enTitleByBookId.getValue(targetBookId),
                            order = segment,
                        )
                        // Hartman's introduction notes are one level deep like the base paragraphs:
                        // "Derekh Chayim, Introduction 3" carries note "…, Introduction 164".
                        if (decimalLabel == null || ref == null || refsByCanonical.containsKey(canonicalCitation(ref))) {
                            return ref
                        }
                        return buildSiblingCommentRef(
                            baseRef, book.enTitle, enTitleByBookId.getValue(targetBookId), segment,
                        ) ?: ref
                    }
                    val turCmGroup = book.enTitle == "Tur" && canonicalCitation(baseRef).startsWith("tur choshen mishpat ") &&
                        !booksById.getValue(targetBookId).turCmSeifLineIndexes.isEmpty
                    // A book-wide decimal note number addresses segment (label - offset of its section).
                    val segment = if (decimalLabel == null) order else {
                        val first = commentRef(1)?.let { refsByCanonical[canonicalCitation(it)] }?.firstOrNull()
                        val offset = first?.let { printedLabelValue(it, true) }?.minus(1)
                        (order - (offset ?: 0)).takeIf { it > 0 } ?: order
                    }
                    val targetRef = if (turCmGroup) {
                        enTitleByBookId.getValue(targetBookId) + baseRef.removePrefix("Tur")
                    } else commentRef(segment)
                    if (targetRef == null) {
                        skip("base ref without title prefix") { "$baseRef (base ${book.enTitle})" }
                        continue
                    }
                    var entries = if (turCmGroup) {
                        turCmSeifEntries[targetBookId to canonicalCitation(targetRef)]?.let(::listOf)
                    } else refsByCanonical[canonicalCitation(targetRef)]
                    // A comment split into paragraphs (Shach on Yoreh De'ah: siman:sk:paragraph)
                    // has no line at its own ref; Sefaria links its first paragraph.
                    if (!turCmGroup && entries.isNullOrEmpty()) {
                        // Only paragraphs INSIDE a numbered comment can add this component. A minor-tractate
                        // Chapter:Halakhah:Comment ref can coincidentally exist at the same path.
                        entries = refsByCanonical[canonicalCitation("$targetRef:1")]?.filter { entry ->
                            booksByPath[entry.path]?.paragraphLineIndexes?.get(entry.lineIndex - 1) == true
                        }
                    }
                    if (entries.isNullOrEmpty()) {
                        skip(if (turCmGroup) "commentary seif without unique content" else "comment ref not found") { targetRef }
                        continue
                    }
                    // data-label is the printed number, not the segment: a section opening
                    // with an unlabeled intro (Mishnah Berurah 645) shifts every comment by one.
                    if (itag.order == null && !turCmGroup) {
                        val decimal = decimalLabel != null
                        val printed = printedLabelValue(entries.first(), decimal)
                        if (printed != order) {
                            var shifted: List<RefEntry>? = null
                            for (shift in PRINTED_LABEL_SHIFTS) {
                                val candidate = commentRef(segment + shift)
                                    ?.let { refsByCanonical[canonicalCitation(it)] }
                                if (!candidate.isNullOrEmpty() && printedLabelValue(candidate.first(), decimal) == order) {
                                    shifted = candidate
                                    break
                                }
                            }
                            when {
                                shifted != null -> {
                                    entries = shifted
                                    labelShiftsApplied++
                                }
                                // Commentaries that print no "(X)" keep the plain gematria segment;
                                // a decimal label is only trusted where the comment prints it.
                                printed == null && !decimal -> Unit
                                else -> {
                                    skip("printed label not found near segment") { "$baseRef -> $targetRef" }
                                    continue
                                }
                            }
                        }
                    }
                    // תווית לתצוגה: המפורשת מהתג, ואם אין — הגימטריה של מספר
                    // ההערה (זו האות המודפסת אצל הפרשנים מבוססי-data-order:
                    // ס"ק ז של הט"ז מסומן "ז").
                    val label = itag.label ?: toGematria(order)
                    val found = mutableListOf<LinkAnchor>()
                    for (entry in entries) {
                        val tgtLineId = lineKeyToId[entry.path to (entry.lineIndex - 1)] ?: continue
                        for (linkId in repository.getLinkIdsBetweenLines(srcLineId, tgtLineId)) {
                            found += LinkAnchor(
                                linkId = linkId,
                                side = 0,
                                charStart = itag.charStart,
                                charEnd = null,
                                label = label,
                            )
                        }
                    }
                    if (found.isEmpty()) {
                        skip("no stored link for anchor") { "$baseRef -> $targetRef" }
                        continue
                    }
                    batch += found
                    flushIfFull()
                }
            }
        }
        if (batch.isNotEmpty()) {
            anchorsInserted += batch.size
            repository.insertLinkAnchorsBatch(batch)
            batch.clear()
        }

        logger.i {
            "Inline anchors: $anchorsInserted anchors from $linesWithItags itag-carrying lines " +
                "($labelShiftsApplied label-only tags re-aligned to their printed comment)"
        }
        if (skipCounts.isNotEmpty()) {
            val details = skipCounts.entries
                .sortedByDescending { it.value }
                .joinToString("; ") { (reason, count) ->
                    "$reason: $count (e.g. ${skipSamples[reason]})"
                }
            logger.w { "Inline anchors skipped tags — $details" }
        }
    }

}

/**
 * Sefaria's Beit Yosef schema omits `base_text_titles` in the v41 source export.
 * Its Tur itags and the existing Tur → Beit Yosef links independently identify
 * this pair (Otzaria/otzaria#6110). Keep the correction local to marker resolution:
 * it is not a Sefaria declaration, and must not change declared-base provenance
 * or admit arbitrary books with missing metadata. A conflicting declaration wins.
 */
private fun isReviewedInlineBase(baseTitle: String, commentaryTitle: String?): Boolean =
    baseTitle == "Tur" && commentaryTitle == "Beit Yosef"

/** Nearest offsets first, so the closest segment carrying the printed number wins. */
private val PRINTED_LABEL_SHIFTS = listOf(1, -1, 2, -2, 3, -3)

private val LEADING_PRINTED_LABEL = Regex("""^\s*\(\s*([א-ת"'׳״]{1,5})\s*\)""")
private val LEADING_PRINTED_NUMBER = Regex("""^\s*\(\s*(\d{1,5})\s*\)""")
private val HTML_TAG = Regex("<[^>]*>")

/**
 * Gematria of the "(כה)" that opens a comment segment, or null when it opens without one.
 * With [decimal], the value of an opening "(2086)" instead.
 */
internal fun leadingPrintedLabel(content: String, decimal: Boolean = false): Int? {
    val text = content.replace(HTML_TAG, "")
    return if (decimal) {
        LEADING_PRINTED_NUMBER.find(text)?.groupValues?.get(1)?.let(::decimalLabelValue)
    } else {
        LEADING_PRINTED_LABEL.find(text)?.groupValues?.get(1)?.let(::gematriaValue)
    }
}

/** A printed decimal note number ("2086"), or null for anything else. */
internal fun decimalLabelValue(label: String): Int? =
    label.trim().takeIf { it.isNotEmpty() && it.all { c -> c in '0'..'9' } }?.toIntOrNull()?.takeIf { it > 0 }

/**
 * The comment ref when base and commentary share a single-level section
 * ("Derekh Chayim, Introduction 3" -> "Notes … on Derekh Chayim, Introduction 164").
 * Null when the base ref has a deeper address.
 */
internal fun buildSiblingCommentRef(
    baseRef: String,
    baseEnTitle: String,
    commentaryEnTitle: String,
    order: Int,
): String? {
    if (!baseRef.startsWith(baseEnTitle)) return null
    val remainder = baseRef.removePrefix(baseEnTitle)
    if (':' in remainder) return null
    val lastSpace = remainder.lastIndexOf(' ')
    if (lastSpace <= 0) return null
    return "$commentaryEnTitle${remainder.substring(0, lastSpace)} $order"
}

/**
 * Constructs the comment ref addressed by an itag: the base segment's ref
 * with the base title swapped for the commentary title and the last address
 * component replaced by the comment number. Examples:
 *   "Shulchan Arukh, Orach Chayim 1:5"  order=7 -> "Turei Zahav on Shulchan Arukh, Orach Chayim 1:7"
 *   "Rif Berakhot 2a:5"                 order=3 -> "Hagahot HaBach on Rif Berakhot 2a:3"
 *   "Tur, Orach Chayim 1"               order=2 -> "Beit Yosef, Orach Chayim 1:2"
 */
internal fun buildCommentRef(
    baseRef: String,
    baseEnTitle: String,
    commentaryEnTitle: String,
    order: Int,
): String? {
    if (!baseRef.startsWith(baseEnTitle)) return null
    val remainder = baseRef.removePrefix(baseEnTitle)
    val lastColon = remainder.lastIndexOf(':')
    val addressBase = if (lastColon >= 0) remainder.substring(0, lastColon) else remainder
    return "$commentaryEnTitle$addressBase:$order"
}
