package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import io.github.kdroidfilter.seforimlibrary.core.models.Line

/**
 * Sefaria sometimes repeats the previous Tosafot target across many unrelated dibburim.
 * Only replace a listed pair of exact citations, in either CSV order. A different upstream
 * target, including a legitimate continuation from a different amud, is left alone.
 */
internal class SefariaMaharshaTosafotCorrections private constructor(
    private val byComment: Map<String, Target>,
) {
    private data class Target(val stale: String, val replacement: String?)

    fun correct(first: String, second: String): CorrectedSefariaLinkCitations? {
        val reversed = when {
            first.startsWith(PREFIX) -> false
            second.startsWith(PREFIX) -> true
            else -> return null
        }
        val target = byComment[if (reversed) second else first] ?: return null
        if (target.stale != (if (reversed) first else second)) return null
        val base = target.replacement ?: return CorrectedSefariaLinkCitations(first, second, retired = true)
        return if (reversed) {
            CorrectedSefariaLinkCitations(base, second, discardCharLevelData1 = true)
        } else {
            CorrectedSefariaLinkCitations(first, base, discardCharLevelData2 = true)
        }
    }

    companion object {
        private const val RESOURCE = "maharsha_tosafot.tsv"
        private const val PREFIX = "Chidushei Halachot on "
        private val commentAddress = Regex("""[1-9]\d*[ab]:[1-9]\d*""")
        private val baseAddress = Regex("""[1-9]\d*[ab]:[1-9]\d*:[1-9]\d*""")
        // The importer styles the dibbur and may replace its final period with an en dash.
        private val separators = Regex("[.–-]")

        internal data class Entry(
            val comment: String,
            val stale: String,
            val replacement: String?,
            val opening: String,
            val baseOpening: String,
        )

        internal fun parse(rows: Sequence<String>): List<Entry> {
            val entries = rows.filterNot { it.isBlank() || it.startsWith('#') }.map { row ->
                val cells = row.split('\t')
                require(cells.size == 6 && cells.all { it.isNotBlank() && it == it.trim() }) { "$RESOURCE: $row" }
                val (tractate, comment, old, new) = cells
                require(comment.matches(commentAddress) && (old.matches(baseAddress) || old.matches(commentAddress)) &&
                    old != new && (new == "-" || new.matches(baseAddress)) && (new == "-") == (cells[5] == "-")
                ) { "$RESOURCE: invalid addresses or opening in $row" }
                val base = "Tosafot on $tractate "
                Entry("$PREFIX$tractate $comment", base + old, if (new == "-") null else base + new, cells[4], cells[5])
            }.toList()
            require(entries.distinctBy { it.comment }.size == entries.size) { "$RESOURCE: duplicate commentary address" }
            return entries
        }

        private val entries by lazy {
            val stream = checkNotNull(SefariaMaharshaTosafotCorrections::class.java.getResourceAsStream("/$RESOURCE"))
            stream.bufferedReader().useLines(::parse)
        }

        /** Validate both openings once, in bounded reads, before either pass over the CSVs. */
        suspend fun prepare(
            refsByCanonical: Map<String, List<RefEntry>>,
            lineKeyToId: Map<Pair<String, Int>, Long>,
            readLines: suspend (Collection<Long>) -> List<Line>,
            logger: Logger,
        ): SefariaMaharshaTosafotCorrections {
            fun lineId(citation: String): Long? {
                val ref = refsByCanonical[canonicalCitation(citation)]?.singleOrNull() ?: return null
                return lineKeyToId[ref.path to ref.lineIndex - 1]
            }
            val ids = mutableMapOf<String, Long>()
            for (entry in entries) {
                val commentId = lineId(entry.comment) ?: continue
                ids[entry.comment] = commentId
                entry.replacement?.let { base -> lineId(base)?.let { ids[base] = it } }
            }
            val contents = ids.values.chunked(500).flatMap { readLines(it) }.associate { it.id to it.content }
            fun matches(ref: String, opening: String): Boolean {
                val content = contents[ids[ref]] ?: return false
                return SefariaCuratedCommentaryLinks.opensWith(separators.replace(content, " "), opening)
            }
            val targets = mutableMapOf<String, Target>()
            for (entry in entries) {
                // A different dibbur at this address invalidates the rule, including a retirement.
                if (entry.comment in ids && !matches(entry.comment, entry.opening)) {
                    logger.w { "$RESOURCE: changed commentary, ignoring rule for ${entry.comment}" }
                    continue
                }
                val base = entry.replacement
                val verified = base != null && matches(base, entry.baseOpening)
                if (base != null && !verified && entry.comment in ids) {
                    logger.w { "$RESOURCE: missing or changed replacement for ${entry.comment} -> $base" }
                }
                // Never fall back to the stale target or to a section's first segment.
                targets[entry.comment] = Target(entry.stale, base.takeIf { verified })
            }
            return SefariaMaharshaTosafotCorrections(targets)
        }
    }
}
