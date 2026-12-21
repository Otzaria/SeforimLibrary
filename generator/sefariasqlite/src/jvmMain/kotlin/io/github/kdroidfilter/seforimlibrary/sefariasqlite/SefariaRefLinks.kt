package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.isHtmlTagStart

/**
 * Sefaria's in-text ref links (Otzaria/otzaria#7617).
 *
 * Some Sefaria texts carry their own cross-references as HTML anchors:
 * `<a class="refLink" data-ref="Kol Yaakov, Orach Chayim 32:1:1" href="/Kol_Yaakov,_Orach_Chayim_32.1.1">כאן</a>`.
 * Talmud Eser HaSefirot alone has 6,252 of them, one on every question and every answer of its
 * tables. The href is a sefaria.org path the reader cannot open, so the stored word looked like a
 * link and did nothing.
 *
 * The import removes every such wrapper and keeps its text ([stripSefariaRefLinks]); an anchor whose
 * ref resolves becomes a REFERENCE link anchored on that text ([resolveSefariaRefLinks]). A ref
 * that resolves nowhere leaves plain text. The refs are matched against [RefEntry.ref] exactly as
 * the reader built it, `index_offsets_by_depth` included: Talmud Eser HaSefirot numbers each
 * part's topic tables on from its terminology table (Part IV topics run 67–123, schema offset
 * 66), so "…List of Questions on Topics 117" is the line of the 51st stored question. Guards keep
 * a broken ref from inventing a link:
 *
 *  - In Talmud Eser HaSefirot's paired question/answer tables, an anchor is dropped when its
 *    target carries anchors back into the source's table and none of them names the source.
 *  - A ref resolves only to its own address or a line inside it ("Book 22b:2" -> 22b:2:1). The
 *    links CSV's looser fallbacks (a missing segment falling back to its chapter's first line)
 *    would put a clickable anchor on the wrong passage.
 */

/** One in-text ref anchor: its ref and the visible-char span of its text, end exclusive. */
internal data class SefariaRefAnchor(val ref: String, val charStart: Int, val charEnd: Int)

/** [content] without its Sefaria ref-link wrappers, and the anchors they carried. */
internal data class SefariaRefLinkStrip(val content: String, val anchors: List<SefariaRefAnchor>)

private val OPEN_A_TAG = Regex("""^<a(?:\s[^>]*)?>$""", RegexOption.IGNORE_CASE)
private val SELF_CLOSING_TAG = Regex("""/\s*>$""")
private val CLOSE_A_TAG = Regex("""^</a\s*>$""", RegexOption.IGNORE_CASE)
private val DATA_REF_ATTR = Regex("""\sdata-ref\s*=\s*(?:"([^"]*)"|'([^']*)')""", RegexOption.IGNORE_CASE)
private val HREF_ATTR = Regex("""\shref\s*=\s*(?:"([^"]*)"|'([^']*)')""", RegexOption.IGNORE_CASE)
private val REF_WHITESPACE = Regex("""\s+""")

private fun Regex.attribute(tag: String): String? =
    find(tag)?.groups?.let { it[1]?.value ?: it[2]?.value }

/** A sefaria.org path ("/Genesis.1.1"): the reader has no way to open it. */
private fun isSefariaSitePath(href: String): Boolean {
    val trimmed = href.trim()
    return trimmed.startsWith("/") && !trimmed.startsWith("//")
}

/** The ref a `data-ref` attribute names, in the "Title, Node 1:2" spelling of [RefEntry.ref]. */
private fun normalizeDataRef(raw: String): String =
    raw.replace("&amp;", "&").replace("&quot;", "\"").replace("&#39;", "'").replace("&apos;", "'")
        .replace('_', ' ').replace(REF_WHITESPACE, " ").trim()

private class OpenRefLink(val ref: String?, val start: Int)

/**
 * [html] without the `<a>` wrappers that point into sefaria.org (a `data-ref`, or an href that is a
 * site path), keeping their text, plus one [SefariaRefAnchor] per `data-ref` wrapper with visible
 * text. Every other tag, `<a>` included, is copied unchanged. Returns [html] itself when nothing
 * was removed. Offsets follow [countVisibleChars], the `link_anchor` coordinates.
 */
internal fun stripSefariaRefLinks(html: String): SefariaRefLinkStrip {
    if (!html.contains("<a", ignoreCase = true)) return SefariaRefLinkStrip(html, emptyList())
    val out = StringBuilder(html.length)
    // One entry per open <a>: null when kept, its ref and output start when removed.
    val open = ArrayDeque<OpenRefLink?>()
    val spans = ArrayList<Triple<String, Int, Int>>()
    var removed = false
    var i = 0
    while (i < html.length) {
        val c = html[i]
        val tagEnd = if (c == '<' && isHtmlTagStart(html, i)) html.indexOf('>', i) else -1
        if (tagEnd < 0) {
            out.append(c)
            i++
            continue
        }
        val tag = html.substring(i, tagEnd + 1)
        i = tagEnd + 1
        when {
            OPEN_A_TAG.matches(tag) && !SELF_CLOSING_TAG.containsMatchIn(tag) -> {
                val ref = DATA_REF_ATTR.attribute(tag)?.let(::normalizeDataRef)?.takeIf { it.isNotEmpty() }
                if (ref != null || HREF_ATTR.attribute(tag)?.let(::isSefariaSitePath) == true) {
                    open.addLast(OpenRefLink(ref, out.length))
                    removed = true
                    continue
                }
                open.addLast(null)
            }
            CLOSE_A_TAG.matches(tag) && open.isNotEmpty() -> {
                val link = open.removeLast()
                if (link != null) {
                    link.ref?.let { spans += Triple(it, link.start, out.length) }
                    continue
                }
            }
        }
        out.append(tag)
    }
    if (!removed) return SefariaRefLinkStrip(html, emptyList())
    // A wrapper left open runs to the end of the line.
    while (open.isNotEmpty()) open.removeLast()?.let { link -> link.ref?.let { spans += Triple(it, link.start, out.length) } }
    val content = out.toString()
    val anchors = spans.mapNotNull { (ref, start, end) ->
        val charStart = countVisibleChars(content, start)
        val charEnd = countVisibleChars(content, end)
        if (charEnd > charStart) SefariaRefAnchor(ref, charStart, charEnd) else null
    }.sortedBy { it.charStart }
    return SefariaRefLinkStrip(content, anchors)
}

/** A line's ref anchors, keyed like `lineKeyToId` (book path, 0-based line index). */
internal data class SefariaRefLinkLine(
    val path: String,
    val lineIndex: Int,
    /** The line's own Sefaria ref ([RefEntry.ref]), null when it has none. */
    val ref: String?,
    val anchors: List<SefariaRefAnchor>,
)

/** One link to store: [sourceAnchors] sit on the source line, [targetAnchors] on the target. */
internal data class SefariaRefLink(
    val source: Pair<String, Int>,
    val target: Pair<String, Int>,
    val sourceAnchors: List<SefariaRefAnchor>,
    val targetAnchors: List<SefariaRefAnchor>,
)

internal data class SefariaRefLinkResolution(
    val links: List<SefariaRefLink>,
    /** Anchors left as plain text, per reason. */
    val skipped: Map<String, Int>,
)

/** A table and an item number in it: "… list of questions on topics" 51 (canonical spelling). */
private data class RefItem(val table: String, val number: Int, val deeper: Boolean)

private val ITEM_REF = Regex("""^(.*\D) (\d+)((?::\d+)*)$""")

private fun refItem(canonical: String): RefItem? =
    ITEM_REF.matchEntire(canonical)?.let { m ->
        RefItem(m.groupValues[1], m.groupValues[2].toIntOrNull() ?: return null, m.groupValues[3].isNotEmpty())
    }

private val TES_TABLE = Regex("""^(talmud eser hasefirot section [ivxlcdm]+) list of (questions|answers) on (.+)$""")

/** Only TES's corresponding question/answer tables promise reciprocal item numbers. */
private fun arePairedTesTables(source: String, target: String): Boolean {
    val from = TES_TABLE.matchEntire(source) ?: return false
    val to = TES_TABLE.matchEntire(target) ?: return false
    return from.groupValues[1] == to.groupValues[1] && from.groupValues[3] == to.groupValues[3] &&
        from.groupValues[2] != to.groupValues[2]
}

// A range dash belongs to the numeric address, never to a hyphenated book/node title.
private val REF_ADDRESS_RANGE = Regex("""^(.+ \d+[ab]?(?::\d+[ab]?)*?)-\d+[ab]?(?::\d+[ab]?)*$""")

private val TITLE_BOUNDARIES = charArrayOf(' ', ',')

/**
 * Rewrites a ref's leading book title from one of its Sefaria aliases to the primary English
 * title ("Kol Yaakov, Orach Chayim 32:1:1" -> "Kol Yaakov on Shulchan Arukh, Orach Chayim 32:1:1").
 * The longest title wins, and it must end the ref or be followed by ", " or an address, so a
 * shorter title inside a longer unknown one ("Rashi" in "Rashi on X 1:1") is never taken.
 */
internal fun sefariaRefTitleRewriter(
    titleToBookId: Map<String, Long>,
    enTitleOf: (Long) -> String?,
): (String) -> String = rewrite@{ ref ->
    var cut = ref.length
    while (cut > 0) {
        val rest = ref.substring(cut)
        if (rest.isEmpty() || rest.startsWith(", ") || rest.length > 1 && rest[0] == ' ' && rest[1].isDigit()) {
            val bookId = normalizeTitleKey(ref.substring(0, cut))?.let(titleToBookId::get)
            if (bookId != null) return@rewrite enTitleOf(bookId)?.let { it + rest } ?: ref
        }
        cut = ref.lastIndexOfAny(TITLE_BOUNDARIES, cut - 1).coerceAtLeast(0)
    }
    ref
}

/**
 * The links [lines]' anchors make, resolved against the import's ref indexes. See the file
 * comment for the guards. Anchors pointing both ways between the same two
 * lines share one link, anchored on both sides, so neither line lists the other twice.
 */
internal fun resolveSefariaRefLinks(
    lines: List<SefariaRefLinkLine>,
    refsByCanonical: Map<String, List<RefEntry>>,
    refsByBase: Map<String, RefEntry>,
    rewriteTitle: (String) -> String = { it },
): SefariaRefLinkResolution {
    class Candidate(val line: SefariaRefLinkLine, val anchor: SefariaRefAnchor, val target: String) {
        val source: RefItem? = line.ref?.let { refItem(canonicalCitation(it)) }
        val targetItem: RefItem? = refItem(target)
    }
    val candidates = lines.flatMap { line ->
        line.anchors.map { Candidate(line, it, canonicalCitation(rewriteTitle(it.ref))) }
    }
    val skipped = linkedMapOf<String, Int>()
    fun skip(reason: String) = skipped.merge(reason, 1, Int::plus)

    // The items each table item points at.
    val pointsAt = HashMap<Pair<String, Int>, MutableList<RefItem>>()
    for (c in candidates) {
        val source = c.source ?: continue
        val target = c.targetItem ?: continue
        pointsAt.getOrPut(source.table to source.number) { mutableListOf() } += target
    }

    class Resolved(val source: Pair<String, Int>, val target: Pair<String, Int>, val anchor: SefariaRefAnchor)
    val resolved = ArrayList<Resolved>()
    for (c in candidates) {
        val source = c.source
        val target = c.targetItem
        // Ordinary citations may form chains, even between books. Only the paired
        // TES tables give a contradictory return anchor any evidentiary value.
        if (source != null && target != null && !target.deeper && arePairedTesTables(source.table, target.table)) {
            val back = pointsAt[target.table to target.number]?.filter { it.table == source.table && !it.deeper }
            if (!back.isNullOrEmpty() && back.none { it.number == source.number }) {
                skip("target points elsewhere")
                continue
            }
        }
        val exact = refsByCanonical[c.target]?.takeIf { it.isNotEmpty() }
        val scope = if (exact != null) c.target else REF_ADDRESS_RANGE.matchEntire(c.target)?.groupValues?.get(1) ?: c.target
        val candidatesForScope = exact ?: refsByCanonical[scope]?.takeIf { it.isNotEmpty() }
            ?: refsByBase[scope]?.let(::listOf)
            ?: refsByCanonical["$scope:1"]?.takeIf { it.isNotEmpty() }
            ?: (if (':' !in scope) refsByBase["$scope 1"]?.let(::listOf) else null)
            ?: emptyList()
        val entries = candidatesForScope.filter { entry ->
            val ref = canonicalCitation(entry.ref)
            ref == scope || ref.startsWith("$scope:") || ref.startsWith("$scope ")
        }
        if (entries.isEmpty()) {
            skip("unresolved ref")
            continue
        }
        if (entries.distinctBy { it.path }.size > 1) {
            skip("ambiguous ref")
            continue
        }
        val entry = entries.minBy { it.lineIndex }
        val sourceKey = c.line.path to c.line.lineIndex
        val targetKey = entry.path to entry.lineIndex - 1
        if (sourceKey == targetKey) {
            skip("points at its own line")
            continue
        }
        resolved += Resolved(sourceKey, targetKey, c.anchor)
    }

    // One link per pair of lines, directed like its first anchor.
    val byPair = LinkedHashMap<Set<Pair<String, Int>>, MutableList<Resolved>>()
    for (r in resolved) byPair.getOrPut(setOf(r.source, r.target)) { mutableListOf() } += r
    val links = byPair.values.map { pair ->
        val first = pair.first()
        SefariaRefLink(
            source = first.source,
            target = first.target,
            sourceAnchors = pair.filter { it.source == first.source }.map { it.anchor },
            targetAnchors = pair.filter { it.source != first.source }.map { it.anchor },
        )
    }
    return SefariaRefLinkResolution(links, skipped)
}
