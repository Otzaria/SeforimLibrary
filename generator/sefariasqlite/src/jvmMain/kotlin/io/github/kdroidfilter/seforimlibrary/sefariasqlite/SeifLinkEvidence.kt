package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/** Independent section evidence; a link-derived Seifim label is never evidence. */
internal data class SeifLinkEvidence(
    val hasPrintedOpening: Boolean,
    val printed: SeifLinkRow?,
    val inlineCandidates: List<SeifLinkRow>,
) {
    val inline: SeifLinkRow?
        get() = inlineCandidates.singleOrNull()

    /** Conflicting sources leave provenance unchanged, even when a heading wins in the TOC. */
    val confirmed: SeifLinkRow?
        get() = if (hasPrintedOpening) {
            printed?.takeIf { chosen ->
                inlineCandidates.all { it.baseBookId == chosen.baseBookId && it.baseLineId == chosen.baseLineId }
            }
        } else inline
}

/** Reads each comment opening and each base line's numbered markers at most once per book. */
internal class SeifLinkEvidenceReader(
    private val commentator: String?,
    private val commentPrefix: String,
    private val readText: (Long) -> String?,
) {
    private data class Opening(val readable: Boolean, val present: Boolean, val seif: Int?)
    private val openings = HashMap<Long, Opening>()
    private val ordersByBaseLine = HashMap<Long, Set<Int>>()

    fun read(candidates: List<SeifLinkRow>): SeifLinkEvidence {
        val first = candidates.firstOrNull() ?: return SeifLinkEvidence(false, null, emptyList())
        val opening = openings.getOrPut(first.lineId) {
            val text = readText(first.lineId)
            Opening(text != null, text?.let(::hasPrintedSeifOpening) == true, text?.let(::printedSeifOpening))
        }
        // A compressed or unavailable comment cannot be checked for a conflicting heading.
        if (!opening.readable) return SeifLinkEvidence(false, null, emptyList())
        val address = commentAddress(first) ?: return SeifLinkEvidence(opening.present, null, emptyList())
        val siman = address.first()
        val printed = opening.seif?.let { seif ->
            uniqueBase(candidates.filter { seifAddressOfHeRef(it.baseHeRef) == (siman to seif) })
        }
        val order = when (address.size) {
            2 -> address[1]
            // The main TOC must identify the middle component as a ס"ק. A third
            // component alone does not prove a Siman/Comment/Paragraph schema.
            3 -> address[1].takeIf { it == first.commentNumber }
            else -> null
        }
        val inline = if (order == null || commentator.isNullOrBlank()) emptyList() else {
            candidates.filter { candidate ->
                candidate.hasSourceAnchor && seifAddressOfHeRef(candidate.baseHeRef)?.first == siman &&
                    order in ordersByBaseLine.getOrPut(candidate.baseLineId) {
                        parseInlineItags(readText(candidate.baseLineId).orEmpty()).mapNotNullTo(HashSet()) { tag ->
                            tag.order?.takeIf { tag.commentator == commentator }
                        }
                    }
            }.distinctBy { it.baseBookId to it.baseLineId }
        }
        return SeifLinkEvidence(opening.present, printed, inline)
    }

    private fun commentAddress(row: SeifLinkRow): List<Int>? {
        val ref = row.commentHeRef ?: return null
        if (commentPrefix.isBlank() || commentPrefix == "," || !ref.startsWith(commentPrefix)) return null
        val segments = ref.substring(commentPrefix.length).split(',').map { it.trim() }
        if (segments.size !in 2..3) return null
        return segments.map { sectionNumber(it)?.takeIf { value -> value > 0 } ?: return null }
    }

    private fun uniqueBase(candidates: List<SeifLinkRow>): SeifLinkRow? =
        candidates.distinctBy { it.baseBookId to it.baseLineId }.singleOrNull()
}

// Match the whole numeral. Unsupported entities or suffixes must never turn a
// longer number into a shorter, apparently authoritative one (י&quot;ב -> י).
private const val SEIF_OPENING_PREFIX = """^\s*\(?\s*(?:סעיף|סעי['׳])\s+"""
private val PRINTED_SEIF_PREFIX = Regex(SEIF_OPENING_PREFIX)
private val PRINTED_SEIF_NUMBER = Regex(SEIF_OPENING_PREFIX + """([א-ת"'׳״]{1,6})(?=$|[\s).,:;\]])""")
private val INLINE_HTML_TAG = Regex("<[^>]*>")
private val BLOCK_HTML_TAG = Regex("</?(?:br|p|div|h[1-6])\\b[^>]*>", RegexOption.IGNORE_CASE)
private val COMMENT_NUMBER_HEADING = Regex("""סעיף קטן\s+([א-ת"'׳״]{1,6})""")

private fun normalizeSeifOpening(text: String): String =
    text.replace(BLOCK_HTML_TAG, " ").replace(INLINE_HTML_TAG, "")
        .replace("&nbsp;", " ").replace("&quot;", "\"").replace("&#34;", "\"").replace("&#39;", "'")

internal fun hasPrintedSeifOpening(text: String): Boolean =
    PRINTED_SEIF_PREFIX.containsMatchIn(normalizeSeifOpening(text))

internal fun printedSeifOpening(text: String): Int? =
    PRINTED_SEIF_NUMBER.find(normalizeSeifOpening(text))?.let { sectionNumber(it.groupValues[1]) }

internal fun sectionNumber(token: String): Int? {
    val number = gematriaValue(token) ?: return null
    // Words such as "זה" and "קטן" are not section numerals.
    return number.takeIf { token.filter { it in 'א'..'ת' } == toGematria(number) }
}

/** Only an explicit main-TOC ס"ק heading can identify the comment in a three-part address. */
internal fun commentNumberOfHeading(text: String?): Int? =
    text?.trim()?.let { COMMENT_NUMBER_HEADING.matchEntire(it) }?.let { sectionNumber(it.groupValues[1]) }
