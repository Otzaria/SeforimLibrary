package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger

/**
 * Hebrew names and daf addresses of Sefaria alt-structure nodes that are wrong
 * upstream, fixed by the node's range rather than by its (wrong) name, so the
 * fix stays right if Sefaria corrects the data and stays put if it does not.
 *
 * Every fix carries the evidence from the book's own text. A fix whose node is
 * no longer found is reported: the structure changed and the fix needs review.
 * The names reach the commentaries too — `inheritChaptersAltToc` copies a
 * base's Chapters names into books that inherit them.
 */
internal object SefariaAltNodeNameFixes {

    data class Fix(
        val bookTitle: String,
        val structureKey: String,
        val wholeRef: String,
        val heTitle: String? = null,
        val evidence: String,
        // The address before the node's first ref, as Sefaria's `offset` (302a = 602 - 1).
        val offset: Int? = null,
    )

    // Rif Megillah follows the Mishnah order (בני העיר, then הקורא עומד), not
    // the Bavli's; Sefaria named its chapters 3 and 4 in the Bavli order.
    internal val FIXES = listOf(
        Fix(
            bookTitle = "Rif Megillah",
            structureKey = "Chapters",
            wholeRef = "Rif Megillah 7a:4-11b:5",
            heTitle = "בני העיר",
            evidence = "7a:4 opens 'בני העיר שמכרו רחובה של עיר'; 11b:5 ends 'סליקו להו בני העיר'",
        ),
        Fix(
            bookTitle = "Rif Megillah",
            structureKey = "Chapters",
            wholeRef = "Rif Megillah 11b:6-16b:9",
            heTitle = "הקורא עומד",
            evidence = "11b:6 opens 'הקורא את המגילה עומד ויושב' (Bavli 21a)",
        ),
        // Otzaria/otzaria-library#1589: the Daf structure puts סימנים ו-ח of the third
        // volume's addenda on 301a, so 302 is missing. The export's own Vilna page markers
        // place them: 6:1 opens 301b, 8:1 opens 302a and 8:21 opens 302b (the node's second
        // ref starts at 8:61 = 8:21).
        Fix(
            bookTitle = "Zohar",
            structureKey = "Daf",
            wholeRef = "Zohar, Addenda, Volume III 6:28-32",
            offset = 601,
            evidence = "Vilna Pages marker 301b on Addenda, Volume III 6:1",
        ),
        Fix(
            bookTitle = "Zohar",
            structureKey = "Daf",
            wholeRef = "Zohar, Addenda, Volume III 7:33-40",
            offset = 601,
            evidence = "no marker in סימן ז; 301b from 6:1, 302a from 8:1",
        ),
        Fix(
            bookTitle = "Zohar",
            structureKey = "Daf",
            wholeRef = "Zohar, Addenda, Volume III 8:41-74",
            offset = 602,
            evidence = "Vilna Pages markers 302a on 8:1 and 302b on 8:21",
        ),
    )

    private val FIXES_BY_BOOK = FIXES.groupBy { it.bookTitle }

    fun apply(
        bookTitle: String,
        structures: List<AltStructurePayload>,
        logger: Logger? = null,
        fixes: List<Fix> = FIXES_BY_BOOK[bookTitle].orEmpty(),
    ): List<AltStructurePayload> {
        if (fixes.isEmpty()) return structures
        val applied = HashSet<Fix>()
        val fixed = structures.map { structure ->
            val forStructure = fixes.filter { it.structureKey == structure.key }
            if (forStructure.isEmpty()) structure
            else structure.copy(nodes = structure.nodes.map { fixNode(it, forStructure, applied, logger, bookTitle) })
        }
        for (fix in fixes - applied) {
            logger?.w {
                "Alt-structure name fix not applied: no '${fix.structureKey}' node " +
                    "'${fix.wholeRef}' in $bookTitle — the structure changed, review the fix"
            }
        }
        return fixed
    }

    private fun fixNode(
        node: AltNodePayload,
        fixes: List<Fix>,
        applied: MutableSet<Fix>,
        logger: Logger?,
        bookTitle: String,
    ): AltNodePayload {
        val children = node.children.map { fixNode(it, fixes, applied, logger, bookTitle) }
        val fix = fixes.firstOrNull { it.wholeRef == node.wholeRef }
        if (fix == null) return if (children == node.children) node else node.copy(children = children)
        applied += fix
        val heTitle = fix.heTitle ?: node.heTitle
        val offset = fix.offset ?: node.offset
        if (node.heTitle == heTitle && node.offset == offset) {
            logger?.i { "Alt-structure fix for $bookTitle '${fix.wholeRef}' already upstream — can be removed" }
        } else {
            logger?.i {
                "Alt-structure fix: $bookTitle '${fix.wholeRef}' '${node.heTitle}' → '$heTitle', " +
                    "offset ${node.offset} → $offset"
            }
        }
        return node.copy(heTitle = heTitle, offset = offset, children = children)
    }
}
