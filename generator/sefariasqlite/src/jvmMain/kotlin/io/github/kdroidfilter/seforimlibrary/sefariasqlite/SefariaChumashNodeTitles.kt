package io.github.kdroidfilter.seforimlibrary.sefariasqlite

/**
 * Top-level Sefaria schema nodes of a book on the Torah that name the five
 * books inconsistently — some as "ספר X", some as plain "X" — e.g. Divrei
 * David on Rashi ships בראשית, ספר שמות, ספר ויקרא, במדבר, ספר דברים.
 *
 * When one book mixes both forms, its TOC headings use the plain form, which
 * is the form the same book already uses for the others and the form almost
 * every other book in the library uses. A book that names all of them
 * "ספר X" is left as Sefaria ships it. Only the heading changes; the
 * references (heRef) keep Sefaria's node names.
 */
internal object SefariaChumashNodeTitles {

    private val CHUMASH = setOf("בראשית", "שמות", "ויקרא", "במדבר", "דברים")
    private const val SEFER = "ספר "

    /** Old top-level heading → heading to show, for the given top-level node titles. */
    fun renames(topLevelHeTitles: List<String>): Map<String, String> {
        val titles = topLevelHeTitles.map { it.trim() }
        val hasPlain = titles.any { it in CHUMASH }
        val prefixed = titles.filter { it.startsWith(SEFER) && it.removePrefix(SEFER) in CHUMASH }
        if (!hasPlain || prefixed.isEmpty()) return emptyMap()
        return prefixed.associateWith { it.removePrefix(SEFER) }
    }
}
