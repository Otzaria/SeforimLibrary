package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import java.util.concurrent.ConcurrentHashMap

internal const val BASE_TEXT_CORRECTIONS_RESOURCE = "base_text_corrections.tsv"

/**
 * Reviewed corrections to Sefaria's `base_text_titles`, keyed by the book's English title.
 *
 * Applied when the schema is read, so the corrected list is the book's declaration for every
 * consumer: `book_base_text`, `baseProvenance`, link orientation and same-tractate references.
 */
internal class SefariaBaseTextCorrections(
    private val byBookTitle: Map<String, Correction>,
) {
    internal data class Correction(val remove: List<String>, val add: List<String>)

    private val appliedBookTitles: MutableSet<String> = ConcurrentHashMap.newKeySet()

    /** [declared] with the corrections of [bookTitle] applied, or [declared] itself when it has none. */
    fun apply(bookTitle: String, declared: JsonArray?, logger: Logger): JsonArray? {
        val correction = byBookTitle[bookTitle] ?: return declared
        appliedBookTitles += bookTitle
        val entries = declared.orEmpty().toMutableList()
        for (base in correction.remove) {
            if (!entries.removeAll { baseTitleOf(it) == base }) {
                logger.w { "$BASE_TEXT_CORRECTIONS_RESOURCE: $bookTitle no longer declares $base" }
            }
        }
        for (base in correction.add) {
            if (entries.any { baseTitleOf(it) == base }) {
                logger.w { "$BASE_TEXT_CORRECTIONS_RESOURCE: $bookTitle already declares $base" }
            } else {
                entries += JsonPrimitive(base)
            }
        }
        return JsonArray(entries)
    }

    /**
     * A secondary base added for links (e.g. Tosafot for Maharsha) must not change the
     * tractate used to abbreviate references in the text. A replacement (Keritot) wins.
     * Decide before any schema lookup, even when one of several schemas is missing.
     */
    fun referenceBaseTitle(bookTitle: String, corrected: JsonArray?): String? {
        if (corrected.isNullOrEmpty()) return null
        if (corrected.size == 1) return baseTitleOf(corrected.single())
        val additions = byBookTitle[bookTitle]?.add ?: return null
        return corrected.singleOrNull { baseTitleOf(it) !in additions }?.let(::baseTitleOf)
    }

    /** Corrected books that no schema read so far carried: renamed or removed upstream. */
    fun unusedBookTitles(): List<String> = byBookTitle.keys.filterNot { it in appliedBookTitles }.sorted()

    companion object {
        val Empty = SefariaBaseTextCorrections(emptyMap())

        fun load(classLoader: ClassLoader?): SefariaBaseTextCorrections {
            val stream = requireNotNull(classLoader?.getResourceAsStream(BASE_TEXT_CORRECTIONS_RESOURCE)) {
                "$BASE_TEXT_CORRECTIONS_RESOURCE is missing from the importer resources"
            }
            return stream.bufferedReader(Charsets.UTF_8).useLines { parse(it.toList()) }
        }

        /** Strict: the file is reviewed data, so a malformed or contradictory line fails the import. */
        fun parse(lines: List<String>): SefariaBaseTextCorrections {
            val removes = LinkedHashMap<String, MutableList<String>>()
            val adds = LinkedHashMap<String, MutableList<String>>()
            lines.forEachIndexed { index, raw ->
                val line = raw.removePrefix("﻿")
                if (line.isBlank() || line.trimStart().startsWith("#")) return@forEachIndexed
                val where = "$BASE_TEXT_CORRECTIONS_RESOURCE:${index + 1}"
                val columns = line.split('\t')
                require(columns.size == 3 && columns.all { it.isNotBlank() && it == it.trim() }) {
                    "$where: expected three trimmed tab-separated columns"
                }
                val (book, action, base) = columns
                require(book != base) { "$where: $book cannot be its own base" }
                val target = when (action) {
                    "add" -> adds
                    "remove" -> removes
                    else -> throw IllegalArgumentException("$where: unknown action '$action'")
                }
                val bases = target.getOrPut(book) { ArrayList() }
                require(base !in bases) { "$where: duplicate $action of $base for $book" }
                bases += base
            }
            val corrections = (removes.keys + adds.keys).associateWith { book ->
                val remove = removes[book].orEmpty()
                val add = adds[book].orEmpty()
                require(remove.none { it in add }) { "$BASE_TEXT_CORRECTIONS_RESOURCE: $book adds and removes the same base" }
                Correction(remove, add)
            }
            return SefariaBaseTextCorrections(corrections)
        }

        private fun baseTitleOf(element: JsonElement): String? = when (element) {
            is JsonPrimitive -> element.contentOrNull
            is JsonObject -> (element["en"] as? JsonPrimitive)?.contentOrNull
            else -> null
        }
    }
}
