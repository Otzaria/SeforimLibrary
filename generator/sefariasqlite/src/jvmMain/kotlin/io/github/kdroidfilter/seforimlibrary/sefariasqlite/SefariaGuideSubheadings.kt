package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import java.util.Collections
import java.util.IdentityHashMap
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText

/** Makbili's editorial labels stay on the addressed segment, including in the edition overlay. */
internal class SefariaGuideSubheadings private constructor(private val editionSegments: Set<JsonPrimitive>? = null) {
    data class Marked(val subheading: String?, val text: String)

    fun format(leaf: JsonPrimitive?, line: String): Marked? {
        if (editionSegments != null && leaf !in editionSegments) return null
        if ("mediumGrey" !in line && "<sup>" !in line) return null
        val first = LEADING.find(line)
        val title = first?.takeIf { it.range.last + 1 < line.length }?.groupValues?.get(1)?.trim()
        val bold = SUBHEADING.replace(line, "<b>$1</b>")
        val text = NUMBER.replace(bold) { number ->
            val before = bold.getOrNull(number.range.first - 1)
            val after = bold.getOrNull(number.range.last + 1)
            val followsBreak = bold.startsWith("<br>", number.range.first - 4)
            val precedesBreak = bold.startsWith("<br>", number.range.last + 1)
            buildString {
                if (before != null && !before.isWhitespace() && !followsBreak) append(' ')
                append('(').append(number.groupValues[1]).append(')')
                if (after != null && !after.isWhitespace() && !precedesBreak) append(' ')
            }
        }
        return if (text == line) null else Marked(title, text)
    }

    companion object {
        const val BOOK_TITLE = "Guide for the Perplexed"
        const val EDITION = "Makbili Edition, Mif'al Mishneh Torah, 2024"
        private const val SPAN = """<span class="mediumGrey">([^<>]+)</span>"""
        private val SUBHEADING = Regex(SPAN)
        private val LEADING = Regex("""^(?:<b>[^<>]+</b>\s*<br>\s*)?$SPAN\s*<br>\s*""")
        private val NUMBER = Regex("""<sup>([0-9]+)</sup>""")
        private val makbili = SefariaGuideSubheadings()

        fun forEdition(bookTitle: String, versionTitle: String?) =
            makbili.takeIf { bookTitle == BOOK_TITLE && versionTitle == EDITION }

        fun forMain(header: SefariaBookPayloadReader.BookHeader, json: Json, logger: Logger): SefariaGuideSubheadings? {
            if (header.enTitle != BOOK_TITLE) return null
            val version = header.textJson["versionTitle"]?.stringOrNull()
            if (version == EDITION || header.singleVersionTitle == EDITION) return makbili
            if (header.preferredPath != null || header.versionsMeta.none { it.title == EDITION }) return null

            // merged.json also contains Ibn Tibon's introduction and can fill gaps from any
            // edition. Match the raw text at the same address. Identical text (or the same
            // superscript used as a footnote) at some other address proves nothing here.
            val file = header.textPath.resolveSibling("$EDITION.json")
            if (!file.isRegularFile()) return null
            val source = runCatching { json.parseToJsonElement(file.readText()).jsonObject }.getOrElse {
                logger.w(it) { "Cannot check the Guide's editorial marks against $file" }
                return null
            }
            if (source["versionTitle"]?.stringOrNull() != EDITION) return null
            // Keep only nodes of the already-loaded main tree. JsonPrimitive uses value
            // equality; identity distinguishes two occurrences of identical text.
            val segments = Collections.newSetFromMap(IdentityHashMap<JsonPrimitive, Boolean>())
            fun collect(main: JsonElement, edition: JsonElement?) {
                when (main) {
                    is JsonObject -> if (edition is JsonObject) {
                        main.forEach { (key, child) -> collect(child, edition[key]) }
                    }
                    is JsonArray -> if (edition is JsonArray) {
                        main.forEachIndexed { i, child -> collect(child, edition.getOrNull(i)) }
                    }
                    is JsonPrimitive -> if (main.isString && main == edition) segments.add(main)
                }
            }
            collect(header.textElement, source["text"])
            return SefariaGuideSubheadings(segments)
        }
    }
}
