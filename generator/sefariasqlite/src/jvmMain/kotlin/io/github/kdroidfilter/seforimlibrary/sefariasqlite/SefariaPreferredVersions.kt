package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.nio.file.Path
import kotlin.io.path.exists

/** קובץ הגרסה המוצהר חסר בייצוא — נפילה רועשת, בלי נסיגה שקטה ל-merged.json. */
internal class MissingPreferredVersionException(message: String) : IllegalStateException(message)

/** כתובת של מהדורה אחרת שאין לה שורה בטקסט המוצהר — נפילה רועשת, בלי נשירה שקטה. */
internal class PreferredVersionRefGapException(message: String) : IllegalStateException(message)

/**
 * מיפוי מוצהר: כותרת ספר → קובצי הגרסאות שמהם הוא מיובא במקום merged.json, לפי הסדר.
 * הקובץ הראשון הוא הנוסח הראשי (ברירת המחדל); הבאים אחריו ממלאים רק כתובות שחסרות בו.
 * Format rules: see preferred_versions.txt.
 */
internal data class SefariaPreferredVersions(
    val fileNamesByTitleKey: Map<String, List<String>>
) {
    fun isEmpty(): Boolean = fileNamesByTitleKey.isEmpty()

    /** מחזיר את קובצי הגרסאות המוצהרים לצד merged.json, לפי הסדר; ריק כשלספר אין מיפוי. */
    fun resolve(mergedPath: Path, enTitle: String?, heTitle: String?): List<Path> {
        if (fileNamesByTitleKey.isEmpty()) return emptyList()
        val fileNames = listOfNotNull(heTitle, enTitle)
            .mapNotNull { normalizeTitleKey(it) }
            .firstNotNullOfOrNull { fileNamesByTitleKey[it] }
            ?: return emptyList()
        return fileNames.map { fileName ->
            val path = mergedPath.resolveSibling(fileName)
            if (!path.exists()) {
                throw MissingPreferredVersionException(
                    "preferred_versions.txt: declared version file not found: $path"
                )
            }
            path
        }
    }

    companion object {
        val Empty = SefariaPreferredVersions(fileNamesByTitleKey = emptyMap())
    }
}

internal const val PREFERRED_VERSIONS_RESOURCE = "preferred_versions.txt"

internal fun loadPreferredVersions(classLoader: ClassLoader?, logger: Logger): SefariaPreferredVersions =
    parsePreferredVersions(loadBlacklistEntries(classLoader, PREFERRED_VERSIONS_RESOURCE, logger), logger)

internal fun parsePreferredVersions(entries: List<String>, logger: Logger): SefariaPreferredVersions {
    val fileNamesByTitleKey = LinkedHashMap<String, List<String>>()
    entries.forEach { entry ->
        val parts = entry.split('|')
        if (parts.size < 2) {
            logger.w { "preferred_versions.txt: malformed entry skipped: $entry" }
            return@forEach
        }
        val titleKey = normalizeTitleKey(parts.first())
        val fileNames = parts.drop(1).map { it.trim() }
        if (titleKey == null || fileNames.any { it.isEmpty() } || fileNames.toSet().size != fileNames.size) {
            logger.w { "preferred_versions.txt: malformed entry skipped: $entry" }
            return@forEach
        }
        fileNamesByTitleKey[titleKey] = fileNames
    }
    return SefariaPreferredVersions(fileNamesByTitleKey = fileNamesByTitleKey)
}

/**
 * ממזג את טקסט המהדורה [fill] לתוך [primary] כמו merged.json של ספריא: בכל כתובת
 * נשאר הטקסט של [primary], ו-[fill] נכנס רק במקום שב-[primary] אין בו טקסט.
 * מערכים מתמזגים לפי אינדקס, ואובייקטים (צמתי סכמה) לפי מפתח.
 */
internal fun mergeVersionTexts(primary: JsonElement?, fill: JsonElement?): JsonElement? {
    if (primary == null || isEmptyVersionText(primary)) return fill ?: primary
    if (fill == null || isEmptyVersionText(fill)) return primary
    return when {
        primary is JsonArray && fill is JsonArray -> JsonArray(
            (0 until maxOf(primary.size, fill.size)).map { i ->
                mergeVersionTexts(primary.getOrNull(i), fill.getOrNull(i)) ?: JsonPrimitive("")
            }
        )
        primary is JsonObject && fill is JsonObject -> JsonObject(
            LinkedHashMap<String, JsonElement>().apply {
                (primary.keys + fill.keys).forEach { key ->
                    mergeVersionTexts(primary[key], fill[key])?.let { put(key, it) }
                }
            }
        )
        // שני הצדדים עם טקסט — הראשי גובר, גם כשהמבנה שונה.
        else -> primary
    }
}

private fun isEmptyVersionText(element: JsonElement): Boolean = when (element) {
    is JsonNull -> true
    is JsonPrimitive -> element.isString && element.content.isBlank()
    is JsonArray -> element.all(::isEmptyVersionText)
    is JsonObject -> element.values.all(::isEmptyVersionText)
}
