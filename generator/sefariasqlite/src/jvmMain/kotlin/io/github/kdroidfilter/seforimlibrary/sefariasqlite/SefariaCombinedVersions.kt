package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger

internal const val COMBINED_VERSIONS_RESOURCE = "combined_versions.txt"

/** שורה פגומה או חלק שהוכרז פעמיים ב-combined_versions.txt. */
internal class MalformedCombinedVersionsException(message: String) : IllegalArgumentException(message)

/** מהדורה אחת שספריא מפצלת לכמה קבצים. */
internal data class CombinedVersion(
    val bookKey: String,
    val versionTitle: String,
    val heVersionTitle: String,
    val partTitles: List<String>,
)

/** Editions that several version files make up together. Format rules: see combined_versions.txt. */
internal class SefariaCombinedVersions(val entries: List<CombinedVersion>) {
    private val byPart: Map<Pair<String, String>, CombinedVersion> = buildMap {
        this@SefariaCombinedVersions.entries.forEach { entry ->
            entry.partTitles.forEach { part ->
                if (put(entry.bookKey to part, entry) != null) {
                    throw MalformedCombinedVersionsException(
                        "$COMBINED_VERSIONS_RESOURCE: part declared twice: ${entry.bookKey} / $part"
                    )
                }
            }
        }
    }

    /** The combined edition [versionTitle] of the book is a part of, or null. */
    fun find(bookHeTitle: String, bookEnTitle: String, versionTitle: String): CombinedVersion? =
        listOfNotNull(normalizeTitleKey(bookHeTitle), normalizeTitleKey(bookEnTitle))
            .firstNotNullOfOrNull { byPart[it to versionTitle.trim()] }

    companion object {
        val Empty = SefariaCombinedVersions(emptyList())
    }
}

internal fun loadCombinedVersions(classLoader: ClassLoader?, logger: Logger): SefariaCombinedVersions =
    parseCombinedVersions(loadBlacklistEntries(classLoader, COMBINED_VERSIONS_RESOURCE, logger))

internal fun parseCombinedVersions(entries: List<String>): SefariaCombinedVersions =
    SefariaCombinedVersions(
        entries.map { entry ->
            val fields = entry.split('|').map { it.trim() }
            val bookKey = normalizeTitleKey(fields.first())
            // שם הספר, שם המהדורה, השם העברי ולפחות שני חלקים.
            if (fields.size < 5 || bookKey == null || fields.any { it.isEmpty() }) {
                throw MalformedCombinedVersionsException("$COMBINED_VERSIONS_RESOURCE: malformed entry: $entry")
            }
            CombinedVersion(bookKey, fields[1], fields[2], fields.drop(3))
        }
    )
