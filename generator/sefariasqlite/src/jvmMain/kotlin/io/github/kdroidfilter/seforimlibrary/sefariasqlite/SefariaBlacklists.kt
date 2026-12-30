package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger

/** The entries of a list resource: BOM, blank lines and `#` comments dropped, escaped quotes restored. */
internal fun loadBlacklistEntries(
    classLoader: ClassLoader?,
    resourceName: String,
    logger: Logger
): List<String> = try {
    val stream = sequenceOf(resourceName, "/$resourceName")
        .mapNotNull { name -> classLoader?.getResourceAsStream(name) }
        .firstOrNull()
        ?: return emptyList()

    stream.bufferedReader(Charsets.UTF_8).useLines { lines ->
        lines
            .map { raw -> raw.removePrefix("\uFEFF") }
            .map { raw -> raw.trim() }
            .filter { it.isNotEmpty() && !it.startsWith("#") }
            .map { unescapeBlacklistLine(it) }
            .toList()
    }
} catch (e: Exception) {
    logger.w(e) { "Unable to read $resourceName, continuing without it" }
    emptyList()
}

private fun unescapeBlacklistLine(value: String): String {
    return value
        .replace("\\\"", "\"")
        .replace("\\'", "'")
}

