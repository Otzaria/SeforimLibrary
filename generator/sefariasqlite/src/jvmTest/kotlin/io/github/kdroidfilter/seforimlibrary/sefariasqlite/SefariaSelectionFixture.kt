package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.name
import kotlin.io.path.readText

private fun quoted(value: String) = JsonPrimitive(value).toString()

/** The decisions file scripts/sefaria_selection.py writes, around [books]. */
internal fun decisions(vararg books: String, blockers: List<String> = emptyList(), format: Int = 1): String =
    """{"format":$format,"lists_sha256":{},"blockers":[${blockers.joinToString(transform = ::quoted)}],
       "alerts":[],"skipped":[],"books":[${books.joinToString()}]}"""

internal fun bookDecision(
    path: String,
    en: String,
    he: String,
    decision: String = "allow",
    editions: Map<String, String> = emptyMap(),
    textFrom: List<String>? = null,
): String = """{"path":${quoted(path)},"en":${quoted(en)},"he":${quoted(he)},"decision":"$decision","rule":"כלל",
    "text_from":${textFrom?.joinToString(prefix = "[", postfix = "]", transform = ::quoted)},
    "editions":[${editions.entries.joinToString { (title, d) -> """{"title":${quoted(title)},"decision":"$d"}""" }}]}"""

/** Every book approved, and of its editions those [allows] accepts. */
internal fun selectionOf(
    exportRoot: Path,
    payloads: List<BookPayload>,
    allows: (BookPayload, String) -> Boolean,
): SefariaSelection = SefariaSelection.parse(
    exportRoot,
    decisions(
        *payloads.map { payload ->
            val dir = Path.of(requireNotNull(payload.sourceDirPath))
            val fromFiles = Files.list(dir).use { files -> files.filter { it.name != "merged.json" }.toList() }
                .mapNotNull { file ->
                    val doc = runCatching { Json.parseToJsonElement(file.readText()).jsonObject }.getOrNull()
                    (doc?.get("versionTitle") as? JsonPrimitive)?.content
                }
            val titles = (fromFiles + payload.versionsMeta.map { it.title }).distinct()
            bookDecision(
                exportRoot.relativize(dir.resolve("merged.json")).toString(), payload.enTitle, payload.heTitle,
                editions = titles.associateWith { if (allows(payload, it)) "allow" else "reject" },
            )
        }.toTypedArray(),
    ),
)

internal fun selectionScript(root: Path): Path = root.resolve("selection/scripts/sefaria_selection.py")

internal fun selectionList(root: Path, name: String): Path =
    root.resolve("selection/generator/sefariasqlite/src/jvmMain/resources").resolve(name)

/** The repository's own script beside small lists that approve [titles]. */
internal fun approveBooks(root: Path, vararg titles: String) {
    val script = generateSequence(Path.of("").toAbsolutePath()) { it.parent }
        .map { it.resolve("scripts/sefaria_selection.py") }.first(Files::isRegularFile)
    Files.createDirectories(selectionScript(root).parent)
    Files.write(selectionScript(root), Files.readAllBytes(script))
    val lists = mapOf(
        "books_whitelist.txt" to titles.joinToString("\n"),
        "books_blacklist.txt" to "ספר חסום",
        "authors_blacklist.txt" to "מחבר חסום",
        "black_versions.txt" to "Blocked Edition",
        "preferred_versions.txt" to "ספר מוצהר | Declared.json",
        "sefaria_registry.tsv" to "B\tRegistered\tספר רשום\t2026-12-01\nTOTAL\t1\t0",
    ) + listOf("authors_whitelist.txt", "groups_whitelist.txt", "groups_blacklist.txt", "white_versions.txt")
        .associateWith { "# ריק" }
    Files.createDirectories(selectionList(root, "x").parent)
    lists.forEach { (name, text) -> Files.writeString(selectionList(root, name), text) }
}
