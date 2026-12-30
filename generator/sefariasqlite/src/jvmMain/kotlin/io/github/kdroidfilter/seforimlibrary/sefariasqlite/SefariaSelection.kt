package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import co.touchlab.kermit.Logger
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import kotlin.io.path.absolute
import kotlin.io.path.invariantSeparatorsPathString
import kotlin.io.path.isRegularFile
import kotlin.io.path.name
import kotlin.io.path.readText

/** The decisions do not match the export, or could not be made. Never swallowed: a guess would add or drop books. */
class SefariaSelectionException(message: String) : IllegalStateException(message)

/**
 * Which books and editions of one export enter the library. scripts/sefaria_selection.py decides
 * (docs/SEFARIA_SELECTION.md); this class only enforces: every book and edition the importer
 * meets must have a decision made for exactly that title, or the import stops.
 */
class SefariaSelection private constructor(
    private val dbRoot: Path?,
    private val books: Map<String, BookDecision>,
    internal val blockers: List<String>,
) {
    @Serializable
    internal data class Decisions(
        val format: Int,
        @SerialName("lists_sha256") val listsSha256: Map<String, String>,
        val blockers: List<String>,
        val alerts: List<String>,
        val skipped: List<List<String>>,
        val books: List<BookDecision>,
    )

    @Serializable
    internal data class BookDecision(
        val path: String,
        val en: String,
        val he: String,
        val decision: String,
        val rule: String,
        /** Files to merge instead of merged.json, which holds text of editions that are not allowed. */
        @SerialName("text_from") val textFrom: List<String>? = null,
        val editions: List<EditionDecision>,
    )

    @Serializable
    internal data class EditionDecision(val title: String, val decision: String)

    internal val allowedPaths: Set<String> = books.values.filter { it.decision == ALLOW }.mapTo(HashSet()) { it.path }

    internal fun key(mergedPath: Path): String =
        requireNotNull(dbRoot).relativize(mergedPath.absolute()).invariantSeparatorsPathString

    private fun decision(mergedPath: Path): BookDecision =
        books[key(mergedPath)] ?: throw SefariaSelectionException("No selection decision for $mergedPath")

    internal fun allowsBook(mergedPath: Path, enTitle: String, heTitle: String): Boolean {
        if (dbRoot == null) return true
        val decision = decision(mergedPath)
        if (decision.en != enTitle || decision.he != heTitle) {
            throw SefariaSelectionException(
                "$mergedPath was decided as «${decision.he}» (${decision.en}) but is read as «$heTitle» ($enTitle)"
            )
        }
        return decision.decision == ALLOW
    }

    /** Why the book stays out, for the log. */
    internal fun rule(mergedPath: Path): String = decision(mergedPath).rule

    internal fun allowsEdition(bookDir: String?, versionTitle: String): Boolean {
        if (dbRoot == null) return true
        val book = decision(Path.of(requireNotNull(bookDir) { "No directory for edition $versionTitle" }, MERGED))
        val editions = book.editions.filter { it.title == versionTitle }
        if (editions.isEmpty()) {
            throw SefariaSelectionException("No selection decision for the edition «$versionTitle» of «${book.he}»")
        }
        return editions.all { it.decision == ALLOW }
    }

    /** The version files that make up the book's text, or null when merged.json does. */
    internal fun textFrom(mergedPath: Path): List<Path>? =
        if (dbRoot == null) null else books[key(mergedPath)]?.textFrom?.map(mergedPath::resolveSibling)

    /** [found]: every book the importer could read. A book decided on but not found means the two disagree. */
    internal fun requireAllFound(found: Collection<Path>) {
        if (dbRoot == null) return
        val missing = allowedPaths - found.mapTo(HashSet(), ::key)
        if (missing.isNotEmpty()) {
            throw SefariaSelectionException("${missing.size} approved book(s) cannot be read: ${missing.take(10)}")
        }
    }

    companion object {
        private const val FORMAT = 1
        private const val ALLOW = "allow"
        private const val MERGED = "merged.json"
        private val json = Json { ignoreUnknownKeys = true }

        /** No lists at all, for imports of small fixtures. */
        val AllowAll = SefariaSelection(dbRoot = null, books = emptyMap(), blockers = emptyList())

        internal fun parse(exportRoot: Path, decisions: String, preferredSha256: String? = null): SefariaSelection {
            val parsed = json.decodeFromString<Decisions>(decisions)
            if (parsed.format != FORMAT) throw SefariaSelectionException("Unknown selection format ${parsed.format}")
            if (preferredSha256 != null && parsed.listsSha256[PREFERRED_VERSIONS_RESOURCE] != preferredSha256) {
                throw SefariaSelectionException("The selection used another $PREFERRED_VERSIONS_RESOURCE than this importer")
            }
            if (parsed.books.none { it.decision == ALLOW }) throw SefariaSelectionException("The selection approves no book")
            return SefariaSelection(
                findDatabaseExportRoot(exportRoot).absolute(), parsed.books.associateBy { it.path }, parsed.blockers,
            )
        }

        /**
         * Runs the script named by -DsefariaSelectionScript. Its lists are the script's own checkout,
         * which in the weekly build is the workflow's commit and not `source_commit`: an approval
         * made after the source was pinned still counts.
         *
         * @param otzariaBooks file names of the Otzaria library appended next; a new Sefaria book must
         *   not hide one of them.
         * @param otzariaRepository a clone of otzaria-library, instead of [authorChanges] and [otzariaBooks].
         * @param tolerateBlockers for the links refresh, which only needs to know what is a Sefaria book.
         */
        internal fun decide(
            exportRoot: Path,
            logger: Logger,
            authorChanges: List<String>? = null,
            otzariaBooks: List<String>? = null,
            otzariaRepository: Path? = null,
            tolerateBlockers: Boolean = false,
        ): SefariaSelection {
            val script = System.getProperty("sefariaSelectionScript")?.let(Path::of)
                ?: throw SefariaSelectionException("-DsefariaSelectionScript is not set")
            val work = Files.createTempDirectory("sefaria-selection")
            try {
                // The reader applies the preferred_versions.txt it was compiled with, so the decision must too.
                val preferred = SefariaSelection::class.java.classLoader.getResourceAsStream(PREFERRED_VERSIONS_RESOURCE)
                    ?.use { it.readBytes() }
                    ?: throw SefariaSelectionException("$PREFERRED_VERSIONS_RESOURCE is missing")
                val preferredFile = Files.write(work.resolve(PREFERRED_VERSIONS_RESOURCE), preferred)
                val out = System.getProperty("sefariaSelectionOut")?.let(Path::of) ?: work.resolve("selection.json")
                out.absolute().parent?.let(Files::createDirectories)
                val command = mutableListOf(
                    "python3", script.toString(), "decide", "--export", exportRoot.toString(),
                    "--preferred-versions", preferredFile.toString(), "--out", out.toString(), "--report-only",
                )
                authorChanges?.let {
                    command += listOf("--author-changes", Files.write(work.resolve("author_changes.csv"), it).toString())
                }
                otzariaBooks?.let {
                    command += listOf("--otzaria-books", Files.write(work.resolve("otzaria.txt"), it).toString())
                }
                otzariaRepository?.let { command += listOf("--otzaria-library", it.toString()) }
                val process = ProcessBuilder(command).redirectErrorStream(true)
                    .apply { environment()["PYTHONIOENCODING"] = "utf-8" }.start()
                process.outputStream.close()
                process.inputStream.bufferedReader().forEachLine(::println)
                val code = process.waitFor()
                if (code != 0) throw SefariaSelectionException("$script failed with exit code $code; see its output above")

                val selection = parse(exportRoot, out.readText(), sha256(preferred))
                if (selection.blockers.isNotEmpty() && !tolerateBlockers) {
                    throw SefariaSelectionException(
                        "Sefaria selection needs a decision before the library can be built:\n" +
                            selection.blockers.joinToString("\n")
                    )
                }
                logger.i { "Sefaria selection: ${selection.allowedPaths.size} of ${selection.books.size} books approved" }
                return selection
            } finally {
                work.toFile().deleteRecursively()
            }
        }

        internal fun bookFiles(root: Path): List<String> = Files.walk(root).use { paths ->
            paths.filter { it.name.endsWith(".txt") && it.isRegularFile() }.map { it.name }.sorted().toList()
        }

        private fun sha256(bytes: ByteArray): String =
            MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }
    }
}
