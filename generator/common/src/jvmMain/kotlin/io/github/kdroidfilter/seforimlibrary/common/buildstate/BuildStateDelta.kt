package io.github.kdroidfilter.seforimlibrary.common.buildstate

import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest

/**
 * The build_state file a snapshot was read from, pinned by size and sha256, so a
 * later write can apply only what changed on top of a byte-identical copy of it.
 */
class BuildStateBase internal constructor(
    val path: Path,
    val size: Long,
    internal val sha256: ByteArray,
    /** MAX(id) of the line/toc/alt-toc/link tables when they were left on disk, else null. */
    val unloadedMaxIds: Map<IdTable, Long>?,
) {
    val compositeLoaded: Boolean get() = unloadedMaxIds == null

    internal fun matches(file: Path): Boolean = Files.size(file) == size && sha256Of(file).contentEquals(sha256)

    internal companion object {
        fun sha256Of(file: Path): ByteArray {
            val digest = MessageDigest.getInstance("SHA-256")
            val buffer = ByteArray(1 shl 20)
            Files.newInputStream(file).use { input ->
                while (true) {
                    val n = input.read(buffer)
                    if (n < 0) break
                    digest.update(buffer, 0, n)
                }
            }
            return digest.digest()
        }
    }
}

/**
 * One id family's change since load: [full] replaces the whole table, otherwise
 * each key of [touched] is deleted and re-inserted with its current id (null = gone).
 */
class FamilyDelta<K>(val full: Map<K, Long>?, val touched: Map<K, Long?>) {
    val isEmpty: Boolean get() = full == null && touched.isEmpty()

    companion object {
        fun <K> none(): FamilyDelta<K> = FamilyDelta(null, emptyMap())
    }
}

/** What [BuildStateWriter.writeDelta] writes over a [BuildStateBase]; meta and counters are always whole. */
class BuildStateDelta(
    val schemaVersion: Int,
    val meta: Map<String, String>,
    val counters: Map<IdTable, Long>,
    val lookups: Map<IdTable, FamilyDelta<String>>,
    val books: FamilyDelta<BookKey>,
    val lines: FamilyDelta<LineKey>,
    val tocEntries: FamilyDelta<TocEntryKey>,
    val altTocStructures: FamilyDelta<AltTocStructureKey>,
    val altTocEntries: FamilyDelta<AltTocEntryKey>,
    val links: FamilyDelta<LinkKey>,
    /** null = unchanged since load. */
    val bookAliases: List<BookAlias>?,
    /** null = unchanged since load. */
    val sourceHashes: Map<BookKey, BookSourceHash>?,
    /** Row counts for the log line; null for a family left on disk. */
    val bookCount: Int,
    val lineCount: Int?,
    val tocEntryCount: Int?,
    val linkCount: Int?,
)
