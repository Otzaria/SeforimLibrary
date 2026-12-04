package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity

/**
 * Standalone entrypoint that downloads the latest (or the pinned) SeforimAcronymizer .db,
 * verified by sha256, to build/acronymizer/acronymizer.db. Prints the path.
 */
fun main() {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("DownloadAcronymizer")
    val path = AcronymizerFetcher.ensureLocalDb(logger)
    logger.i { "Acronymizer DB ready at: ${path.toAbsolutePath()}" }
    println(path.toAbsolutePath().toString())
}
