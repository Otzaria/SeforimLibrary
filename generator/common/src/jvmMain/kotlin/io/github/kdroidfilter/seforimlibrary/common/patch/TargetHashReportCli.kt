package io.github.kdroidfilter.seforimlibrary.common.patch

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import java.nio.file.Files
import java.nio.file.Paths

/**
 * Writes the [TargetHashReport] of a patch fan's target DB, once, for every anchor's
 * PatchPipelineCli to read through `-DtargetReport`.
 *
 *   java … TargetHashReportCliKt -DnewDb=build/seforim.db -Dout=target-report.json
 */
fun main(args: Array<String>) {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("TargetHashReportCli")
    val new = args.getOrNull(0) ?: System.getProperty("newDb") ?: error("new db missing")
    val out = args.getOrNull(1) ?: System.getProperty("out") ?: error("out missing")
    val newPath = Paths.get(new)
    require(Files.isRegularFile(newPath)) { "new not found at $new" }
    val schemaVersion = resolveSchemaVersion(newPath, "toSchemaVersion")
    val started = System.nanoTime()
    val report = TargetHashReport.compute(newPath, schemaVersion)
    report.write(Paths.get(out))
    logger.i {
        "Target report written to $out: schema $schemaVersion, ${report.fileSize} bytes, " +
            "sha256 ${report.fileSha256}, logical ${report.report.wholeHash} " +
            "(${(System.nanoTime() - started) / 1_000_000} ms)"
    }
}
