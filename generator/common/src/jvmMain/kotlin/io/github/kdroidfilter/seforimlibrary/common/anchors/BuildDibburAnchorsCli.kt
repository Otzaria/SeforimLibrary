package io.github.kdroidfilter.seforimlibrary.common.anchors

import co.touchlab.kermit.Logger
import co.touchlab.kermit.Severity
import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager

/**
 * Fills base-side `link_anchor` rows from commentary dibburim (see [buildDibburMatchedAnchors]) and
 * from quotations that set the marker (see [buildQuotedMarkerAnchors]) — `:generator-common:buildDibburAnchors`.
 *
 * Required system property: `dbPath`.
 */
fun main() {
    Logger.setMinSeverity(Severity.Info)
    val logger = Logger.withTag("BuildDibburAnchorsCli")

    val dbPath = System.getProperty("dbPath") ?: error("-PdbPath= missing")
    val path = Paths.get(dbPath)
    require(Files.isRegularFile(path)) { "Database file not found: $dbPath" }

    DriverManager.getConnection("jdbc:sqlite:${path.toAbsolutePath()}").use { conn ->
        buildDibburMatchedAnchors(conn, logger)
        buildQuotedMarkerAnchors(conn, logger)
    }
}
