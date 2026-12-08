package io.github.kdroidfilter.seforimlibrary.common.anchors

import io.github.kdroidfilter.seforimlibrary.core.models.SuppressionReason
import java.sql.Connection

/** A verified point in the base paragraph resolves the export's section-only base reference. */
internal fun exposeMatchedBasePoints(conn: Connection, linkIds: List<Long>) {
    // Keep the reverse direction and all independent suppression reasons. A ranged base
    // can still represent several paragraphs even when the quotation occurs in one of them.
    for (ids in linkIds.chunked(500)) {
        val placeholders = ids.joinToString(",") { "?" }
        conn.prepareStatement(
            """
            DELETE FROM link_suppressed_side
            WHERE side = 0 AND reasonMask = ${SuppressionReason.ANCHOR_NOT_SEGMENT}
              AND linkId IN ($placeholders)
              AND NOT EXISTS (SELECT 1 FROM link_range r WHERE r.linkId = link_suppressed_side.linkId AND r.side = 0)
              AND NOT EXISTS (SELECT 1 FROM link_coverage c WHERE c.linkId = link_suppressed_side.linkId AND c.side = 0)
            """.trimIndent(),
        ).use { ps ->
            ids.forEachIndexed { index, id -> ps.setLong(index + 1, id) }
            ps.executeUpdate()
        }
    }
}
