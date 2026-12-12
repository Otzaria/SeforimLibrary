package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.contentOrNull
import java.io.File
import kotlin.test.Test

/**
 * Manual probe: runs [DibburHamatchilLinks.align] over books exported from a release DB
 * (`DH_PROBE_INPUT`) and writes `[bookId, lineIndex, kind, commentaryLineIndex]` rows to
 * `DH_PROBE_OUTPUT`. Skipped unless both are set.
 */
class DibburHamatchilLinksCorpusProbe {
    @Test
    fun probe() {
        val input = System.getenv("DH_PROBE_INPUT") ?: return
        val output = System.getenv("DH_PROBE_OUTPUT") ?: return
        val root = Json.parseToJsonElement(File(input).readText()).jsonObject
        val commentaries = root.getValue("commentaries").jsonObject.mapValues { (_, v) ->
            v.jsonArray.map {
                val o = it.jsonObject
                DibburHamatchilLinks.CommentaryLine(
                    o.getValue("i").jsonPrimitive.int, o["h"]?.jsonPrimitive?.contentOrNull, o.getValue("c").jsonPrimitive.content,
                )
            }
        }
        val rows = StringBuilder("[")
        var first = true
        for (b in root.getValue("books").jsonArray) {
            val o = b.jsonObject
            val bid = o.getValue("bid").jsonPrimitive.long
            fun com(key: String) = o[key]?.jsonPrimitive?.contentOrNull?.let { commentaries[it] }.orEmpty()
            val lines = o.getValue("lines").jsonArray.map {
                val l = it.jsonObject
                DibburHamatchilLinks.BookLine(l.getValue("i").jsonPrimitive.int, l.getValue("c").jsonPrimitive.content)
            }
            for (m in DibburHamatchilLinks.align(lines, com("tos"), com("rashi"))) {
                if (!first) rows.append(',')
                first = false
                val kind = if (m.commentary == DibburHamatchilLinks.Commentary.TOSAFOT) "TOS" else "RASHI"
                rows.append("[$bid,${m.bookLineIndex},\"$kind\",${m.commentaryLineIndex}]")
            }
        }
        File(output).writeText(rows.append(']').toString())
    }
}
