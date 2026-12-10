package io.github.kdroidfilter.seforimlibrary.otzariasqlite

import io.github.kdroidfilter.seforimlibrary.core.models.Line
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import java.io.File
import kotlin.test.Test

/**
 * Manual probe: runs [realignByWordCoverage] over Havrouta/Talmud pairs exported from a release
 * DB (`HAV_PROBE_INPUT`) and writes the moved rows `[bookId, lineIndex, newTalmudIndex]` to
 * `HAV_PROBE_OUTPUT`. Skipped unless both are set.
 */
class HavroutaWordCoverageCorpusProbe {
    @Test
    fun probe() {
        val input = System.getenv("HAV_PROBE_INPUT") ?: return
        val output = System.getenv("HAV_PROBE_OUTPUT") ?: return
        val out = mutableListOf<String>()
        for (b in Json.parseToJsonElement(File(input).readText()).jsonArray) {
            val o = b.jsonObject
            val bid = o.getValue("bid").jsonPrimitive.long
            val talmud = o.getValue("talmud").jsonArray.mapIndexed { i, c ->
                Line(id = i.toLong() + 1, bookId = 1, lineIndex = i, content = c.jsonPrimitive.content)
            }
            val dafs = o.getValue("dafs").jsonArray.map {
                val a = it.jsonArray
                DafSection(a[0].jsonPrimitive.content, a[1].jsonPrimitive.int, a[2].jsonPrimitive.int)
            }
            val rows = o.getValue("rows").jsonArray.map {
                val r = it.jsonObject
                val content = r.getValue("c").jsonPrimitive.content
                val section = when (r["s"]?.jsonPrimitive?.contentOrNull) {
                    "M" -> HavroutaSection.MISHNAH
                    "G" -> HavroutaSection.GEMARA
                    else -> null
                }
                QuoteRow(Line(id = 0, bookId = 2, lineIndex = r.getValue("i").jsonPrimitive.int, content = content),
                    "", extractBoldText(content), r.getValue("t").jsonPrimitive.int, section)
            }
            val before = rows.map { it.talmudLineIndex }
            realignByWordCoverage(rows, talmud, dafs)
            rows.forEachIndexed { k, r ->
                if (r.talmudLineIndex != before[k]) out += "[$bid,${r.havroutaLine.lineIndex},${r.talmudLineIndex}]"
            }
        }
        File(output).writeText(out.joinToString(",", "[", "]"))
    }
}
