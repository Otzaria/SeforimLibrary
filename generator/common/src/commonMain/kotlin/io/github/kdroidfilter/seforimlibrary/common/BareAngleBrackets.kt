package io.github.kdroidfilter.seforimlibrary.common

/**
 * Whether the `<` at [index] opens an HTML tag. As in HTML5, only a `<` followed by an
 * ASCII letter, `/`, `!` or `?` does; any other `<` (editorial "<חסר>", "a < 5") is text.
 */
fun isHtmlTagStart(html: String, index: Int): Boolean {
    if (html[index] != '<' || index + 1 >= html.length) return false
    val next = html[index + 1]
    return next in 'a'..'z' || next in 'A'..'Z' || next == '/' || next == '!' || next == '?'
}

/**
 * [html] with every text `<` as `&lt;` and the `>` that closes it as `&gt;`, so regex tag
 * strippers keep editorial brackets ("<תמונה>", "אתיה<י>ב") as the browser shows them.
 *
 * Real tags, including every `>` inside one, are copied unchanged. Returns [html] itself
 * when it has no text `<`; running it again changes nothing.
 */
fun encodeBareAngleBrackets(html: String): String {
    val first = html.indices.firstOrNull { html[it] == '<' && !isHtmlTagStart(html, it) } ?: return html
    val out = StringBuilder(html.length + 16).append(html, 0, first)
    var open = 0
    var i = first
    while (i < html.length) {
        val c = html[i]
        when {
            c == '<' && isHtmlTagStart(html, i) -> {
                val end = tagEnd(html, i)
                out.append(html, i, end)
                i = end
                continue
            }
            c == '<' -> {
                out.append("&lt;")
                open++
            }
            c == '>' && open > 0 -> {
                out.append("&gt;")
                open--
            }
            else -> out.append(c)
        }
        i++
    }
    return out.toString()
}

// Exclusive end of the tag opened at [start]: past "-->" for a comment, else past the first ">".
private fun tagEnd(html: String, start: Int): Int {
    if (html.startsWith("<!--", start)) {
        val close = html.indexOf("-->", start + 4)
        return if (close < 0) html.length else close + 3
    }
    val close = html.indexOf('>', start + 1)
    return if (close < 0) html.length else close + 1
}
