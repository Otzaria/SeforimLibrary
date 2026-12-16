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
    var out: StringBuilder? = null
    var open = 0
    var i = 0
    while (i < html.length) {
        val c = html[i]
        when {
            c == '<' && isHtmlTagStart(html, i) -> {
                val end = tagEnd(html, i)
                out?.append(html, i, end)
                i = end
                continue
            }
            c == '<' -> {
                if (out == null) out = StringBuilder(html.length + 16).append(html, 0, i)
                out.append("&lt;")
                open++
            }
            c == '>' && open > 0 -> {
                out?.append("&gt;")
                open--
            }
            else -> out?.append(c)
        }
        i++
    }
    return out?.toString() ?: html
}

// Exclusive end of the tag: comments end at "-->", and quoted attribute values may contain ">".
private fun tagEnd(html: String, start: Int): Int {
    if (html.startsWith("<!--", start)) {
        val close = html.indexOf("-->", start + 4)
        return if (close < 0) html.length else close + 3
    }
    var quote: Char? = null
    var i = start + 1
    while (i < html.length) {
        val c = html[i]
        if (quote != null) {
            if (c == quote) quote = null
        } else when (c) {
            '\'', '"' -> quote = c
            '>' -> return i + 1
        }
        i++
    }
    return html.length
}
