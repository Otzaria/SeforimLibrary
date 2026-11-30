package io.github.kdroidfilter.seforimlibrary.sefariasqlite

import io.github.kdroidfilter.seforimlibrary.common.ids.IdAllocatorBindings
import io.github.kdroidfilter.seforimlibrary.dao.repository.SeforimRepository
import java.security.MessageDigest
import java.util.HexFormat

/** Completes the verified 8b/9a source gap without changing Sefaria addresses. */
internal object SefariaKetubotSourceCompletion {
    private const val TITLE = "Shita Mekubetzet on Ketubot"
    private const val HE_TITLE = "שיטה מקובצת על כתובות"
    private const val GAP = "כאן חסר כמו שתי דפים"
    private const val SHA_8B_3 = "0f4a550477bbcdd5c49e138518b4bc924f7c3de50dc39bf5fc521f3d7b517e72"
    private const val SHA_9A_1 = "586a79566b07b071ad35838da329e47ccb68b73fc1306ce93a37eb8fe845c266"

    const val ATTRIBUTION = "השלמת החסר בדפים ח ע״ב–ט ע״א: ויקיטקסט, " +
        "<a href=\"https://he.wikisource.org/w/index.php?oldid=1055143\">דף ח</a> ו" +
        "<a href=\"https://he.wikisource.org/w/index.php?oldid=1055144\">דף ט</a>, " +
        "ברישיון <a href=\"https://creativecommons.org/licenses/by-sa/4.0/\">CC BY-SA 4.0</a>. " +
        "הנוסח הקיים נשמר; זנב דף ט שהופיע בדף ח הועבר למקומו."

    private val tail8b by lazy { supplement("8b-tail.html") }
    private val prefix9a by lazy { supplement("9a-prefix.html") }

    fun withAttribution(description: String?): String =
        if (description?.contains(ATTRIBUTION) == true) description
        else listOfNotNull(description?.takeIf { it.isNotBlank() }, ATTRIBUTION).joinToString("<br><br>")

    /** Editorial descriptions may replace prose, but not the completed text's source credit. */
    suspend fun preserveAttribution(
        repository: SeforimRepository,
        bookId: Long,
        title: String,
        replacement: String?,
    ): String? {
        if (title != HE_TITLE || repository.getBookCore(bookId)?.heDesc?.contains(ATTRIBUTION) != true) return replacement
        return withAttribution(replacement)
    }

    fun apply(
        bookEnTitle: String,
        built: SefariaBookPayloadReader.BuiltBookContent,
    ): SefariaBookPayloadReader.BuiltBookContent {
        if (bookEnTitle != TITLE) return built
        fun exactIndex(ref: String): Int? = built.refs
            .singleOrNull { canonicalCitation(it.ref) == canonicalCitation("$TITLE $ref") }
            ?.lineIndex?.minus(1)
        val index8b = exactIndex("8b:3") ?: return built
        val index9a = exactIndex("9a:1") ?: return built
        if (index8b >= index9a) return built
        val original8b = built.lines.getOrNull(index8b) ?: return built
        val original9a = built.lines.getOrNull(index9a) ?: return built
        if (sha256(original8b) != SHA_8B_3 || sha256(original9a) != SHA_9A_1) return built
        if (listOf(index8b, index9a).any {
                (built.cleanShifts[it] ?: 0) != 0 || it in built.generatedInsertions
            }) return built

        val gap = original8b.indexOf(GAP)
        check(gap >= 0)
        val movedTail = original8b.substring(gap + GAP.length)
        val addedPrefix = prefix9a + movedTail + "<br>"
        val lines = built.lines.toMutableList().also {
            it[index8b] = original8b.substring(0, gap) + tail8b
            it[index9a] = addedPrefix + original9a
        }
        val shifts = built.cleanShifts.toMutableMap().also {
            it[index8b] = CLEAN_MODIFIED
            it[index9a] = addedPrefix.length
        }
        // The prefix maps original 9a offsets, but the completed text needs its own identity.
        val hashes = built.lineKeyHashOverrides.toMutableMap().also {
            it[index8b] = IdAllocatorBindings.lineNaturalKeyHash(lines[index8b])
            it[index9a] = IdAllocatorBindings.lineNaturalKeyHash(lines[index9a])
        }
        return built.copy(lines = lines, cleanShifts = shifts, lineKeyHashOverrides = hashes)
    }

    private fun supplement(name: String): String {
        val stream = checkNotNull(javaClass.getResourceAsStream("/ketubot_source_completion/$name"))
        val html = stream.bufferedReader(Charsets.UTF_8).use { it.readText().trim() }
        check(html.isNotEmpty() && '\n' !in html && '\r' !in html)
        return SefariaSameTractateRefs.strip(html, "כתובות")
    }

    private fun sha256(text: String): String = HexFormat.of().formatHex(
        MessageDigest.getInstance("SHA-256").digest(text.toByteArray(Charsets.UTF_8)),
    )
}
