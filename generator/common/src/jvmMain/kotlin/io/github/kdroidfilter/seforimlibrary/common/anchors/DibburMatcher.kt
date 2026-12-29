package io.github.kdroidfilter.seforimlibrary.common.anchors

import io.github.kdroidfilter.seforimlibrary.common.countVisibleChars
import io.github.kdroidfilter.seforimlibrary.common.notes.InlineNotes
import io.github.kdroidfilter.seforimlibrary.common.visibleUnits

/**
 * Locates commentary dibburim in a base line, for printed markers that stand after the
 * quoted words (Tiferet Yisrael's letters in the Mishnah) or before them (Biur Halacha's asterisk).
 *
 * Words are compared on their letters only (points, punctuation and tags ignored). A
 * plain word also matches across full/defective spelling (only ו and י added, three letters
 * or more), an optional final ם/ן and leading ה, and may drop the base's leading ו;
 * an abbreviation (`רשב"ג`, `מק"ש`, `וחכ"א`) matches
 * consecutive words whose openings spell it; a truncated word (`ר'`) matches as a prefix.
 */
internal object DibburMatcher {

    /** A base-line word: its letters (finals folded) and visible-char span. */
    data class Word(
        val letters: String,
        val visStart: Int,
        val visEnd: Int,
        val abbreviatedPlural: Boolean = false,
        val followsOpening: Boolean = false,
    )

    enum class Quality { EXACT, FUZZY, PRINTED, PARTIAL }

    data class Match(val firstWord: Int, val lastWord: Int, val visEnd: Int, val quality: Quality)

    sealed interface Token {
        /** An ordinary word, compared by [sameSpelling]. */
        data class Plain(val letters: String) : Token

        /** `ר'`, `חכ'`: the start of one word. */
        data class Truncated(val letters: String) : Token

        /** `רשב"ג`: [head] split over one or more words, then a word opening with [tail]. */
        data class Abbreviation(val head: String, val tail: String) : Token
    }

    private const val FINALS = "ךםןףץ"
    private const val REGULAR = "כמנפצ"
    private val CONTINUATION = setOf("כו", "וכו", "וגו", "גו")

    private fun isLetter(c: Char) = c in 'א'..'ת'

    /** Points and cantillation, except maqaf, paseq, sof pasuq and nun hafukha (word breaks). */
    private fun isMark(c: Char) =
        c in '֑'..'ׇ' && c != '־' && c != '׀' && c != '׃' && c != '׆'

    private fun isQuote(c: Char) = c in "\"'״׳”’“‘"

    private fun fold(c: Char): Char = FINALS.indexOf(c).let { if (it >= 0) REGULAR[it] else c }

    private val PLURAL_APOSTROPHES = setOf("'", "׳", "’")
    private val SUP = Regex("""<sup\b[^>]*>.*?</sup>""", setOf(RegexOption.IGNORE_CASE, RegexOption.DOT_MATCHES_ALL))

    /**
     * The words of [html], skipping a leading "(X) " numbering marker, footnote bodies and
     * `<sup>` markers, whose chars still count. Offsets are visible chars ([visibleUnits]); a
     * word's end follows its last letter's points.
     */
    fun words(html: String): List<Word> {
        val hidden = buildList {
            (InlineNotes.parse(html) as? InlineNotes.Parsed.Notes)?.notes?.forEach { add(it.start until it.end) }
            if (html.contains("<sup", ignoreCase = true)) SUP.findAll(html).forEach { add(it.range) }
        }.map { countVisibleChars(html, it.first) until countVisibleChars(html, it.last + 1) }
        val all = allWords(html)
        return if (hidden.isEmpty()) all else all.filter { w -> hidden.none { w.visStart in it } }
    }

    private fun allWords(html: String): List<Word> {
        val units = visibleUnits(html)
        var i = numberingMarkerEnd(units)
        val words = ArrayList<Word>()
        while (i < units.size) {
            if (!isWordUnit(units[i])) {
                i++
                continue
            }
            val start = i
            val letters = StringBuilder()
            var end = i
            while (i < units.size && isWordUnit(units[i])) {
                val c = units[i].single()
                if (isLetter(c)) {
                    letters.append(fold(c))
                    end = i + 1
                } else if (isMark(c) && letters.isNotEmpty()) {
                    end = i + 1
                }
                i++
            }
            if (letters.isNotEmpty()) {
                // Lemberg's base text sometimes shortens a final ות to ו׳, e.g. והאוצרו׳.
                val abbreviatedPlural = letters.length >= 3 && letters.last() == 'ו' && i == end + 1 &&
                    units[end] in PLURAL_APOSTROPHES
                val preceding = units.getOrNull(start - 1)
                words += Word(letters.toString(), start, end, abbreviatedPlural, preceding == "(" || preceding == "[")
            }
        }
        return words
    }

    private fun isWordUnit(unit: String): Boolean {
        if (unit.length != 1) return false
        val c = unit[0]
        return isLetter(c) || isMark(c) || isQuote(c)
    }

    private fun numberingMarkerEnd(units: List<String>): Int {
        var i = 0
        while (i < units.size && units[i].isBlank()) i++
        if (i >= units.size || units[i] != "(") return 0
        val close = (i + 1..minOf(units.size - 1, i + 6)).firstOrNull { units[it] == ")" } ?: return 0
        if ((i + 1 until close).any { units[it].length != 1 || !isLetter(units[it][0]) }) return 0
        return close + 1
    }

    /**
     * The tokens of a printed dibbur. A continuation marker (`כו'`, `וגו'`) ends it: the
     * quotation was cut short, so only the words before it are matched.
     */
    fun tokens(dibbur: String): List<Token> = tokens(dibbur, resumeAfterContinuation = false)

    /** The tokens after the last continuation marker of [quotation]: the words leading up to its end. */
    fun tokensAfterContinuation(quotation: String): List<Token> = tokens(quotation, resumeAfterContinuation = true)

    private fun tokens(dibbur: String, resumeAfterContinuation: Boolean): List<Token> {
        val tokens = ArrayList<Token>()
        val text = dibbur.replace("&quot;", "\"").replace("&#39;", "'").replace("&apos;", "'")
            .replace("&nbsp;", " ").replace("&#160;", " ")
        for (raw in text.split(' ', '־', '׀', '-', '–', '—')) {
            val word = raw.filter { isLetter(it) || isQuote(it) }.trimStart { isQuote(it) }
            val letters = word.filter(::isLetter).map(::fold).joinToString("")
            if (letters.isEmpty()) continue
            val lastQuote = word.indexOfLast(::isQuote)
            val endsWithQuote = lastQuote == word.lastIndex
            if (endsWithQuote && letters in CONTINUATION) {
                if (!resumeAfterContinuation) break
                tokens.clear()
                continue
            }
            tokens += when {
                lastQuote < 0 -> Token.Plain(letters)
                endsWithQuote -> Token.Truncated(letters)
                else -> {
                    val head = word.substring(0, lastQuote).filter(::isLetter).map(::fold).joinToString("")
                    val tail = word.substring(lastQuote + 1).filter(::isLetter).map(::fold).joinToString("")
                    if (head.isEmpty()) Token.Plain(letters) else Token.Abbreviation(head, tail)
                }
            }
        }
        return tokens
    }

    /**
     * Spelling variants of a word: itself, without a word-final ם/ן (folded to מ/נ) and without
     * a leading ה, each kept only with three letters or more.
     */
    private val variantsCache = HashMap<String, List<String>>()

    private fun variants(word: String): List<String> = variantsCache.getOrPut(word) {
        buildList {
            add(word)
            if (word.length >= 4 && (word.last() == 'מ' || word.last() == 'נ')) add(word.dropLast(1))
            if (word.length >= 4 && word[0] == 'ה') add(word.substring(1))
        }
    }

    /**
     * Full and defective spelling of the same word: the longer adds only ו and י to the shorter,
     * which keeps three letters. `חייב`/`חיב` match; `הוא`/`היא`, `אין`/`אני`, `בין`/`בן` do not.
     */
    private fun sameSpelling(a: String, b: String): Boolean {
        val (long, short) = if (a.length >= b.length) a to b else b to a
        if (short.length < 3) return long == short
        var j = 0
        for (c in long) {
            if (j < short.length && c == short[j]) j++ else if (c != 'ו' && c != 'י') return false
        }
        return j == short.length
    }

    /** A dibbur may drop the base's leading ו, never add one: `ועולות` is not `עולות`. */
    private fun plainMatches(token: String, word: String, near: Boolean = false): Boolean {
        if (token == word) return true
        if (token.length > 1 && token[0] == 'ו' && word[0] != 'ו') return false
        // Only short words need a separate conjunction rule: של/ושל must match without
        // relaxing the guard that keeps בן/בין distinct. Keep long-word spelling and
        // ranking unchanged; stripping ו before them can admit a different repeated clause.
        if (omittedShortConjunction(token, word)) return true
        val wordVariants = variants(word)
        return variants(token).any { t -> wordVariants.any { sameSpelling(t, it) } } || (near && nearMatch(token, word))
    }

    private fun omittedShortConjunction(token: String, word: String): Boolean =
        token.length < 3 && word.length == token.length + 1 && word[0] == 'ו' && word.regionMatches(1, token, 0, token.length)

    /** One letter added, dropped or changed in a skeleton of five or more letters (`ודישתמש`/`ודאשתמש`). */
    private fun nearMatch(token: String, word: String): Boolean {
        val a = token.filter { it != 'ו' && it != 'י' }
        val b = word.filter { it != 'ו' && it != 'י' }
        if (minOf(a.length, b.length) < 5 || kotlin.math.abs(a.length - b.length) > 1) return false
        var i = 0
        while (i < a.length && i < b.length && a[i] == b[i]) i++
        var j = 0
        while (j < a.length - i && j < b.length - i && a[a.length - 1 - j] == b[b.length - 1 - j]) j++
        return a.length - i - j <= 1 && b.length - i - j <= 1
    }

    /**
     * End word (exclusive) of each way [token] can consume base words from [from]. A plain
     * or truncated token takes one word; an abbreviation takes one word per head group and
     * one for its tail.
     */
    private fun consume(
        token: Token, words: List<Word>, from: Int, near: Boolean = false, expandPlural: Boolean = false,
    ): List<Int> {
        if (from >= words.size) return emptyList()
        val word = words[from].letters
        return when (token) {
            is Token.Plain -> {
                val plural = expandPlural && words[from].abbreviatedPlural && token.letters == word + "ת"
                if (plural || plainMatches(token.letters, word, near)) listOf(from + 1) else emptyList()
            }
            is Token.Truncated -> if (truncatedMatches(token.letters, word)) listOf(from + 1) else emptyList()
            // The base may print the same abbreviation (`אלפ"א`) as one word.
            is Token.Abbreviation ->
                if (word == token.head + token.tail) listOf(from + 1) else abbreviationEnds(token, words, from)
        }
    }

    /**
     * A truncated word is a prefix of the base word, also when it ends in a full-spelling ו/י that
     * the base spells defectively: `אפי'` is `אפלו` (Otzaria/otzaria#7989). Three letters or more,
     * so `ר'`/`רי'` keep their plain prefix rule. The base word must still be longer than the
     * truncation, as a word cut short is: `טמאי'` (`טמאים`) is not `טמאה`.
     */
    private fun truncatedMatches(letters: String, word: String): Boolean {
        if (word.startsWith(letters)) return true
        if (letters.length < 3 || (letters.last() != 'ו' && letters.last() != 'י')) return false
        val stem = letters.dropLast(1)
        return word.length > letters.length && word.startsWith(stem) && word[stem.length] != letters.last()
    }

    private fun abbreviationEnds(token: Token.Abbreviation, words: List<Word>, from: Int): List<Int> {
        val ends = ArrayList<Int>()
        fun head(pos: Int, wordIndex: Int) {
            if (pos == token.head.length) {
                if (token.tail.isEmpty()) {
                    ends += wordIndex
                } else if (wordIndex < words.size && words[wordIndex].letters.startsWith(token.tail)) {
                    ends += wordIndex + 1
                }
                return
            }
            if (wordIndex >= words.size) return
            val word = words[wordIndex].letters
            var len = 1
            while (pos + len <= token.head.length && len <= word.length && word[len - 1] == token.head[pos + len - 1]) {
                head(pos + len, wordIndex + 1)
                len++
            }
        }
        head(0, from)
        return ends.distinct().sorted()
    }

    /** Last base word (exclusive) when all [tokens] match consecutively from [start], else null. */
    private fun exactAt(tokens: List<Token>, words: List<Word>, start: Int, expandPlural: Boolean = false): Int? {
        fun go(t: Int, w: Int): Int? {
            if (t == tokens.size) return w
            for (end in consume(tokens[t], words, w, expandPlural = expandPlural)) go(t + 1, end)?.let { return it }
            return null
        }
        return go(0, start)
    }

    /**
     * Consecutive alignments allowing one long-word typo. Whole words cannot be changed,
     * inserted or removed: that could turn של גנב into של גזלן or skip an אין. Every token
     * must still consume its own base word(s), and [find] rejects multiple possible places.
     */
    private fun typoEnds(tokens: List<Token>, words: List<Word>, start: Int): Set<Int> {
        val ends = HashSet<Int>()
        fun go(t: Int, w: Int, usedTypo: Boolean) {
            if (t == tokens.size) {
                ends += w
                return
            }
            val exact = consume(tokens[t], words, w)
            for (end in exact) go(t + 1, end, usedTypo)
            if (!usedTypo && exact.isEmpty()) {
                for (end in consume(tokens[t], words, w, near = true)) go(t + 1, end, true)
            }
        }
        go(0, start, false)
        return ends
    }

    private fun isLiteral(tokens: List<Token>, words: List<Word>, start: Int, omitConjunction: Boolean = false): Boolean =
        start + tokens.size <= words.size &&
            tokens.withIndex().all { (i, t) ->
                val word = words[start + i].letters
                t is Token.Plain && (t.letters == word || (omitConjunction && omittedShortConjunction(t.letters, word)))
            }

    /**
     * Finds each dibbur of [dibburim], in order, in [words]. A dibbur is searched from the
     * previous match's first word on and must end after it, so a repeated phrase takes its next
     * occurrence; an exact match anywhere there beats a fuzzy one. Unmatched dibburim are null
     * and do not move the search. After a missing dibbur, a repeated phrase is skipped until
     * a unique match reestablishes the order; the missing comment might have preceded it.
     */
    fun matchInOrder(words: List<Word>, dibburim: List<List<Token>>): List<Match?> {
        var fromWord = 0
        var minEnd = 0
        var requireUnique = false
        return dibburim.mapIndexed { i, tokens ->
            val found = findCandidate(tokens, words, fromWord, minEnd, requireUnique)
            // A spelling variant that jumps over the next two comments, both quoted exactly and
            // uniquely before it, is not this comment's place (#7989: `באהלין` for the base's
            // `כאהלין` took the later `באהל`). It is dropped, not guessed, and the next comments
            // are searched as before it.
            val jumped = found != null && jumpsOverNext(found, tokens, dibburim, i, words, fromWord, minEnd)
            val match = if (jumped) null else found
            if (match != null) {
                fromWord = match.firstWord
                minEnd = match.lastWord + 2
            }
            requireUnique = match == null && !jumped
            match
        }
    }

    private fun jumpsOverNext(
        match: Match, tokens: List<Token>, dibburim: List<List<Token>>, i: Int,
        words: List<Word>, fromWord: Int, minEnd: Int,
    ): Boolean {
        // Only a short quotation (one or two words) is weak enough to give way.
        if (i + 2 >= dibburim.size || tokens.size > 2 || isLiteral(tokens, words, match.firstWord)) return false
        // Up to its last word: the next comment may quote the very word the variant took.
        val before = words.subList(0, match.lastWord + 1)
        var from = fromWord
        var end = minEnd
        for (next in dibburim.subList(i + 1, i + 3)) {
            if (next.isEmpty()) return false
            val m = findCandidate(next, before, from, end, requireUnique = true) ?: return false
            if (m.quality != Quality.EXACT) return false
            from = m.firstWord
            end = m.lastWord + 2
        }
        return true
    }

    /**
     * Positions at which a printed sign can precede the quotation. All spelling-equivalent
     * occurrences remain candidates. Use a fuzzy match only when it is unique in the line.
     */
    fun possibleStarts(tokens: List<Token>, words: List<Word>): List<Match> {
        val exact = words.indices.mapNotNull { start ->
            val end = exactAt(tokens, words, start, expandPlural = true) ?: return@mapNotNull null
            if (end <= start) null else Match(start, end - 1, words[end - 1].visEnd, Quality.EXACT)
        }
        return exact.ifEmpty { listOfNotNull(uniqueTypo(tokens, words, 0, 0)) }
    }

    /** One consecutive alignment of a quotation: the base word where the words after its marker begin. */
    data class MarkerAlignment(val boundary: Int, val literal: Boolean)

    /**
     * Every alignment of [before] then [after] on consecutive base [words]. Between two tokens an
     * alignment may pass over a parenthesized group ([skipTo]: the word after it, or -1), never at
     * either end; [MarkerAlignment.literal] is letter-for-letter with no group passed over.
     */
    fun markerAlignments(
        before: List<Token>, after: List<Token>, words: List<Word>, skipTo: IntArray,
    ): Set<MarkerAlignment> {
        val tokens = before + after
        val found = HashSet<MarkerAlignment>()
        if (tokens.isEmpty()) return found
        fun go(t: Int, w: Int, boundary: Int, literal: Boolean) {
            val b = if (t == before.size && boundary < 0) w else boundary
            if (t == tokens.size) {
                found += MarkerAlignment(b, literal)
                return
            }
            if (t > 0 && w < words.size && skipTo[w] >= 0) go(t, skipTo[w], b, false)
            val token = tokens[t]
            for (end in consume(token, words, w)) {
                go(t + 1, end, b, literal && token is Token.Plain && token.letters == words[w].letters)
            }
        }
        for (start in words.indices) go(0, start, -1, true)
        return found
    }

    data class OrderedStarts(val matches: List<Match?>, val ambiguousCount: Int)

    private class StartOption(val comment: Int, val match: Match) {
        var prefix = 0
        var suffix = 0
    }

    /**
     * Use the starts shared by all maximum-length ordered placements. The print orders
     * points by the first word, including when two quotes overlap (OC 47:13). A late false
     * match must not rule out several subsequent comments with clear positions (OC 398:6).
     */
    fun orderedStarts(byComment: List<List<Match>>): OrderedStarts {
        val pinned = byComment.indices.filter { byComment[it].singleOrNull()?.quality == Quality.PRINTED }
        if (pinned.isEmpty()) return orderedInterval(byComment)
        val printedWords = pinned.map { byComment[it].single().firstWord }
        if (printedWords.zipWithNext().any { (left, right) -> left >= right }) {
            // The print itself breaks the order. Its verified positions remain usable,
            // but order cannot disambiguate the other quotations on this line.
            val matches = byComment.map { it.singleOrNull()?.takeIf { match -> match.quality == Quality.PRINTED } }
            return OrderedStarts(matches, byComment.indices.count { matches[it] == null && byComment[it].isNotEmpty() })
        }
        // Printed evidence takes precedence over an inferred order. Solve only between
        // consecutive known points; neither an out-of-order nor a missing quote can move one.
        val result = ArrayList<Match?>(byComment.size)
        var ambiguous = 0
        var first = 0
        var lower = -1
        for (end in pinned + byComment.size) {
            val pin = byComment.getOrNull(end)?.single()
            val upper = pin?.firstWord ?: Int.MAX_VALUE
            val interval = byComment.subList(first, end).map { choices ->
                choices.filter { it.firstWord > lower && it.firstWord < upper }
            }
            val solved = orderedInterval(interval)
            result.addAll(solved.matches)
            ambiguous += solved.ambiguousCount
            if (pin != null) {
                result.add(pin)
                lower = pin.firstWord
                first = end + 1
            }
        }
        return OrderedStarts(result, ambiguous)
    }

    private fun orderedInterval(byComment: List<List<Match>>): OrderedStarts {
        val options = buildList {
            for ((index, matches) in byComment.withIndex()) {
                // Descending starts for one comment: an increasing subsequence uses it at most once.
                for (match in matches.asReversed()) add(StartOption(index, match))
            }
        }
        val matches = MutableList<Match?>(byComment.size) { null }
        if (options.isEmpty()) return OrderedStarts(matches, 0)

        // Patience sorting gives the length of the longest increasing sequence ending at
        // each option, in O(k log k). Reverse both axes for lengths starting at each option.
        val tails = IntArray(byComment.size)
        fun measure(reverse: Boolean): Int {
            var length = 0
            for (opt in if (reverse) options.asReversed() else options) {
                val pos = if (reverse) -opt.match.firstWord else opt.match.firstWord
                val result = tails.binarySearch(pos, 0, length)
                val rank = if (result < 0) -result - 1 else result
                tails[rank] = pos
                if (rank == length) length++
                if (reverse) opt.suffix = rank + 1 else opt.prefix = rank + 1
            }
            return length
        }
        val longest = measure(reverse = false)
        measure(reverse = true)
        val viable = options.filter { it.prefix + it.suffix - 1 == longest }
        // Every longest sequence uses exactly one option at each rank. A sole option at
        // its rank is therefore forced, even when other comments have multiple placements.
        val choices = IntArray(longest + 1)
        for (opt in viable) choices[opt.prefix]++
        for (opt in viable) if (choices[opt.prefix] == 1) matches[opt.comment] = opt.match
        val ambiguous = viable.mapTo(HashSet()) { it.comment }.count { matches[it] == null }
        return OrderedStarts(matches, ambiguous)
    }

    /**
     * The first match from [fromWord] that ends at or after [minEnd]; a letter-for-letter match
     * further on beats a spelling variant (`אלא תחתון` is not the earlier `אלא התחתון`).
     * An otherwise literal first match with a short word's omitted conjunction is accepted
     * immediately; omitting a conjunction later does not promote it over an earlier match.
     * Without an exact match, a unique consecutive alignment
     * with one long-word typo is accepted for dibburim of three or more tokens.
     */
    fun find(tokens: List<Token>, words: List<Word>, fromWord: Int = 0, minEnd: Int = 0): Match? =
        findCandidate(tokens, words, fromWord, minEnd, requireUnique = false)

    data class ChapterMatches(val exact: List<Match>, val openingLength: Int, val openings: List<Match>)

    /** All full endpoints, and the longest opening of at least three tokens, in one pass. An
     * abbreviation can expand in several ways from the same start; different endpoints matter
     * because the printed marker goes after the quotation. */
    fun chapterMatches(tokens: List<Token>, words: List<Word>): ChapterMatches {
        val exact = ArrayList<Match>()
        val openings = ArrayList<Match>()
        var longest = 0
        for (start in words.indices) {
            var ends = consume(tokens.first(), words, start)
            if (ends.isEmpty()) continue
            var length = 1
            while (length < tokens.size) {
                val next = if (ends.size == 1) consume(tokens[length], words, ends.single())
                    else ends.flatMap { consume(tokens[length], words, it) }.distinct()
                if (next.isEmpty()) break
                length++
                ends = next
            }
            if (length == tokens.size) {
                for (end in ends) exact += Match(start, end - 1, words[end - 1].visEnd, Quality.EXACT)
            } else if (length >= 3 && length >= longest) {
                if (length > longest) openings.clear()
                longest = length
                for (end in ends) openings += Match(start, end - 1, words[end - 1].visEnd, Quality.PARTIAL)
            }
        }
        return ChapterMatches(exact, longest, openings)
    }

    /** Called only after a chapter scan ruled out a full exact match anywhere in the mitzvah. */
    fun chapterTypos(tokens: List<Token>, words: List<Word>): List<Match> = buildList {
        for (start in words.indices) {
            for (end in typoEnds(tokens, words, start)) add(Match(start, end - 1, words[end - 1].visEnd, Quality.FUZZY))
        }
    }

    private fun findCandidate(
        tokens: List<Token>, words: List<Word>, fromWord: Int, minEnd: Int, requireUnique: Boolean,
    ): Match? {
        var variant: Match? = null
        for (start in fromWord until words.size) {
            val end = exactAt(tokens, words, start) ?: continue
            if (end <= start || end < minEnd) continue
            val match = Match(start, end - 1, words[end - 1].visEnd, Quality.EXACT)
            if (requireUnique) {
                if (variant != null) return null
                variant = match
                continue
            }
            if (isLiteral(tokens, words, start)) return match
            if (variant == null) {
                variant = match
                if (isLiteral(tokens, words, start, omitConjunction = true)) return match
            }
        }
        if (variant != null) return variant
        return uniqueTypo(tokens, words, fromWord, minEnd)
    }

    private fun uniqueTypo(tokens: List<Token>, words: List<Word>, fromWord: Int, minEnd: Int): Match? {
        if (tokens.size < 3) return null
        var typo: Match? = null
        for (start in fromWord until words.size) {
            for (end in typoEnds(tokens, words, start)) {
                if (end <= start || end < minEnd) continue
                if (typo != null) return null
                typo = Match(start, end - 1, words[end - 1].visEnd, Quality.FUZZY)
            }
        }
        return typo
    }
}
