"""Find explicit dibbur quotations whose CSV target differs from the quoted heading.

The report is for review. A repeated phrase or a paragraph containing several
dibburim can have more than one legitimate target.
"""

import re
import unicodedata
from collections import defaultdict


def hebrew(text):
    text = re.sub(r"<[^>]+>", " ", text)
    text = unicodedata.normalize("NFD", text)
    text = re.sub(r"[\u0591-\u05bd\u05bf\u05c1\u05c2\u05c4\u05c5\u05c7\"'״׳]", "", text)
    return tuple(re.findall(r"[א-ת]+", text))


def quotation(text):
    words = hebrew(text)
    for i, word in enumerate(words[:5]):
        if word not in {"בדה", "דה", "תדה", "תובדה", "תודה", "תבדה"}:
            continue
        quote = words[i + 1:i + 9]
        end = next((k for k, token in enumerate(quote) if token in {"כו", "וכו", "עכל"}), len(quote))
        return quote[:end]
    return ()


def dibbur_headings(bases):
    by_book = defaultdict(lambda: defaultdict(list))
    for ref, content in bases.items():
        if not content:
            continue
        # The export uses a bold heading, a dash, or a period before the explanation.
        bold = re.match(r"\s*<b>(.+?)</b>", content, re.DOTALL)
        heading = bold.group(1) if bold else re.split(r"\s[–-]\s|\.", content, maxsplit=1)[0]
        words = hebrew(heading)
        if len(words) >= 2:
            by_book[ref.rsplit(" ", 1)[0]][words[:2]].append((ref, words))
    return by_book


def suspect_pairs(pairs, comments, bases):
    """Yield a unique stronger heading match on the same tractate for each suspect row."""
    headings = dibbur_headings(bases)
    for comment, stale, kind in sorted(pairs):
        if comment not in comments:
            continue
        if kind == "blank" and stale.rsplit(" ", 1)[1].split(":")[0] != comment.rsplit(" ", 1)[1].split(":")[0]:
            continue
        quote = quotation(comments[comment])
        if len(quote) < 2:
            continue
        old_text = bases.get(stale, "")
        old_words = hebrew(old_text)
        if old_words[:2] == quote[:2]:
            continue
        possible = []
        for candidate, words in headings[stale.rsplit(" ", 1)[0]].get(quote[:2], ()):
            if candidate == stale:
                continue
            overlap = 0
            for a, b in zip(quote, words):
                if a != b:
                    break
                overlap += 1
            possible.append((overlap, candidate))
        possible.sort(reverse=True)
        if not possible:
            continue
        overlap, candidate = possible[0]
        if len(possible) > 1 and possible[1][0] == overlap:
            continue
        same_amud = candidate.rsplit(" ", 1)[1].split(":")[0] == comment.rsplit(" ", 1)[1].split(":")[0]
        # A short distant heading needs supporting overlap in the body of the dibbur.
        if not same_amud and overlap < 3:
            comment_words = hebrew(comments[comment])[:20]
            candidate_words = " " + " ".join(hebrew(bases[candidate])) + " "
            if not any(
                " " + " ".join(comment_words[i:i + 5]) + " " in candidate_words
                for i in range(len(comment_words) - 4)
            ):
                continue
        yield comment, stale, kind, candidate, " ".join(quote[:overlap])
