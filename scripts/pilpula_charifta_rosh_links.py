"""Regenerates the rows of generator/sefariasqlite/src/jvmMain/resources/pilpula_charifta_rosh_links.tsv
(Otzaria/otzaria#6170) from an extracted SefariaExport release.

    python scripts/pilpula_charifta_rosh_links.py <export-root> > rows.tsv

The resource's header comment documents the evidence rules; keep it and replace the rows.
"""
import glob, json, re, sys, csv, bisect, collections, os
sys.stdout.reconfigure(encoding='utf-8', newline='\n')
csv.field_size_limit(1 << 30)

B = sys.argv[1] if __name__ == '__main__' else '.'
ROSH_DIR = 'json/Talmud/Bavli/Rishonim on Talmud/Rosh'
TAG = re.compile(r'<[^>]+>')
MARKS = re.compile('[֑-ׇ]')
PAREN = re.compile(r'\([^)]*\)|\[[^\]]*\]')
QUOTES = re.compile('["\'׳״]')
NONWORD = re.compile(r'[^א-ת0-9 ]')
NONWORD_KEEPQ = re.compile('[^א-ת0-9 "\'׳״]')
ACRONYM = re.compile('[א-ת]["״][א-ת]')
STOP = {'כו', 'וכו', 'וגו', 'גו', 'כולי', 'וכולי'}
LEAD = {'הג', 'באד', 'גמ', 'שם'}
L = '[א-ת0-9]'


def norm(s):
    s = TAG.sub(' ', s); s = MARKS.sub('', s); s = PAREN.sub(' ', s)
    s = QUOTES.sub('', s); s = NONWORD.sub(' ', s)
    return ' '.join(s.split())


def tokens(seg, head_only=True):
    """Normalized opening tokens (after lead words) with an acronym flag; cut at the first period/colon and at כו'."""
    t = TAG.sub(' ', seg); t = MARKS.sub('', t); t = PAREN.sub(' ', t)
    if head_only:
        t = re.split(r'[.:]', t, maxsplit=1)[0]
    raw = NONWORD_KEEPQ.sub(' ', t).split()
    out = []
    for r in raw:
        clean = QUOTES.sub('', r)
        if not clean:
            continue
        out.append((clean, bool(ACRONYM.search(r))))
    while out and out[0][0] in LEAD:
        out = out[1:]
    for i, (c, _) in enumerate(out):
        if c in STOP:
            out = out[:i]
            break
    return out


def pattern(toks, expand=True):
    parts = []
    for c, acr in toks:
        if expand and acr and 2 <= len(c) <= 4:
            parts.append(' '.join(ch + L + '*' for ch in c))
        else:
            parts.append(re.escape(c))
    return re.compile(r'(?<!\S)' + ' '.join(parts) + r'(?!\S)')


def load(t):
    pc = json.load(open(f'{B}/{ROSH_DIR}/Commentary/Pilpula Charifta/Seder Nezikin/Pilpula Charifta on {t}/merged.json', encoding='utf-8'))['text']
    rosh = json.load(open(f'{B}/{ROSH_DIR}/Seder Nezikin/Rosh on {t}/merged.json', encoding='utf-8'))['text']
    return pc, rosh


def lis(items):
    tails, tails_idx, prev = [], [], [None] * len(items)
    for i, (_, v) in enumerate(items):
        j = bisect.bisect_right(tails, v)
        if j == len(tails):
            tails.append(v); tails_idx.append(i)
        else:
            tails[j] = v; tails_idx[j] = i
        prev[i] = tails_idx[j - 1] if j > 0 else None
    out, k = set(), tails_idx[-1] if tails_idx else None
    while k is not None:
        out.add(items[k][0]); k = prev[k]
    return out


def is_hadran(seg):
    return norm(seg).startswith('הדרן')


def build(t):
    pc, rosh = load(t)
    rsegs = [((ci + 1, hi + 1, ki + 1), norm(x)) for ci, c in enumerate(rosh) for hi, s in enumerate(c) for ki, x in enumerate(s) if x]
    psegs = [((ci + 1, si + 1), x) for ci, c in enumerate(pc) for si, x in enumerate(c) if x]
    by_chapter = collections.defaultdict(list)
    for i, (r, _) in enumerate(rsegs):
        by_chapter[r[0]].append(i)

    def find(toks, lo=0, hi=None):
        hi = len(rsegs) - 1 if hi is None else hi
        # Literal words first; an abbreviation stands for full words only when they are not found.
        for p in (pattern(toks, expand=False), pattern(toks)):
            res = []
            for i in range(lo, hi + 1):
                m = p.search(rsegs[i][1])
                if m:
                    res.append((i, m.group(0)))
            if res or not any(acr for _, acr in toks):
                return res
        return res

    cands = []
    for ref, x in psegs:
        toks = [] if is_hadran(x) else tokens(x)
        found, used = [], 0
        if len(toks) >= 2:
            for n in range(len(toks), (3 if len(toks) >= 3 else len(toks)) - 1, -1):
                found = find(toks[:n])
                if found:
                    used = n
                    break
        cands.append((toks, found, used))

    anchors = [(p, c[1][0][0]) for p, c in enumerate(cands) if len(c[1]) == 1 and c[2] == len(c[0]) and c[2] >= 3]
    keep = lis(anchors)
    amap = {p: v for p, v in anchors if p in keep}
    apos = sorted(amap)

    verified = {}  # p -> (rseg index, opening toks, base words, evidence)
    for p in range(len(psegs)):
        toks, found, used = cands[p]
        if p in amap:
            m = [g for i, g in found if i == amap[p]][0]
            verified[p] = (amap[p], toks, m, 'dibbur')
            continue
        k = bisect.bisect_left(apos, p)
        if not (0 < k < len(apos)):
            continue
        lo, hi = amap[apos[k - 1]], amap[apos[k]]
        if rsegs[lo][0][0] != rsegs[hi][0][0]:
            continue
        inwin = [(i, g) for i, g in found if lo <= i <= hi]
        if len(inwin) == 1 and (used == len(toks) and used >= 3 or used >= 4):
            verified[p] = (inwin[0][0], toks[:used], inwin[0][1], 'dibbur')

    # Bava Metzia: perek of the Pilpula equals the Rosh chapter (all anchors agree).
    by_perek = t == 'Bava Metzia'
    if by_perek:
        assert all(rsegs[v[0]][0][0] == psegs[p][0][0] for p, v in verified.items())

    filled = {}
    # Text-proven fills bound the next pass; halakha-only fills never do.
    while True:
        before = len(filled)
        filled = fill(psegs, rsegs, verified, filled, by_perek, by_chapter, find)
        if len(filled) == before:
            break
    return psegs, rsegs, verified, filled


def fill(psegs, rsegs, verified, prior, by_perek, by_chapter, find):
    bounds = {**verified, **{p: v for p, v in prior.items() if v[3] == 'range-text'}}
    vpos = sorted(bounds)
    filled = dict(prior)
    for p, (ref, x) in enumerate(psegs):
        if p in bounds or is_hadran(x):
            continue
        k = bisect.bisect_left(vpos, p)
        prev_p = vpos[k - 1] if k > 0 else None
        next_p = vpos[k] if k < len(vpos) else None
        lo = bounds[prev_p][0] if prev_p is not None else None
        hi = bounds[next_p][0] if next_p is not None else None
        bounded = lo is not None and hi is not None
        if by_perek:
            ch = ref[0]
            if lo is None or psegs[prev_p][0][0] != ch:
                lo, bounded = by_chapter[ch][0], False
            if hi is None or psegs[next_p][0][0] != ch:
                hi, bounded = by_chapter[ch][-1], False
        else:
            if not bounded or rsegs[lo][0][0] != rsegs[hi][0][0]:
                continue
        toks = tokens(x)
        text = find(toks[:2], lo, hi) if len(toks) >= 2 or (toks and toks[0][1] and len(toks[0][0]) >= 2) else []
        if bounded and rsegs[lo][0][:2] == rsegs[hi][0][:2]:
            if len(text) == 1:
                filled[p] = (text[0][0], toks[:2], text[0][1], 'range-text')
            else:
                # Both neighbours comment on this halakha; anchor after the earlier one.
                op = toks[:2] if len(toks) >= 2 else toks[:1]
                if not op:
                    continue
                filled[p] = (lo, op, ' '.join(rsegs[lo][1].split()[:4]), 'range-halakha')
        elif len(text) == 1:
            filled[p] = (text[0][0], toks[:2], text[0][1], 'range-text')
    return filled


_ROWS = None


def sefaria_links(t):
    global _ROWS
    if _ROWS is None:
        _ROWS = []
        for path in sorted(glob.glob(os.path.join(B, 'links', 'links*.csv'))):
            with open(path, encoding='utf-8', newline='') as f:
                for r in csv.reader(f):
                    if len(r) >= 2 and ('Pilpula Charifta on ' in r[0] or 'Pilpula Charifta on ' in r[1]):
                        _ROWS.append((r[0], r[1]))
    out = collections.defaultdict(set)
    for a, b in _ROWS:
        if a.startswith('Rosh on'):
            a, b = b, a
        if a.startswith(f'Pilpula Charifta on {t} ') and b.startswith(f'Rosh on {t} '):
            out[tuple(int(x) for x in a.rsplit(' ', 1)[1].split(':'))].add(tuple(int(x) for x in b.rsplit(' ', 1)[1].split(':')))
    return out


TRACTATES = ['Bava Metzia', 'Avodah Zarah', 'Bava Batra', 'Makkot', 'Sanhedrin', 'Shevuot']


def emit():
    rows, report = [], {}
    for t in TRACTATES:
        psegs, rsegs, verified, filled = build(t)
        sef = sefaria_links(t)
        st = collections.Counter()
        vpos = sorted(set(verified) | set(filled))
        allv = {**verified, **filled}
        for p, (ref, x) in enumerate(psegs):
            have = sef.get(ref, set())
            cref = f'Pilpula Charifta on {t} {ref[0]}:{ref[1]}'
            if p in allv:
                i, toks, guard, ev = allv[p]
                tgt = rsegs[i][0]
                if t != 'Bava Metzia' and any(h[:2] == tgt[:2] for h in have):
                    st['sefaria-agrees'] += 1
                    continue
                opening = ' '.join(c for c, _ in toks)
                rows.append((t, cref, f'Rosh on {t} {tgt[0]}:{tgt[1]}:{tgt[2]}', opening, guard, ev))
                st[ev + (':replaces' if have else ':new')] += 1
                continue
            if t == 'Bava Metzia':
                st['hadran' if is_hadran(x) else 'unlinked'] += 1
                continue
            if not have:
                st['hadran' if is_hadran(x) else 'unlinked-no-sefaria'] += 1
                continue
            # Unproven segment with Sefaria links: drop them when they leave the proven range.
            k = bisect.bisect_left(vpos, p)
            if 0 < k < len(vpos):
                lo, hi = rsegs[allv[vpos[k - 1]][0]][0][:2], rsegs[allv[vpos[k]][0]][0][:2]
                if lo[0] == hi[0] and not any(lo <= h[:2] <= hi for h in have):
                    rows.append((t, cref, '-', '-', '-', 'out-of-range'))
                    st['out-of-range:dropped'] += 1
                    continue
            st['sefaria-kept-unproven'] += 1
        report[t] = (len(psegs), dict(sorted(st.items())))
    return rows, report


if __name__ == '__main__':
    rows, report = emit()
    for t, r in report.items():
        print(t, r, file=sys.stderr)
    cur = None
    for t, a, b, o, g, ev in sorted(rows, key=lambda r: (TRACTATES.index(r[0]), tuple(int(x) for x in r[1].rsplit(' ', 1)[1].split(':')))):
        if t != cur:
            print(f'# {t}')
            cur = t
        print(f'{a}	{b}	{o}	{g}	{ev}')
