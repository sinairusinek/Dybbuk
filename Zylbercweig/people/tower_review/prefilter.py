import csv, sys, collections, unicodedata, re, os
csv.field_size_limit(sys.maxsize)
P="/Users/sinairusinek/Documents/GitHub/Dybbuk/Zylbercweig/people"
T=os.path.dirname(os.path.abspath(__file__))

def strip_points(s):
    s = unicodedata.normalize('NFKD', s or '')
    return ''.join(c for c in s if not unicodedata.combining(c))

m = {r['mention_id']: r for r in csv.DictReader(open(P+"/mentions_all.tsv", encoding='utf-8'), delimiter='\t')}
D = list(csv.DictReader(open(T+"/new_person_duplicates.tsv", encoding='utf-8'), delimiter='\t'))
cl = collections.OrderedDict()
for r in D: cl.setdefault(r['cluster_id'], []).append(r)

KIN = set("פאטער טאטע מוטער מאמע עלטערן פרוי ווייב ברודער ברידער שוועסטער זיידע זיידן זיידען באבע זון טאכטער מאן קינד קינדער משפחה פאמיליע קרובים פעטער מומע איידעם שוואגער חתן כלה אלמנה".split())
TITLES = {'מרס','מר','מיסיס','דר','פרוי','הער','פראפ','מיס','ר','רב','הרב','מרת','מיסטער',
          'mr','mrs','ms','dr','prof','miss','reb','rabbi'}
# honorific-like tokens that are titles, not given names (incl. abbreviations with punctuation)
def is_title(t):
    t = t.strip().strip('\'"׳״.,')
    return (not t) or t.lower() in TITLES

# --- CHECK 1: placeholder, not a name
def check1(rs):
    for r in rs:
        if '*' in (r['mention_name'] or '') or '*' in (r['full_name'] or ''):
            return "placeholder-name"
        toks = [t for t in re.split(r'[\s]+', strip_points(r['full_name']).strip()) if t]
        if toks and all(t in KIN for t in toks):
            return "kin-term-only"
    return None

# --- CHECK 2: given names are different NAMES, not spellings
def givens(rs):
    # compare the FULL name with hyphens/spaces normalised and titles+initials dropped,
    # so 'ben-tsion'=='ben tsion' and "r' hilel"=='hilel'; an initial like 'a.' is no evidence.
    out = []
    for r in rs:
        raw = strip_points(r['full_name']).replace('-', ' ')
        toks = [t for t in raw.split() if t and not is_title(t)]
        toks = [t for t in toks if not re.fullmatch(r"[\u05d0-\u05ea]['׳\.]", t)]  # single-letter initials
        out.append(' '.join(toks))
    return out

def editdist(a, b):
    if a == b: return 0
    prev = list(range(len(b)+1))
    for i, ca in enumerate(a, 1):
        cur = [i]
        for j, cb in enumerate(b, 1):
            cur.append(min(prev[j]+1, cur[j-1]+1, prev[j-1]+(ca != cb)))
        prev = cur
    return prev[-1]

def check2(rs):
    gs = [g for g in givens(rs) if g]
    if len(set(gs)) < 2: return None
    worst = None
    for i in range(len(gs)):
        for j in range(i+1, len(gs)):
            a, b = gs[i], gs[j]
            if a == b: continue
            # one name a strict prefix/subset of the other = fuller form, not a different person
            if a in b or b in a: continue
            sa, sb = set(a.split()), set(b.split())
            if sa <= sb or sb <= sa: continue
            # compare the GIVEN name (first token) separately from the whole string:
            # a surname can vary in spelling, a given name differing by >=2 letters is a
            # different name (Lola vs Leah), which the whole-string tolerance would hide.
            ga, gb = a.split()[0], b.split()[0]
            dg = editdist(ga, gb)
            # Yiddish spelling varies in the MATRES (alef/he/vov/yud/ayin); the consonant
            # skeleton does not. Same skeleton = one name spelled two ways; a different
            # skeleton = a different name (Lola has two lameds, Leah one).
            VOWELS = set('\u05d0\u05d4\u05d5\u05d9\u05e2')
            skel = lambda x: ''.join(ch for ch in x if ch not in VOWELS)
            same_skeleton = skel(ga) == skel(gb) and skel(ga) != ''
            if dg >= 2 and not same_skeleton:
                worst = f"names-differ ({a} vs {b})"
                continue
            d = editdist(a, b)
            tol = 1 if max(len(a), len(b)) <= 6 else 2
            if d <= tol: continue
            worst = f"names-differ ({a} vs {b})"
    return worst

# --- CHECK 3: the lives don't match
def check3(rs):
    flags = []
    gset = {(m.get(r['mention_id'], {}).get('gender') or '').strip().lower() for r in rs}
    gset = {g for g in gset if g in ('male', 'female')}
    if len(gset) > 1: flags.append("gender-conflict")
    # honorific present in one name but not another (Mrs X vs X = spouse, not same person)
    hon = [any(t in TITLES for t in strip_points(r['full_name']).split()) for r in rs]
    if any(hon) and not all(hon): flags.append("honorific-mismatch")
    # date spread implausible for one working life
    yrs = []
    for r in rs:
        for src in (r['date'], m.get(r['mention_id'], {}).get('rel_date_start', '')):
            for y in re.findall(r'\b(1[6-9]\d\d)\b', src or ''): yrs.append(int(y))
    if len(yrs) >= 2 and max(yrs)-min(yrs) > 70:
        flags.append(f"date-span-{max(yrs)-min(yrs)}y")
    return "; ".join(flags) or None

rows_out = []
counts = collections.Counter()
for c, rs in cl.items():
    f1, f2, f3 = check1(rs), check2(rs), check3(rs)
    fl = [x for x in (f1, f2, f3) if x]
    verdict = ""
    if f1: verdict = "no"            # not a name at all -> certainly not one person
    tier = ("auto-no" if f1 else "needs-check" if fl else "clean")
    counts[tier] += 1
    for x in fl: counts["flag:"+x.split(" (")[0].split(";")[0]] += 1
    for r in rs:
        rows_out.append({**r, 'prefilter_tier': tier, 'prefilter_flags': "; ".join(fl),
                         'suggested_same_person': verdict})

fn = list(D[0].keys()) + ['prefilter_tier', 'prefilter_flags', 'suggested_same_person']
out = T+"/new_person_duplicates_prefiltered.tsv"
with open(out, 'w', encoding='utf-8', newline='') as f:
    w = csv.DictWriter(f, fieldnames=fn, delimiter='\t', lineterminator='\r\n')
    w.writeheader(); w.writerows(rows_out)

print("clusters:", len(cl), "rows:", len(rows_out))
for k, v in counts.most_common(): print(f"  {k}: {v}")
print("\nwrote:", out)
print("\n--- spot check on the three you reviewed ---")
for c in ('DUP-0030', 'DUP-0187', 'DUP-0207'):
    rs = [r for r in rows_out if r['cluster_id'] == c]
    print(f"  {c}: tier={rs[0]['prefilter_tier']} flags={rs[0]['prefilter_flags']!r}")
