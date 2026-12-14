"""Find NEW-person clusters that should be merged with EACH OTHER.

Tomer's new_person_duplicates.tsv groups mentions WITHIN a cluster, so a person whose
name is spelled two ways across the lexicon lands in two separate clusters and no
per-cluster review can ever join them (e.g. DUP-0024/DUP-0025: Herman Fenigshtein,
spelled פעניגשטיין in one and פענינשטיין in the other -- an OCR gimel/nun confusion).

This pass compares clusters to one another on a consonant skeleton of the full name,
which is stable across Yiddish matres spelling and the commonest OCR letter confusions.
"""
import csv, sys, collections, unicodedata, os, json, re
csv.field_size_limit(sys.maxsize)
T = os.path.dirname(os.path.abspath(__file__))
P = "/Users/sinairusinek/Documents/GitHub/Dybbuk/Zylbercweig/people"

MATRES = set('אהויע')          # alef he vov yud ayin
TITLES = {'מרס','מר','מיסיס','דר','פרוי','הער','פראפ','מיס','ר','רב','הרב','מרת',
          'mr','mrs','ms','dr','prof','miss','reb','rabbi'}
# letters OCR and orthography confuse in this corpus; map to one class
# ONLY final-form normalisation. Letter-shape confusions (samekh/shin, tav/tet) proved far
# too loose -- they matched Spivak to Shapiro -- so identity rests on the real consonants;
# distance<=1 still absorbs a single genuine OCR slip (gimel/nun in Fenigshtein).
CONFUSE = {'ן':'נ','ם':'מ','ך':'כ','ף':'פ','ץ':'צ'}

def strip_points(s):
    s = unicodedata.normalize('NFKD', s or '')
    return ''.join(c for c in s if not unicodedata.combining(c))

def clean_tokens(name):
    raw = strip_points(name).replace('-', ' ').replace('"', ' ').replace("'", ' ')
    toks = [t for t in raw.split() if t]
    toks = [t for t in toks if t.strip('.,') .lower() not in TITLES]
    toks = [t for t in toks if not re.fullmatch(r'[א-ת][׳\'.]?', t)]   # lone initials
    return toks

def skeleton(name):
    """consonant skeleton, final forms + common OCR confusions normalised"""
    out = []
    for t in clean_tokens(name):
        s = ''.join(CONFUSE.get(ch, ch) for ch in t)
        s = ''.join(ch for ch in s if ch not in MATRES)
        if s: out.append(s)
    return ' '.join(out)

def editdist(a, b):
    if a == b: return 0
    prev = list(range(len(b)+1))
    for i, ca in enumerate(a, 1):
        cur = [i]
        for j, cb in enumerate(b, 1):
            cur.append(min(prev[j]+1, cur[j-1]+1, prev[j-1]+(ca != cb)))
        prev = cur
    return prev[-1]

def main():
    m = {r['mention_id']: r for r in csv.DictReader(open(P+"/mentions_all.tsv", encoding='utf-8'), delimiter='\t')}
    rows = list(csv.DictReader(open(T+"/new_person_duplicates_prefiltered.tsv", encoding='utf-8'), delimiter='\t'))
    cl = collections.OrderedDict()
    for r in rows: cl.setdefault(r['cluster_id'], []).append(r)

    # one representative skeleton set per cluster (clusters can hold spelling variants already)
    prof = {}
    for c, rs in cl.items():
        if rs[0]['prefilter_tier'] == 'auto-no':          # placeholders: never merge
            continue
        skels = {skeleton(r['full_name']) for r in rs}
        skels = {s for s in skels if s and len(s.replace(' ', '')) >= 3}   # ignore 1-2 consonant stubs
        if not skels: continue
        genders = {(m.get(r['mention_id'], {}).get('gender') or '').strip().lower() for r in rs}
        prof[c] = {'skels': skels, 'names': sorted({r['full_name'] for r in rs}),
                   'entries': sorted({r['host_name'] for r in rs if r['host_name']}),
                   'genders': {g for g in genders if g in ('male', 'female')},
                   'n': len(rs)}

    # bucket by surname skeleton (last token) to avoid an all-pairs comparison
    buckets = collections.defaultdict(set)
    for c, p in prof.items():
        for s in p['skels']:
            parts = s.split()
            if parts: buckets[parts[-1]].add(c)
            if len(parts) > 1: buckets[parts[0]].add(c)   # name order varies

    pairs = {}
    for key, members in buckets.items():
        members = sorted(members)
        for i in range(len(members)):
            for j in range(i+1, len(members)):
                a, b = members[i], members[j]
                if (a, b) in pairs: continue
                best = None
                for sa in prof[a]['skels']:
                    for sb in prof[b]['skels']:
                        # compare the WHOLE skeleton; a shared surname with a different
                        # given name is a namesake, not a duplicate.
                        pa, pb = sa.split(), sb.split()
                        if len(pa) != len(pb): continue
                        if len(pa) > 1 and editdist(pa[0], pb[0]) > 1: continue
                        d = editdist(sa, sb)
                        tol = 0 if min(len(sa), len(sb)) <= 5 else 1
                        if d <= tol and (best is None or d < best): best = d
                if best is None: continue
                ga, gb = prof[a]['genders'], prof[b]['genders']
                conflict = bool(ga and gb and not (ga & gb))
                pairs[(a, b)] = {'dist': best, 'gender_conflict': conflict}

    out = []
    for (a, b), info in sorted(pairs.items(), key=lambda kv: (kv[1]['dist'], kv[0])):
        out.append({
            'cluster_a': a, 'cluster_b': b,
            'skeleton_distance': info['dist'],
            'gender_conflict': info['gender_conflict'],
            'names_a': prof[a]['names'], 'names_b': prof[b]['names'],
            'n_a': prof[a]['n'], 'n_b': prof[b]['n'],
            'entries_a': prof[a]['entries'][:4], 'entries_b': prof[b]['entries'][:4],
        })
    json.dump(out, open(T+"/cross_cluster_candidates.json", "w"), ensure_ascii=False, indent=1)

    with open(T+"/cross_cluster_candidates.tsv", "w", encoding='utf-8', newline='') as f:
        w = csv.writer(f, delimiter='\t', lineterminator='\r\n')
        w.writerow(['cluster_a','cluster_b','skeleton_distance','gender_conflict',
                    'names_a','names_b','n_a','n_b','entries_a','entries_b','merge','note'])
        for o in out:
            w.writerow([o['cluster_a'], o['cluster_b'], o['skeleton_distance'],
                        'yes' if o['gender_conflict'] else '',
                        ' | '.join(o['names_a']), ' | '.join(o['names_b']), o['n_a'], o['n_b'],
                        ' | '.join(o['entries_a']), ' | '.join(o['entries_b']), '', ''])
    print(f"clusters profiled: {len(prof)}")
    print(f"cross-cluster candidate pairs: {len(out)}")
    print(f"  exact skeleton match (distance 0): {sum(1 for o in out if o['skeleton_distance']==0)}")
    print(f"  near match (distance 1): {sum(1 for o in out if o['skeleton_distance']==1)}")
    print(f"  with a gender conflict: {sum(1 for o in out if o['gender_conflict'])}")
    print(f"\nwrote cross_cluster_candidates.tsv / .json")
    print("\n--- top candidates ---")
    for o in out[:20]:
        g = ' [GENDER CONFLICT]' if o['gender_conflict'] else ''
        print(f"  {o['cluster_a']} x{o['n_a']} + {o['cluster_b']} x{o['n_b']}  d={o['skeleton_distance']}{g}")
        print(f"     A: {' | '.join(o['names_a'])[:72]}")
        print(f"     B: {' | '.join(o['names_b'])[:72]}")

if __name__ == "__main__":
    main()
