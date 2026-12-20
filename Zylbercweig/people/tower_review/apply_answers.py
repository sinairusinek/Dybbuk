"""Apply reviewer answers from the GUI's store into durable TSVs.

`unsure` is NOT an answer: those items return to the queue. Memory's rule --
an `unsure` usually means the GUI lacked the right option -- so each one is
recorded with its reason-to-revisit rather than silently dropped.
"""
import csv, json, sys, os, collections
csv.field_size_limit(sys.maxsize)
T = os.path.dirname(os.path.abspath(__file__))

ans = json.load(open(T+"/answers_export.json"))
rows = [a['data'] if 'data' in a else a for a in ans]
by_task = collections.defaultdict(list)
for r in rows:
    by_task[r['task']].append(r)

# ---- cross-cluster ----
cc = {o['cluster_a']+'+'+o['cluster_b']: o
      for o in json.load(open(T+"/cross_cluster_candidates.json"))}
out, returned = [], []
for r in sorted(by_task['crosscluster'], key=lambda x: x['item']):
    o = cc.get(r['item'])
    if not o:
        print("  !! no candidate row for", r['item']); continue
    rec = {
        'cluster_a': o['cluster_a'], 'cluster_b': o['cluster_b'],
        'merge': {'same':'yes','different':'no'}.get(r['verdict'],''),
        'verdict': r['verdict'],
        'names_a': ' | '.join(o['names_a']), 'names_b': ' | '.join(o['names_b']),
        'n_a': o['n_a'], 'n_b': o['n_b'],
        'skeleton_distance': o['skeleton_distance'],
        'gender_conflict': 'yes' if o['gender_conflict'] else '',
        'note': r.get('note',''), 'reviewer': r.get('reviewer',''),
        'reviewed_at': r.get('reviewed_at',''),
    }
    (returned if r['verdict'] == 'unsure' else out).append(rec)

fn = ['cluster_a','cluster_b','merge','verdict','names_a','names_b','n_a','n_b',
      'skeleton_distance','gender_conflict','note','reviewer','reviewed_at']
def write(path, recs):
    with open(path,'w',encoding='utf-8',newline='') as f:
        w = csv.DictWriter(f, fieldnames=fn, delimiter='\t', lineterminator='\r\n')
        w.writeheader(); w.writerows(recs)

write(T+"/cross_cluster_decided.tsv", out)
write(T+"/cross_cluster_open.tsv", returned)

merges = [r for r in out if r['merge']=='yes']
keeps  = [r for r in out if r['merge']=='no']
print(f"cross-cluster: {len(out)} decided ({len(merges)} merge, {len(keeps)} keep apart), "
      f"{len(returned)} returned to the queue")
print("\nMERGE (one person, two clusters):")
for r in merges:
    print(f"  {r['cluster_a']}+{r['cluster_b']}  {r['n_a']}+{r['n_b']} mentions  {r['names_a'][:46]}")
print("\nRETURNED as unsure:")
for r in returned:
    print(f"  {r['cluster_a']}+{r['cluster_b']}  {r['names_a'][:34]} / {r['names_b'][:34]}")

# ---- dedupe answers (carried into the prefiltered file) ----
# A cluster verdict is one yes/no over every mention in it. Where the reviewer's note
# says SOME mentions are one person and one is not, writing that yes/no to every row
# records a merge (or a split) the reviewer explicitly denied. These carry a value per
# mention instead: the mentions that stay together are 'yes', the odd one out is 'no'.
PARTIAL = {
    # Judith 2026-12-17: 1, 3, 4 = the Folksbine director; 2 = Jacob H. Fishman, Shanghai
    'DUP-0107': {'NEWP-02814': 'no'},
    # Judith 2026-12-17: all Jacob P. Adler except his cousin, the painter Jacob Adler
    'DUP-0114': {'NEWP-08143': 'no'},
}
ded = {r['item']: r for r in by_task['dedupe']}
if ded:
    p = T+"/new_person_duplicates_prefiltered.tsv"
    rs = list(csv.DictReader(open(p, encoding='utf-8'), delimiter='\t'))
    hdr = list(rs[0].keys())
    n = 0
    for row in rs:
        a = ded.get(row['cluster_id'])
        if not a or a['verdict'] == 'unsure':   # unsure stays open
            continue
        row['same_person'] = {'same':'yes','different':'no'}.get(a['verdict'], '')
        if row['cluster_id'] in PARTIAL:
            row['same_person'] = PARTIAL[row['cluster_id']].get(row['new_person_id'], 'yes')
        row['note'] = (a.get('note') or row['note'] or
                       f"reviewed by {a.get('reviewer','')} {a.get('reviewed_at','')}")
        n += 1
    with open(p,'w',encoding='utf-8',newline='') as f:
        w = csv.DictWriter(f, fieldnames=hdr, delimiter='\t', lineterminator='\r\n')
        w.writeheader(); w.writerows(rs)
    print(f"\ndedupe: wrote {n} rows into new_person_duplicates_prefiltered.tsv "
          f"({len([1 for a in ded.values() if a['verdict']=='unsure'])} unsure left open)")

# ---- name corrections ----
# A verdict settles whether two mentions are one person; it does NOT repair a
# full_name the extractor inferred. In 119 of 1,487 mentions full_name differs
# from the words on the page, and where the cluster turns out to hold two people
# the inferred name is usually the WRONG person's (DUP-0311: the father carried
# his daughter's name). So a correction typed with the verdict is applied here,
# to full_name in the duplicates file, and logged with its evidence.
fixes = []
for r in rows:
    for nid, newname in (r.get('name_fixes') or {}).items():
        fixes.append({'new_person_id': nid, 'corrected_full_name': newname,
                      'cluster_id': r['item'], 'verdict': r['verdict'],
                      'reviewer': r.get('reviewer',''), 'reviewed_at': r.get('reviewed_at',''),
                      'note': r.get('note','')})
if fixes:
    p2 = T+"/new_person_duplicates_prefiltered.tsv"
    rs2 = list(csv.DictReader(open(p2, encoding='utf-8'), delimiter='\t'))
    hdr2 = list(rs2[0].keys())
    by_id = {f['new_person_id']: f for f in fixes}
    applied = 0
    for row in rs2:
        f = by_id.get(row.get('new_person_id'))
        if f and row.get('full_name') != f['corrected_full_name']:
            f['was'] = row.get('full_name')
            row['full_name'] = f['corrected_full_name']
            applied += 1
    with open(p2,'w',encoding='utf-8',newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=hdr2, delimiter='\t', lineterminator='\r\n')
        w.writeheader(); w.writerows(rs2)
    fn2 = ['new_person_id','was','corrected_full_name','cluster_id','verdict',
           'reviewer','reviewed_at','note']
    with open(T+"/name_corrections.tsv",'w',encoding='utf-8',newline='') as fh:
        w = csv.DictWriter(fh, fieldnames=fn2, delimiter='\t', lineterminator='\r\n',
                           extrasaction='ignore')
        w.writeheader(); w.writerows(fixes)
    print(f"\nname corrections: {applied} rows repaired, {len(fixes)} logged "
          f"to name_corrections.tsv")
else:
    print("\nname corrections: none recorded")

# ---- the three later queues ----
# Each writes a flat decision TSV; `unsure` is returned, never silently dropped.
# A notperson verdict is GROUPED: one answer covers every mention_id carrying
# that string, so it fans back out to one row per mention here.
def write_rows(path, fieldnames, recs):
    with open(path, 'w', encoding='utf-8', newline='') as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, delimiter='\t',
                           lineterminator='\r\n', extrasaction='ignore')
        w.writeheader(); w.writerows(recs)

# An `eponym` verdict is NOT a person/not-person answer: the string names an org
# built from people's names (אַדלער-סיעראָצקי = Julius Adler + Herman Sierotsky,
# the two directors of the Lodz Scala-Teater). Answering "not a person" would
# drop two real people; "IS a person" would mint one who never existed. So these
# are routed to the eponym layer as candidates instead, carrying the reviewer's
# note, which is where the person names are recorded.
npr, npo, epo = [], [], []
for r in sorted(by_task['notperson'], key=lambda x: x['item']):
    base = {'group': r['item'], 'mention_name': r.get('name', ''),
            'verdict': r['verdict'],
            'is_person': {'different': 'yes', 'same': 'no'}.get(r['verdict'], ''),
            'note': r.get('note', ''), 'reviewer': r.get('reviewer', ''),
            'reviewed_at': r.get('reviewed_at', '')}
    for mid in (r.get('mention_ids') or [r.get('mention_id')] or []):
        if not mid:
            continue
        rec = dict(base, mention_id=mid)
        if r['verdict'] == 'eponym':
            epo.append(rec)
        elif r['verdict'] == 'unsure':
            npo.append(rec)
        else:
            npr.append(rec)
fn_np = ['mention_id', 'group', 'mention_name', 'is_person', 'verdict',
         'note', 'reviewer', 'reviewed_at']
write_rows(T + "/notperson_decided.tsv", fn_np, npr)
write_rows(T + "/notperson_open.tsv", fn_np, npo)
fn_ep = ['mention_id', 'group', 'org_name_yiddish', 'people_named',
         'reviewer', 'reviewed_at']
write_rows(T + "/eponym_candidates.tsv", fn_ep,
           [{'mention_id': x['mention_id'], 'group': x['group'],
             'org_name_yiddish': x['mention_name'],
             'people_named': x['note'],
             'reviewer': x['reviewer'], 'reviewed_at': x['reviewed_at']}
            for x in epo])
if epo:
    print(f"\neponymous orgs: {len(epo)} mention rows over "
          f"{len(set(x['group'] for x in epo))} names -> eponym_candidates.tsv")
    for g in sorted({(x['group'], x['mention_name'], x['note']) for x in epo}):
        print(f"   {g[0]}  {g[1]}  -> {g[2] or '(no people named!)'}")
    missing = [g for g in {(x['group'], x['mention_name'], x['note']) for x in epo}
               if not g[2].strip()]
    if missing:
        print(f"   !! {len(missing)} carry NO people in the note, so the eponym "
              f"layer cannot link them -- send them back")

flag = [x for x in npr if x['is_person'] == 'yes']
print(f"\nnot-a-person: {len(npr)} mention rows decided from "
      f"{len(set(x['group'] for x in npr))} strings "
      f"({len(flag)} flagged as REALLY a person), {len(npo)} returned")
for x in flag[:10]:
    print(f"   PERSON after all: {x['mention_name']}  ({x['mention_id']})")

for task, fname, yes, no in (
        ('kin',    'kin',    'relation_ok', 'relation_wrong'),
        ('sameas', 'sameas', 'merge_ok',    'keep_apart')):
    dec, op = [], []
    for r in sorted(by_task[task], key=lambda x: x['item']):
        rec = {'item': r['item'], 'mention_id': r.get('mention_id', ''),
               'mention_name': r.get('name', ''), 'verdict': r['verdict'],
               'decision': {'same': yes, 'different': no}.get(r['verdict'], ''),
               'note': r.get('note', ''), 'reviewer': r.get('reviewer', ''),
               'reviewed_at': r.get('reviewed_at', '')}
        (op if r['verdict'] == 'unsure' else dec).append(rec)
    fn = ['item', 'mention_id', 'mention_name', 'decision', 'verdict',
          'note', 'reviewer', 'reviewed_at']
    write_rows(T + f"/{fname}_decided.tsv", fn, dec)
    write_rows(T + f"/{fname}_open.tsv", fn, op)
    print(f"{task}: {len(dec)} decided, {len(op)} returned as unsure")
