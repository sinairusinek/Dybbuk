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

# The answers carry ids only; names, hubs and relations come from the items.
ITEMS = {(t, it['item']): it
         for t, its in json.load(open(T+"/review_items.json")).items() for it in its}

def decide(task, r, table):
    """The decision for a verdict. An unknown verdict stops the run: writing it
    with an empty decision would lose the answer silently."""
    if r['verdict'] not in table:
        sys.exit(f"!! {task} {r['item']}: no rule for verdict {r['verdict']!r}; "
                 f"add one before applying")
    return table[r['verdict']]

# Check every later-queue verdict BEFORE anything is written: a stop halfway
# would leave some files updated and others not.
RULES = {
    # both = the mention names both people; one_person = the records are duplicates
    'conflict': {'same': 'tower_right', 'different': 'checker_right',
                 'both': 'link_both', 'one_person': 'merge_hubs',
                 'eponym': 'eponymous_org', 'unsure': ''},
    # group = the relation holds for everyone meant; ONE group mention, no persons made
    'kin': {'same': 'relation_ok', 'different': 'relation_wrong',
            'group': 'relation_ok_group', 'unsure': ''},
    'sameas': {'same': 'merge_ok', 'different': 'keep_apart', 'unsure': ''},
    # reversed = the heading is the pen name and this is the real name
    'penname': {'same': 'confirmed', 'different': 'not_a_pen_name',
                'other_person': 'someone_elses', 'role': 'role_name',
                'reversed': 'real_name_of_heading', 'unsure': ''},
}
for _t, _table in RULES.items():
    for _r in by_task[_t]:
        decide(_t, _r, _table)
        _it = ITEMS.get((_t, _r['item']))
        if _it is None:
            sys.exit(f"!! {_t} {_r['item']}: no such item in review_items.json")
        if _r['verdict'] in ('both', 'one_person') and not (
                _it['existing_hub'] and _it['tower_hub']):
            sys.exit(f"!! {_t} {_r['item']}: {_r['verdict']!r} needs two hubs")
        # KIN-/SAME- ids are positional: a rebuilt queue can give one to another mention
        if _r.get('mention_id') and _it.get('mention_id') != _r['mention_id']:
            sys.exit(f"!! {_t} {_r['item']}: answered for {_r['mention_id']}, "
                     f"but the item is now {_it.get('mention_id')}")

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
# Flagged for re-review (Sinai 2026-12-27): Judith's note says two people, her verdict
# says same. Held back until an answer saved after the flag replaces it; the GUI's
# "⚑ Flagged" view (b25) shows exactly these. Keep in step with FLAGGED in the GUI.
FLAG_HOLD, FLAGGED_AT = {'DUP-0068', 'DUP-0351', 'DUP-0460', 'DUP-0461', 'DUP-0492'}, '2026-12-27T07:30'
for k in sorted(FLAG_HOLD):
    if k in ded and ded[k].get('reviewed_at', '') < FLAGGED_AT:
        print(f"HELD {k}: flagged for re-review, answer of {ded[k].get('reviewed_at','')[:10]} not applied")
        del ded[k]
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
    base = {'group': r['item'],
            'mention_name': ITEMS.get(('notperson', r['item']), {}).get('name', ''),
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

# ---- checker conflicts ----
cdec, cop, merges_h = [], [], {}
for r in sorted(by_task['conflict'], key=lambda x: x['item']):
    it = ITEMS[('conflict', r['item'])]
    eh, th = it['existing_hub'], it['tower_hub']
    d = decide('conflict', r, RULES['conflict'])
    rec = {'mention_id': r['item'], 'mention_name': it['name'], 'decision': d,
           # merge_hubs leaves link_to empty: the surviving hub is not chosen yet
           'link_to': {'tower_right': th, 'checker_right': eh,
                       'link_both': f"{eh}|{th}"}.get(d, ''),
           'existing_hub': eh, 'existing_heading': it['existing_heading'],
           'tower_hub': th, 'tower_heading': it['tower_heading'],
           'tower_link_type': it['link_type'], 'verdict': r['verdict'],
           'note': r.get('note', ''), 'reviewer': r.get('reviewer', ''),
           'reviewed_at': r.get('reviewed_at', '')}
    (cop if r['verdict'] == 'unsure' else cdec).append(rec)
    if d == 'merge_hubs':
        merges_h.setdefault(tuple(sorted((eh, th))), []).append(rec)
    elif d == 'eponymous_org':
        epo.append(dict(rec, group=it['name']))
fn_cf = ['mention_id', 'mention_name', 'decision', 'link_to', 'existing_hub',
         'existing_heading', 'tower_hub', 'tower_heading', 'tower_link_type',
         'verdict', 'note', 'reviewer', 'reviewed_at']
write_rows(T + "/conflict_decided.tsv", fn_cf, cdec)
write_rows(T + "/conflict_open.tsv", fn_cf, cop)
heads = {h: n for it in (i for (t, _), i in ITEMS.items() if t == 'conflict')
         for h, n in ((it['existing_hub'], it['existing_heading']),
                      (it['tower_hub'], it['tower_heading'])) if h}
write_rows(T + "/conflict_hub_merges.tsv",
           ['hub_a', 'heading_a', 'hub_b', 'heading_b', 'mention_ids', 'notes', 'reviewers'],
           [{'hub_a': a, 'heading_a': heads[a], 'hub_b': b, 'heading_b': heads[b],
             'mention_ids': ' | '.join(x['mention_id'] for x in v),
             'notes': ' | '.join(x['note'] for x in v if x['note']),
             'reviewers': ' | '.join(sorted({x['reviewer'] for x in v}))}
            for (a, b), v in sorted(merges_h.items())])
print(f"\nconflicts: {len(cdec)} decided "
      f"{dict(collections.Counter(x['decision'] for x in cdec))}, {len(cop)} returned; "
      f"{len(merges_h)} hub merges proposed")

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

for task, extra in (('kin', ['link_type', 'relation', 'entry', 'tower_hub']),
                    ('sameas', [])):
    dec, op = [], []
    for r in sorted(by_task[task], key=lambda x: x['item']):
        it = ITEMS[(task, r['item'])]
        rec = {'item': r['item'], 'mention_id': it['mention_id'],
               'mention_name': it['name'], 'verdict': r['verdict'],
               'decision': decide(task, r, RULES[task]),
               **{k: it[k] for k in extra},
               'note': r.get('note', ''), 'reviewer': r.get('reviewer', ''),
               'reviewed_at': r.get('reviewed_at', '')}
        (op if r['verdict'] == 'unsure' else dec).append(rec)
    fn = ['item', 'mention_id', 'mention_name', 'decision', *extra, 'verdict',
          'note', 'reviewer', 'reviewed_at']
    write_rows(T + f"/{task}_decided.tsv", fn, dec)
    write_rows(T + f"/{task}_open.tsv", fn, op)
    print(f"{task}: {len(dec)} decided, {len(op)} returned as unsure")

# ---- pen names (not TOWER: the unconfirmed rows of ../pseudonyms_curated.tsv) ----
# Only a confirmation is written back, as confirmed_by. Every other answer needs a
# follow-up (drop the row, move it to its real owner, choose an alias_kind), so it stays
# in pennames_decided.tsv. Two reviewers on one name: the latest answer counts.
pn = {}
for r in sorted(by_task['penname'], key=lambda x: x.get('reviewed_at', '')):
    pn[r['item']] = r
pdec, pop = [], []
for item, r in sorted(pn.items()):
    it = ITEMS[('penname', item)]
    (pop if r['verdict'] == 'unsure' else pdec).append({
        'item': item, 'hub_id': it['hub_id'], 'person': it['person'],
        'name': it['name'], 'decision': decide('penname', r, RULES['penname']),
        'verdict': r['verdict'], 'note': r.get('note', ''),
        'reviewer': r.get('reviewer', ''), 'reviewed_at': r.get('reviewed_at', '')})
fn_pn = ['item', 'hub_id', 'person', 'name', 'decision', 'verdict', 'note',
         'reviewer', 'reviewed_at']
write_rows(T + "/pennames_decided.tsv", fn_pn, pdec)
write_rows(T + "/pennames_open.tsv", fn_pn, pop)
p3 = os.path.join(os.path.dirname(T), "pseudonyms_curated.tsv")
raw = open(p3, encoding='utf-8', newline='').read()
eol = '\r\n' if '\r\n' in raw else '\n'
rs3 = list(csv.DictReader(raw.splitlines(), delimiter='\t'))
ours = {(it['hub_id'], it['name']) for (t, _), it in ITEMS.items() if t == 'penname'}
ok = {(x['hub_id'], x['name']): x['reviewer'] for x in pdec if x['decision'] == 'confirmed'}
changed = 0
for row in rs3:
    k = (row['hub_id'], row['alias_form'])
    if k in ours and row['confirmed_by'] != ok.get(k, ''):   # also clears a withdrawn one
        row['confirmed_by'] = ok.get(k, ''); changed += 1
if changed:
    with open(p3, 'w', encoding='utf-8', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rs3[0]), delimiter='\t', lineterminator=eol)
        w.writeheader(); w.writerows(rs3)
print(f"pen names: {len(pdec)} decided "
      f"{dict(collections.Counter(x['decision'] for x in pdec))}, {len(pop)} returned; "
      f"confirmed_by changed on {changed} rows")
