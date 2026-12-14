"""Build the review items for the TOWER review GUI, as one JSON per task."""
import csv, sys, json, collections, os
csv.field_size_limit(sys.maxsize)
T = os.path.dirname(os.path.abspath(__file__))
P = "/Users/sinairusinek/Documents/GitHub/Dybbuk/Zylbercweig/people"
TOMER = T  # new_links.tsv lives beside the other TOWER outputs

def rows(p, **kw):
    with open(p, encoding='utf-8') as f:
        return list(csv.DictReader(f, delimiter='\t', **kw))

m = {r['mention_id']: r for r in rows(P+"/mentions_all.tsv")}
hub = {r['hub_id']: r for r in rows(P+"/person_hub.tsv")}
out = {}

# ---------- TASK 1: dedupe clusters (judged) ----------
pre = collections.OrderedDict()
for r in rows(T+"/new_person_duplicates_prefiltered.tsv"):
    pre.setdefault(r['cluster_id'], []).append(r)

verdicts = {}
for tag in ("flash", "pro"):
    p = f"{T}/verdicts_{tag}.json"
    if os.path.exists(p):
        for v in json.load(open(p))['verdicts']:
            verdicts.setdefault(v['cluster'], {})[tag] = v

def groups_signature(v):
    """canonical partition: sorted tuple of sorted id-tuples -> comparable between judges"""
    if not v or not v.get('groups'): return None
    return tuple(sorted(tuple(sorted(g.get('ids', []))) for g in v['groups']))

dedupe = []
for cid, rs in pre.items():
    jj = verdicts.get(cid, {})
    sigs = {t: groups_signature(v) for t, v in jj.items()}
    present = [t for t in ('flash','pro') if sigs.get(t)]
    agree = len(present) == 2 and sigs['flash'] == sigs['pro']
    tier = rs[0]['prefilter_tier']
    # routing: rules veto first, then judge agreement
    if tier == 'auto-no':
        route, why = 'auto', 'placeholder name - not a person'
    elif tier == 'needs-check':
        route, why = 'human', 'rule flag: ' + rs[0]['prefilter_flags']
    elif agree and len(present) == 2:
        nsplit = len(sigs['flash'])
        route, why = 'auto', f'both judges agree ({nsplit} person{"s" if nsplit>1 else ""})'
    elif len(present) == 2:
        route, why = 'human', 'judges disagree'
    else:
        route, why = 'human', 'not judged'
    dedupe.append({
        'task': 'dedupe', 'item': cid, 'route': route, 'why': why,
        'reason': rs[0]['reason'], 'tier': tier, 'flags': rs[0]['prefilter_flags'],
        'prefilled': rs[0]['same_person'], 'prefilled_note': rs[0]['note'],
        'mentions': [{
            'id': r['new_person_id'], 'mention_id': r['mention_id'],
            'name': r['mention_name'], 'full_name': r['full_name'],
            'entry': r['host_name'], 'host_hub_id': r['host_hub_id'],
            'sentence': r['sentence'], 'date': r['date'],
            'desc': (m.get(r['mention_id'], {}).get('person_description') or '')[:200],
            'gender': m.get(r['mention_id'], {}).get('gender') or '',
            'place': m.get(r['mention_id'], {}).get('rel_place_settlement') or '',
        } for r in rs],
        'judges': {t: {'groups': v.get('groups', []), 'reason': v.get('reason',''),
                       'needs_human': v.get('needs_human')} for t, v in jj.items()},
    })
out['dedupe'] = dedupe

# ---------- TASK 2: conflicts with the LLM checker ----------
nl_path = T+"/new_links.tsv"
conflicts = []
if os.path.exists(nl_path):
    for r in rows(nl_path):
        if r['status'] != 'differs' or r['existing_label_tier'] != 'checked':
            continue
        src = m.get(r['mention_id'], {})
        old = hub.get(r['existing_label'], {})
        new = hub.get(r['target_hub_id'], {})
        conflicts.append({
            'task': 'conflict', 'item': r['mention_id'], 'route': 'human',
            'why': 'TOWER disagrees with the LLM checker',
            'name': r['mention_name'], 'link_type': r['link_type'],
            'confidence': r['confidence'], 'judge': r['judge'],
            'judge_reason': r['judge_reason'],
            'entry': src.get('host_heading') or '', 'desc': src.get('person_description') or '',
            'sentence': (src.get('relation_sentence') or '')[:400],
            'relation': src.get('relation_specific') or '',
            'place': src.get('rel_place_settlement') or '', 'date': src.get('rel_date_start') or '',
            'existing_hub': r['existing_label'],
            'existing_heading': old.get('canonical_heading', ''),
            'existing_dates': f"{old.get('birth_date','')}–{old.get('death_date','')}".strip('–'),
            'tower_hub': r['target_hub_id'],
            'tower_heading': new.get('canonical_heading', ''),
            'tower_dates': f"{new.get('birth_date','')}–{new.get('death_date','')}".strip('–'),
        })
out['conflict'] = conflicts

# ---------- TASK 3: cross-cluster merges ----------
cc = []
p = T+"/cross_cluster_candidates.json"
if os.path.exists(p):
    for o in json.load(open(p)):
        def side(c):
            rs = pre.get(c, [])
            return {'cluster': c, 'n': len(rs),
                    'names': sorted({r['full_name'] for r in rs}),
                    'rows': [{'name': r['full_name'], 'entry': r['host_name'],
                              'sentence': r['sentence'][:220]} for r in rs[:6]]}
        cc.append({'task': 'crosscluster',
                   'item': f"{o['cluster_a']}+{o['cluster_b']}", 'route': 'human',
                   'why': f"skeleton distance {o['skeleton_distance']}"
                          + (' + GENDER CONFLICT' if o['gender_conflict'] else ''),
                   'distance': o['skeleton_distance'], 'gender_conflict': o['gender_conflict'],
                   'a': side(o['cluster_a']), 'b': side(o['cluster_b'])})
out['crosscluster'] = cc

# answers already given (from the GUI store) mark items done so they leave the deck;
# `unsure` is not an answer and the item stays open.
ansp = T+"/answers_export.json"
if os.path.exists(ansp):
    prior = {}
    for a in json.load(open(ansp)):
        a = a.get('data', a)
        if a.get('verdict') != 'unsure':
            prior[(a['task'], a['item'])] = a
    for task, items in out.items():
        for it in items:
            a = prior.get((it['task'], it['item']))
            if a:
                it['route'] = 'auto'
                it['why'] = f"answered {a['verdict']} by {a.get('reviewer','')}"
                it['answered'] = a['verdict']

json.dump(out, open(T+"/review_items.json", "w"), ensure_ascii=False)
for k, v in out.items():
    r = collections.Counter(x['route'] for x in v)
    print(f"  {k}: {len(v)} items  (auto {r['auto']}, human {r['human']})")
print("\nwrote review_items.json",
      f"{os.path.getsize(T+'/review_items.json')/1e6:.1f} MB")
