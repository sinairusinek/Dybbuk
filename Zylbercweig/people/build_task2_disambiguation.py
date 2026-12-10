#!/usr/bin/env python3
"""Build the task-2 question-1 disambiguation list: for each file-2 mention whose
name matches at least one existing hub, show the mention in context beside each
matching hub's ENTRY OPENING -- Zylbercweig's formulaic "geboyrn [year] in [place]
... foter --" line, which is what actually decides identity (R2-0004 showed the
candidate chips do not).

Mentions with no name match at all are reported separately as machine-decidable
`no_hub`. Nothing here is a decision; every row is for a human to confirm.
"""
import csv,sys,json,re,collections,pathlib
csv.field_size_limit(sys.maxsize)
# data.json = the round-2 artifact's published queue file; fetch it with the
# Artifact tool (action=read, path=data.json) and pass the directory holding it.
import argparse
_ap=argparse.ArgumentParser(description=__doc__)
_ap.add_argument('pagedir',help="directory containing the artifact's data.json")
_ap.add_argument('-o','--outdir',default='.',help='where to write the four TSVs')
_a=_ap.parse_args()
P=pathlib.Path(_a.pagedir)
Q=pathlib.Path(__file__).resolve().parent

D=json.loads((P/'data.json').read_text()); items=D['items']; HUBS=D['hubs']
entries={r['person_id']:r for r in csv.DictReader(open(Q/'entry_texts.tsv',newline=''),delimiter='\t')}
hubrows={r['hub_id']:r for r in csv.DictReader(open(Q/'person_hub.tsv',newline=''),delimiter='\t')}

NIK=re.compile('[֑-ׇ]')
def strip(s): return NIK.sub('',s or '')
def norm(s):
    s=strip(s).replace('־',' ').replace('-',' ')
    s=re.sub(r'[\[\](),.;:"\'?!]',' ',s)
    return re.sub(r'\s+',' ',s).strip()
def toks(s): return [t for t in norm(s).split() if len(t)>2]

# index every hub by its name tokens (heading + known surfaces)
idx=collections.defaultdict(set)
hubname={}
for h in HUBS:
    hubname[h['id']]=h['name']
    for t in set(toks(h['name'])+toks(h.get('s',''))):
        idx[t].add(h['id'])

def opening(hub_id,n=300):
    h=hubrows.get(hub_id)
    if not h: return '',''
    for pid in [x for x in (h.get('entry_person_ids') or '').split('|') if x]:
        e=entries.get(pid)
        if e and (e.get('entry_text') or '').strip():
            return pid, re.sub(r'\s+',' ',e['entry_text']).strip()[:n]
    return '',''

def hubmeta(hub_id):
    h=hubrows.get(hub_id) or {}
    return h.get('birth_date',''), h.get('death_date',''), h.get('volumes','')

t2=[i for i,v in items.items() if v['tasks'].get('hubsearch')]
rows=[]; nohub=[]; toocommon=[]
for it in sorted(t2):
    v=items[it]
    # the name to search: the entry's full form if the extraction found one, else the bare mention
    surface=v.get('in_entry_full_form') or v['mention_name']
    tk=toks(surface)
    cands=set.intersection(*[idx.get(t,set()) for t in tk]) if tk else set()
    # Back-off: a full form like "Yehudit Morgenstern" takes the surname from the
    # father, so the ALL-tokens match finds nothing even though the lexicon holds
    # several Yehudits (R2-0004). Fall back to the bare mention so the homonyms are
    # shown and can be ruled out from their entry openings, as a reviewer must.
    match_mode='full_form_all_tokens'
    if not cands:
        bt=toks(v['mention_name'])
        back=set.intersection(*[idx.get(t,set()) for t in bt]) if bt else set()
        if back:
            cands=back; match_mode='mention_name_backoff'
    cands.discard(v['host_card']['hub_id'])          # the host is question 2, not question 1
    fam=(v.get('relation_category')=='Family')
    base=dict(item=it, mention_name=v['mention_name'],
              in_entry_full_form=v.get('in_entry_full_form',''),
              host_hub_id=v['host_hub_id'], host_heading=v['host_heading'],
              relation_category=v.get('relation_category',''),
              extracted_relation=(v['tasks'].get('family') or {}).get('extracted_relation',''),
              relation_sentence=re.sub(r'\s+',' ',v.get('relation_sentence') or '').strip(),
              round1_note=(v['tasks']['hubsearch'] or {}).get('round1_note',''),
              n_name_matches=len(cands), match_mode=match_mode)
    # Tiering. A bare one-word mention with no in-entry full form matches on a
    # given name alone; above a handful of hits that is name noise, not a candidate
    # set, and no reviewer can settle it from the lexicon. Those go to their own
    # file as "unresolvable from the name" rather than wasting review time.
    bare = len(toks(surface if match_mode=='full_form_all_tokens' else v['mention_name']))<=1
    if not cands:
        base['tier']='no_name_match'; nohub.append(base); continue
    if bare and len(cands)>4:
        base['tier']='name_too_common'; toocommon.append(base); continue
    for hid in sorted(cands):
        pid,op=opening(hid)
        b,d,vol=hubmeta(hid)
        r=dict(base); r.update(cand_hub_id=hid, cand_heading=hubname.get(hid,''),
            cand_birth=b, cand_death=d, cand_volumes=vol, cand_entry_person_id=pid,
            cand_entry_opening=op, same_person='', notes='')
        rows.append(r)

# host openings, for the kin half -- one row per item
hostrows=[]
for it in sorted(t2):
    v=items[it]; hid=v['host_card']['hub_id']; pid,op=opening(hid)
    hostrows.append(dict(item=it, mention_name=v['mention_name'],
        in_entry_full_form=v.get('in_entry_full_form',''),
        relation_category=v.get('relation_category',''),
        extracted_relation=(v['tasks'].get('family') or {}).get('extracted_relation',''),
        relation_sentence=re.sub(r'\s+',' ',v.get('relation_sentence') or '').strip(),
        host_hub_id=hid, host_heading=v['host_heading'],
        host_entry_person_id=pid, host_entry_opening=op,
        relation_confirmed='', notes=''))

def wr(path,flds,data):
    with open(path,'w',newline='',encoding='utf-8') as f:
        w=csv.DictWriter(f,fieldnames=flds,delimiter='\t',extrasaction='ignore',
                         quoting=csv.QUOTE_NONE,escapechar='',quotechar='')
        w.writeheader()
        for r in data:
            w.writerow({k:str(r.get(k,'') or '').replace('\t',' ').replace('\n',' ').replace('\r',' ') for k in flds})

F1=['item','mention_name','in_entry_full_form','relation_category','extracted_relation','relation_sentence',
    'round1_note','n_name_matches','match_mode','match_mode','cand_hub_id','cand_heading','cand_birth','cand_death','cand_volumes',
    'cand_entry_person_id','cand_entry_opening','same_person','notes']
F2=['item','mention_name','in_entry_full_form','relation_category','extracted_relation','relation_sentence',
    'round1_note','n_name_matches','match_mode','tier']
F3=['item','mention_name','in_entry_full_form','relation_category','extracted_relation','relation_sentence',
    'host_hub_id','host_heading','host_entry_person_id','host_entry_opening','relation_confirmed','notes']
out=pathlib.Path(_a.outdir); out.mkdir(parents=True,exist_ok=True)
wr(out/'task2_q1_disambiguation.tsv',F1,rows)
wr(out/'task2_q1_no_name_match.tsv',F2,nohub)
wr(out/'task2_q1_name_too_common.tsv',F2,toocommon)
wr(out/'task2_q2_host_relations.tsv',F3,hostrows)

its=sorted({r['item'] for r in rows})
print('ITEMS WITH >=1 NAME MATCH : %d  (%d candidate rows)'%(len(its),len(rows)))
print('ITEMS WITH NO NAME MATCH  : %d  -> machine-decidable no_hub'%len(nohub))
print('NAME TOO COMMON (bare)    : %d  -> not settleable from the name'%len(toocommon))
print('HOST-RELATION ROWS        : %d'%len(hostrows))
print()
print('matches per item:',collections.Counter(r['n_name_matches'] for r in rows if True and False) or '')
pc=collections.Counter()
for i in its: pc[[r['n_name_matches'] for r in rows if r['item']==i][0]]+=1
print('items by n_name_matches:',sorted(pc.items()))
print('candidate rows missing an entry opening:',sum(1 for r in rows if not r['cand_entry_opening']))
print('of the matched items, Family-category:',sum(1 for i in its if [r['relation_category'] for r in rows if r['item']==i][0]=='Family'))
