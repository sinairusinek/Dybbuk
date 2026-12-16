"""Build the citation-author layer from Zylbercweig's endnote apparatus.

WHY THIS EXISTS. 5,921 person-mentions in mentions_all.tsv are empty: no name,
no sentence, no relation. They are not extraction noise. 5,835 of them come from
`host_endnotes`, and every one of those carries a citation signature (an author
separator, a quoted title, a page reference, a year). The extractor ran its
person pass over the bibliography, recognised a byline, and dropped it -- the
mention ids all carry a double hyphen where the name should be.

So the authors are recoverable from the endnote text. They are NOT the same kind
of thing as a person-mention: "cited as an authority on Yiddish theatre" is not
"was a figure in Yiddish theatre", though some are both (Zylbercweig is cited 65
times in his own lexicon). Hence a distinct `author` node that LINKS to a person
hub only where the link is evidenced, rather than minting authors as persons.

    python3 build_author_layer.py      # writes authors.tsv + author_citations.tsv

THREE THINGS MEASURED, NOT ASSUMED:

1. A Hebrew-only identity skeleton collapses every Latin and Cyrillic byline
   into one empty-string cluster -- 698 authors silently merged into "one
   person". skel() is therefore script-aware and never returns a bare key.

2. Variant spellings are the norm, not the exception: אב. קאַהאַן appears in 14
   spellings over 177 citations, ל. פֿאָגעלמאַן in 8. Matching raw strings would
   triple the author count.

3. Strict full-name matching finds only 156 person hubs. It misses obvious ones
   because the byline is "forename surname" while a hub heading is "surname,
   forename", and because Yiddish and Hebrew forenames alternate (יאַנקעוו /
   יעקב באַטאָשאַנסקי are one person, hub D1365). Links are therefore graded:
     full    both names agree            -> strong
     surname surname agrees, uniquely    -> probable, NEEDS REVIEW
     ambig   surname shared by several   -> unresolved, offer candidates
   Nothing above `full` is written as a fact; `surname` is a proposal.
"""
import csv, sys, re, collections, unicodedata, os

csv.field_size_limit(sys.maxsize)
T = os.path.dirname(os.path.abspath(__file__))
PEOPLE = os.path.dirname(T)

FIN = {'ן': 'נ', 'ם': 'מ', 'ך': 'כ',
       'ף': 'פ', 'ץ': 'צ'}
HEB, CYR = r'א-ת', r'Ѐ-ӿ'

def script_of(s):
    if re.search('[' + HEB + ']', s): return 'heb'
    if re.search('[' + CYR + ']', s): return 'cyr'
    if re.search(r'[A-Za-z]', s): return 'lat'
    return 'other'

def strip_marks(s):
    t = unicodedata.normalize('NFD', s)
    t = ''.join(ch for ch in t if not unicodedata.combining(ch))
    return ''.join(FIN.get(ch, ch) for ch in t)

def skel(s):
    sc, t = script_of(s), strip_marks(s)
    if sc == 'heb':   core = re.sub('[^' + HEB + ']', '', t)
    elif sc == 'cyr': core = re.sub('[^' + CYR + ']', '', t).lower()
    elif sc == 'lat': core = re.sub(r'[^A-Za-z]', '', t).lower()
    else:             core = re.sub(r'\s+', '', t)
    return sc + ':' + core if core else ''

OPEN = '„“"“”״'
def parse_author(t):
    """The byline, when present, precedes the first separator. Reject a head that
    opens a quote (a title), is mostly digits (a year range such as 1872—1922) or
    runs long (a sentence)."""
    t = t.strip()
    m = re.search(r'\s[—–-]\s', t)
    if not m: return None
    head = t[:m.start()].strip()
    if not head or head[0] in OPEN: return None
    if len(re.findall(r'\d', head)) >= 4 or len(head) > 40: return None
    head = re.sub(r'^(דר\.|ד״ר|פּראָפ\.|רב|Dr\.|Prof\.)\s+', '', head).strip()
    return head if len(head) >= 2 else None

def is_name(a):
    core = re.sub(r'[^\w' + HEB + CYR + ']', '', a)
    if not core or not re.search('[' + HEB + CYR + 'A-Za-z]', core): return False
    toks = [x for x in re.split(r'[\s.]+', a.strip('[]() ')) if x]
    return not (toks and all(len(x) <= 2 for x in toks))   # initials alone name nobody

# ---------- collect the citations ----------
cites = []
with open(PEOPLE + "/mentions_all.tsv", encoding="utf-8", newline="") as f:
    for r in csv.DictReader(f, delimiter="\t"):
        if (r.get("mention_name") or "").strip():
            continue
        note = (r.get("host_endnotes") or "").strip()
        if not note:
            continue
        a = parse_author(note)
        cites.append({"mention_id": r["mention_id"],
                      "host_heading": (r.get("host_heading_fill") or r.get("host_heading") or "").strip(),
                      "author_surface": a if (a and is_name(a)) else "",
                      "endnote": note})

groups = collections.defaultdict(collections.Counter)
for c in cites:
    if c["author_surface"]:
        k = skel(c["author_surface"])
        if k:
            groups[k][c["author_surface"]] += 1

# ---------- person hubs, indexed both ways ----------
hubs = list(csv.DictReader(open(PEOPLE + "/person_hub.tsv", encoding="utf-8"), delimiter="\t"))
full_idx, sur_idx = collections.defaultdict(dict), collections.defaultdict(dict)
for h in hubs:
    head = h["canonical_heading"]
    for key in {skel(head)}:
        if key: full_idx[key][h["hub_id"]] = h
    if "," in head:
        sur, fore = head.split(",", 1)
        fore = re.sub(r"\[.*?\]", "", fore).strip()
        k = skel((fore + " " + sur).strip())
        if k: full_idx[k][h["hub_id"]] = h
    else:
        sur = head.split()[0] if head.split() else ""
    core = re.sub('[^' + HEB + ']', '', strip_marks(sur))
    if core and len(core) >= 4:
        sur_idx[core][h["hub_id"]] = h

# ---------- one row per author, with a graded link ----------
authors, aid = {}, 0
for k, forms in sorted(groups.items(), key=lambda kv: -sum(kv[1].values())):
    aid += 1
    canon = forms.most_common(1)[0][0]
    cand = full_idx.get(k, {})
    link, tier, hub, note = "", "", "", ""
    if len(cand) == 1:
        hub, link, tier = next(iter(cand)), "same_as_person", "full"
    else:
        toks = [x for x in re.split(r"[\s.]+", canon.strip("[]() ")) if x]
        core = re.sub('[^' + HEB + ']', '', strip_marks(toks[-1])) if toks else ""
        sc = sur_idx.get(core, {}) if core else {}
        if len(sc) == 1:
            hub, link, tier = next(iter(sc)), "same_as_person", "surname"
            note = "surname match only — forename not compared; REVIEW before use"
        elif len(sc) > 1:
            link, tier = "candidates", "ambig"
            hub = "|".join(sorted(sc)[:6])
            note = f"{len(sc)} hubs share this surname — unresolved"
    authors["A-%04d" % aid] = {
        "author_id": "A-%04d" % aid,
        "canonical_name": canon,
        "script": k.split(":", 1)[0],
        "n_citations": sum(forms.values()),
        "n_spellings": len(forms),
        "spellings": "|".join(s for s, _ in forms.most_common()),
        "person_link": link, "link_tier": tier, "person_hub_id": hub,
        "note": note, "skeleton": k,
    }

# ---------- consolidate author rows that resolve to the same person ----------
# A shared hub is strong evidence of one author written several ways: initials
# against a full forename (י. ענטין / יואל ענטין), an honorific (ד"ר יעקב שאצקי),
# or an OCR slip that changes a consonant and so defeats the skeleton
# (יאַנקעוו -> דאַנקעוו / יאַנקען / אַנקעוו, all Batoshanski, hub D1365). 81 hubs are
# claimed by 250 separate rows. They are folded into the row with the most
# citations, keeping every spelling, so the author count is not inflated by
# orthography. Rows with no hub, or an ambiguous one, are left alone: nothing
# there licenses a merge.
merged = {}
byhub = collections.defaultdict(list)
for a in authors.values():
    h = a["person_hub_id"]
    if h and "|" not in h:
        byhub[h].append(a)
for h, group in byhub.items():
    if len(group) < 2:
        continue
    group.sort(key=lambda a: (-a["n_citations"], a["author_id"]))
    keep, rest = group[0], group[1:]
    forms = collections.Counter()
    for a in group:
        for sp in a["spellings"].split("|"):
            if sp: forms[sp] += 1
    keep["n_citations"] = sum(a["n_citations"] for a in group)
    keep["n_spellings"] = len(forms)
    keep["spellings"] = "|".join(forms)
    keep["merged_from"] = "|".join(a["author_id"] for a in rest)
    if any(a["link_tier"] == "full" for a in group):
        keep["link_tier"], keep["person_link"] = "full", "same_as_person"
        keep["note"] = (keep["note"] + "; " if keep["note"] else "") + \
            f"consolidated {len(group)} byline forms on a shared hub"
    for a in rest:
        merged[a["author_id"]] = keep["author_id"]
        a["_dropped"] = True

alias_of = {}
for a in list(authors.values()):
    if a.get("_dropped"):
        alias_of[a["skeleton"]] = merged[a["author_id"]]
        del authors[a["author_id"]]

by_skel = {a["skeleton"]: a["author_id"] for a in authors.values()}
# a consolidated row still has to claim its citations
for sk, target in alias_of.items():
    by_skel.setdefault(sk, target)
    by_skel[sk] = target
for c in cites:
    k = skel(c["author_surface"]) if c["author_surface"] else ""
    c["author_id"] = by_skel.get(k, "")

def write(path, fieldnames, recs):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, delimiter="\t",
                           lineterminator="\n", extrasaction="ignore")
        w.writeheader(); w.writerows(recs)

write(T + "/authors.tsv",
      ["author_id", "canonical_name", "script", "n_citations", "n_spellings",
       "spellings", "person_link", "link_tier", "person_hub_id", "merged_from",
       "note"],
      sorted(authors.values(), key=lambda a: -a["n_citations"]))
write(T + "/author_citations.tsv",
      ["mention_id", "author_id", "author_surface", "host_heading", "endnote"], cites)

tier = collections.Counter(a["link_tier"] for a in authors.values())
print(f"authors.tsv          : {len(authors)} authors")
print(f"author_citations.tsv : {len(cites)} citations "
      f"({sum(1 for c in cites if c['author_id'])} attributed)")
print()
print("person links by tier:")
print(f"   full    (both names agree, strong) : {tier.get('full', 0)}")
print(f"   surname (REVIEW before use)        : {tier.get('surname', 0)}")
print(f"   ambig   (several same surname)     : {tier.get('ambig', 0)}")
print(f"   none    (author-only node)         : {tier.get('', 0)}")
