"""Add the remaining TOWER review queues to review_items.json.

Three new tasks, each scoped to what a reviewer can actually decide:

  notperson   TOWER says this mention is not a person. GROUPED by the mention
              string, because 776 rows collapse to 527 strings and most are
              collective nouns (נאַציס, אַקטיאָרן, לערער) that recur across
              entries. One verdict per string settles every row carrying it.

              EXCLUDED: 5,921 rows whose mention_name AND sentence are both
              empty. The judge's own reason says "indicating an extraction
              error". They are a data-quality finding, not review work, and
              putting them in a queue would waste a reviewer's time. They are
              written to notperson_empty.tsv instead.

  kin         222 kin links + 312 family_member_undetermined. Small, and the
              relation is the whole question, so one item per row.

  sameas      The CONTESTED sameAs links only: status=differs, 917 rows. A
              reviewer confirms or rejects a merge TOWER proposes against an
              existing label. The 3,623 uncontested `new` sameAs rows are NOT
              here -- that is an ingest decision, not a per-item review.

    python3 build_extra_tasks.py
"""
import csv, sys, json, os, collections

csv.field_size_limit(sys.maxsize)
T = os.path.dirname(os.path.abspath(__file__))
PEOPLE = os.path.dirname(T)

rows = lambda p: list(csv.DictReader(open(p, encoding="utf-8", newline=""), delimiter="\t"))
links = rows(T + "/new_links.tsv")
ment = {r["mention_id"]: r for r in rows(PEOPLE + "/mentions_all.tsv")}
hub = {r["hub_id"]: r for r in rows(PEOPLE + "/person_hub.tsv")}
items = json.load(open(T + "/review_items.json", encoding="utf-8"))

nm = lambda r: (r.get("mention_name") or "").strip()
ctx = lambda mid, f: (ment.get(mid, {}).get(f) or "").strip()

# ---------- not a person, grouped by the mention string ----------
np_rows = [r for r in links if r["link_type"] == "not_person"]
empty = [r for r in np_rows if not nm(r)]
named = [r for r in np_rows if nm(r)]

with open(T + "/notperson_empty.tsv", "w", encoding="utf-8", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["mention_id", "host_hub_id", "confidence",
                                      "judge", "judge_reason"],
                       delimiter="\t", lineterminator="\r\n", extrasaction="ignore")
    w.writeheader(); w.writerows(empty)

groups = collections.OrderedDict()
for r in sorted(named, key=lambda x: nm(x)):
    groups.setdefault(nm(r), []).append(r)

notperson = []
for i, (name, rs) in enumerate(sorted(groups.items(), key=lambda kv: -len(kv[1])), 1):
    ex = []
    for r in rs[:6]:
        mid = r["mention_id"]
        ex.append({"mention_id": mid,
                   "entry": ctx(mid, "host_heading_fill") or ctx(mid, "host_heading"),
                   "sentence": ctx(mid, "relation_sentence")[:400],
                   "desc": ctx(mid, "person_description")[:160],
                   "relation": ctx(mid, "relation_specific"),
                   "confidence": r["confidence"], "judge_reason": r["judge_reason"]})
    confs = [float(r["confidence"]) for r in rs if r["confidence"]]
    notperson.append({
        "task": "notperson", "item": "NP-%04d" % i, "route": "human",
        "why": "TOWER says this is not a person",
        "name": name, "n_rows": len(rs),
        "mention_ids": [r["mention_id"] for r in rs],
        "conf_min": round(min(confs), 2) if confs else "",
        "conf_max": round(max(confs), 2) if confs else "",
        "examples": ex,
    })

# ---------- kin / undetermined family ----------
kin = []
for i, r in enumerate(sorted([r for r in links
                              if r["link_type"] in ("kin", "family_member_undetermined")],
                             key=lambda x: (x["link_type"], nm(x))), 1):
    mid = r["mention_id"]
    h = hub.get(r.get("target_hub_id") or "", {})
    kin.append({
        "task": "kin", "item": "KIN-%04d" % i, "route": "human",
        "why": ("TOWER proposes a kin link" if r["link_type"] == "kin"
                else "TOWER cannot determine the family relation"),
        "name": nm(r), "link_type": r["link_type"],
        "relation": r.get("relation") or ctx(mid, "relation_specific"),
        "entry": ctx(mid, "host_heading_fill") or ctx(mid, "host_heading"),
        "sentence": ctx(mid, "relation_sentence")[:400],
        "desc": ctx(mid, "person_description")[:200],
        "confidence": r["confidence"], "judge_reason": r["judge_reason"],
        "mention_id": mid,
        "tower_hub": r.get("target_hub_id") or "",
        "tower_heading": h.get("canonical_heading", ""),
        "existing_hub": r.get("existing_label") or "",
        "existing_tier": r.get("existing_label_tier") or "",
    })

# ---------- contested sameAs ----------
sameas = []
for i, r in enumerate(sorted([r for r in links
                              if r["link_type"] == "sameAs" and r["status"] == "differs"],
                             key=lambda x: (x["existing_label_tier"], nm(x))), 1):
    mid = r["mention_id"]
    old = hub.get(r.get("existing_label") or "", {})
    new = hub.get(r.get("target_hub_id") or "", {})
    sameas.append({
        "task": "sameas", "item": "SA-%04d" % i, "route": "human",
        "why": "TOWER merges this against a %s label" % (r["existing_label_tier"] or "?"),
        "name": nm(r), "tier": r["existing_label_tier"],
        "entry": ctx(mid, "host_heading_fill") or ctx(mid, "host_heading"),
        "sentence": ctx(mid, "relation_sentence")[:400],
        "desc": ctx(mid, "person_description")[:200],
        "confidence": r["confidence"], "judge_reason": r["judge_reason"],
        "mention_id": mid,
        "existing_hub": r.get("existing_label") or "",
        "existing_heading": old.get("canonical_heading", ""),
        "existing_dates": "%s–%s" % (old.get("birth_date", ""), old.get("death_date", "")),
        "tower_hub": r.get("target_hub_id") or "",
        "tower_heading": new.get("canonical_heading", ""),
        "tower_dates": "%s–%s" % (new.get("birth_date", ""), new.get("death_date", "")),
    })

for t, v in (("notperson", notperson), ("kin", kin), ("sameas", sameas)):
    items[t] = v

json.dump(items, open(T + "/review_items.json", "w", encoding="utf-8"),
          ensure_ascii=False, separators=(",", ":"))

print(f"notperson : {len(notperson)} groups over {len(named)} rows "
      f"({len(empty)} empty-extraction rows excluded -> notperson_empty.tsv)")
print(f"kin       : {len(kin)} items")
print(f"sameas    : {len(sameas)} contested merges")
