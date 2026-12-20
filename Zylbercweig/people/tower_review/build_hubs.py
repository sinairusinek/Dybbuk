"""Build hubs.json: the hub dossier the review GUI shows beside a conflict.

A conflict asks the reviewer to choose between two hubs, but the card only ever
showed a heading, an id and a date range -- not enough to choose. This collects
what person_hub.tsv knows about each hub the conflict queue references.

CAUTION on `top_surfaces`: for 40% of hubs no listed surface shares the heading's
surname, so it is NOT a list of the hub's own name forms and must never be
presented as one. It is shown labelled as co-occurring surface strings.

Each hub also carries `entry_ids`: the person_ids of the hub's OWN lexicon
entries. A conflict between two hubs is usually settled by reading what the
lexicon says about each of them -- the card showed counts and a date range, but
the entries themselves (189 of the 197 hubs have one) were not reachable from
it. build_entries.py ships these alongside the host entries.

    python3 build_hubs.py     # writes hubs.json
"""
import csv, sys, json, os

csv.field_size_limit(sys.maxsize)
T = os.path.dirname(os.path.abspath(__file__))
PEOPLE = os.path.dirname(T)

items = json.load(open(T + "/review_items.json", encoding="utf-8"))
need = set()
for task in ("conflict", "kin", "sameas", "penname"):
    for it in items.get(task, []):
        for f in ("existing_hub", "tower_hub", "host_hub_id", "hub_id"):
            if it.get(f):
                need.add(it[f])

hub = {}
with open(PEOPLE + "/person_hub.tsv", encoding="utf-8", newline="") as f:
    for r in csv.DictReader(f, delimiter="\t"):
        if r["hub_id"] not in need:
            continue
        split = lambda k: [x for x in (r.get(k) or "").split("|") if x.strip()]
        hub[r["hub_id"]] = {
            "heading": r.get("canonical_heading", ""),
            "n_entries": r.get("n_entries", ""),
            "n_db_rows": r.get("n_db_rows", ""),
            "n_surfaces": r.get("n_surfaces", ""),
            "birth": r.get("birth_date", ""),
            "death": r.get("death_date", ""),
            "volumes": split("volumes"),
            "db_ids": split("db_ids"),
            "evidence": split("evidence"),
            "surfaces": split("top_surfaces")[:8],
            "pending": r.get("pending_drafts", ""),
            "multi_db": r.get("multi_db", ""),
            "non_person": r.get("non_person", ""),
            "entry_ids": split("entry_person_ids"),
        }

json.dump(hub, open(T + "/hubs.json", "w", encoding="utf-8"),
          ensure_ascii=False, separators=(",", ":"))
missing = sorted(need - set(hub))
print(f"hubs.json: {len(hub)} of {len(need)} hubs referenced by the review queues")
if missing:
    print(f"  not in person_hub.tsv ({len(missing)}): " + "; ".join(missing[:6]))
