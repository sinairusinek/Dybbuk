"""Rebuild the entry-text shards the review GUI fetches.

These are DERIVED from Zylbercweig/people/entry_texts.tsv (already in the repo)
plus the mention->entry mapping in mentions_all.tsv, so they are regenerated
rather than committed: 15MB of duplicated text would sit in history forever.

The join runs heading -> heading. `host_xml_id` looks like the natural key but
is populated for only 77 of 1,487 review mentions; `host_heading_fill` covers
all of them and resolves 1,481 (99.6%) to an entry.

Two kinds of entry go into the shards:
  * the HOST entry a mention sits in, keyed by mention (`by_mention`);
  * each conflict HUB's OWN entries, keyed by hub (`by_hub`). A conflict asks
    the reviewer to pick between two hubs, and what the lexicon says about each
    is usually what decides it -- but only the host entry was reachable, so a
    reviewer choosing between the two Trillings could read neither of them.
    These join on person_id, which `entry_person_ids` in person_hub.tsv gives
    exactly, so no heading fallback is needed.

    python3 build_entries.py        # writes entries/shard_NN.json + entry_index.json
"""
import csv, sys, json, os, hashlib, glob, shutil

csv.field_size_limit(sys.maxsize)
T = os.path.dirname(os.path.abspath(__file__))
PEOPLE = os.path.dirname(T)
N_SHARDS = 12

items = json.load(open(T + "/review_items.json", encoding="utf-8"))
# Dedupe items carry a nested `mentions` list; CONFLICT items do not -- their
# mention id IS the item id (build_items.py: 'item': r['mention_id']). Collecting
# only the nested lists left all 332 conflict entries out of the index, so the
# "read the full entry" button had nothing to resolve and was never drawn.
want = {m["mention_id"]
        for task in items for it in items[task]
        for m in it.get("mentions", []) if m.get("mention_id")}
want |= {it["item"] for it in items.get("conflict", []) if it.get("item")}
# the kin and contested-merge queues carry their mention id in `mention_id`, and
# a grouped not-a-person item carries one per worked example
want |= {it["mention_id"] for t in ("kin", "sameas")
         for it in items.get(t, []) if it.get("mention_id")}
want |= {e["mention_id"] for it in items.get("notperson", [])
         for e in it.get("examples", []) if e.get("mention_id")}

head = {}
with open(PEOPLE + "/mentions_all.tsv", encoding="utf-8", newline="") as f:
    for row in csv.DictReader(f, delimiter="\t"):
        mid = row.get("mention_id")
        if mid in want and mid not in head:
            head[mid] = (row.get("host_heading_fill") or row.get("host_heading") or "").strip()

# hubs.json carries each conflict hub's own entry person_ids
hub_entries = {}
try:
    hubs = json.load(open(T + "/hubs.json", encoding="utf-8"))
except (OSError, ValueError):
    hubs = {}
    print("  hubs.json not readable -- run build_hubs.py first for hub entries")
for hid, h in hubs.items():
    ids = h.get("entry_ids") or []
    if ids:
        hub_entries[hid] = ids
want_pid = {p for ids in hub_entries.values() for p in ids}
# a pen-name card cites one entry by person_id, so it needs no heading join
pen = {it["item"]: it["person_id"] for it in items.get("penname", [])}
want_pid |= set(pen.values())

entries = {}
by_pid = {}
with open(PEOPLE + "/entry_texts.tsv", encoding="utf-8", newline="") as f:
    for row in csv.DictReader(f, delimiter="\t"):
        h = (row.get("heading") or "").strip()
        if not (row.get("entry_text") or "").strip():
            continue
        rec = {"text": row["entry_text"], "xml_id": row.get("xml_id"),
               "vol": row.get("volume")}
        if h:
            entries.setdefault(h, rec)
        pid = (row.get("person_id") or "").strip()
        if pid and pid in want_pid:
            by_pid[pid] = dict(rec, heading=h)

key_of = lambda h: hashlib.sha1(h.encode("utf-8")).hexdigest()[:12]
used = {h for h in head.values() if h in entries}
recs = {key_of(h): dict(entries[h], heading=h) for h in used}
# a hub entry may already be in recs under its heading key; keying hub entries
# by person_id keeps the two namespaces apart and costs one duplicate at most
for pid, rec in by_pid.items():
    recs.setdefault("P:" + pid, rec)

shutil.rmtree(T + "/entries", ignore_errors=True)
os.makedirs(T + "/entries")
keys = sorted(recs)
where = {}
for i in range(N_SHARDS):
    part = keys[i::N_SHARDS]
    json.dump({k: recs[k] for k in part},
              open(f"{T}/entries/shard_{i:02d}.json", "w", encoding="utf-8"),
              ensure_ascii=False, separators=(",", ":"))
    for k in part:
        where[k] = i

index = {"by_mention": dict({m: key_of(h) for m, h in head.items() if h in entries},
                            **{i: "P:" + p for i, p in pen.items() if "P:" + p in recs}),
         "by_hub": {hid: ["P:" + p for p in ids if "P:" + p in recs]
                    for hid, ids in hub_entries.items()},
         "headings": dict({key_of(h): h for h in used},
                          **{"P:" + p: r.get("heading", "")
                             for p, r in by_pid.items()}),
         "shard": where}
index["by_hub"] = {h: k for h, k in index["by_hub"].items() if k}
json.dump(index, open(T + "/entry_index.json", "w", encoding="utf-8"),
          ensure_ascii=False, separators=(",", ":"))

missing = sorted({h for h in head.values() if h and h not in entries})
print(f"entries: {len(recs)} in {N_SHARDS} shards | "
      f"mentions resolved: {len(index['by_mention'])}/{len(want) + len(pen)}")
print(f"hubs with a readable entry of their own: "
      f"{len(index['by_hub'])}/{len(hubs) or 0}")
if missing:
    print(f"headings with no entry text ({len(missing)}): " + "; ".join(missing[:6]))
