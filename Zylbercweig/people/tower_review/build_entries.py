"""Rebuild the entry-text shards the review GUI fetches.

These are DERIVED from Zylbercweig/people/entry_texts.tsv (already in the repo)
plus the mention->entry mapping in mentions_all.tsv, so they are regenerated
rather than committed: 15MB of duplicated text would sit in history forever.

The join runs heading -> heading. `host_xml_id` looks like the natural key but
is populated for only 77 of 1,487 review mentions; `host_heading_fill` covers
all of them and resolves 1,481 (99.6%) to an entry.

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

head = {}
with open(PEOPLE + "/mentions_all.tsv", encoding="utf-8", newline="") as f:
    for row in csv.DictReader(f, delimiter="\t"):
        mid = row.get("mention_id")
        if mid in want and mid not in head:
            head[mid] = (row.get("host_heading_fill") or row.get("host_heading") or "").strip()

entries = {}
with open(PEOPLE + "/entry_texts.tsv", encoding="utf-8", newline="") as f:
    for row in csv.DictReader(f, delimiter="\t"):
        h = (row.get("heading") or "").strip()
        if h and (row.get("entry_text") or "").strip():
            entries.setdefault(h, {"text": row["entry_text"],
                                   "xml_id": row.get("xml_id"),
                                   "vol": row.get("volume")})

key_of = lambda h: hashlib.sha1(h.encode("utf-8")).hexdigest()[:12]
used = {h for h in head.values() if h in entries}
recs = {key_of(h): dict(entries[h], heading=h) for h in used}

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

index = {"by_mention": {m: key_of(h) for m, h in head.items() if h in entries},
         "headings": {key_of(h): h for h in used},
         "shard": where}
json.dump(index, open(T + "/entry_index.json", "w", encoding="utf-8"),
          ensure_ascii=False, separators=(",", ":"))

missing = sorted({h for h in head.values() if h and h not in entries})
print(f"entries: {len(recs)} in {N_SHARDS} shards | "
      f"mentions resolved: {len(index['by_mention'])}/{len(want)}")
if missing:
    print(f"headings with no entry text ({len(missing)}): " + "; ".join(missing[:6]))
