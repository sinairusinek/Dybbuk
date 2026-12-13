#!/usr/bin/env python3
"""Export the usable part of Maty's task-2 (hub search) answers from the round-2 page.

Maty answered 151 items on 2026-12-12 in one bulk write (a single frozen timestamp,
no notes), working with AI assistance. His three tasks are NOT equally usable, so this
script exports task 2 only:

  task 1 (70)  usable as labels, but NOT as agreement data: 38 of his 49 overlaps with
               Judith are his confident answer against her "unsure", which measures
               effort and interface, not annotator agreement. Not exported here.
  task 2 (59)  exported -- see below.
  task 3 (22)  REJECTED: 5 of 22 say not_family where the Yiddish states the relation
               outright ("איר שוועסטער", "אירע קינדער", "איין זון"). Judith answered all
               57 task-3 items and Sinai 27, and Maty is the only answer on none of
               them, so nothing is lost by dropping his.

Why task 2 survives where Judith's does not: the page writes the clicked candidate into
`has_hub_id` (the "this mention IS that person" field) even when the reviewer clicked the
host to mean kinship. Judith clicked the host card and so all 91 of her rows record the
host's own hub. Maty used the "No hub -- genuinely new" button for 50 of 59, so only 3 of
his rows carry that pattern. Those 3 are quarantined, not exported: for them the answer is
unrecoverable, since he left no notes to re-derive it from.

Checks applied to every exported row:
  * the asserted hub id must exist in person_hub.tsv (all 76 of his assertions did)
  * has_hub_id must not equal host_hub_id (the bug signature)
  * the row must carry an actual answer (no_hub, a hub, or a relative)

Output: review_maty_task2.tsv -- a review surface, NOT a graph input. Every row is marked
`source=maty_ai_assisted` and `verified_by=` is left blank, because an answer produced with
AI assistance and no notes has not been shown to be checked by a human. Fill `verified_by`
before any of this reaches the KG.

Usage:
    python3 export_maty_task2.py <dump_dir> [--write]
"""
import collections
import csv
import glob
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
HUBS = os.path.join(HERE, "person_hub.tsv")
QUEUE = os.path.join(HERE, "2_new_items_91.tsv")
OUT = os.path.join(HERE, "review_maty_task2.tsv")
TIERS = {
    "no_name_match": "task2_q1_no_name_match.tsv",
    "name_too_common": "task2_q1_name_too_common.tsv",
    "disambiguation": "task2_q1_disambiguation.tsv",
}
COLS = ["item", "mention_name", "host_hub_id", "host_heading", "tier", "answer",
        "has_hub_id", "relative_of_hub_id", "relation", "round1_note",
        "source", "answered_at", "verified_by", "notes"]


def read_tsv(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    write = "--write" in sys.argv
    if not args:
        sys.exit(__doc__)

    hubs = {r["hub_id"] for r in read_tsv(HUBS)}
    queue = {r["item"]: r for r in read_tsv(QUEUE)}
    tier_of = {}
    for name, fn in TIERS.items():
        for r in read_tsv(os.path.join(HERE, fn)):
            tier_of[r["item"]] = name

    docs = []
    for path in sorted(glob.glob(os.path.join(args[0], "*.json"))):
        with open(path, encoding="utf-8") as fh:
            docs.append(json.load(fh))

    mine = [d for d in docs
            if d.get("reviewer") == "Maty"
            and str(d.get("reviewed_at", "")).startswith("2026-12-12")
            and d.get("task") == "hubsearch"]

    rows, dropped = [], collections.Counter()
    for d in sorted(mine, key=lambda x: x["item"]):
        item = d["item"]
        hub = str(d.get("has_hub_id", "")).strip()
        rel = str(d.get("relative_of_hub_id", "")).strip()
        host = str(d.get("host_hub_id", "")).strip()
        no_hub = bool(d.get("no_hub"))

        # the bug signature: the clicked host landed in the identity field
        if hub and hub == host:
            dropped["host_echo"] += 1
            print("  quarantined (host echo): %s %s -> %s" % (item, d.get("mention_name"), hub))
            continue
        if hub and hub not in hubs:
            dropped["unknown_hub"] += 1
            print("  quarantined (hub not in person_hub.tsv): %s %s" % (item, hub))
            continue
        if rel and rel not in hubs:
            dropped["unknown_relative_hub"] += 1
            print("  quarantined (relative hub unknown): %s %s" % (item, rel))
            continue
        if not (no_hub or hub or rel):
            dropped["empty"] += 1
            continue

        answer = "no_hub" if no_hub else ("has_hub" if hub else "relative_only")
        q = queue.get(item, {})
        rows.append({
            "item": item,
            "mention_name": d.get("mention_name", ""),
            "host_hub_id": host,
            "host_heading": q.get("host_heading", ""),
            "tier": tier_of.get(item, ""),
            "answer": answer,
            "has_hub_id": hub,
            "relative_of_hub_id": rel,
            "relation": str(d.get("relation", "")).strip(),
            "round1_note": (q.get("round1_note", "") or "").replace("\t", " ").replace("\n", " "),
            "source": "maty_ai_assisted",
            "answered_at": d.get("reviewed_at", ""),
            "verified_by": "",
            "notes": "",
        })

    print()
    print("Maty task-2 rows in the page : %d" % len(mine))
    print("exported                     : %d" % len(rows))
    for k, v in sorted(dropped.items()):
        print("  dropped, %-20s: %d" % (k, v))
    print()
    print("by answer : %s" % dict(collections.Counter(r["answer"] for r in rows)))
    print("by tier   : %s" % dict(collections.Counter(r["tier"] or "(untiered)" for r in rows)))
    agree = sum(1 for r in rows
                if r["tier"] in ("no_name_match", "name_too_common") and r["answer"] == "no_hub")
    mech = sum(1 for r in rows if r["tier"] in ("no_name_match", "name_too_common"))
    if mech:
        print("agrees with the mechanical derivation on the two no-hub tiers: %d/%d" % (agree, mech))
    print()
    print("Every row carries source=maty_ai_assisted and an EMPTY verified_by.")
    print("This is a review surface, not a graph input.")

    if not write:
        print("\ndry run -- nothing written. Pass --write to apply.")
        return
    with open(OUT, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=COLS, delimiter="\t",
                           lineterminator="\r\n", quoting=csv.QUOTE_MINIMAL)
        w.writeheader()
        w.writerows(rows)
    assert len(read_tsv(OUT)) == len(rows), "row count parity failed"
    print("\nwrote %s (%d rows)" % (OUT, len(rows)))


if __name__ == "__main__":
    main()
