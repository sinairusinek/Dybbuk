#!/usr/bin/env python3
"""Recover Judith's 91 task-2 (hub search) answers from the round-2 page's corrupted rows.

THE BUG. The review page renders the entry's own subject ("the entry subject" card) among
the candidates, and its click handler does:

    if(task==="hubsearch"){ draft.has_hub_id=draft.target_hub_id; ... }

So clicking the host -- which in task 2 is how you say "this mention is a RELATIVE of the
entry's subject" -- writes that hub into `has_hub_id`, the field meaning "this mention IS
that person". Judith worked through all 91 items that way, so every one of her rows claims
the mention IS the host, including all 44 in the tier where no hub matches the name at all.
Taken literally the data says she identified 91 mentions as the people whose entries they
appear in, which is not what she meant and not what her notes say.

WHAT SURVIVED. Two fields were never touched by that handler:
  * `relation`            -- the kinship type she picked (parent/child/sibling/spouse/other)
  * `relative_of_hub_id`  -- set by the picker, though in practice always == the host
and `notes`, which she filled on 90 of 91 rows, in Hebrew, describing the actual relation.

THE RULE. The salvage is mechanical, not interpretive, for 33 of 91:

  A. relation is set (32 rows)
     -> she chose a kinship type, so she meant kinship, not identity.
        relative_of_hub_id = host, relation = hers, has_hub_id = EMPTY.
  B. relative_of_hub_id set but no relation type (1 row)
     -> same, with the type left blank for a human to fill.
  C. neither is set (58 rows)
     -> has_hub_id is the only field she touched, and it holds the host because the
        handler put it there. Her notes on these describe professional, literary,
        institutional or documentary links ("קשר מקצועי בלבד", "אין קשר משפחתי"),
        i.e. she was answering the second question with "no family link". The honest
        reconstruction is has_hub_id = EMPTY, no_hub = unset, flagged for a human:
        we know what she did NOT mean, but "no family link" was not a button the page
        offered, so her intended answer cannot be derived from the fields alone.

THREE EXCEPTIONS, read from the notes and listed explicitly rather than pattern-matched:
  R2-0059  her note says "י. עלקין הוא אותו אדם ש... יהושע אַלקאַן" -- an IDENTITY claim.
           Kept as has_hub_id, but flagged: the hub she clicked was the host, and the
           person she names (Yehoshue Alkan) must be looked up before this is trusted.
  R2-0004  note: "יהודית הייתה בתו של משה (מוריס) מורגנשטרן" -- child of the host.
  R2-0016  note: "קשר משפחתי ישיר של סב ונכד... סבו של גילבערט שלמה" -- grandparent.
           Both already carry relation=child/other via group A; the notes confirm them.

NOTHING HERE IS WRITTEN BACK TO THE GRAPH. The output is a review file with Judith's
original row beside the reconstruction, so she can confirm or correct it. `confirmed_by`
is empty on every row. An inferred answer is not her answer until she says so.

Usage:
    python3 salvage_judith_task2.py <dump_dir> [--write]
"""
import collections
import csv
import glob
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
QUEUE = os.path.join(HERE, "2_new_items_91.tsv")
OUT = os.path.join(HERE, "salvage_judith_task2.tsv")
TIERS = {
    "no_name_match": "task2_q1_no_name_match.tsv",
    "name_too_common": "task2_q1_name_too_common.tsv",
    "disambiguation": "task2_q1_disambiguation.tsv",
}
# Read from her notes, not inferred by keyword. See the docstring.
IDENTITY_CLAIM = {"R2-0059": "note names Yehoshue Alkan as the same person; verify the hub"}
# Rows where she picked no kinship type but her note states the relation outright, so
# group C's "no family link" reading would be wrong. The type comes from her own words.
KIN_FROM_NOTE = {
    "R2-0004": ("child", 'note: "יהודית הייתה בתו של משה (מוריס) מורגנשטרן" — daughter of the host'),
    "R2-0016": ("other", 'note: "קשר משפחתי ישיר של סב ונכד" — grandfather of Gilbert Shloyme'),
}

COLS = ["item", "mention_name", "host_hub_id", "host_heading", "tier",
        "group", "recovered_answer", "has_hub_id", "relative_of_hub_id", "relation",
        "needs_human", "why", "judith_note",
        "orig_has_hub_id", "orig_no_hub", "answered_at", "confirmed_by"]


def read_tsv(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    write = "--write" in sys.argv
    if not args:
        sys.exit(__doc__)

    queue = {r["item"]: r for r in read_tsv(QUEUE)}
    tier_of = {}
    for name, fn in TIERS.items():
        for r in read_tsv(os.path.join(HERE, fn)):
            tier_of[r["item"]] = name

    docs = []
    for path in sorted(glob.glob(os.path.join(args[0], "*.json"))):
        with open(path, encoding="utf-8") as fh:
            docs.append(json.load(fh))
    hers = [d for d in docs if d.get("reviewer") == "Judith" and d.get("task") == "hubsearch"]
    if not hers:
        sys.exit("no Judith task-2 rows found in %s" % args[0])

    rows, stats = [], collections.Counter()
    for d in sorted(hers, key=lambda x: x["item"]):
        item = d["item"]
        host = str(d.get("host_hub_id", "")).strip()
        orig_hub = str(d.get("has_hub_id", "")).strip()
        rel_of = str(d.get("relative_of_hub_id", "")).strip()
        rel = str(d.get("relation", "")).strip()
        note = (d.get("notes") or "").replace("\t", " ").replace("\r", " ").replace("\n", " / ").strip()

        # Sanity: the bug's signature. If a row does NOT show it, say so rather than
        # silently treating it the same way.
        echoed = bool(orig_hub) and orig_hub == host
        if not echoed:
            stats["row_without_the_bug"] += 1

        if rel:
            group, answer = "A", "relative_of_host"
            new_hub, new_rel_of, new_rel = "", (rel_of or host), rel
            needs, why = "", "relation type came straight from her own choice"
        elif rel_of:
            group, answer = "B", "relative_of_host"
            new_hub, new_rel_of, new_rel = "", rel_of, ""
            needs, why = "yes", "she marked a relative but never picked the kinship type"
        elif item in IDENTITY_CLAIM:
            group, answer = "C-identity", "has_hub"
            new_hub, new_rel_of, new_rel = orig_hub, "", ""
            needs, why = "yes", IDENTITY_CLAIM[item]
        elif item in KIN_FROM_NOTE:
            kind, reason = KIN_FROM_NOTE[item]
            group, answer = "C-kin", "relative_of_host"
            new_hub, new_rel_of, new_rel = "", host, kind
            needs, why = "yes", reason
        else:
            group, answer = "C", "no_family_link"
            new_hub, new_rel_of, new_rel = "", "", ""
            needs = "yes"
            why = ("her note describes a non-family link; the page offered no "
                   "'no family link' button, so her intended answer is not in the fields")
        stats["group " + group] += 1
        stats[answer] += 1

        q = queue.get(item, {})
        rows.append({
            "item": item,
            "mention_name": d.get("mention_name", ""),
            "host_hub_id": host,
            "host_heading": q.get("host_heading", ""),
            "tier": tier_of.get(item, ""),
            "group": group,
            "recovered_answer": answer,
            "has_hub_id": new_hub,
            "relative_of_hub_id": new_rel_of,
            "relation": new_rel,
            "needs_human": needs,
            "why": why,
            "judith_note": note,
            "orig_has_hub_id": orig_hub,
            "orig_no_hub": str(bool(d.get("no_hub"))),
            "answered_at": d.get("reviewed_at", ""),
            "confirmed_by": "",
        })

    print("Judith task-2 rows read : %d" % len(hers))
    for k, v in sorted(stats.items()):
        print("  %-24s: %d" % (k, v))
    print()
    kept = sum(1 for r in rows if r["has_hub_id"])
    print("identity claims kept    : %d (was %d before the salvage)" % (kept, len(hers)))
    print("recovered as kinship    : %d" % sum(1 for r in rows if r["recovered_answer"] == "relative_of_host"))
    print("need a human decision   : %d" % sum(1 for r in rows if r["needs_human"]))
    print()
    print("confirmed_by is EMPTY on every row: an inferred answer is not Judith's answer")
    print("until she confirms it. Nothing here is written back to the graph.")

    if not write:
        print("\ndry run -- nothing written. Pass --write to apply.")
        return
    with open(OUT, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=COLS, delimiter="\t",
                           lineterminator="\r\n", quoting=csv.QUOTE_MINIMAL)
        w.writeheader()
        w.writerows(rows)
    back = read_tsv(OUT)
    assert len(back) == len(rows) == len(hers), "row parity failed"
    assert all(not r["confirmed_by"] for r in back), "confirmed_by must ship empty"
    print("\nwrote %s (%d rows)" % (OUT, len(rows)))


if __name__ == "__main__":
    main()
