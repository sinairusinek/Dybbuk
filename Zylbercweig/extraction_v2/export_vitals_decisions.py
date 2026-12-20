#!/usr/bin/env python3
"""Export the vitals-disagreement decisions from the review artifact into a TSV.

The 167 BOTH_DIFFER rows of `qa/vitals_events_reconciliation.tsv` are reviewed in
https://claude.ai/artifact/PiC4pLZ9bFSXzXciTsUqYi — one document per ITEM in the
`decisions` collection (a shared worklist: no redundancy, no agreement round).

Usage:
    # 1. dump the artifact's `decisions` collection to a directory of JSON files
    #    (via Claude: ArtifactData action=list, collection=decisions, out_dir=DIR)
    # 2. then:
    python3.11 export_vitals_decisions.py DIR [-o OUT.tsv]

Writes `qa/vitals_decisions.tsv`: the reconciliation row's own columns plus
`reviewer`, `choice`, `resolved_place`, `resolved_date`, `note`, `decided_at`.
One row per item. `status` is resolved / contested / undecided / note_only, the
last meaning the reviewer wrote a note but picked no option.

`qa/vitals_settled.tsv` gives those note-only items an option, read off the reviewer's
own note and approved by the person in `settled_by`. The artifact keeps the original
answer; the settlement applies only while the item is still note_only there, so a
later answer in the form wins. Since 2026-12-20 the form shows only the 12 undecided
items and the contested V054; an answer given there has round=2 and the first reader's goes to `first_*`. `--settle-only` applies it to the existing TSV, no dump.

The TSV is written with no quoting (csv.QUOTE_NONE, no escapechar), matching the
curated TSVs: tabs and newlines are stripped from free text instead, so a note
can never shift a column or double a backslash.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

csv.field_size_limit(sys.maxsize)

HERE = Path(__file__).resolve().parent
RECON = HERE / "qa" / "vitals_events_reconciliation.tsv"
DEFAULT_OUT = HERE / "qa" / "vitals_decisions.tsv"
SETTLED = HERE / "qa" / "vitals_settled.tsv"

# What each choice resolves to, per the form's own options.
#   place -> which side's place wins, date -> which side's date wins
PLACE_FROM = {
    "edge_place": "edge",
    "event_place": "event",
    "same": "either",        # one place, two spellings (or an institution in that city)
    "both": "both",          # both true (died one, buried other)
    "other": "other",        # a third place, named in the note
    "no_place": "none",      # the entry really gives no place
    "keep_both": "city+venue",  # NOT a conflict: city as the place, venue beside it
    # The containment answers offered on every item: one side is the narrower
    # level inside the other, so BOTH are kept. The choice itself names which
    # side is which -- `resolved_city` is always the wider place, `resolved_venue`
    # the narrower -- and `nest_kind` says what kind of nesting it is.
    "nest_hospital_in_edge": "city+venue",
    "nest_hospital_in_event": "city+venue",
    "nest_cemetery_in_edge": "city+venue",
    "nest_cemetery_in_event": "city+venue",
    "nest_region_is_event": "city+region",
    "nest_region_is_edge": "city+region",
    # Where one string contained the other, the form split it: `nest_split_*`
    # keeps the town and the named region (`סומי` + `אוקראינע`), `nest_fuller_*`
    # keeps the plain place and the fuller string it was written inside (a
    # ghetto, a camp, a building). Both put the wider place in `resolved_city`.
    "nest_split_event": "city+region",
    "nest_split_edge": "city+region",
    "nest_fuller_event": "city+fuller",
    "nest_fuller_edge": "city+fuller",
    "contested": "",         # genuinely disputed -- deliberately NOT resolved
    "unclear": "",
    "both_wrong": "",
    "same_date": "",
    "edge_date": "",         # a date-only answer says nothing about the place
    "event_date": "",
}
DATE_FROM = {
    "edge_date": "edge",
    "event_date": "event",
    "both_wrong": "other",   # a third date, named in the note
    "same_date": "either",   # one date, two forms
    "contested": "",
    "unclear": "",
}
# A contested verdict is a finding, not a failure to answer: the sources really do
# conflict and the item must travel on as disputed. `unclear` means this reviewer
# could not decide. Keep them apart -- collapsing them loses the distinction
# between a disputed record and an unread one.
STATUS_FROM = {"contested": "contested", "unclear": "undecided"}


def clean(s: str) -> str:
    """Any value safe for an unquoted TSV cell.

    Yiddish place names carry gershayim written as an ASCII double quote
    (`דייטשן האָספּיטאָל`, `א"פ`), which csv.QUOTE_NONE refuses to write at all --
    so this runs over EVERY cell, the reconciliation row's own columns included,
    not only over the reviewer's free text.
    """
    return " ".join(str(s or "").replace("\t", " ").replace('"', "'").split())


def read_tsv(p: Path) -> list[dict]:
    with p.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE))


def write_rows(out: Path, rows: list[dict]) -> None:
    with out.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]) if rows else [], delimiter="\t",
                           quoting=csv.QUOTE_NONE, escapechar=None, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def settle(rows: list[dict]) -> None:
    """Fill note-only rows from vitals_settled.tsv; `settled_by` marks each one filled."""
    by = {r["item_id"]: r for r in read_tsv(SETTLED)} if SETTLED.exists() else {}
    for r in rows:
        r.setdefault("settled_by", "")
        s = by.get(r["item_id"])
        if not s or r["status"] != "note_only":
            continue
        c = s["choice"]
        r.update(choice=c, resolved_place=PLACE_FROM[c], resolved_date=DATE_FROM.get(c, ""),
                 status=STATUS_FROM.get(c, "resolved"), resolved_city=clean(s["resolved_city"]),
                 resolved_venue=clean(s["resolved_venue"]), settled_by=s["settled_by"])
        print(f"  settled {r['item_id']}: {c} ({s['settled_by']})")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--settle-only", action="store_true", help="apply vitals_settled.tsv to the existing TSV")
    ap.add_argument("dump_dir", nargs="?", help="directory of JSON docs from the `decisions` collection")
    ap.add_argument("-o", "--out", default=str(DEFAULT_OUT))
    args = ap.parse_args()
    if args.settle_only:
        rows = read_tsv(Path(args.out))
        settle(rows)
        write_rows(Path(args.out), rows)
        return 0
    if not args.dump_dir:
        ap.error("dump_dir is required without --settle-only")

    with RECON.open(encoding="utf-8", newline="") as fh:
        recon = [r for r in csv.DictReader(fh, delimiter="\t") if r["verdict"] == "BOTH_DIFFER"]
    # the form numbers items V001.. in lexicon order; rebuild that mapping
    import re

    def sortkey(r):
        m = re.match(r"P-(\d+)-facs_(\d+)", r["entry_id"])
        return (int(m.group(1)), int(m.group(2)), r["kind"]) if m else (99, 99, r["kind"])

    recon.sort(key=sortkey)
    by_item = {f"V{i:03d}": r for i, r in enumerate(recon, 1)}

    docs = []
    for p in sorted(Path(args.dump_dir).rglob("*.json")):
        d = json.loads(p.read_text(encoding="utf-8"))
        docs.append(d.get("data", d))

    rows, unknown = [], []
    for d in docs:
        item = d.get("item_id", "")
        src = by_item.get(item)
        if not src:
            unknown.append(item)
            continue
        choice = d.get("choice", "")
        rows.append({
            "item_id": item,
            "entry_id": clean(src["entry_id"]),
            "kind": clean(src["kind"]),
            "class": clean(src["class"]),
            "disagree_on": clean(src["disagree_on"]),
            "heading": clean(d.get("heading", "")),
            "edge_place": clean(src["edge_place"]),
            "edge_place_id": clean(src["edge_place_id"]),
            "edge_date": clean(src["edge_date"]),
            "event_place": clean(src["event_place"]),
            "event_date": clean(src["event_date"]),
            "event_evidence": clean(src["event_evidence"]),
            "reviewer": clean(d.get("reviewer", "")),
            "choice": choice,
            "resolved_place": PLACE_FROM.get(choice, ""),
            "resolved_date": DATE_FROM.get(choice, ""),
            # A saved note with no option picked is an answer still to be read, not a
            # resolution: it must not look like either `resolved` or an empty row.
            "status": STATUS_FROM.get(choice, "resolved" if choice else "note_only"),
            "resolved_city": clean(d.get("resolved_city", "")),
            "resolved_venue": clean(d.get("resolved_venue", "")),
            "nest_kind": clean(d.get("nest_kind", "")),
            "note": clean(d.get("note", "")),
            "decided_at": d.get("at", ""),
            # round 2 (team meeting, from 2026-12-20) keeps the first reader's answer in `prior`
            "round": str(d.get("round", 1)),
            "first_reviewer": clean((d.get("prior") or {}).get("reviewer", "")),
            "first_choice": clean((d.get("prior") or {}).get("choice", "")),
            "first_note": clean((d.get("prior") or {}).get("note", "")),
        })

    rows.sort(key=lambda r: r["item_id"])
    settle(rows)
    out = Path(args.out)
    write_rows(out, rows)

    # --- parity guard: name what is missing, never trust a count ---
    answered = {r["item_id"] for r in rows}
    missing = [i for i in by_item if i not in answered]
    multi = {}
    for r in rows:
        multi.setdefault(r["item_id"], []).append(r["reviewer"])

    print(f"wrote {out}  ({len(rows)} answers over {len(answered)} of {len(by_item)} items)")
    if unknown:
        print(f"  !! {len(unknown)} answers for unknown item ids: {sorted(set(unknown))[:10]}")
    if missing:
        print(f"  -- {len(missing)} items with no decision yet:")
        print("     " + " ".join(sorted(missing)))
    contested = [r for r in rows if r["choice"] == "contested"]
    if contested:
        print(f"  -- {len(contested)} contested (kept unresolved, to carry forward as disputed):")
        for r in contested[:12]:
            print(f"     {r['item_id']} {r['reviewer']}: {r['note'][:70] or '(NO NOTE)'}")
        bare = [r["item_id"] for r in contested if not r["note"].strip()]
        if bare:
            print(f"  !! {len(bare)} contested with no note, so nothing says what conflicts: {' '.join(bare)}")

    noted = [r for r in rows if r["status"] == "note_only"]
    if noted:
        print(f"  !! {len(noted)} saved with a note but no option picked: "
              + " ".join(r["item_id"] for r in noted))

    dbl = {k: v for k, v in multi.items() if len(v) > 1}
    if dbl:
        print(f"  -- {len(dbl)} items answered by more than one reviewer (kept as separate rows):")
        for k in sorted(dbl)[:12]:
            print(f"     {k}: {', '.join(sorted(dbl[k]))}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
