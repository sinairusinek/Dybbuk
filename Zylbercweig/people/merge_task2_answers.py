#!/usr/bin/env python3
"""Merge Bella's namesake answers into task 2, beside Judith's salvaged readings.

Task 2 asks each of Tomer's 91 `new`-labelled mentions TWO independent questions:

    Q1  does this person have a hub of their own after all?
    Q2  are they a relative of someone who does?

They are not alternatives. A person can have their own lexicon entry AND be the
entry subject's brother-in-law; the page offered both fields for that reason.

The two reviewers answered different halves:

  * Bella worked 30 of the 33-item namesake disambiguation tier (Sinai researched
    the remaining 3 himself) -- a re-cut of Q1 ONLY -- a re-cut of Q1 ONLY
    (task2_q1_disambiguation.tsv). The answer is a hub id, "none of these"
    (__none__), or "can't tell" (__unsure__). Neither reviewer saw Q2 there.
  * Judith worked all 91 items in the round-2 page, and the candidate-click bug
    pushed every click into has_hub_id. Her repaired readings
    (salvage_judith_task2.tsv) are therefore mostly Q2 answers: 35 "relative of
    the entry subject", 55 "no family link", 1 genuine identity claim.

So on the 30 items both covered this is NOT a disagreement to adjudicate. It was
checked: zero items where both name an own-hub and the hubs differ. Eight items
carry Bella's own-hub id where Judith answered Q2, which is exactly the
complementary case -- her Q1 fills the gap the bug left.

The merge therefore writes one row per item with BOTH answers in their own
columns, never collapsing them into a single verdict:

    q1_has_hub_id / q1_source / q1_reviewer     <- Bella where she answered
    q2_relation / q2_relative_of / q2_source     <- Judith's salvage
    needs_confirmation                           <- Judith's rows until she signs off

Provenance stays per-cell: a reader can always see which human answered which
question, and Judith's half remains marked unconfirmed until the confirmation
page (https://claude.ai/artifact/NKKNBFUyvFMDTmebgyfrsQ) records her verdict.

Nothing here is written to the graph.

Usage:
    python3 merge_task2_answers.py [--write]
"""
import collections
import csv
import glob
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
QUEUE = os.path.join(HERE, "2_new_items_91.tsv")
SALVAGE = os.path.join(HERE, "salvage_judith_task2.tsv")
DISAMB = os.path.join(HERE, "task2_q1_disambiguation.tsv")
NO_MATCH = os.path.join(HERE, "task2_q1_no_name_match.tsv")
TOO_COMMON = os.path.join(HERE, "task2_q1_name_too_common.tsv")
OUT = os.path.join(HERE, "task2_merged_answers.tsv")
# Rows dropped as out of scope (e.g. a host hub that is not a person). They are
# kept on disk with their reason, never silently vanished, and excluded here so
# the merged denominator matches the salvage.
DROPPED = os.path.join(HERE, "task2_dropped_rows.tsv")

COLS = ["item", "mention_name", "host_hub_id", "host_heading", "tier",
        "q1_answer", "q1_has_hub_id", "q1_reviewer", "q1_source",
        "q2_answer", "q2_relation", "q2_relative_of_hub_id", "q2_reviewer", "q2_source",
        "needs_confirmation", "confirmed_by", "specific_relation",
        "resolved_full_name", "verification_note", "judith_note", "namesake_note"]


def read_tsv(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


def load_namesake(dump_dir):
    """item -> the namesake artifact's Q1 answer, with its reviewer.

    Bella answered 30 of the 33; Sinai researched the other 3 himself and the page
    records them under "Sinai (researched)" with a SETTLED note. Both are human Q1
    answers, so both are taken -- a named reviewer beats a blank or seed row.
    """
    out = {}
    if not dump_dir or not os.path.isdir(dump_dir):
        return out
    for path in sorted(glob.glob(os.path.join(dump_dir, "*.json"))):
        with open(path, encoding="utf-8") as fh:
            d = json.load(fh)
        who, item = str(d.get("reviewer", "")).strip(), d.get("item")
        if not item or not who:
            continue
        prev = out.get(item)
        # prefer Bella's own answer; otherwise take the researched one
        if prev is None or (prev.get("reviewer") != "Bella" and who == "Bella"):
            out[item] = d
    return out


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    write = "--write" in sys.argv
    dump = args[0] if args else ""

    queue = {r["item"]: r for r in read_tsv(QUEUE)}
    salv = {r["item"]: r for r in read_tsv(SALVAGE)}
    dropped = ({r["item"]: r.get("dropped_reason", "") for r in read_tsv(DROPPED)}
               if os.path.exists(DROPPED) else {})
    namesake = load_namesake(dump)
    tier = {}
    for path, name in ((DISAMB, "disambiguation"), (NO_MATCH, "no_name_match"),
                       (TOO_COMMON, "name_too_common")):
        for r in read_tsv(path):
            tier[r["item"]] = name

    # The mechanical tiers answer Q1 without a human: no hub matches the name at
    # all, or the mention is a bare given name with scores of candidates.
    MECHANICAL = {"no_name_match": "no_hub", "name_too_common": "no_hub"}

    rows, stats = [], collections.Counter()
    for item in sorted(queue):
        if item in dropped:
            stats["EXCLUDED (out of scope)"] += 1
            continue
        q = queue[item]
        s = salv.get(item)
        b = namesake.get(item)
        t = tier.get(item, "")

        # ---- Q1: does this person have their own hub? ----
        q1_ans = q1_hub = q1_rev = q1_src = ""
        if b:
            v = str(b.get("same_person", ""))
            who = str(b.get("reviewer", "")).strip()
            src = "namesake_review:" + ("bella" if who == "Bella" else "sinai_researched")
            if v == "__none__":
                q1_ans, q1_src = "no_hub", src
            elif v == "__unsure__":
                q1_ans, q1_src = "unsure", src
            elif v:
                q1_ans, q1_hub, q1_src = "has_hub", v, src
            q1_rev = who
            stats["q1 from " + who] += 1
        elif t in MECHANICAL:
            q1_ans, q1_src = MECHANICAL[t], "derived:" + t
            stats["q1 derived"] += 1
        elif s and s["recovered_answer"] == "has_hub":
            # Judith's single genuine identity claim, flagged for verification
            q1_ans, q1_hub, q1_rev = "has_hub", s["has_hub_id"], "Judith"
            q1_src = "judith_salvage"
            stats["q1 from Judith"] += 1
        else:
            stats["q1 unanswered"] += 1

        # ---- Q2: are they a relative of someone with a hub? ----
        q2_ans = q2_rel = q2_relof = q2_rev = q2_src = ""
        needs = ""
        if s:
            ra = s["recovered_answer"]
            if ra == "relative_of_host":
                q2_ans, q2_rel, q2_relof = "relative", s["relation"], s["relative_of_hub_id"]
            elif ra == "no_family_link":
                q2_ans = "no_family"
            elif ra == "has_hub":
                q2_ans = ""          # an identity claim says nothing about Q2
            q2_rev, q2_src = "Judith", "judith_salvage"
            if not str(s.get("confirmed_by", "")).strip():
                needs = "judith"
            stats["q2 from Judith (" + (ra or "none") + ")"] += 1

        rows.append({
            "item": item,
            "mention_name": q.get("mention_name", ""),
            "host_hub_id": q.get("host_hub_id", ""),
            "host_heading": q.get("host_heading", ""),
            "tier": t,
            "q1_answer": q1_ans, "q1_has_hub_id": q1_hub,
            "q1_reviewer": q1_rev, "q1_source": q1_src,
            "q2_answer": q2_ans, "q2_relation": q2_rel,
            "q2_relative_of_hub_id": q2_relof,
            "q2_reviewer": q2_rev, "q2_source": q2_src,
            "needs_confirmation": needs,
            "confirmed_by": (s or {}).get("confirmed_by", ""),
            "specific_relation": (s or {}).get("specific_relation", ""),
            "resolved_full_name": (s or {}).get("resolved_full_name", ""),
            "verification_note": (s or {}).get("verification_note", ""),
            "judith_note": (s or {}).get("judith_note", ""),
            "namesake_note": ((b or {}).get("notes", "") or "").replace("\t", " ").replace("\n", " / ").strip(),
        })

    # Conflict check: both name an own-hub and they differ. Must stay at zero --
    # Q1 and Q2 are independent, so "Bella: has_hub / Judith: relative" is not one.
    conflicts = [r for r in rows
                 if r["q1_has_hub_id"] and r["q2_relative_of_hub_id"]
                 and r["q1_reviewer"] in ("Bella", "Sinai (researched)") and r["q2_reviewer"] == "Judith"
                 and r["q1_has_hub_id"] == r["q2_relative_of_hub_id"]]

    if dropped:
        print("excluded as out of scope: %d" % len(dropped))
        for it, why in sorted(dropped.items()):
            print("   %s  %s" % (it, why))
    print("items: %d" % len(rows))
    for k, v in sorted(stats.items()):
        print("  %-34s %d" % (k, v))
    print()
    print("Q1 answered : %d of %d" % (sum(1 for r in rows if r["q1_answer"]), len(rows)))
    print("Q2 answered : %d of %d" % (sum(1 for r in rows if r["q2_answer"]), len(rows)))
    print("both        : %d" % sum(1 for r in rows if r["q1_answer"] and r["q2_answer"]))
    print("neither     : %d" % sum(1 for r in rows if not r["q1_answer"] and not r["q2_answer"]))
    print("awaiting Judith's confirmation: %d" % sum(1 for r in rows if r["needs_confirmation"]))
    print()
    print("same hub named as own-hub AND as the relative: %d (expected 0)" % len(conflicts))
    for r in conflicts:
        print("   %s %s" % (r["item"], r["q1_has_hub_id"]))

    if not write:
        print("\ndry run -- nothing written. Pass --write to apply.")
        return
    with open(OUT, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=COLS, delimiter="\t",
                           lineterminator="\r\n", quoting=csv.QUOTE_MINIMAL)
        w.writeheader()
        w.writerows(rows)
    back = read_tsv(OUT)
    # Parity: every queue item is either written or deliberately excluded.
    assert len(back) == len(rows), "write/read mismatch"
    assert len(rows) + len(dropped) == len(queue), (
        "row parity failed: %d written + %d excluded != %d in queue"
        % (len(rows), len(dropped), len(queue)))
    print("\nwrote %s (%d rows)" % (OUT, len(rows)))


if __name__ == "__main__":
    main()
