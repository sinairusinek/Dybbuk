#!/usr/bin/env python3
"""Export round-2 review answers from the Claude artifact into Tomer's three TSVs.

Round 2 runs in https://claude.ai/artifact/AEqctsgySxFV2iukXiPAJY (6 reviewers,
3 tasks). The store holds one document per task+item+reviewer, so two people
answering the same item never overwrite each other -- which is the point for
task 1 (the agreement round).

Usage:
    # 1. dump the artifact's `answers` collection to a directory of JSON files
    #    (via Claude: ArtifactData action=list, collection=answers, out_dir=DIR)
    # 2. then:
    python3 export_round2_from_artifact.py DIR -o OUTDIR

Writes, filled in Tomer's own column order:
    1_agreement_round_75.tsv   (+ answer columns; ALL reviewers, one row each)
    2_new_items_91.tsv
    3_family_relations_56.tsv
    round2_all_answers.tsv     (every answer, the agreement set)

GUARD (the batch-1 lesson, feedback_lp_review_export_pitfalls): this asserts
item-count parity between each task file and the answers actually present, and
NAMES any item that has no answer. Never trust the row count alone.
"""
from __future__ import annotations
import argparse, csv, json, pathlib, sys
csv.field_size_limit(sys.maxsize)

T1 = ["item","mention_id","mention_name","original_reviewer","assign_to","decision","target_hub_id","kin_relation","reviewer","reviewed_at","notes"]
T2 = ["item","mention_id","mention_name","host_hub_id","host_heading","round1_note","suggestion","has_hub_id","relative_of_hub_id","relation","note","reviewer","reviewed_at"]
T3 = ["item","mention_id","mention_name","host_hub_id","host_heading","extracted_relation","relation_sentence","round1_decision","round1_target","relation_correct","correct_relation","note","reviewer","reviewed_at"]
ALL = ["task","item","mention_id","mention_name","host_hub_id","reviewer","reviewed_at","decision","target_hub_id","kin_relation","has_hub_id","relative_of_hub_id","relation","no_hub","relation_correct","correct_relation","notes"]

def rd(p):
    with open(p, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f, delimiter="\t"))

def wr(p, fields, rows):
    # No quoting, no escapechar: every value is stripped of tabs/newlines, so a
    # TSV needs neither -- QUOTE_NONE+escapechar doubled backslashes in batch 1.
    with open(p, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, delimiter="\t",
                           extrasaction="ignore", quoting=csv.QUOTE_NONE,
                           escapechar="", quotechar="")
        w.writeheader()
        for r in rows:
            w.writerow({k: str(r.get(k, "") or "").replace("\t", " ").replace("\n", " ").replace("\r", " ") for k in fields})

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("dump"); ap.add_argument("-o", "--outdir", default=".")
    ap.add_argument("--queues", default=str(pathlib.Path(__file__).parent))
    a = ap.parse_args()
    out = pathlib.Path(a.outdir); out.mkdir(parents=True, exist_ok=True)
    q = pathlib.Path(a.queues)

    ans = []
    for p in sorted(pathlib.Path(a.dump).rglob("*.json")):
        d = json.loads(p.read_text(encoding="utf-8"))
        d = d.get("data", d)
        if d.get("item") and d.get("task") and d.get("reviewer"):
            ans.append(d)
    print(f"{len(ans)} answers in the dump")

    by = {}
    for d in ans:
        by.setdefault((d["task"], d["item"]), []).append(d)

    wr(out / "round2_all_answers.tsv", ALL, sorted(ans, key=lambda r: (r["task"], r["item"], r["reviewer"])))

    specs = [("agreement", "1_agreement_round_75.tsv", T1, {"note": "notes"}),
             ("hubsearch", "2_new_items_91.tsv",       T2, {"note": "notes"}),
             ("family",    "3_family_relations_56.tsv", T3, {"note": "notes"})]
    bad = 0
    for task, fn, fields, alias in specs:
        src = q / fn
        if not src.exists():
            print(f"  !! queue missing: {src}"); bad += 1; continue
        rows, missing = [], []
        for base in rd(src):
            got = by.get((task, base["item"]), [])
            if not got:
                missing.append(base["item"]); rows.append(base); continue
            for d in sorted(got, key=lambda r: r.get("reviewed_at", "")):
                r = dict(base)
                for k, v in d.items():
                    r[alias.get(k, k)] = v
                r["note"] = d.get("notes", "")
                rows.append(r)
        wr(out / fn, fields, rows)
        # PARITY GUARD -- name the gap, never just count rows
        n_items = len({r["item"] for r in rd(src)})
        n_ans = len({i for (t, i) in by if t == task})
        print(f"  {fn}: {len(rows)} rows, {n_ans}/{n_items} items answered")
        if missing:
            bad += 1
            print(f"    UNANSWERED ({len(missing)}): {', '.join(missing[:20])}{' …' if len(missing) > 20 else ''}")
    print("OK -- every item answered" if not bad else f"INCOMPLETE -- {bad} task(s) with gaps")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
