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

PROVENANCE. Two sets of rows in the store are not plain human answers, and
shipping either as one would misstate the dataset:

  * The 151 rows written 2026-12-12 under the name "Maty" came from one bulk
    write -- a single frozen timestamp (16:40:00.000Z on all 151), no notes on
    any row -- produced with AI assistance. Whether a human checked them is not
    recorded. They are EXCLUDED by default (--ai-assisted keep|mark|drop).
  * All 91 of Judith's task-2 rows record the host's own hub in has_hub_id
    because of the page's candidate-click bug (fixed 2026-12-13). The repaired
    reading lives in salvage_judith_task2.tsv and is substituted for them when
    that file is present, but ONLY for rows she has confirmed: an unconfirmed
    salvage row is an inference, not her answer, so it is withheld and named.

Both behaviours are reported in the run's summary, so an export can never
quietly include them.
"""
from __future__ import annotations
import argparse, csv, json, pathlib, sys
csv.field_size_limit(sys.maxsize)

T1 = ["item","mention_id","mention_name","original_reviewer","assign_to","decision","target_hub_id","kin_relation","reviewer","reviewed_at","notes","source"]
T2 = ["item","mention_id","mention_name","host_hub_id","host_heading","round1_note","suggestion","has_hub_id","relative_of_hub_id","relation","no_family","note","reviewer","reviewed_at","source","confirmed_by"]
T3 = ["item","mention_id","mention_name","host_hub_id","host_heading","extracted_relation","relation_sentence","round1_decision","round1_target","relation_correct","correct_relation","note","reviewer","reviewed_at","source"]
ALL = ["task","item","mention_id","mention_name","host_hub_id","reviewer","reviewed_at","decision","target_hub_id","kin_relation","has_hub_id","relative_of_hub_id","relation","no_hub","no_family","relation_correct","correct_relation","notes","source"]

# The bulk AI-assisted write. Identified by reviewer + date, not by guesswork:
# every one of these 151 rows carries the same instant to the millisecond.
AI_REVIEWER, AI_DATE = "Maty", "2026-12-12"

def is_ai_assisted(d):
    return d.get("reviewer") == AI_REVIEWER and str(d.get("reviewed_at", "")).startswith(AI_DATE)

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
    ap.add_argument("--ai-assisted", choices=["drop", "mark", "keep"], default="drop",
                    help="the 2026-12-12 bulk write: drop it (default), include it marked "
                         "source=ai_assisted, or keep it indistinguishable (not advised)")
    ap.add_argument("--salvage", default="salvage_judith_task2.tsv",
                    help="repaired task-2 readings; '' to disable the substitution")
    a = ap.parse_args()
    out = pathlib.Path(a.outdir); out.mkdir(parents=True, exist_ok=True)
    q = pathlib.Path(a.queues)

    ans, ai_rows = [], []
    for p in sorted(pathlib.Path(a.dump).rglob("*.json")):
        d = json.loads(p.read_text(encoding="utf-8"))
        d = d.get("data", d)
        if not (d.get("item") and d.get("task") and d.get("reviewer")):
            continue
        if is_ai_assisted(d):
            ai_rows.append(d)
            if a.ai_assisted == "drop":
                continue
            d["source"] = "ai_assisted" if a.ai_assisted == "mark" else ""
        else:
            d.setdefault("source", "human")
        ans.append(d)
    print(f"{len(ans)} answers kept, {len(ai_rows)} AI-assisted rows found "
          f"({a.ai_assisted})")
    if ai_rows and a.ai_assisted == "keep":
        print("  !! --ai-assisted keep: these rows are indistinguishable from human "
              "answers in the output. Do not ship this to a collaborator.")

    # Substitute the repaired task-2 readings for Judith's corrupted rows, but only
    # where she has confirmed them. See salvage_judith_task2.py for the bug.
    salv, salv_unconfirmed = {}, []
    if a.salvage:
        sp = q / a.salvage
        if sp.exists():
            for r in rd(sp):
                if str(r.get("confirmed_by", "")).strip():
                    salv[r["item"]] = r
                else:
                    salv_unconfirmed.append(r["item"])
            print(f"  salvage: {len(salv)} confirmed, {len(salv_unconfirmed)} awaiting "
                  f"Judith")
        else:
            print(f"  !! salvage file not found: {sp}")

    withheld = []
    if salv or salv_unconfirmed:
        fixed = []
        for d in ans:
            if d["task"] == "hubsearch" and d["reviewer"] == "Judith":
                s_row = salv.get(d["item"])
                if s_row:
                    d = dict(d)
                    d["has_hub_id"] = s_row.get("has_hub_id", "")
                    d["relative_of_hub_id"] = s_row.get("relative_of_hub_id", "")
                    d["relation"] = s_row.get("relation", "")
                    d["no_family"] = "True" if s_row.get("recovered_answer") == "no_family_link" else ""
                    d["source"] = "salvaged+confirmed"
                    d["confirmed_by"] = s_row.get("confirmed_by", "")
                else:
                    withheld.append(d["item"])
                    continue
            fixed.append(d)
        ans = fixed
        if withheld:
            print(f"  WITHHELD {len(withheld)} unconfirmed task-2 rows: "
                  f"{', '.join(sorted(withheld)[:12])}{' …' if len(withheld) > 12 else ''}")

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
    if withheld:
        print(f"\nNOTE: {len(withheld)} of task 2's items are unanswered ONLY because the "
              f"salvage is unconfirmed.\n      They are real answers awaiting Judith, not "
              f"missing work.")
    if ai_rows and a.ai_assisted != "keep":
        print(f"NOTE: {len(ai_rows)} AI-assisted rows were "
              f"{'excluded' if a.ai_assisted == 'drop' else 'marked source=ai_assisted'}.")
    print("OK -- every item answered" if not bad else f"INCOMPLETE -- {bad} task(s) with gaps")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
