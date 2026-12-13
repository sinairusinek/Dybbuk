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
    reading is substituted from task2_merged_answers.tsv, which carries BOTH
    task-2 questions -- Q1 own-hub identity (Bella / derived) and Q2 family
    relation (Judith) -- with each half's reviewer named separately. Only rows
    a human has verified (confirmed_by) are substituted; an unverified reading
    is an inference, not her answer, so it is withheld and named. Rows excluded
    as out of scope live in task2_dropped_rows.tsv with their reason and are
    reported on every run. Verified 90 of 91 on 2026-12-13 (R2-0143 dropped:
    its host hub is a troupe, not a person).

Both behaviours are reported in the run's summary, so an export can never
quietly include them.
"""
from __future__ import annotations
import argparse, csv, json, pathlib, sys
csv.field_size_limit(sys.maxsize)

T1 = ["item","mention_id","mention_name","original_reviewer","assign_to","decision","target_hub_id","kin_relation","reviewer","reviewed_at","notes","source"]
T2 = ["item","mention_id","mention_name","host_hub_id","host_heading","round1_note","suggestion","has_hub_id","relative_of_hub_id","relation","no_family","note","reviewer","reviewed_at","source","confirmed_by","q1_reviewer","q2_reviewer"]
T3 = ["item","mention_id","mention_name","host_hub_id","host_heading","extracted_relation","relation_sentence","round1_decision","round1_target","relation_correct","correct_relation","note","reviewer","reviewed_at","source"]
ALL = ["task","item","mention_id","mention_name","host_hub_id","reviewer","reviewed_at","decision","target_hub_id","kin_relation","has_hub_id","relative_of_hub_id","relation","no_hub","no_family","relation_correct","correct_relation","notes","source","confirmed_by","q1_reviewer","q2_reviewer"]

# Bulk writes are detected by their SIGNATURE, not by a hard-coded date.
#
# A person answering through the page saves one item at a time, so each row gets
# its own timestamp; a bulk write stamps every row it makes with one instant to
# the millisecond. The 2026-12-12 batch (92 rows, all 16:40:00.000Z) was the
# first; a second arrived on 2026-12-13 (68 rows, all 10:23:10.641Z) and would
# have passed the old reviewer+date test as human work. Keying on the shape
# rather than the date means the next one is caught too.
#
# Threshold: more rows at one identical instant than a human could save by hand.
BULK_MIN = 5

def find_bulk_instants(answers, min_rows=BULK_MIN):
    """Timestamps shared by so many rows that they cannot be hand-entered."""
    counts = {}
    for d in answers:
        ts = str(d.get("reviewed_at", ""))
        if ts:
            counts[ts] = counts.get(ts, 0) + 1
    return {ts: n for ts, n in counts.items() if n >= min_rows}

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
    ap.add_argument("--salvage", default="task2_merged_answers.tsv",
                    help="verified task-2 answers (both questions, with confirmations); "
                         "'' to disable the substitution")
    a = ap.parse_args()
    out = pathlib.Path(a.outdir); out.mkdir(parents=True, exist_ok=True)
    q = pathlib.Path(a.queues)

    raw = []
    for p in sorted(pathlib.Path(a.dump).rglob("*.json")):
        d = json.loads(p.read_text(encoding="utf-8"))
        d = d.get("data", d)
        if not (d.get("item") and d.get("task") and d.get("reviewer")):
            continue
        raw.append(d)

    # Two passes: the bulk instants can only be known once every row is in hand.
    bulk = find_bulk_instants(raw)
    if bulk:
        print("bulk-write instants detected (one timestamp, many rows -- not hand-entered):")
        for ts, n in sorted(bulk.items()):
            who = sorted({d["reviewer"] for d in raw
                          if str(d.get("reviewed_at", "")) == ts})
            print(f"  {ts}  {n} rows  under: {', '.join(who)}")

    ans, ai_rows = [], []
    for d in raw:
        if str(d.get("reviewed_at", "")) in bulk:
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
    # where a human has verified the reading. See salvage_judith_task2.py for the bug.
    #
    # The source is task2_merged_answers.tsv, which holds BOTH task-2 questions --
    # Q1 "does this mention have its own hub?" (Bella / derived) and Q2 "is it a
    # relative of the entry's subject?" (Judith's salvaged reading) -- plus the
    # confirmation. The salvage alone answers only Q2, so exporting from it dropped
    # Bella's half entirely. The two are independent questions, never one verdict:
    # see feedback_two_questions_not_one_verdict.
    #
    # Items excluded as out of scope (task2_dropped_rows.tsv) are absent from the
    # merged file by construction and are reported here, not silently missing.
    salv, salv_unconfirmed = {}, []
    if a.salvage:
        sp = q / a.salvage
        if sp.exists():
            for r in rd(sp):
                if str(r.get("confirmed_by", "")).strip():
                    salv[r["item"]] = r
                else:
                    salv_unconfirmed.append(r["item"])
            print(f"  task-2 source: {sp.name} -- {len(salv)} verified, "
                  f"{len(salv_unconfirmed)} unverified")
        else:
            print(f"  !! task-2 source not found: {sp}")

    dropped = {}
    dp = q / "task2_dropped_rows.tsv"
    if dp.exists():
        dropped = {r["item"]: r.get("dropped_reason", "") for r in rd(dp)}
        print(f"  task-2 excluded as out of scope: {len(dropped)}")
        for it, why in sorted(dropped.items()):
            print(f"     {it}  {why}")

    withheld, out_of_scope = [], []
    if salv or salv_unconfirmed or dropped:
        fixed = []
        for d in ans:
            if d["task"] == "hubsearch" and d["reviewer"] == "Judith":
                if d["item"] in dropped:
                    out_of_scope.append(d["item"])
                    continue
                s_row = salv.get(d["item"])
                if s_row:
                    d = dict(d)
                    # Q2 -- the family relation (Judith's repaired reading)
                    d["relative_of_hub_id"] = s_row.get("q2_relative_of_hub_id", "")
                    d["relation"] = s_row.get("q2_relation", "")
                    d["no_family"] = "True" if s_row.get("q2_answer") == "no_family" else ""
                    # Q1 -- own-hub identity (Bella, or mechanically derived)
                    d["has_hub_id"] = s_row.get("q1_has_hub_id", "")
                    d["no_hub"] = "True" if s_row.get("q1_answer") == "no_hub" else ""
                    # provenance: name both halves, never one blended "reviewer"
                    q1r, q2r = s_row.get("q1_reviewer", ""), s_row.get("q2_reviewer", "")
                    d["source"] = "merged+verified"
                    d["confirmed_by"] = s_row.get("confirmed_by", "")
                    d["q1_reviewer"], d["q2_reviewer"] = q1r, q2r
                    spec = s_row.get("specific_relation", "")
                    res = s_row.get("resolved_full_name", "")
                    extra = "; ".join(x for x in (
                        f"specific relation: {spec}" if spec else "",
                        f"resolved to: {res}" if res else "",
                        s_row.get("verification_note", "")) if x)
                    if extra:
                        merged_note = "; ".join(
                            x for x in (d.get("notes", "") or d.get("note", ""), extra) if x)
                        d["notes"] = d["note"] = merged_note
                else:
                    withheld.append(d["item"])
                    continue
            fixed.append(d)
        ans = fixed
        if out_of_scope:
            print(f"  EXCLUDED {len(out_of_scope)} out-of-scope task-2 rows: "
                  f"{', '.join(sorted(out_of_scope))}")
        if withheld:
            print(f"  WITHHELD {len(withheld)} unverified task-2 rows: "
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
            if task == "hubsearch" and base["item"] in dropped:
                missing.append(base["item"]); continue   # excluded, not emitted
            got = by.get((task, base["item"]), [])
            if not got:
                missing.append(base["item"]); rows.append(base); continue
            for d in sorted(got, key=lambda r: r.get("reviewed_at", "")):
                r = dict(base)
                for k, v in d.items():
                    r[alias.get(k, k)] = v
                # Keep whatever the substitution put in "note"/"notes" -- for task 2
                # that carries the specific relation, the resolved full name and the
                # verification note. Only fall back to the raw store value.
                r["note"] = r.get("note") or d.get("notes", "")
                rows.append(r)
        wr(out / fn, fields, rows)
        # PARITY GUARD -- name the gap, never just count rows
        n_items = len({r["item"] for r in rd(src)})
        n_ans = len({i for (t, i) in by if t == task})
        # A deliberate out-of-scope exclusion is not an unanswered item: it is a
        # decision, recorded in task2_dropped_rows.tsv. Report it separately, or a
        # clean export reads as INCOMPLETE for ever.
        excluded = [i for i in missing if i in dropped]
        missing = [i for i in missing if i not in dropped]
        n_items -= len(excluded)
        print(f"  {fn}: {len(rows)} rows, {n_ans}/{n_items} items answered"
              + (f" ({len(excluded)} excluded as out of scope)" if excluded else ""))
        if missing:
            bad += 1
            print(f"    UNANSWERED ({len(missing)}): {', '.join(missing[:20])}{' …' if len(missing) > 20 else ''}")
    if withheld:
        print(f"\nNOTE: {len(withheld)} of task 2's items are unanswered ONLY because the "
              f"reading is unverified.\n      They are real answers awaiting human "
              f"verification, not missing work.")
    if ai_rows and a.ai_assisted != "keep":
        print(f"NOTE: {len(ai_rows)} AI-assisted rows were "
              f"{'excluded' if a.ai_assisted == 'drop' else 'marked source=ai_assisted'}.")
    print("OK -- every item answered" if not bad else f"INCOMPLETE -- {bad} task(s) with gaps")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
