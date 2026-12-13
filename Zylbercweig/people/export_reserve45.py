#!/usr/bin/env python3
"""Export the 45-item re-serve and fold it into the task-1 agreement file.

Round 2 left 45 of the 75 task-1 items labelled `unsure`. Judith confirmed to
Sinai that she used `unsure` only because the GUI had no option for a non-family
relation; re-served with that option (2026-12-13), she answered all 45 by hand
(45 distinct timestamps over six minutes).

TWO CORRECTIONS ARE APPLIED HERE, both confirmed by Sinai with Judith.

1. THE CLASS IS `non_family`, NOT `professional`. The page's button said
   "professional", but she used it for any non-kin tie, and her own notes show
   what that covers: troupe/employment 13, artistic/creative 11,
   social/supportive 5, bibliographic/source 3, teaching 1. Shipping it as
   "professional" would misdescribe the 9 items that are a patron, a host, a
   memorial club, or a source cited for a birth year. The raw stored value is
   kept in `stored_decision` so the page's wording is never lost.

2. THREE ITEMS ARE `no_link`, NOT a tie. R2-0278, R2-0286 and R2-0287 carry
   notes that say outright no connection appears ("לא מופיע קשר..."), yet were
   saved as professional -- the same funnel that produced the original `unsure`,
   since the options still had no box for "the entry shows no tie". Judith
   rechecked these three and confirmed. Their notes are the evidence and travel
   with them.

NOT applied: R2-0047 and R2-0104 stay as she left them. Each describes a real
milieu connection with no direct personal tie -- a judgement, not a funnel.

Writes:
    reserve45_answers.tsv        all 45, with the corrections and her note
    1_agreement_round_75.tsv     updated in place: the 45 get their new label

Usage:
    python3 -I export_reserve45.py DUMP_DIR [-o OUTDIR]
      DUMP_DIR: ArtifactData list of collection `answers` from
                https://claude.ai/artifact/JBaz8VQdJMMjGxyUxXda12
"""
from __future__ import annotations
import argparse, csv, json, pathlib, sys

csv.field_size_limit(sys.maxsize)
HERE = pathlib.Path(__file__).resolve().parent

# Her note says no connection appears; the stored label said otherwise.
# Rechecked with Judith 2026-12-13 and corrected.
NO_LINK = {"R2-0278", "R2-0286", "R2-0287"}

FIELDS = ["item", "mention_id", "mention_name", "host_hub_id",
          "decision", "stored_decision", "kin_relation",
          "round1_decision", "round2_decision", "correction", "reviewer",
          "reviewed_at", "notes"]

def rd(p):
    with open(p, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f, delimiter="\t"))

def wr(p, fields, rows):
    # No quoting, no escapechar (feedback_lp_review_export_pitfalls): values are
    # stripped of tabs and newlines instead, so a TSV needs neither.
    with open(p, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, delimiter="\t",
                           extrasaction="ignore", quoting=csv.QUOTE_NONE,
                           escapechar="", quotechar="")
        w.writeheader()
        for r in rows:
            w.writerow({k: str(r.get(k, "") or "").replace("\t", " ")
                        .replace("\n", " ").replace("\r", " ") for k in fields})

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("dump")
    ap.add_argument("-o", "--outdir", default=str(HERE))
    a = ap.parse_args()
    out = pathlib.Path(a.outdir); out.mkdir(parents=True, exist_ok=True)

    raw = []
    for p in sorted(pathlib.Path(a.dump).rglob("*.json")):
        d = json.loads(p.read_text(encoding="utf-8"))
        d = d.get("data", d)
        if d.get("item") and d.get("reviewer"):
            raw.append(d)
    if not raw:
        print(f"!! no answers found under {a.dump}", file=sys.stderr)
        return 1

    # A bulk write here would be a frozen millisecond, as it was twice in round 2.
    stamps = {}
    for d in raw:
        stamps[d["reviewed_at"]] = stamps.get(d["reviewed_at"], 0) + 1
    bulk = {t: n for t, n in stamps.items() if n >= 5}
    if bulk:
        print("!! bulk-write instants (one timestamp, many rows):")
        for t, n in sorted(bulk.items()):
            print(f"     {t}  {n} rows")
    else:
        print(f"{len(raw)} answers, {len(stamps)} distinct timestamps — hand-entered")

    t1 = {r["item"]: r for r in rd(HERE / "1_agreement_round_75.tsv")}
    rows, corrections = [], {"renamed": 0, "no_link": 0}
    for d in sorted(raw, key=lambda x: x["item"]):
        it = d["item"]
        stored = d.get("decision", "")
        dec, why = stored, ""
        if it in NO_LINK:
            dec, why = "no_link", ("her note states no connection appears; "
                                   "rechecked with Judith and corrected")
            corrections["no_link"] += 1
        elif stored == "professional":
            dec, why = "non_family", ("page button read 'professional'; she used it "
                                      "for any non-kin tie (see note)")
            corrections["renamed"] += 1
        rows.append({
            "item": it, "mention_id": d.get("mention_id", ""),
            "mention_name": d.get("mention_name", ""),
            "host_hub_id": d.get("host_hub_id", ""),
            "decision": dec, "stored_decision": stored,
            "kin_relation": d.get("kin_relation", ""),
            "round1_decision": d.get("round1_decision", ""),
            "round2_decision": "unsure",
            "correction": why, "reviewer": d.get("reviewer", ""),
            "reviewed_at": d.get("reviewed_at", ""),
            "notes": d.get("notes", ""),
        })

    wr(out / "reserve45_answers.tsv", FIELDS, rows)
    print(f"wrote {out/'reserve45_answers.tsv'} — {len(rows)} rows")
    print(f"  renamed professional -> non_family: {corrections['renamed']}")
    print(f"  corrected to no_link:               {corrections['no_link']}")

    # Fold the new labels into the agreement file, replacing only these 45 rows.
    missing = [r["item"] for r in rows if r["item"] not in t1]
    if missing:
        print(f"!! {len(missing)} items absent from the agreement file: "
              f"{', '.join(missing)}", file=sys.stderr)
        return 1
    for r in rows:
        tgt = t1[r["item"]]
        tgt["decision"] = r["decision"]
        tgt["kin_relation"] = r["kin_relation"]
        tgt["reviewer"] = r["reviewer"]
        tgt["reviewed_at"] = r["reviewed_at"]
        tgt["notes"] = r["notes"]
        tgt["source"] = "human/reserve45"
    t1_fields = list(rd(HERE / "1_agreement_round_75.tsv")[0].keys())
    wr(out / "1_agreement_round_75.tsv", t1_fields,
       sorted(t1.values(), key=lambda r: r["item"]))

    from collections import Counter
    c = Counter(r["decision"] for r in t1.values())
    print(f"\n1_agreement_round_75.tsv — {len(t1)} items")
    for k, v in c.most_common():
        print(f"  {k:<13} {v}")
    left = c.get("unsure", 0)
    print(f"\nunsure was 45 of 75, now {left} "
          f"({'the surname-only items' if left else 'none'})")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
