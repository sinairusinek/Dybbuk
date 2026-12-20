#!/usr/bin/env python3
"""Maaty's Questions-tab answers -> zibn-shtern/data/reference/place_qid_overrides.tsv.

    python3.11 apply_questions_tab.py KimaPlaces.csv [--execute]     then build_unified_toponyms.py

Reads maaty_place_answers.tsv (tab=Questions, status=id). Each answer is written for the
entries the question named, never for "*": Maaty judged those entries, not the spelling.
That matters for אָסטראָג, which also occurs in an entry that was not asked about.

Three answers gave a Kima id only. The gazetteer is keyed by QID, so theirs are in KIMA_QID,
each matched on name and coordinates. Malastovka (Kima 22595) has no QID and no coordinates
in Kima, so it cannot be linked yet. Idempotent.
"""
import csv, sys
from pathlib import Path

csv.field_size_limit(10**9)
HERE = Path(__file__).resolve().parent
DATA = HERE.parents[2] / "zibn-shtern" / "data"
OVR = DATA / "reference" / "place_qid_overrides.tsv"
BACK = DATA / "working" / "kima" / "kima_backfill_confirmed.tsv"
KIMA_QID = {"85747": "Q1141853",   # Hincesti; Kima's own record carries this QID
            "89630": "Q219775",    # Derazhnia, Khmelnytskyi oblast
            "27177": "Q4441995"}   # Stepantsi, Kaniv raion
ONLY = {"אָסטראָג": {"5-facs_353_r_4"}}


def rd(p, d="\t"):
    with open(p, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f, delimiter=d))


def append(p, rows):
    fields = list(rd(p)[0])
    raw = p.read_bytes()
    eol = "\r\n" if b"\r\n" in raw else "\n"
    with open(p, "a", encoding="utf-8", newline="") as f:
        if not raw.endswith(b"\n"):
            f.write(eol)
        csv.DictWriter(f, fieldnames=fields, delimiter="\t", lineterminator=eol, restval="").writerows(rows)


heb = {r["id"]: r["primary_heb_full"] for r in rd(sys.argv[1], ",")}   # a blank would hide a Hebrew name we already show
att = {}
for r in rd(DATA / "working" / "toponyms_attestations.csv", ","):
    if r["source_corpus"] == "person":
        att.setdefault(r["source_value"].strip(), set()).add(r["source_record_id"])
labelled = {r["qid"] for r in rd(DATA / "working" / "toponyms_gazetteer.csv", ",") if r["label_en"]}
have = {(r["corpus"], r["record_id"], r["source_value"]) for r in rd(OVR)}
kima_have = {r["qid"] for r in rd(BACK)}
new, back, answers = [], {}, 0
for a in rd(HERE / "maaty_place_answers.tsv"):
    if a["tab"] != "Questions" or a["status"] != "id":
        continue
    q = a["qid"] or KIMA_QID.get(a["kima_id"], "")
    if not q:
        print("no QID, not linked:", a["yiddish"], "Kima", a["kima_id"], a["label_en"])
        continue
    recs = ONLY.get(a["yiddish"], att.get(a["yiddish"], set()))
    assert recs, a["yiddish"]
    answers += 1
    for rec in sorted(recs):
        if ("person", rec, a["yiddish"]) in have:
            continue
        # a label here renames the QID everywhere, so give one only where there is none
        new.append(dict(corpus="person", record_id=rec, source_value=a["yiddish"], qid=q,
                        label_en="" if q in labelled else a["label_en"], lat=a["lat"], lon=a["lon"],
                        note=f"Maaty, places sheet 2026-12-19, Questions row {a['row']} ({a['confidence']}): {a['comment']}"))
    if a["kima_id"] and q not in kima_have:
        back[q] = dict(qid=q, kima_id=a["kima_id"], kima_rom=a["kima_name"], kima_heb=heb[a["kima_id"]],
                       match_method="maaty_sheet" if a["qid"] else "name_coords", source="Maaty Questions tab 2026-12-19")
print(f"{answers} answers; {len(new)} new override rows; {len(back)} new QID-Kima pairs")
if "--execute" in sys.argv:
    append(OVR, new)
    append(BACK, list(back.values()))
