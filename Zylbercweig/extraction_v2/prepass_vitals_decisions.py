#!/usr/bin/env python3
"""Decide mechanically what can be decided among the 167 vitals disagreements.

Sinai, 2026-12-13: "for many of these cases you can determine yourself where it
is the same place, different writings, or an institution and place, or a place
with a province". He is right for a well-defined minority, and this script marks
exactly that minority -- no more.

It proposes an answer ONLY where the two surfaces are the same fact written two
ways, by one of three patterns:

  orthographic   the names fold to one string once Yiddish spelling variants are
                 normalised beyond what reconcile_vitals_events.py already does
                 (ווין / וויען, ניו יארק / ניו-יאָרק)          -> same
  region         one side is the other plus an administrative container that
                 does not move the event (ברוקלין / ברוקלין, ניו יאָרק)  -> same
  institution    one side names a hospital, clinic or old-age home and the other
                 the city it stands in (לעמבערג / שפּיטאָל אין לעמבערג) -> same

WHAT IT DELIBERATELY WILL NOT TOUCH -- the trap that makes a blanket
"one name contains the other" rule wrong:

  A ghetto, camp or Aktion site is NOT its city. Dying in the Warsaw ghetto is a
  different fact from dying in Warsaw, and these are Holocaust death records
  where that distinction is the substance of the attestation. 47 of the 167 rows
  carry such a token on one side only, and they look exactly like the region
  pattern to a string matcher. Worse, some are two DIFFERENT camps (טרעבלינקע vs
  קאָנצענטראַציע-לאַגער פּאָניאַטאָוו), a real conflict no containment rule can see.
  Every one of them goes to a human.

Output is a PROPOSAL, never an answer: it writes qa/vitals_prepass.tsv with a
`proposed`, `rule` and `evidence_place` column for a reviewer to confirm or
overturn. Nothing is written to the review store by this script -- see
[[feedback_mint_without_consulting_authority]] and the logged-decision rule:
a proposal is not a decision until a human ratifies it.

    python3.11 prepass_vitals_decisions.py            # report only
    python3.11 prepass_vitals_decisions.py --tsv      # write qa/vitals_prepass.tsv
"""
from __future__ import annotations

import argparse
import csv
import re
import sys
from collections import Counter
from pathlib import Path

csv.field_size_limit(sys.maxsize)

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
RECON = HERE / "qa" / "vitals_events_reconciliation.tsv"
OUT = HERE / "qa" / "vitals_prepass.tsv"

_POINTS = re.compile(r"[֑-ׇ]")
_FINALS = str.maketrans("ךםןףץ", "כמנפצ")


def norm(s: str) -> str:
    """Fold to a comparable form: nikud out, punctuation out, finals medial."""
    s = _POINTS.sub("", (s or "").strip().lower())
    s = re.sub(r"[^\w֐-׿]+", " ", s)
    return " ".join(s.translate(_FINALS).split())


def fold(s: str) -> str:
    """Normalise Yiddish spelling variants of the same sound, then drop spaces.

    This is deliberately more aggressive than norm(): it exists only to decide
    whether two surfaces are one NAME, and is never used to compare two
    different names.
    """
    s = norm(s)
    for a, b in [("וויע", "ווי"), ("אוי", "וי"), ("עע", "ע"),
                 ("וו", "ו"), ("יי", "י"), ("יע", "י"), ("ע", "")]:
        s = s.replace(a, b)
    return s.replace(" ", "")


# A ghetto / camp / Aktion site is a distinct historical place, never a spelling
# of its city. Presence of any of these on either side sends the row to a human.
CAMP = ["געטא", "לאגער", "קאצעט", "אוישוויץ", "טרעבלינק", "מיידאנעק", "מאידאנעק",
        "פארטיליקונג", "קאנצלאגער", "פאוויאק", "קאנצענטראציע", "אומשלאג",
        "בעלזשיץ", "סאביבאר", "חעלמנא", "יאנאווער"]

# Administrative containers: adding one does not move the event.
REGION = ["גאליציע", "גאליציען", "מערבגאליציע", "מזרחגאליציע", "בוקאווינע", "פוילן",
          "פולין", "ליטע", "רוסלאנד", "אוקראינע", "בעסאראביע", "וואלין", "פודאליע",
          "רומעניע", "אונגארן", "ענגלאנד", "ארגענטינע", "בראזיל", "קאנאדע",
          "מעקסיקא", "ישראל", "פאלעסטינע", "דייטשלאנד", "פראנקרייך",
          "קאליפארניע", "קאלאראדא", "ראוד", "איילאנד", "ניו", "יארק", "דזשערזי",
          "פענסילוועניע", "אהייא", "מישיגן", "אילינאי", "טעקסאס", "פלארידא",
          "מאסאטשוסעטס", "געגנט", "גובערניע", "וואיעוואדסטווא", "לענינגראדער",
          "קאליפארניע", "קאליפארניע"]

# Bare articles and prepositions that differ between the two surfaces without
# naming anything ("אַן אומבאַוואוסטן פלאַץ" vs "אומבאַוואוסטן פלאַץ"). Allowed as
# an extra token ONLY beside a shared core, never as the whole difference: that
# is what let "אויפֿן פֿראָנט" / "פֿראָנט" ("at the front" / "front", a war-death
# formula and not a place at all) pass as a place-plus-province.
FILLER = ["א", "אן", "די", "דער", "אויפן", "אין", "ביי", "נעבן"]

# Institutions a person dies in, which stand inside a city.
INST = ["שפיטאל", "קראנקענהויז", "סאניטאריום", "סאנאטאריום", "מושב זקנימ",
        "הקדש", "קליניק", "אלטערס הימ", "אלטער הויז", "הוספיטאל"]


def clean(s: str) -> str:
    """Safe for an unquoted TSV cell: tabs, newlines and quotes out."""
    return " ".join(str(s or "").replace("\t", " ").replace('"', "'").split())


def has(tokens: list[str], s: str) -> bool:
    n = norm(s)
    return any(t in n for t in tokens)


def gazetteer() -> dict[str, str]:
    """Yiddish surface -> QID, from the project's own resolved station files.

    Preferred over any spelling rule: בראָד / בראָדי are one place because the
    gazetteer resolves both to Q465104 (Brody), not because a rule guesses that a
    final yod is droppable. Sinai, 12-13, found the pair on a row the class had
    mislabelled; inventing a final-yod rule to fix one row would be overfitting,
    and a final yod is meaningful elsewhere in Yiddish toponymy.
    """
    out: dict[str, str] = {}
    for p in [REPO / "Zylbercweig" / "plays" / "france_dossier" / "france_stations_resolved.tsv",
              REPO / "Zylbercweig" / "zibn-shtern" / "data" / "working" / "toponyms_attestations.csv"]:
        if not p.exists():
            continue
        delim = "," if p.suffix == ".csv" else "\t"
        with p.open(encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh, delimiter=delim):
                q = ""
                for qf in ("qid", "place_qid", "settlement_qid"):
                    if (r.get(qf) or "").strip().startswith("Q"):
                        q = r[qf].strip()
                        break
                if not q:
                    continue
                for field in ("source_value", "label_yi", "place_name", "station",
                              "name_yiddish", "yiddish"):
                    k = norm(r.get(field, ""))
                    if k:
                        out.setdefault(k, q)
    return out


GAZ: dict[str, str] = {}


def classify(ep: str, vp: str) -> tuple[str, str] | None:
    """(rule, proposed) when the two surfaces are one fact, else None."""
    if not vp.strip() or not ep.strip():
        return None
    # the hard stop: a ghetto or camp is not its city
    if has(CAMP, ep) or has(CAMP, vp):
        return None

    ne, nv = norm(ep), norm(vp)
    if ne == nv:
        return ("identical", "same")
    if fold(ep) == fold(vp):
        return ("orthographic", "same")
    # the gazetteer settles it where a spelling rule cannot
    qe, qv = GAZ.get(ne), GAZ.get(nv)
    if qe and qv and qe == qv:
        return ("gazetteer", "same")

    ie, iv = has(INST, ep), has(INST, vp)
    if ie != iv:
        # one side is an institution, the other a city. Same fact when the
        # institution names that city, and still the same when it is bare
        # ("שפּיטאָל"), since a hospital stands in the city the other side gives.
        inst_s, city_s = (ep, vp) if ie else (vp, ep)
        city_core = fold(city_s)
        if city_core and city_core[:4] in fold(inst_s):
            return ("institution-in-city", "same")
        if len(norm(inst_s).split()) == 1:
            return ("institution-bare", "same")
        return None

    te, tv = set(ne.split()), set(nv.split())
    shared, extra = te & tv, te ^ tv
    if shared and extra:
        # Every differing token must be a named region, or a bare article beside
        # one. A shared core of a single short token is not enough to call two
        # surfaces one place, so require a real name on both sides.
        named = [x for x in extra if any(p == x for p in REGION)]
        filler = [x for x in extra if x in FILLER]
        core_ok = any(len(x) >= 4 for x in shared)
        if named and core_ok and len(named) + len(filler) == len(extra):
            return ("region", "same")
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tsv", action="store_true", help="write qa/vitals_prepass.tsv")
    args = ap.parse_args()

    with RECON.open(encoding="utf-8", newline="") as fh:
        rows = [r for r in csv.DictReader(fh, delimiter="\t")
                if r["verdict"] == "BOTH_DIFFER"]

    def sortkey(r):
        m = re.match(r"P-(\d+)-facs_(\d+)", r["entry_id"])
        return (int(m.group(1)), int(m.group(2)), r["kind"]) if m else (99, 99, r["kind"])

    rows.sort(key=sortkey)

    global GAZ
    GAZ = gazetteer()
    print(f"gazetteer: {len(GAZ)} Yiddish surfaces -> QID")

    out, rules, held = [], Counter(), Counter()
    for i, r in enumerate(rows, 1):
        # `date only` does NOT mean the places are identical: it means reconcile's
        # folding did not call them a conflict. 9 of the 12 show two different
        # strings (בראָד vs בראָדי). So these rows are classified like any other --
        # the place proposal is about the PLACE and says nothing about the year,
        # which stays the reviewer's to answer.
        got = classify(r["edge_place"], r["event_place"])
        # On a date row whose places are already written the same there is nothing
        # to propose about the place -- only the year is disputed, and the form
        # rightly offers no place answer there. Suggesting "same place" would point
        # at an option that is not on screen.
        if got and r["class"] == "date only" and norm(r["edge_place"]) == norm(r["event_place"]):
            got = None
        item = f"V{i:03d}"
        if got:
            rule, proposed = got
            rules[rule] += 1
            out.append({
                "item_id": item, "entry_id": r["entry_id"], "kind": r["kind"],
                "class": r["class"], "edge_place": r["edge_place"],
                "event_place": clean(r["event_place"]), "proposed": proposed, "rule": rule,
            })
        else:
            if not r["event_place"].strip():
                held["event has no place"] += 1
            elif has(CAMP, r["edge_place"]) or has(CAMP, r["event_place"]):
                held["ghetto/camp — historically distinct"] += 1
            elif r["class"] == "date only":
                held["date only"] += 1
            else:
                held["needs reading"] += 1

    print(f"{len(rows)} disagreements")
    print(f"  {len(out)} mechanically decidable (proposed `same`):")
    for k, v in rules.most_common():
        print(f"      {v:3}  {k}")
    print(f"  {len(rows)-len(out)} for a human:")
    for k, v in held.most_common():
        print(f"      {v:3}  {k}")

    if args.tsv:
        with OUT.open("w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(out[0].keys()), delimiter="\t",
                               quoting=csv.QUOTE_NONE, escapechar=None,
                               lineterminator="\n")
            w.writeheader()
            w.writerows(out)
        print(f"\nwrote {OUT} ({len(out)} proposals — confirm before they count)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
