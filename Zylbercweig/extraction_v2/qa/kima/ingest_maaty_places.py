#!/usr/bin/env python3
"""Ingest Maaty's answers from the places sheet (finished 2026-12-19).

Sheet: https://docs.google.com/spreadsheets/d/16hD6nbVee2oEqqUbWwLBHth-JXxn7lxNjBQkXa9Fesk/edit

    python3.11 ingest_maaty_places.py parse SHEET.xlsx KimaPlaces.csv WD.json
        -> maaty_place_answers.tsv, every row of both tabs, answered or not.
           WD.json = {qid: {label, co: [lat, lon]}}, fetched from Wikidata.
    python3.11 ingest_maaty_places.py apply [--execute]
        -> writes the D-G answers that carry an id into the itinerary
           resolver's overlay (unlinked_confirmed.tsv). Dry run by default.

Only `status=id` rows from the D-G tab reach the overlay. A comment that says
"Open", "Identified ... no id yet" or "Proposed, not yet confirmed" is not a
link, even when it names a candidate id. The Questions tab feeds the toponym
gazetteer (place_qid_overrides.tsv), not this overlay, and is not applied here.
"""
import csv, json, os, re, sys

csv.field_size_limit(10**8)
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
OUT = os.path.join(HERE, "maaty_place_answers.tsv")
CONF = os.path.join(ROOT, "Zylbercweig/zibn-shtern/data/working/kima/unlinked_confirmed.tsv")
METHOD = "maaty_sheet_2026_12_19"
COLS = ["tab", "row", "yiddish", "uses", "status", "confidence", "kima_id", "kima_name",
        "qid", "label_en", "lat", "lon", "choice", "comment"]
# Countries, regions and seas: a point would plot a false station, so no coordinates.
AREAS = {"Q34", "Q36", "Q298", "Q865", "Q15180", "Q3575913"}
AREA_KIMA = {"9530", "7547", "9587", "4747", "1775", "9623", "2336", "1804"}

# Right for the one entry Maaty read, unsafe as a global key: the resolver falls back
# word by word, so bare "York" turned "ניו יאָרקער יידישן קונסט-טעאַטער" into York, Pa.,
# and "כאָר" is also the word "choir". Kept in the answers TSV, never in the overlay.
HOLD = {"יאָרק", "כאָר"}


def status(unlinked, has_id, comment):
    if unlinked: return "not_a_place"
    if has_id: return "id"
    c = comment.lower()
    if c.startswith("same place"): return "same_as_open"
    if c.startswith("proposed"): return "proposed"
    if c.startswith("identified") or "no id " in c or "no exact id" in c: return "identified_no_id"
    return "open" if c else "unanswered"


def parse(xlsx, kima_csv, wd_json):
    import openpyxl
    kima = {r["id"]: r for r in csv.DictReader(open(kima_csv, encoding="utf-8"))}
    wd = json.load(open(wd_json, encoding="utf-8"))
    wb = openpyxl.load_workbook(xlsx, read_only=True)

    def rows(tab, width):
        for n, r in enumerate(wb[tab].iter_rows(values_only=True), 1):
            r = [" ".join(str("" if c is None else c).split()) for c in r]
            r += [""] * (width - len(r))
            if n > 1 and r[0]:
                yield n, r

    out = []
    def add(tab, n, yi, uses, kid, qid, unlinked, choice, comment):
        comment = comment.replace(" — Maaty", "")
        k, w = kima.get(kid, {}), wd.get(qid, {})
        assert not kid or k, f"{tab} {n}: unknown Kima id {kid}"
        assert not qid or w.get("label"), f"{tab} {n}: unknown QID {qid}"
        co = ("", "")
        if not (qid in AREAS or kid in AREA_KIMA):
            co = w.get("co") or (k.get("lat", ""), k.get("lon", ""))
            co = tuple("" if c in ("NULL", None) else c for c in co)
        out.append(dict(tab=tab, row=n, yiddish=yi, uses=uses,
                        status=status(unlinked, bool(kid or qid), comment),
                        confidence=("likely" if re.match(r"(most likely|probably)", comment, re.I)
                                    else "stated") if kid or qid else "",
                        kima_id=kid, kima_name=k.get("primary_rom_full", ""), qid=qid,
                        label_en=w.get("label", "") or k.get("primary_rom_full", ""),
                        lat=co[0], lon=co[1], choice=choice, comment=comment))

    for n, r in rows("Questions", 11):
        add("Questions", n, r[0], "", re.sub(r"\D", "", r[7]), r[8],
            r[9].lower() == "true", "", r[10])
    for n, r in rows("D–G places", 12):
        ch, idv, kid, qid = r[9], r[10], "", ""
        if ch.startswith("Other"):
            if idv.startswith("Q"): qid = idv
            else: kid = re.sub(r"\D", "", idv)
        elif ch.startswith("Option"):
            m = re.match(r"Kima (\d+)", r[5 + int(ch[-1])])
            assert m, f"row {n}: option without a Kima id"
            kid = m.group(1)
        add("D-G", n, r[0], r[1], kid, qid, ch.startswith("Not a place"), ch, r[11])

    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLS, delimiter="\t", lineterminator="\n")
        w.writeheader(); w.writerows(out)
    from collections import Counter
    for (t, s), c in sorted(Counter((r["tab"], r["status"]) for r in out).items()):
        print(f"{t:10} {s:18} {c}")


def apply(execute):
    raw = open(CONF, encoding="utf-8", newline="").read()
    eol = "\r\n" if "\r\n" in raw else "\n"
    old = list(csv.DictReader(raw.splitlines(), delimiter="\t"))
    fields = list(old[0])
    have = {r["yiddish"]: r for r in old}
    new, same, clash = [], 0, []
    for r in csv.DictReader(open(OUT, encoding="utf-8", newline=""), delimiter="\t"):
        if r["tab"] != "D-G" or r["status"] != "id":
            continue
        if r["yiddish"] in HOLD:
            print("  held:", r["yiddish"], "=", r["label_en"])
            continue
        o = have.get(r["yiddish"])
        if o:
            if (r["qid"] and o["qid"] == r["qid"]) or (r["kima_id"] and o["kima_id"] == r["kima_id"]):
                same += 1
            else:
                clash.append((r["yiddish"], o["qid"] or o["kima_id"], o["label_en"] or o["kima_rom"],
                              r["qid"] or r["kima_id"], r["label_en"]))
            continue
        row = dict.fromkeys(fields, "")
        row.update(yiddish=r["yiddish"], qid=r["qid"], kima_id=r["kima_id"],
                   kima_rom=r["kima_name"], lat=r["lat"], lon=r["lon"], label_en=r["label_en"],
                   occurrences=r["uses"], method=METHOD + ("_likely" if r["confidence"] == "likely" else ""))
        have[r["yiddish"]] = row
        new.append(row)
    print(f"overlay {len(old)} -> {len(old) + len(new)}: {len(new)} new, {same} already there, {len(clash)} clash (left as is)")
    for c in clash: print("  clash", c)
    if execute:
        with open(CONF, "a", newline="", encoding="utf-8") as f:
            if not raw.endswith("\n"): f.write(eol)
            csv.DictWriter(f, fieldnames=fields, delimiter="\t", lineterminator=eol).writerows(new)


if __name__ == "__main__":
    if sys.argv[1] == "parse": parse(*sys.argv[2:5])
    else: apply("--execute" in sys.argv)
