#!/usr/bin/env python3
"""Write the D-G place decisions back into the itinerary resolver's overlay.

Source : Zylbercweig/extraction_v2/qa/kima/defg_place_decisions_2026_11_22.tsv
Target : Zylbercweig/zibn-shtern/data/working/kima/unlinked_confirmed.tsv
         (read by build_itinerary_data.load_gazetteer() as CONFIRMED)

Only KIMA / QID / IDENTIFIED rows are written. UNCERTAIN (Maaty's 320) and
UNLINKED (not-a-place) are never written.

Coordinates are backfilled from local sources keyed by kima_id, then qid.
Rows without coords are still written: they carry the kima_id/qid link, and
the resolver is patched separately to accept coordless entries.
"""
import argparse, csv, os, shutil, sys
from datetime import date

csv.field_size_limit(10**8)
# .../Zylbercweig/extraction_v2/qa/kima/this.py -> repo root is 5 levels up
ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                    "..", "..", "..", ".."))
W = os.path.join(ROOT, "Zylbercweig/zibn-shtern/data/working")
DEC = os.path.join(ROOT, "Zylbercweig/extraction_v2/qa/kima/defg_place_decisions_2026_11_22.tsv")
CONF = os.path.join(W, "kima/unlinked_confirmed.tsv")

# Conflicts where the EXISTING overlay QID is better than the decision's.
# Verified on Wikidata 2026-12-13: Q36704 = Yugoslavia 1918-1992 (matches the
# Leksikon's interwar usage); the decision's Q83286 is the 1945-92 socialist
# state only. Keep the overlay qid, adopt the decision's kima_id.
KEEP_OVERLAY_QID = {"יוגאָסלאַוויע"}


def coord_pool():
    by_kima, by_qid = {}, {}
    g = os.path.join(W, "toponyms_gazetteer.csv")
    for row in csv.DictReader(open(g, encoding="utf-8")):
        la, lo = (row.get("lat") or "").strip(), (row.get("lon") or "").strip()
        if not (la and lo):
            continue
        k = (row.get("kima_id") or "").strip()
        q = (row.get("qid") or "").strip()
        if k:
            by_kima.setdefault(k, (la, lo))
        if q.startswith("Q"):
            by_qid.setdefault(q, (la, lo))
    y = os.path.join(W, "yivo_yiddishland_kima.csv")
    if os.path.exists(y):
        for row in csv.DictReader(open(y, encoding="utf-8")):
            k = (row.get("_kima_id") or "").strip()
            la, lo = (row.get("lat_dec") or "").strip(), (row.get("lon_dec") or "").strip()
            if k and la and lo:
                by_kima.setdefault(k, (la, lo))
    for f in ("kima/wikidata_only_matched.csv", "kima/residual_kima_matched.csv"):
        p = os.path.join(W, f)
        if not os.path.exists(p):
            continue
        for row in csv.DictReader(open(p, encoding="utf-8")):
            la, lo = (row.get("lat") or "").strip(), (row.get("lon") or "").strip()
            if not (la and lo):
                continue
            k = (row.get("_kima_id") or "").strip()
            q = (row.get("qid") or "").strip()
            if k:
                by_kima.setdefault(k, (la, lo))
            if q.startswith("Q"):
                by_qid.setdefault(q, (la, lo))
    return by_kima, by_qid


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--execute", action="store_true", help="write; otherwise dry-run")
    a = ap.parse_args()

    by_kima, by_qid = coord_pool()
    print(f"coord pool: {len(by_kima):,} kima_id, {len(by_qid):,} qid")

    existing = list(csv.DictReader(open(CONF, encoding="utf-8"), delimiter="\t"))
    fields = list(existing[0].keys())
    by_yi = {r["yiddish"]: r for r in existing}
    print(f"overlay before: {len(existing):,} rows")

    dec = [r for r in csv.DictReader(open(DEC, encoding="utf-8"), delimiter="\t")
           if r["decision"].strip() in ("KIMA", "QID", "IDENTIFIED")]
    print(f"decisions in scope: {len(dec):,}")

    added, updated, conflicts, nocoord = [], [], [], 0
    for r in dec:
        yi = r["yiddish"]
        kid = r["kima_id"].strip()
        qid = r["qid"].strip()
        la = lo = ""
        if kid and kid in by_kima:
            la, lo = by_kima[kid]
        elif qid.startswith("Q") and qid in by_qid:
            la, lo = by_qid[qid]
        if not la:
            nocoord += 1

        old = by_yi.get(yi)
        if old:
            oq = old.get("qid", "").strip()
            if oq.startswith("Q") and qid.startswith("Q") and oq != qid:
                conflicts.append((yi, oq, qid))
                if yi in KEEP_OVERLAY_QID:
                    qid = oq  # keep verified-better overlay qid
            changed = False
            if qid.startswith("Q") and old.get("qid", "").strip() != qid:
                old["qid"] = qid; changed = True
            if kid and old.get("kima_id", "").strip() != kid:
                old["kima_id"] = kid; changed = True
            if kid and r.get("kima_name", "").strip() and not old.get("kima_rom", "").strip():
                old["kima_rom"] = r["kima_name"].strip(); changed = True
            if la and not old.get("lat", "").strip():
                old["lat"], old["lon"] = la, lo; changed = True
            if r.get("english", "").strip() and not old.get("label_en", "").strip():
                old["label_en"] = r["english"].strip(); changed = True
            if changed:
                old["method"] = f"defg_review_2026_11_22 (was {old.get('method','')})"
                updated.append(yi)
        else:
            row = {k: "" for k in fields}
            row.update({
                "yiddish": yi, "qid": qid if qid.startswith("Q") else "",
                "kima_id": kid, "kima_rom": r.get("kima_name", "").strip(),
                "lat": la, "lon": lo,
                "label_en": r.get("english", "").strip(),
                "occurrences": r.get("uses", "").strip(),
                "method": "defg_review_2026_11_22",
            })
            by_yi[yi] = row
            added.append(row)

    print(f"\n  new rows      : {len(added):,}")
    print(f"  updated rows  : {len(updated):,}")
    print(f"  qid conflicts : {len(conflicts)} ({len(KEEP_OVERLAY_QID & {c[0] for c in conflicts})} kept overlay qid)")
    print(f"  without coords: {nocoord:,} of {len(dec):,} (link only, not mappable)")
    total = len(existing) + len(added)
    print(f"  overlay after : {total:,} rows")

    if not a.execute:
        print("\nDRY RUN - no write. Re-run with --execute")
        return

    shutil.copy2(CONF, CONF + f".bak-{date.today().isoformat()}")
    out = existing + added  # existing dicts were mutated in place
    with open(CONF, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, delimiter="\t")
        w.writeheader()
        w.writerows(out)
    print(f"\nWROTE {CONF} ({len(out):,} rows); backup alongside .bak-{date.today().isoformat()}")


if __name__ == "__main__":
    main()
