#!/usr/bin/env python3
"""
Link organization mentions to org clusters on (title, settlement).

Why: an org *title* alone is not an identifier. Generic descriptors dominate the
collisions -- "יידישן טעאַטער" (the Yiddish Theatre) appears under 30 distinct
clusters, "הזמיר" under 18, "קאָנסערוואַטאָריע" under 14. 13.7% of org mention rows
carry a title that maps to more than one cluster. Adding the settlement to the key
collapses that to ~1.6% of keys.

Reads   organizations_clustered.tsv  (mention rows + cluster_id)
Writes  org_mention_links.tsv        (one row per mention row, with its resolution)

Status vocabulary:
  linked_title            title is globally unique -> one cluster
  linked_title_settlement title was ambiguous, (title, settlement) resolved it
  ambiguous_no_settlement title ambiguous and the mention carries NO settlement
  ambiguous_residual      title ambiguous, settlement present, still >1 cluster
  unlinked                no title, or no cluster_id on the row

Read-only on every curated file. Does NOT touch core_db.tsv (the live Zalmen app
owns that; links there are minted by the app, never hand-assigned).
"""
import csv, sys, unicodedata
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from place_norm import norm as place_norm

csv.field_size_limit(10**9)
HERE = Path(__file__).resolve().parent
SRC = HERE / "organizations_clustered.tsv"
OUT = HERE / "org_mention_links.tsv"

COL_TITLE = "_ - organizations - _ - title"
COL_CLUSTERED = "clustered organization"
COL_SETTLEMENT = "_ - organizations - _ - locations - _ - settlement"
COL_TYPE = "_ - organizations - _ - org_type"
COL_XMLID = "_ - xml:id"
COL_FILE = "File"


def nfc(s: str) -> str:
    # The corpus mixes precomposed and decomposed Yiddish vowel marks (U+FB2E vs
    # U+05D0+U+05B7). Without NFC, identical-looking titles never match.
    return unicodedata.normalize("NFC", (s or "").strip())


def title_of(row: dict) -> str:
    return nfc(row.get(COL_TITLE))


def settlement_key(row: dict) -> str:
    return place_norm(nfc(row.get(COL_SETTLEMENT)))


def main() -> int:
    rows = list(csv.DictReader(SRC.open(encoding="utf-8-sig"), delimiter="\t"))

    # Pass 1: build the two indexes.
    by_title = defaultdict(set)
    by_title_place = defaultdict(set)
    for r in rows:
        t, cid = title_of(r), (r.get("cluster_id") or "").strip()
        if not (t and cid):
            continue
        by_title[t].add(cid)
        st = settlement_key(r)
        if st:
            by_title_place[(t, st)].add(cid)

    # Pass 2: resolve each mention row.
    out, counts = [], defaultdict(int)
    for r in rows:
        t, cid = title_of(r), (r.get("cluster_id") or "").strip()
        st = settlement_key(r)
        cands, status, resolved = sorted(by_title.get(t, ())), "unlinked", ""

        if not (t and cid):
            status = "unlinked"
        elif len(cands) == 1:
            status, resolved = "linked_title", cands[0]
        elif not st:
            status = "ambiguous_no_settlement"
        else:
            pc = sorted(by_title_place.get((t, st), ()))
            if len(pc) == 1:
                status, resolved = "linked_title_settlement", pc[0]
            elif len(pc) > 1:
                status, cands = "ambiguous_residual", pc
            else:
                status = "ambiguous_no_settlement"

        counts[status] += 1
        out.append({
            "file": r.get(COL_FILE, ""),
            "xml_id": r.get(COL_XMLID, ""),
            "title": t,
            "clustered_organization": nfc(r.get(COL_CLUSTERED)),
            "org_type": (r.get(COL_TYPE) or "").strip(),
            "settlement_as_written": nfc(r.get(COL_SETTLEMENT)),
            "settlement_key": st,
            "row_cluster_id": cid,
            "link_status": status,
            "resolved_cluster_id": resolved,
            "n_title_candidates": len(by_title.get(t, ())),
            "candidate_cluster_ids": "|".join(cands),
        })

    with OUT.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(out[0]), delimiter="\t", lineterminator="\n")
        w.writeheader()
        w.writerows(out)

    tot = len(out)
    print(f"rows {tot}  ->  {OUT.name}")
    for k in ("linked_title", "linked_title_settlement", "ambiguous_no_settlement",
              "ambiguous_residual", "unlinked"):
        print(f"  {k:24} {counts[k]:6}  {100*counts[k]/max(1,tot):5.1f}%")
    linked = counts["linked_title"] + counts["linked_title_settlement"]
    print(f"  {'LINKED total':24} {linked:6}  {100*linked/max(1,tot):5.1f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
