#!/usr/bin/env python3
"""Mint people_db rows for mention-only people, then give each one a hub.

WHY -- category D of the hub-reachability audit
===============================================
`audit_hub_reachability.py` sorts the Wikidata-reconciled names that reach no
hub into four groups. Group D ("no trace") is people the Leksikon only MENTIONS:
no entry of their own, no people_db row, therefore no hub by design, therefore
their mentions float free. Sinai decided 2026-12-13 that these should get hubs.

They cannot simply be appended to person_hub.tsv: `build_person_hub.py` derives
that file from lexicon ENTRIES and drops anything else. The documented route,
and the one `fb69c715d` already used for 35 external repertoire authors, is:

    1. mint a people_db row carrying the Wikidata QID as the authority anchor
    2. record the evidence in new_mints_evidence.tsv (attested_in_leksikon =
       mentions_only, so probably_not_zylbercweig stays EMPTY -- a mention
       counts as attestation; see README_new_mints.md)
    3. add_dbonly_hubs.py --db-ids ... mints HUB-D<db_id> with n_entries = 0

AUTHORITY FIRST. Every row minted here carries a QID that a human already
reconciled, and the script REFUSES to mint a name whose QID or whose normalized
name already exists in people_db -- the check that
feedback_mint_without_consulting_authority asks for. A mint path with no prior
authority lookup silently duplicates entities.

IDS. people_db is not the live-minting core_db: it is written by these scripts
under Sinai's git identity, so the local high-water mark is reliable. (The
core_db hand-assignment hazard does not apply here -- different table, different
writer.) Ids are still assigned in one contiguous block at the moment of --apply
and the ledger records them.

    python3 mint_mention_only_people.py              # dry run
    python3 mint_mention_only_people.py --apply
"""
from __future__ import annotations
import argparse, csv, io, sys, unicodedata as ud
from pathlib import Path

HERE = Path(__file__).resolve().parent
PDB = HERE / "people_db.tsv"
EVID = HERE / "new_mints_evidence.tsv"
RECON = HERE / "hub_reachability_reconciled_names.tsv"
TODAY = "2026-12-13"
SOURCE = f"mention-only literary figures sweep (Sinai {TODAY})"


def rd(p):
    raw = p.read_text(encoding="utf-8")
    nl = "\r\n" if "\r\n" in raw else "\n"
    return list(csv.DictReader(io.StringIO(raw), delimiter="\t")), nl


def norm(s):
    return ud.normalize("NFKC", (s or "").strip()).lower()


def wr(path, rows, hdr, nl):
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=hdr, delimiter="\t",
                       lineterminator=nl, extrasaction="ignore")
    w.writeheader(); w.writerows(rows)
    with open(path, "w", encoding="utf-8", newline="") as fh:
        fh.write(buf.getvalue())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--reviewer", default="Sinai")
    a = ap.parse_args()

    pdb, pnl = rd(PDB)
    phdr = list(pdb[0].keys())
    evid, enl = rd(EVID)
    ehdr = list(evid[0].keys())
    recon, _ = rd(RECON)

    D = [r for r in recon if r["category"] == "D_no_trace"]
    D.sort(key=lambda r: (-int(r["n_mentions"] or 0), r["wikidata_label"]))

    # --- AUTHORITY CHECK: refuse anything already present -------------------
    have_q = {(r.get("external_source_id") or "").strip() for r in pdb}
    have_q.discard("")
    have_name = {norm(r.get("english")) for r in pdb if r.get("english")}
    have_name |= {norm(r.get("hebname")) for r in pdb if r.get("hebname")}

    # The check must cover the BATCH as well as the table. On 2026-12-13 it did
    # not, and 5 people were minted twice because the reconciled-names file
    # holds one row per SPELLING: Pesach Kaplan arrived as both פּסח קאַפּלאַן
    # and פּסח קפּלן under the same QID, as did Smolenskin, Rauch, Ben-Gurion and
    # Shumiatcher-Hirschbein. Same person, two db rows, two hubs -- exactly the
    # silent duplication feedback_mint_without_consulting_authority describes.
    # A second spelling is a name_variant, never a second person.
    batch_q, batch_name = {}, set()
    mint, skip = [], []
    for r in D:
        if r["qid"] in batch_q:
            first = batch_q[r["qid"]]
            vs = [v for v in (first.get("_variants") or []) if v]
            if r["towd_name"] and r["towd_name"] != first["towd_name"]:
                vs.append(r["towd_name"])
            first["_variants"] = vs
            skip.append((r, f"same QID as {first['wikidata_label']} "
                            f"-> folded in as a name variant")); continue
        if r["qid"] in have_q:
            skip.append((r, f"QID {r['qid']} already in people_db")); continue
        if norm(r["wikidata_label"]) in have_name or norm(r["towd_name"]) in have_name:
            skip.append((r, "name already in people_db")); continue
        if r["db_ids"].strip():
            skip.append((r, f"already has db row {r['db_ids']}")); continue
        if r["candidate_hub_ids"].strip():
            skip.append((r, f"has candidate hub {r['candidate_hub_ids']}")); continue
        batch_q[r["qid"]] = r
        batch_name.add(norm(r["wikidata_label"]))
        mint.append(r)

    hi = max(int(r["db_id"]) for r in pdb if r["db_id"].isdigit())
    print(f"category D            : {len(D)}")
    print(f"  to mint             : {len(mint)}")
    print(f"  skipped             : {len(skip)}")
    for r, why in skip[:10]:
        print(f"     {r['wikidata_label'][:30]:<32} {why}")
    print(f"people_db high water  : {hi}  -> new ids {hi+1}..{hi+len(mint)}")
    print(f"mentions recovered    : {sum(int(r['n_mentions'] or 0) for r in mint)}")

    if not a.apply:
        print("\ndry run -- nothing written. Pass --apply.")
        print("Then: python3 add_dbonly_hubs.py --db-ids "
              f"{hi+1}-{hi+len(mint)} --reviewer {a.reviewer} --apply")
        return 0

    new_pdb, new_evid, ids = [], [], []
    for i, r in enumerate(mint, start=hi + 1):
        ids.append(str(i))
        new_pdb.append({
            "db_id": str(i),
            "hebname": r["towd_name"],
            "english": r["wikidata_label"],
            "external_source_id": r["qid"],
            "external_source": f"Wikidata {r['qid']}",
            "mentioned_in": (f"Zylbercweig Leksikon ({r['n_mentions']} "
                             f"citations, no entry of his/her own)"),
            "source": SOURCE,
            "name_variants": " | ".join(dict.fromkeys(r.get("_variants") or [])),
            "raw": f"{r['wikidata_label']}|{i}|{r['towd_name']}",
        })
        new_evid.append({
            "db_id": str(i),
            "name_english": r["wikidata_label"],
            "name_yiddish": r["towd_name"],
            # a mention IS attestation -> probably_not_zylbercweig stays empty
            "attested_in_leksikon": "mentions_only",
            "leksikon_evidence": (f"{r['n_mentions']} mention(s) in the Leksikon, "
                                  f"no heading of their own"),
            "primary_attestation": f"Wikidata {r['qid']} ({r['wikidata_label']})",
            "source_type": "wikidata_reconciliation",
            "citation_url": f"https://www.wikidata.org/wiki/{r['qid']}",
            "attestation_date": TODAY,
            "role": "mention-only literary/cultural figure",
            "open_questions": ("minted for hub reachability (category D); "
                               "role in the Leksikon is citation, not biography"),
        })

    wr(PDB, pdb + new_pdb, phdr, pnl)
    wr(EVID, evid + new_evid, ehdr, enl)
    print(f"\nwrote {len(new_pdb)} people_db rows and {len(new_evid)} evidence rows")
    print(f"ids: {ids[0]}..{ids[-1]}")
    print("\nNEXT (step 3 -- the hubs):")
    print(f"  python3 add_dbonly_hubs.py --db-ids {','.join(ids)} "
          f"--reviewer {a.reviewer} --apply")
    return 0


if __name__ == "__main__":
    sys.exit(main())
