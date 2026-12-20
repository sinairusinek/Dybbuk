"""Move ORG-C02702_Q02 (Vilna Judenrat) from 496 to 5212. Approved by Sinai, 2026-12-20.

The cluster's one mention is Vygodski's membership of the Vilna Judenrat, 1941. It sat on 496,
the Buenos Aires actors' union, through the settlement-audit merge of 2026-06-27. Maaty moved
its sibling ORG-C03181_Q01 to 5212, "Judenrat (Vilna ghetto)", on 2026-12-19; this follows.
It replaces Ruthie's KEEP_IN of 2026-08-18. Both clusters' rows in graph/person_org_edges.tsv
are re-pointed too. plays/kg is derived and picks the move up at its next build.

Idempotent. Usage: python3.11 apply_vilna_judenrat_2026_12_20.py [--apply]
"""
from __future__ import annotations
import datetime as _dt, json, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
CID, SIB, OLD, NEW = "ORG-C02702_Q02", "ORG-C03181_Q01", "496", "5212"
now = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
why = "Vilna Judenrat, not the Buenos Aires actors' union; same body as ORG-C03181_Q01"


def edit(name: str, change) -> None:
    """Rewrite only the lines `change` alters, so quoting and line endings elsewhere stay put."""
    p = HERE / name
    lines = p.read_bytes().decode("utf-8").splitlines(keepends=True)
    cols = lines[0].rstrip("\r\n").split("\t")
    n = 0
    for i, line in enumerate(lines[1:], 1):
        body = line.rstrip("\r\n")
        cells = body.split("\t")
        if len(cells) != len(cols):
            continue
        row = dict(zip(cols, cells))
        change(row)
        new = "\t".join(row[c] for c in cols)
        if new != body:
            lines[i] = new + line[len(body):]
            n += 1
    print(f"{name}: {n} rows")
    if "--apply" in sys.argv:
        p.write_bytes("".join(lines).encode("utf-8"))


def core(r):
    ids = [c.strip() for c in r["linked_cluster_ids"].split("|") if c.strip()]
    if r["db_id"] == OLD and CID in ids:
        ids.remove(CID)
    elif r["db_id"] == NEW and CID not in ids:
        ids.append(CID)
    else:
        return
    r["linked_cluster_ids"] = " | ".join(ids)


def review(r):
    if r["cluster_id"] == CID and r["aligned_db_id"] == OLD:
        r.update(aligned_db_id=NEW, reviewer="Sinai", reviewed_at=now,
                 reviewer_notes=(r["reviewer_notes"] + f" [2026-12-20] moved {OLD} -> {NEW}: {why}.").strip())


def audit(r):
    if r["db_id"] == OLD and r["cluster_id"] == CID and r["decision"] == "KEEP_IN":
        r.update(decision="REMOVE", reviewer="Sinai", reviewed_at=now,
                 reviewer_notes=f"moved to {NEW}: {why}. Was KEEP_IN (Ruthie, 2026-08-18).")


def edges(r):
    if r["cluster_id"] in (CID, SIB) and r["db_id"] == OLD:
        r["db_id"] = NEW


done = f"\tmove\t{CID}\t" in (HERE / "activity_log.tsv").read_text(encoding="utf-8")
edit("core_db.tsv", core)
edit("org_alignment_review.tsv", review)
edit("db_audit_decisions.tsv", audit)
edit("graph/person_org_edges.tsv", edges)
if "--apply" in sys.argv and not done:
    with (HERE / "activity_log.tsv").open("a", encoding="utf-8", newline="") as f:
        f.write("\t".join([now, "Sinai", "org_alignment", "move", CID, f"ALIGN {NEW}", f"was {OLD}: {why}",
                           json.dumps({"source": Path(__file__).name})]) + "\n")
