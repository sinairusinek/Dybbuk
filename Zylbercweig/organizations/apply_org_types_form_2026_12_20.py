"""Org-types review form, answers of 2026-12-17, plus two repairs after Maaty's 12-19 session.

Form: https://claude.ai/artifact/K1ZjGMZ6rAJqovpFhi9obf  (42 questions, 4 answered)

  A1 (Noa)  4308 keep Business                                 no change
  A3 (Noa)  1441 Edelstein's management: Traveling Company -> Theatre
  A4 (Noa)  1638 can't tell from the text                      no change
  C2        answered 12-13 with no name on it                  NOT applied

Repairs (already in core_db.tsv when this was committed; checked here):
  ORG-C03181_Q01 (Vilna ghetto Judenrat) was minted as 5212 but stayed on 496 too,
  the Buenos Aires actors' union. 5213 was typed "Musical Organization" (case split).

Idempotent. Usage: python3.11 apply_org_types_form_2026_12_20.py [--apply]
"""
from __future__ import annotations
import datetime as _dt, json, sys
from pathlib import Path
from apply_amateur_hosts_2026_11_21 import _rw, _dump

HERE = Path(__file__).resolve().parent
NEW = "Theatre"

cf, core, ct = _rw(HERE / "core_db.tsv")
df, cards, dt = _rw(HERE / "org_addresses_review.tsv")
by = {r["db_id"]: r for r in core}
assert "ORG-C03181_Q01" not in by["496"]["linked_cluster_ids"]
assert by["5213"]["org_type"] == "Musical organization"
r = by["1441"]
if r["org_type"] == NEW:
    print("already applied"); sys.exit()
print(f"1441: {r['org_type']} -> {NEW}")
if "--apply" not in sys.argv:
    print("dry-run; pass --apply"); sys.exit()
now = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
row = [now, "Noa", "org_addresses", "set_type", "1441", f"org_type={NEW}",
       f"was {r['org_type']}: the theatre's management, part of the company (form A3, 2026-12-17)",
       json.dumps({"source": Path(__file__).name})]
r["org_type"] = NEW
for c in cards:
    if c["db_id"] == "1441":
        c["org_type"] = NEW
_dump(HERE / "core_db.tsv", cf, core, ct)
_dump(HERE / "org_addresses_review.tsv", df, cards, dt)
p = HERE / "activity_log.tsv"
b = p.read_bytes()
eol = b"\r\n" if b"\r\n" in b else b"\n"
with p.open("ab") as f:
    f.write((b"" if b.endswith(b"\n") else eol) + "\t".join(row).encode() + eol)
