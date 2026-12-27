#!/usr/bin/env python3
"""Org-types review form: the last open answers (C1, C2, C3) and A4, applied 2026-12-27.

Form: https://claude.ai/artifact/K1ZjGMZ6rAJqovpFhi9obf
Plan: https://claude.ai/artifact/17muu1RzzJMJLbrSVn3h4K
Follows apply_org_types_form_noa_2026_12_27.py (242d801a6), which applied the other 36.

C1, C2, C3 were saved with no name on them; Sinai attributes them to Noa (2026-12-27).

  C1  Noa: Kiev 1233, Warsaw "4696", Moscow 4699, Balti 4704 = Heritage Institution;
      Paris 4934, Iasi 4935 = Cultural/workers' club. 4696 is Oyneg Shabes; the Warsaw
      Kultur-lige is 4698 (Sinai 12-27: read as a slipped digit). Every row already has
      that type: nothing to write, the confirmation is logged. 4696 is not touched.
  C2  Noa: keep Amateur, record the language as Hebrew (2289, 2306, 4675). core_db has no
      language column: the type stays, and the language is logged with each row.
  C3  Noa: "All religious education". Sinai 12-27: a NEW type, Religious education,
      separate from Religious institutions/organizations. The row set is derived from the
      data (name match on yeshiva / talmud torah / cheder / "beys medresh limudim", accents
      stripped; a bare beys-medresh is a house of study and prayer, so not matched)
      and must equal the plan's 40 ids plus 3748 (Montefiore Talmud Torah, which the
      plan's match missed because of the dagesh in its taf). Anything else aborts the run.
      Held out of the match: 3287, the Ladies' Auxiliary for Yeshiva Torah Vodaas, a
      fundraising body, not a school.
      Left for Sinai, not matched: 1575 "beys-medresh le-rabonim" (one row for two
      rabbinical seminaries, Vienna and Odessa); the batei midrash typed Education
      1257, 1952, 2090, 2108 (the ruling keeps batei midrash Religious institutions).
  A4  1638 management of Joseph Philip and H. Wachtel: Traveling Company -> Theatre.
      Noa: "can't tell from the text". Fanny Grossman's full entry (vol. 1, p. 278): she
      settled in Boston (באָזעצט זיך) and began there under this management, touring
      only later: a resident company. Sinai 12-27 agreed.

Writes (dry-run by default): core_db.tsv, org_alignment_review.tsv, activity_log.tsv.
No new ids. Idempotent.

Usage: python3.11 apply_org_types_form_c1_c3_a4_2026_12_27.py [--apply]
"""
from __future__ import annotations

import csv
import io
import json
import re
import sys
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

csv.field_size_limit(10 ** 9)
ORG = Path(__file__).resolve().parent
NOW = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
TAG = "org-types form (2026-12-27)"
SRC = "apply_org_types_form_c1_c3_a4_2026_12_27.py"

REL_EDU = "Religious education"   # new type, C3
HER, CLUB, AMATEUR, THEATRE = "Heritage Institution", "Cultural/workers' club", "Amateur", "Theatre"

C1 = {"1233": HER, "4698": HER, "4699": HER, "4704": HER, "4934": CLUB, "4935": CLUB}
C2 = ["2289", "2306", "4675"]
C3_PLAN = set("737 941 1133 1571 1602 1620 1856 1862 1926 1939 1943 1950 1973 1985 1986 2006 "
              "2008 2040 2041 2082 2099 2101 2186 2228 2229 2230 2231 2232 2233 2234 3763 3778 "
              "3791 3798 3810 3827 3830 3835 5060 5061".split())
C3_ADD = {"3748"}
C3_HELD = {"3287"}
C3_PAT = re.compile(r'ישיב|תלמוד[ -]?תור|ת"ת|ת״ת|חדר|מדרש למודים|yeshiv|talmud|cheder|heder', re.I)
A4 = ("1638", "Traveling Company", THEATRE)


def sk(s: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", s or "") if not unicodedata.combining(c))


def read(p: Path):
    raw = p.read_bytes().decode("utf-8")
    nl = "\r\n" if raw.split("\n", 1)[0].endswith("\r") else "\n"
    rd = csv.DictReader(io.StringIO(raw, newline=""), delimiter="\t")
    return list(rd.fieldnames), list(rd), nl


def write(p: Path, fields, rows, nl):
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=fields, delimiter="\t", lineterminator=nl, quoting=csv.QUOTE_MINIMAL)
    w.writeheader()
    w.writerows(rows)
    p.write_bytes(buf.getvalue().encode("utf-8"))


def main() -> int:
    apply = "--apply" in sys.argv
    kf, core, knl = read(ORG / "core_db.tsv")
    af, al, anl = read(ORG / "org_alignment_review.tsv")
    byid = {r["db_id"]: r for r in core}
    log: list[list[str]] = []
    errors = 0

    def L(reviewer, action, target, decision, text, extra):
        log.append([NOW, reviewer, "org_review", action, target, decision, f"{TAG}: {text}",
                    json.dumps({**extra, "source": SRC}, ensure_ascii=False)])

    def retype(d, typ, reviewer, why):
        r = byid[d]
        if r["org_type"] != typ:
            L(reviewer, "set_type", d, "", f"{r['org_type']} -> {typ}: {why}", {"org_type": typ})
            print(f"  type {d}: {r['org_type']} -> {typ}")
            r["org_type"] = typ
        for a in al:
            if a.get("aligned_db_id", "").strip() == d and a.get("org_type", typ) != typ:
                a["org_type"] = typ

    # ---- C1: confirm, write nothing
    for d, typ in C1.items():
        if byid[d]["org_type"] != typ:
            print(f"C1: {d} is {byid[d]['org_type']!r}, expected {typ!r}")
            errors += 1
    if not any(e[4] == "C1" for e in log):
        L("Noa", "confirm", "C1", "AS_NOW",
          "Kultur-lige branches: 1233 4698 4699 4704 Heritage Institution, 4934 4935 Cultural/workers' club, "
          "as in the data. Noa's '4696' read as 4698 (Sinai); 4696 Oyneg Shabes untouched",
          {"db_ids": sorted(C1, key=int)})

    # ---- C2: keep Amateur, language Hebrew (logged)
    for d in C2:
        if byid[d]["org_type"] != AMATEUR:
            print(f"C2: {d} is {byid[d]['org_type']!r}, expected Amateur")
            errors += 1
        L("Noa", "confirm", d, "AS_NOW", "C2: keep Amateur; language Hebrew (core_db has no language column)",
          {"org_type": AMATEUR, "language": "Hebrew"})

    # ---- C3: derive, diff, retype
    live = [r for r in core if not r["merged_into"].strip() and not r["deprecated"].strip()]
    hits = {r["db_id"] for r in live
            if C3_PAT.search(sk(" ".join([r["name"], r["name_yiddish"], r["name_variants"], r["name_yiddish_translit"]])))}
    already = {r["db_id"] for r in core if r["org_type"] == REL_EDU}
    derived = (hits - C3_HELD) | already
    want = C3_PLAN | C3_ADD
    if derived != want:
        print(f"C3 diff: in data only {sorted(derived - want, key=int)}; in plan only {sorted(want - derived, key=int)}")
        errors += 1
    else:
        print(f"C3: data matches plan+3748 ({len(want)} rows)")
    for d in sorted(want, key=int):
        if byid[d]["org_type"] not in ("Education", REL_EDU):
            print(f"C3: {d} is {byid[d]['org_type']!r}, expected Education")
            errors += 1
    if not errors:
        for d in sorted(want, key=int):
            retype(d, REL_EDU, "Noa", "C3: 'All religious education'; new type (Sinai 2026-12-27)")

    # ---- A4
    d, was, typ = A4
    if byid[d]["org_type"] not in (was, typ):
        print(f"A4: {d} is {byid[d]['org_type']!r}")
        errors += 1
    else:
        retype(d, typ, "Sinai", "A4: resident company in Boston (Fanny Grossman, vol. 1 p. 278: "
               "settled in Boston, began under this management, toured later); Noa had 'can't tell'")

    n_types = sum(1 for e in log if e[3] == "set_type")
    print(f"\n{n_types} retypes; {len(log)} log rows; {errors} errors")
    if errors:
        print("errors: nothing written")
        return 2
    if not apply:
        print("DRY RUN -- re-run with --apply")
        return 0
    write(ORG / "core_db.tsv", kf, core, knl)
    write(ORG / "org_alignment_review.tsv", af, al, anl)
    if n_types:
        p = ORG / "activity_log.tsv"
        b = p.read_bytes()
        eol = "\r\n" if b.split(b"\n", 1)[0].endswith(b"\r") else "\n"
        buf = io.StringIO()
        csv.writer(buf, delimiter="\t", lineterminator=eol).writerows(log)
        p.write_bytes(b + (b"" if b.endswith(b"\n") else eol.encode()) + buf.getvalue().encode("utf-8"))
    print("WROTE core_db, org_alignment_review, activity_log")
    return 0


if __name__ == "__main__":
    sys.exit(main())
