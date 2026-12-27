#!/usr/bin/env python3
"""Org-types review form: Noa Shur's answers of 2026-12-26, applied 2026-12-27.

Form: https://claude.ai/artifact/K1ZjGMZ6rAJqovpFhi9obf  (questions as of 2026-12-13)
Sinai, 2026-12-27: "apply Noa's org form answers".

Each table entry names the question it answers. Not applied here:
  C1, C2, C3  answered with no name on them
  F6, I2      Noa: "Defer"
  C4b, J9, K4, K7  answered "as now": nothing to change
  F3          already done: 5126 was created as Non-Yiddish Theatre (Judith, 11-23)

Three answers reach a row the form did not show:
  F1  db 840 (פרייע יידישע פֿאָלקס-בינע, Vienna) already holds the theatre Deutsch
      founded (33 passages, 11-22). Noa: "Right name: Freie Jüdische Volksbühne", so
      4404 and 4504 both merge into 840 rather than leaving two rows of one name.
  H5  4701 is the Los Angeles IKUF and 4702 the Buenos Aires IKUF: both become
      children of the world IKUF. 3010 (Warsaw ghetto cultural society) is left alone.
  K3  5143 was created for the cluster by Judith (11-23); Noa aligns it to 1929,
      so 5143 merges into 1929.

Writes (dry-run by default): core_db.tsv, org_alignment_review.tsv,
organizations_clustered.tsv, activity_log.tsv. New ids from origin's high-water
mark at run time. Idempotent. Run sync_address_cards.py afterwards.

Usage: python3.11 apply_org_types_form_noa_2026_12_27.py [--apply]
"""
from __future__ import annotations

import csv
import io
import json
import subprocess
import sys
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

csv.field_size_limit(10 ** 9)
ORG = Path(__file__).resolve().parent
sys.path.insert(0, str(ORG.parent / "zalmen"))
import mention_removals  # noqa: E402

REVIEWER = "Noa"
NOW = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
TAG = "org-types form (Noa, 2026-12-26)"
SRC = "apply_org_types_form_noa_2026_12_27.py"
HEAD, SENT = "_ - heading", "_ - organizations - _ - relations - _ - original_sentence"

AGENCY, TC, TH, TRS = "Theatre/concert agency", "Traveling Company", "Theatre", "Theatre-related Society/ Union"
JP, TU, HER = "Jewish political bodies", "Trade Union / Professional Association", "Heritage Institution"
STUD, ART, FUND = "Students' association", "Artists' group", "Fund/Foundation"   # new types, I1 I3 I4 I5

# key: (English name, Yiddish name, address, parent (db id or MINT:key), org_type)
MINTS = {
    "taubenhalle": ("Taubenhalle, Czernowitz", "טויבענהאַלע", "טשערנאָוויץ", "", TH),                       # F5
    "serious_theatre_soc": ("Society for a Serious Artistic Yiddish Theatre, Warsaw (1911)",
                            "געזעלשאַפֿט פֿאַר אַן ערנסטן קינסטלערישן יידישן טעאַטער", "וואַרשע", "", TRS),  # F7
    "shubert_houses": ("Shubert vaudeville houses (management)", "וואָדעוויל-הייזער פֿון שובערט", "ניו יאָרק", "", AGENCY),   # G6
    "dillingham_houses": ("Dillingham vaudeville houses (management)", "וואָדעוויל-הייזער פֿון דילינגהעים", "ניו יאָרק", "", AGENCY),
    "ziegfeld_houses": ("Ziegfeld vaudeville houses (management)", "וואָדעוויל-הייזער פֿון זיגפֿילד", "ניו יאָרק", "", AGENCY),
    "ajc_chicago": ("American Jewish Congress, Chicago office", "אַמעריקאַנער יידישער קאָנגרעס (שיקאַגאָ)", "שיקאַגאָ", "2506", JP),  # H1
    "histadrut": ("Histadrut (General Federation of Labour, Eretz Israel)", "הסתדרות", "", "", TU),           # H2
    "histadrut_us": ("Histadrut campaign in America", "הסתדרות (קאַמפּיין אין אַמעריקע)", "", "MINT:histadrut", TU),
    "jnf": ("Jewish National Fund (Keren Kayemet LeIsrael)", "יידישער נאַציאָנאַלפֿאָנד (קרן קימת לישראל)", "", "", JP),  # H3
    "uht_chicago": ("United Hebrew Trades, Chicago", "פֿאַראייניקטע יידישע געווערקשאַפטן (שיקאַגע)", "שיקאַגע", "2535", JP),  # H4
    "ikuf_world": ("IKUF (world Yiddish cultural federation, 1937)", "איקוף (וועלט-פֿאַרבאַנד)", "", "", HER),  # H5
    "ikuf_belgium": ("IKUF, Belgium", "איקוף (בעלגיע)", "בעלגיע", "MINT:ikuf_world", HER),
    "ikuf_poland": ("IKUF, Poland", "איקוף (פּוילן)", "פּוילן", "MINT:ikuf_world", HER),
}

# P: (parent cluster, [(heading contains, sentence contains)], decision, target, child settlement, evidence)
PARTIAL = [
    ("ORG-C00819_Q01", [("ריינגאָלד", "")], "NEW", "MINT:ajc_chicago", "שיקאַגאָ",
     "H1: 'אין אָפיס פֿון אַמעריקאַנער יידישן קאָנגרעס אין שיקאַגאָ' -- the Chicago office"),
    ("ORG-C02030_Q01", [("יוקלסאָן", "")], "NEW", "MINT:uht_chicago", "שיקאַגע",
     "H4: 'פֿאַזיצער פֿון די „פֿאַראייניקטע יידישע געווערקשאַפטן אין שיקאַגע\"' -- the Chicago body"),
    ("ORG-C00970_Q01", [("זילבערשטיין", "")], "NEW", "MINT:ikuf_belgium", "בעלגיע",
     "H5: co-founder of IKUF (1937) and its Belgian secretary"),
    ("ORG-C00970_Q01", [("רייזען, זלמן", "")], "NEW", "MINT:ikuf_poland", "פּוילן",
     "H5: Zalman Reisen, active in IKUF in Poland"),
]

# N: parent cluster -> [(Yiddish name, place, decision, target, evidence)]; the parent becomes SPLIT_DONE
ENUM = {
    "ORG-C05239": [  # G5
        ("מאָגולעסקאָס טרופּע", "", "ALIGN", "337", "G5: one child for Mogulesko's troupe"),
        ("גאָלדפֿאַדענס טרופּע", "", "ALIGN", "42", "G5: one child for Goldfaden's troupe"),
    ],
    "ORG-C00976": [  # G6
        ("וואָדעוויל-הייזער פֿון שובערט", "ניו יאָרק", "NEW", "MINT:shubert_houses", "G6: three new orgs, managements"),
        ("וואָדעוויל-הייזער פֿון דילינגהעים", "ניו יאָרק", "NEW", "MINT:dillingham_houses", "G6"),
        ("וואָדעוויל-הייזער פֿון זיגפֿילד", "ניו יאָרק", "NEW", "MINT:ziegfeld_houses", "G6"),
    ],
}

# W: (cluster, decision, target, evidence). Noa answered these rows' own question, so a
# reviewer's earlier decision on them is superseded (no stale-skip).
WHOLE = [
    ("ORG-C03243", "GENERIC", "", "F2: unlink from 569 (founded 1940); a generic Yiddish theatre in Czernowitz, 1935"),
    ("ORG-C02130", "NEW", "MINT:taubenhalle", "F5: a theatre or concert hall"),
    ("ORG-C06601", "NEW", "MINT:serious_theatre_soc", "F7: Warsaw 1911, not the Danzig theatre of 1936 (726)"),
    ("ORG-C01743", "ALIGN", "459", "G1: 'די טרופּעס פֿון זיגלער' -> the Ziegler troupe"),
    ("ORG-C02279", "ALIGN", "1648", "G2: Ben Banus's troupes -> 1648"),
    ("ORG-C04520", "ALIGN", "813", "G3: Simon's troupes -> 813"),
    ("ORG-C04594", "ALIGN", "305", "G4: Krause's troupes -> 305"),
    ("ORG-C00819_Q01", "ALIGN", "2506", "H1: the placeless mentions stay on the parent body"),
    ("ORG-C01265_Q01", "NEW", "MINT:histadrut_us", "H2: all 7 mentions are American work for the Histadrut"),
    ("ORG-C02493_Q01", "NEW", "MINT:jnf", "H3: the JNF only"),
    ("ORG-C02030_Q01", "ALIGN", "2535", "H4: the New York body (first secretary 1888)"),
    ("ORG-C00970_Q01", "NEW", "MINT:ikuf_world", "H5: one world IKUF"),
    ("ORG-C01645_Q02", "ALIGN", "1929", "K3: the New York schools of the Folk Institute"),
]

# loser -> (keeper, evidence)
MERGES = {
    "3267": ("3133", "A2: one bureau; 'דזשניש' is an OCR misreading of 'דזשואיש'"),
    "3197": ("2821", "C4a: one literary-dramatic club, New York"),
    "2458": ("2583", "E-3154: one party, the Left Poale Zion"),
    "4504": ("840", "F1: one theatre, Vienna Nov. 1920; right name Freie Jüdische Volksbühne (Deutsch's entry)"),
    "4404": ("840", "F1: one theatre, Vienna Nov. 1920 (Jüdische Kammerspiele is the other name)"),
    "5143": ("1929", "K3: the Sholem Aleichem Institute schools in New York are the Folk Institute"),
    "1940": ("1941", "K5: one school, Sholem Aleichem School 2"),
    "3184": ("3073", "K6: one home for older members at the Arbeter-ring"),
}

PARENTS = {   # child -> (parent, evidence)
    "3154": ("2583", "E-3154: the kitchen of the Left Poale Zion"),
    "9": ("602", "E-9: Hashomer Hatzair press"),
    "5107": ("189", "K1: Arbeter-ring"),
    "1942": ("1929", "K2: a child of the Folk Institute"),
    "4701": ("MINT:ikuf_world", "H5: Los Angeles IKUF"),
    "4702": ("MINT:ikuf_world", "H5: Buenos Aires IKUF"),
}

RETYPE = {   # db -> (type, evidence)
    "3133": (AGENCY, "A2"),
    "5149": (TC, "F4: Klug's troupe"),
    "2225": (STUD, "I1: new type"),
    "5134": (ART, "I3: new type"),
    "3847": (ART, "I4: new type"),
    "2192": (FUND, "I5: new type"),
}
RENAME = {"5149": ("name", "Klug's troupe (Prague)", "F4")}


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


def pipes(v: str) -> list[str]:
    return [x.strip() for x in (v or "").split("|") if x.strip()]


def origin_high_water() -> int:
    subprocess.run(["git", "fetch", "origin", "main"], cwd=ORG, capture_output=True, timeout=120)
    out = subprocess.run(["git", "show", "origin/main:Zylbercweig/organizations/core_db.tsv"],
                         cwd=ORG, capture_output=True, text=True, timeout=120, check=True).stdout
    return max(int(r["db_id"]) for r in csv.DictReader(io.StringIO(out), delimiter="\t") if r["db_id"].isdigit())


def main() -> int:
    apply = "--apply" in sys.argv
    kf, core, knl = read(ORG / "core_db.tsv")
    af, al, anl = read(ORG / "org_alignment_review.tsv")
    cf, cl, cnl = read(ORG / "organizations_clustered.tsv")
    byid = {r["db_id"]: r for r in core}
    arow = {r["cluster_id"].strip(): r for r in al}
    removed = mention_removals.load_removed_keys()
    log: list[list[str]] = []
    errors = 0
    counts: dict[str, int] = {}

    def bump(k):
        counts[k] = counts.get(k, 0) + 1

    def L(action, target, decision, text, extra):
        log.append([NOW, REVIEWER, "org_review", action, target, decision, f"{TAG}: {text}",
                    json.dumps({**extra, "source": SRC}, ensure_ascii=False)])

    def note(row, text):
        prev = (row.get("reviewer_notes") or "").strip()
        row["reviewer_notes"] = f"{TAG}: {text}" + (" | " + prev if prev else "")
        row["reviewer"], row["reviewed_at"] = REVIEWER, NOW

    def unlink_everywhere(cid, keep=""):
        for r in core:
            if r["db_id"] != keep and cid in pipes(r["linked_cluster_ids"]):
                r["linked_cluster_ids"] = " | ".join(x for x in pipes(r["linked_cluster_ids"]) if x != cid)
                L("unlink", r["db_id"], "", f"cluster {cid} unlinked", {"cluster": cid})
                bump("unlink")

    def link(cid, d):
        t = byid[d]
        if cid not in pipes(t["linked_cluster_ids"]):
            t["linked_cluster_ids"] = " | ".join(pipes(t["linked_cluster_ids"]) + [cid])
            bump("link")

    next_id = max(origin_high_water(), max(int(r["db_id"]) for r in core if r["db_id"].isdigit())) + 1
    have = {sk(r["name_yiddish"]): r["db_id"] for r in core if not r["deprecated"].strip()}

    def resolve(target: str) -> str:
        nonlocal next_id, errors
        if not target.startswith("MINT:"):
            if target and (target not in byid or byid[target]["deprecated"].strip()):
                print(f"ERROR target db {target} missing or deprecated")
                errors += 1
            return target
        name, yid, addr, parent, typ = MINTS[target[5:]]
        if sk(yid) in have:
            return have[sk(yid)]
        parent = resolve(parent) if parent else ""
        d = str(next_id)
        next_id += 1
        row = {f: "" for f in kf}
        row.update(db_id=d, name=name, name_yiddish=yid, address=addr, parent_db_id=parent, org_type=typ)
        core.append(row)
        byid[d] = row
        have[sk(yid)] = d
        L("mint", d, "NEW", name, {"name_yiddish": yid, "parent_db_id": parent, "org_type": typ})
        bump("mint")
        print(f"  mint db {d}  {name}  (parent {parent or '-'}, {typ})")
        return d

    # ---- merges first, so later steps see the survivors
    for lo, (kp, why) in MERGES.items():
        lrow, krow = byid.get(lo), byid.get(kp)
        if lrow is None or krow is None or krow["deprecated"].strip():
            print(f"ERROR merge {lo}->{kp}: missing or keeper deprecated")
            errors += 1
            continue
        if lrow["merged_into"].strip() == kp:
            continue
        moved = pipes(lrow["linked_cluster_ids"])
        krow["linked_cluster_ids"] = " | ".join(pipes(krow["linked_cluster_ids"]) + [c for c in moved if c not in pipes(krow["linked_cluster_ids"])])
        known = [krow["name"], krow["name_yiddish"]] + pipes(krow["name_variants"])
        for v in (lrow["name"], lrow["name_yiddish"]):
            if v.strip() and not any(sk(v).strip() == sk(k).strip() for k in known):
                krow["name_variants"] = " | ".join(pipes(krow["name_variants"]) + [v.strip()])
                known.append(v)
        if not krow["parent_db_id"].strip() and lrow["parent_db_id"].strip():
            krow["parent_db_id"] = lrow["parent_db_id"]
        lrow.update(merged_into=kp, deprecated="true", linked_cluster_ids="")
        for r in core:
            if r["parent_db_id"].strip() == lo:
                r["parent_db_id"] = kp
        for r in al:
            if r["aligned_db_id"].strip() == lo:
                r["aligned_db_id"] = kp
                note(r, f"db {lo} merged into {kp}")
                bump("realign")
        L("db_merge", kp, "MERGE_INTO", f"merged db_id {lo} into {kp}: {why}",
          {"loser_id": lo, "survivor_id": kp, "clusters_moved": moved})
        bump("merge")
        print(f"  merge {lo} -> {kp}  clusters {moved}")

    # ---- P
    used = {x["cluster_id"].strip() for x in cl} | set(arow)
    for parent, specs, dec, target, place, ev in PARTIAL:
        prow = arow[parent]
        mine = [x for x in cl if x["cluster_id"].strip() == parent
                and any(sk(h) in sk(x[HEAD]) and sk(s) in sk(x[SENT]) for h, s in specs)]
        mine = [x for x in mine if mention_removals.mention_key(x) not in removed]
        if not mine:
            print(f"  skip {parent} {specs[0][0]}: no matching mention left (already moved?)")
            continue
        allrows = [x for x in cl if x["cluster_id"].strip() == parent]
        if len(mine) == len(allrows):
            print(f"ERROR {parent}: spec selects the whole cluster")
            errors += 1
            continue
        n = 1
        while f"{parent}_P{n:02d}" in used:
            n += 1
        child = f"{parent}_P{n:02d}"
        used.add(child)
        d = resolve(target)
        ids = {id(x) for x in mine}
        left = len(allrows) - len(mine)
        for x in allrows:
            if id(x) in ids:
                x["cluster_id"] = child
            x["cluster_size"] = str(len(mine) if id(x) in ids else left)
        a = dict(prow)
        a.update(cluster_id=child, cluster_size=str(len(mine)), decision=dec, aligned_db_id=d,
                 extracted_settlements=place, candidate_db_ids="", candidate_scores="", candidate_methods="",
                 reviewer_notes="", org_type=byid[d]["org_type"])
        note(a, f"split off {parent} ({len(mine)} mention(s)) -> {dec} db {d}. {ev}")
        al.insert(al.index(prow) + 1, a)
        arow[child] = a
        prow["cluster_size"] = str(left)
        note(prow, f"{len(mine)} mention(s) split off to {child} ({dec} db {d})")
        link(child, d)
        L("split", child, dec, f"{len(mine)} mention(s) of {parent} -> {child}; {ev}",
          {"from_cluster": parent, "aligned_db_id": d, "n_mentions": len(mine), "mentions": [x[HEAD] for x in mine]})
        bump("split")
        print(f"  split {parent} -> {child} ({len(mine)}) {dec} {d}")

    # ---- N
    for parent, parts in ENUM.items():
        prow = arow[parent]
        if prow["decision"].strip() == "SPLIT_DONE":
            continue
        at = al.index(prow)
        made = []
        for i, (yid, place, dec, target, ev) in enumerate(parts, 1):
            cid = f"{parent}_N{i:02d}"
            if cid in arow:
                print(f"ERROR {cid} already exists")
                errors += 1
                continue
            d = resolve(target)
            c = {h: "" for h in af}
            c.update(cluster_id=cid, canonical_yiddish=yid, name_variants=prow["name_variants"],
                     org_type=byid[d]["org_type"], extracted_settlements=place, decision=dec, aligned_db_id=d)
            note(c, f"name-split of {parent} ('{prow['canonical_yiddish']}') -> {dec} db {d}; {ev}")
            al.insert(at + i, c)
            arow[cid] = c
            link(cid, d)
            made.append(f"{cid} {dec} {d}")
            L("split", cid, dec, f"name-split of {parent}: {yid}", {"from_cluster": parent, "aligned_db_id": d})
            bump("name_child")
        was = prow["decision"]
        prow["decision"], prow["aligned_db_id"] = "SPLIT_DONE", ""
        note(prow, f"{was} -> SPLIT_DONE; the name lists its parts: {', '.join(made)}")
        unlink_everywhere(parent)
        L("alignment", parent, "SPLIT_DONE", f"split into {len(made)} named parts", {"children": made})
        print(f"  name-split {parent}: {made}")

    # ---- W
    for cid, dec, target, why in WHOLE:
        r = arow[cid]
        d = resolve(target) if target else ""
        if (r["decision"], r["aligned_db_id"].strip()) == (dec, d):
            continue
        was = (r["decision"], r["aligned_db_id"], r["reviewer"])
        r["decision"], r["aligned_db_id"] = dec, d
        if d:
            r["org_type"] = byid[d]["org_type"]
        note(r, f"{was[0] or 'undecided'}{' db ' + was[1] if was[1] else ''} ({was[2]}) -> {dec}"
                f"{' db ' + d if d else ''}. {why}")
        L("alignment", cid, dec, why, {"aligned_db_id": d, "was": list(was)})
        bump("decision")
        unlink_everywhere(cid, keep=d)
        if d:
            link(cid, d)
        print(f"  {cid}: {was[0]} {was[1]} -> {dec} {d}")

    # ---- parents, types, names
    for child, (par, why) in PARENTS.items():
        p = resolve(par)
        r = byid[child]
        if r["parent_db_id"].strip() != p:
            L("set_parent", child, "", f"parent {r['parent_db_id'] or '-'} -> {p}: {why}", {"parent_db_id": p})
            r["parent_db_id"] = p
            bump("parent")
            print(f"  parent {child} -> {p}")
    for d, (typ, why) in RETYPE.items():
        r = byid[d]
        if r["org_type"] != typ:
            L("set_type", d, "", f"{r['org_type']} -> {typ}: {why}", {"org_type": typ})
            print(f"  type {d}: {r['org_type']} -> {typ}")
            r["org_type"] = typ
            bump("retype")
        for a in al:
            if a["aligned_db_id"].strip() == d and a["org_type"] != typ:
                a["org_type"] = typ
    for d, (col, val, why) in RENAME.items():
        r = byid[d]
        if r[col] != val:
            L("edit_db", d, "", f"{col}: {r[col]!r} -> {val!r} ({why})", {col: val})
            r[col] = val
            bump("rename")

    print(f"\n{counts}; {len(log)} log rows; {errors} errors")
    if errors:
        print("errors: nothing written")
        return 2
    if not apply:
        print("DRY RUN -- re-run with --apply")
        return 0
    write(ORG / "core_db.tsv", kf, core, knl)
    write(ORG / "org_alignment_review.tsv", af, al, anl)
    write(ORG / "organizations_clustered.tsv", cf, cl, cnl)
    if log:
        p = ORG / "activity_log.tsv"
        b = p.read_bytes()
        eol = "\r\n" if b.split(b"\n", 1)[0].endswith(b"\r") else "\n"
        buf = io.StringIO()
        csv.writer(buf, delimiter="\t", lineterminator=eol).writerows(log)
        p.write_bytes(b + (b"" if b.endswith(b"\n") else eol.encode()) + buf.getvalue().encode("utf-8"))
    print("WROTE core_db, org_alignment_review, organizations_clustered, activity_log")
    return 0


if __name__ == "__main__":
    sys.exit(main())
