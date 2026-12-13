#!/usr/bin/env python3
"""Stamp curated alias_kind onto people_aliases.tsv, and audit unmarked pseudonyms.

WHY THIS EXISTS. mine_pseudonyms.py is named for pseudonyms but does not actually
detect them: it harvests every (primary_form, alias_form) pair from headings,
subheadings and names_variants and labels them all by WHERE they were found
(heading_bracket / subheading_bracket / names_variant). Nothing records WHAT the
pair is. A spelling variant (אַלקאַן / אלקאן), a married name, a stage name and a
deliberate pen name all land in one undifferentiated column.

For matching that is fine -- all three consumers (prepare_alignment.py,
find_dedup_candidates.py, TheAlbum/tagger/people.py) read the file only to block
and score candidate pairs, and a pseudonym and a variant are equally good there.
For the knowledge graph it is not: "published under the pen name X" is a
different fact about a person than "the surname is also spelled X", and the
Lexicon marks the difference explicitly with אַ"פּ (אונטערן פּסעוודאָנים) or
אונטערן נאָמען.

So this script does NOT re-derive anything. It takes pseudonyms_curated.tsv --
rows a human has confirmed, each carrying the Yiddish phrase that marks it -- and
adds an `alias_kind` column to people_aliases.tsv, leaving every existing row and
column untouched. Rows with no curated judgement get alias_kind="" rather than a
guess.

Because people_aliases.tsv is DERIVED (mine_pseudonyms.py rebuilds it from
people_extracted.tsv), re-running the miner drops the column. Re-run this
afterwards; --check reports whether the stamp is currently applied, so a rebuild
that silently lost it is visible.

AUDIT. With --audit the script also scans entry texts for the pseudonym markers
and lists hub/alias pairs that look like pseudonyms but are not yet curated, so
the curated file can grow deliberately instead of by pattern-matching. It only
reports; it never writes a kind it has not been given.

Usage:
    python3 apply_pseudonyms_curated.py            # dry run
    python3 apply_pseudonyms_curated.py --write
    python3 apply_pseudonyms_curated.py --check    # is the stamp applied?
    python3 apply_pseudonyms_curated.py --audit [entries.json]
"""
import csv
import io
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ALIASES = os.path.join(HERE, "people_aliases.tsv")
CURATED = os.path.join(HERE, "pseudonyms_curated.tsv")
KIND_COL = "alias_kind"

# אַ"פּ / א"פּ  = אונטערן פּסעוודאָנים ("under the pseudonym").
MARKERS = re.compile(r'אַ"פּ|א"פּ|אונטערן פּסעוודאָנים|פּסעוודאָנים|אונטערן נאָמען')


def read_tsv(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


def norm(s):
    """Compare alias forms without points, final-form or punctuation noise."""
    s = "".join(c for c in str(s or "") if not (0x0591 <= ord(c) <= 0x05C7))
    return re.sub(r"[^\w]", "", s)


def main():
    write = "--write" in sys.argv
    check = "--check" in sys.argv
    audit = "--audit" in sys.argv
    args = [a for a in sys.argv[1:] if not a.startswith("--")]

    rows = read_tsv(ALIASES)
    cols = list(rows[0].keys()) if rows else []
    has_stamp = KIND_COL in cols

    if check:
        n = sum(1 for r in rows if r.get(KIND_COL, "").strip()) if has_stamp else 0
        print("people_aliases.tsv: %d rows" % len(rows))
        print("  %s column present : %s" % (KIND_COL, has_stamp))
        print("  rows carrying a kind: %d" % n)
        if not has_stamp:
            print("\n  The stamp is MISSING -- people_aliases.tsv was probably rebuilt by")
            print("  mine_pseudonyms.py. Re-run this script with --write.")
        return

    curated = read_tsv(CURATED) if os.path.exists(CURATED) else []
    # A pen name belongs to the PERSON, so it must be stamped on every entry of that
    # person's hub, not just the entry the curator happened to cite. HUB-D1137 has two
    # entries (vol. 1 "אַלקאַן,יהושע" and vol. 4 "אַלקאָן, י [יהושע עלקין]"), and both
    # carry י. עלקין under different person_ids and different primary forms. Keying on
    # person_id or primary_form alone stamps one and silently misses the other.
    hub_members = {}
    members_path = os.path.join(HERE, "person_hub_members.tsv")
    if os.path.exists(members_path):
        for m in read_tsv(members_path):
            if m.get("member_kind") == "entry":
                hub_members.setdefault(m["hub_id"], set()).add(m["member_id"])

    by_person, by_pair = {}, {}
    for c in curated:
        if not c.get("alias_kind", "").strip():
            continue
        pids = set()
        if c.get("person_id"):
            pids.add(c["person_id"])
        pids |= hub_members.get(c.get("hub_id", ""), set())
        for pid in pids:
            by_person[(pid, norm(c["alias_form"]))] = c
        by_pair[(norm(c["primary_form"]), norm(c["alias_form"]))] = c

    if audit:
        src = args[0] if args else ""
        if not src or not os.path.exists(src):
            print("--audit needs a JSON file of entries with host_hub_id/host_entry")
            print("(the round-2 page's data.json works)")
            return
        data = json.load(open(src, encoding="utf-8"))
        items = data.get("items", data)
        curated_hubs = {c.get("hub_id") for c in curated}
        seen, flagged = set(), []
        for it in items.values():
            hub, text = it.get("host_hub_id"), it.get("host_entry") or ""
            if not hub or hub in seen or not text:
                continue
            seen.add(hub)
            m = MARKERS.search(text)
            if m and hub not in curated_hubs:
                flagged.append((hub, it.get("host_heading", ""),
                                text[max(0, m.start() - 55):m.start() + 65].replace("\n", " ")))
        print("entries scanned            : %d" % len(seen))
        print("carrying a pseudonym marker: %d" % (len(flagged) + len(curated_hubs & seen)))
        print("already curated            : %d" % len(curated_hubs & seen))
        print("NOT yet curated            : %d" % len(flagged))
        print()
        print("A marker is not proof: some name a society, a play or a troupe rather")
        print("than a person's pen name. Each needs reading before it is curated.")
        print()
        for hub, head, snip in flagged:
            print("  %-12s %s" % (hub, head))
            print("      …%s…" % snip)
        return

    stamped, unmatched = 0, []
    for r in rows:
        c = by_person.get((r.get("person_id", ""), norm(r.get("alias_form", "")))) \
            or by_pair.get((norm(r.get("primary_form", "")), norm(r.get("alias_form", ""))))
        r[KIND_COL] = c["alias_kind"].strip() if c else r.get(KIND_COL, "") or ""
        if c:
            stamped += 1
    for c in curated:
        if not c.get("alias_kind", "").strip():
            continue
        hit = any(norm(r.get("alias_form", "")) == norm(c["alias_form"])
                  and (r.get("person_id") == c.get("person_id")
                       or norm(r.get("primary_form", "")) == norm(c["primary_form"]))
                  for r in rows)
        if not hit:
            unmatched.append(c)

    print("people_aliases.tsv rows : %d" % len(rows))
    print("curated pseudonym rows  : %d" % len([c for c in curated if c.get("alias_kind", "").strip()]))
    print("alias rows stamped      : %d" % stamped)
    if unmatched:
        print("\n  !! %d curated row(s) matched NO alias row -- the alias file may have been"
              % len(unmatched))
        print("     rebuilt, or the form differs. These would be silently lost:")
        for c in unmatched:
            print("     %s  %s -> %s" % (c.get("hub_id", ""), c.get("primary_form", ""),
                                         c.get("alias_form", "")))
    if not stamped and not unmatched:
        print("\n  nothing to stamp.")

    if not write:
        print("\ndry run -- nothing written. Pass --write to apply.")
        return
    if unmatched:
        sys.exit("\nrefusing to write while a curated row matches nothing -- fix the "
                 "curated file or re-run mine_pseudonyms.py first.")

    # Preserve the file's own line endings. people_aliases.tsv is CRLF; rewriting it
    # as LF turns a 2-cell edit into a 3,433-line diff (feedback_curated_tsvs_are_crlf).
    with open(ALIASES, "rb") as fh:
        head = fh.read(4096)
    eol = "\r\n" if b"\r\n" in head else "\n"
    out_cols = cols + ([KIND_COL] if not has_stamp else [])
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=out_cols, delimiter="\t",
                       lineterminator=eol, quoting=csv.QUOTE_MINIMAL)
    w.writeheader()
    w.writerows(rows)
    with open(ALIASES, "w", newline="", encoding="utf-8") as fh:
        fh.write(buf.getvalue())
    back = read_tsv(ALIASES)
    assert len(back) == len(rows), "row parity failed"
    assert KIND_COL in back[0], "column missing after write"
    with open(ALIASES, "rb") as fh:
        raw = fh.read()
    crlf, lf = raw.count(b"\r\n"), raw.count(b"\n") - raw.count(b"\r\n")
    assert (crlf and not lf) or (lf and not crlf), "mixed line endings written"
    print("\nwrote %s (%d rows, +%s, %s)"
          % (ALIASES, len(back), KIND_COL, "CRLF" if crlf else "LF"))


if __name__ == "__main__":
    main()
