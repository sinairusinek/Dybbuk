#!/usr/bin/env python3
"""Fold the Yiddish Namesakes artifact's answers back into task2_q1_disambiguation.tsv.

The namesake page (https://claude.ai/artifact/Tw8KKDPnrb1wADvxRQwPf4) keys answers by
account id, not by a dropdown name, so a reviewer is identified correctly whatever their
display name says -- Bella's account displays as "Queen" and the page recorded that in
`reviewer_name_source` rather than guessing.

Input: a directory of JSON docs dumped from the artifact's `answers` collection
       (ArtifactData action=list, collection=answers, out_dir=...).

The TSV is one row per CANDIDATE (33 items / 63 rows), while the page stores one answer
per ITEM. `same_person` therefore has to be written per candidate row:

    page same_person == this row's cand_hub_id  -> "yes"
    page same_person is a DIFFERENT hub id      -> "no"      (that item picked another)
    page same_person == "__none__"              -> "no"      (none of the candidates)
    page same_person == "__unsure__"            -> ""        (left open on purpose)

An `__unsure__` item is deliberately left blank: it is an open question, not a decision,
and writing anything there would convert "I could not tell" into an answer.

The file is CRLF (see feedback_curated_tsvs_are_crlf) and carries a duplicated
`match_mode` header column, so it is rewritten by hand rather than through csv.writer:
both quirks survive untouched, and a 30-row edit stays a 30-row diff.

Usage:
    python3 export_namesakes_from_artifact.py <dump_dir> [--write]

Without --write it reports what would change and touches nothing.
"""
import collections
import glob
import json
import os
import sys

TSV = os.path.join(os.path.dirname(os.path.abspath(__file__)), "task2_q1_disambiguation.tsv")
SENTINELS = {"__none__", "__unsure__"}


def load_answers(dump_dir):
    """item -> answer doc, preferring a named human reviewer over a blank/seed row."""
    best = {}
    for path in sorted(glob.glob(os.path.join(dump_dir, "*.json"))):
        with open(path, encoding="utf-8") as fh:
            doc = json.load(fh)
        item = doc.get("item")
        if not item:
            continue
        prev = best.get(item)
        if prev is None or (not str(prev.get("reviewer", "")).strip()
                            and str(doc.get("reviewer", "")).strip()):
            best[item] = doc
    return best


def decide(page_value, cand_hub_id):
    """The per-candidate same_person cell for one page answer."""
    if page_value == "__unsure__":
        return ""
    if page_value == "__none__":
        return "no"
    return "yes" if page_value == cand_hub_id else "no"


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    write = "--write" in sys.argv
    if not args:
        sys.exit(__doc__)
    answers = load_answers(args[0])

    with open(TSV, "rb") as fh:
        raw = fh.read()
    if b"\r\n" not in raw:
        sys.exit("refusing to run: %s is not CRLF, the format may have changed" % TSV)
    lines = raw.decode("utf-8").split("\r\n")
    trailing = lines.pop() if lines and lines[-1] == "" else None

    header = lines[0].split("\t")
    col = {name: i for i, name in enumerate(header)}  # dup match_mode -> last wins, unused
    i_item, i_cand = header.index("item"), header.index("cand_hub_id")
    i_same, i_notes = header.index("same_person"), header.index("notes")

    out, changed, filled, blanked, stats = [lines[0]], 0, 0, 0, collections.Counter()
    seen_items = set()

    for line in lines[1:]:
        cells = line.split("\t")
        if len(cells) != len(header):
            out.append(line)
            continue
        item, cand = cells[i_item], cells[i_cand]
        seen_items.add(item)
        doc = answers.get(item)
        if doc is None:
            stats["no_page_answer"] += 1
            out.append(line)
            continue

        want = decide(str(doc.get("same_person", "")), cand)
        have = cells[i_same]
        if want != have:
            # Never silently drop an existing decision in favour of a blank.
            if want == "" and have.strip():
                stats["kept_existing_over_unsure"] += 1
                out.append(line)
                continue
            cells[i_same] = want
            changed += 1
            filled += bool(want)
            blanked += not want
            note = str(doc.get("notes", "")).strip()
            if note and not cells[i_notes].strip():
                cells[i_notes] = note.replace("\t", " ").replace("\r", " ").replace("\n", " ")
            out.append("\t".join(cells))
        else:
            out.append(line)

    for item, doc in sorted(answers.items()):
        if item not in seen_items:
            stats["page_item_not_in_tsv"] += 1
            print("  page item absent from the TSV: %s" % item)

    reviewers = collections.Counter(
        (str(d.get("reviewer", "")).strip() or "(blank)") for d in answers.values())
    decisions = collections.Counter(str(d.get("same_person", "")) for d in answers.values())
    unsure = sorted(i for i, d in answers.items() if d.get("same_person") == "__unsure__")

    print("items answered in the page : %d" % len(answers))
    print("  by reviewer              : %s" % dict(reviewers))
    print("  positive hub picks       : %d" % sum(
        v for k, v in decisions.items() if k not in SENTINELS and k))
    print("  none of the candidates   : %d" % decisions.get("__none__", 0))
    print("  left unsure (stay blank) : %d  %s" % (len(unsure), unsure))
    print("candidate rows changed     : %d  (filled %d, cleared %d)" % (changed, filled, blanked))
    for k, v in sorted(stats.items()):
        print("  %-26s : %d" % (k, v))

    body = "\r\n".join(out) + ("\r\n" if trailing is not None else "")
    if not write:
        print("\ndry run -- nothing written. Pass --write to apply.")
        return
    # Parity guard: the row and column count must not move (see
    # feedback_lp_review_export_pitfalls -- assert parity after every export).
    before = raw.decode("utf-8").split("\r\n")
    after = body.split("\r\n")
    assert len(before) == len(after), "row count moved: %d -> %d" % (len(before), len(after))
    for n, (b, a) in enumerate(zip(before, after), 1):
        if b.count("\t") != a.count("\t"):
            raise AssertionError("column count moved on line %d" % n)
    with open(TSV, "wb") as fh:
        fh.write(body.encode("utf-8"))
    print("\nwrote %s" % TSV)


if __name__ == "__main__":
    main()
