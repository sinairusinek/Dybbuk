#!/usr/bin/env python3
"""Build the 45-item re-serve: the round-2 `unsure` labels, re-asked with a
`professional` option.

WHY THIS EXISTS. Round 2 relabelled all 75 task-1 items blindly. Raw agreement
with round 1 came out at 25% (19/75), which reads like reviewer noise. It is not.
45 of the 75 carry `unsure` from round 2, and 44 of those 45 carry a NOTE -- and
the notes are not "I can't tell". They are findings:

    "קשר מקצועי בתיאטרון היידי: גורעוויטש שיחק בלהקתו של פישזאָן"
    "הקשר היחיד שמופיע בקטע הוא קשר ספרותי־תרגומי"
    "יצחק לאקס עבד כסופלר (לחשן תיאטרון) בלהקתו של בורשטיין"

30 of the 45 name a professional or literary tie outright; only 4 are a genuine
failure to identify. The label set is same / kin / new / not_person / unsure, and
a mention whose tie to the entry subject is COLLEGIAL has nowhere to go but
`unsure`. Round 1 called 30 of these `same`; round 2 read the entry, saw a
colleague, and declined.

So the 25% is substantially a vocabulary gap, not a disagreement. The fix is a
sixth option, not more review of the same five.

NOT a visibility fix. The entry text was already on the round-2 page
(`it.host_entry`, cap 60,000; these entries average 4.6 KB, so nothing was
truncated). An earlier note in project memory blamed the page for showing chips
instead of the entry opening -- that diagnosis is wrong for these items and this
script does not act on it. The entry is carried here again only so the reviewer
need not hold it in mind from the previous round.

Output: reserve45/data.json  (consumed by reserve45/review.html)
Run:    python3 -I build_reserve45.py
"""
from __future__ import annotations
import csv, json, pathlib, sys

csv.field_size_limit(sys.maxsize)
HERE = pathlib.Path(__file__).resolve().parent
OUT = HERE / "reserve45"

def rd(p, **kw):
    with open(p, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f, delimiter="\t", **kw))

def main() -> int:
    r2 = {r["mention_id"]: r for r in rd(HERE / "1_agreement_round_75.tsv")}
    r1 = {r["mention_id"]: r for r in rd(HERE / "lp_review_decisions.tsv")
          if r["mention_id"] in r2}
    hubs = {r["hub_id"]: r for r in rd(HERE / "person_hub.tsv")}
    texts = {r["person_id"]: r["entry_text"]
             for r in rd(HERE / "entry_texts.tsv")}

    # The sentence lives in neither review file: 1_agreement_round_75.tsv has no
    # relation_sentence column and lp_review_decisions.tsv's is empty. Without
    # this join the page renders an empty quote box on every item -- the one
    # thing a reviewer reads first. Source of record is mentions_all.tsv.
    want = {r["mention_id"] for r in r2.values()}
    sents = {}
    with open(HERE / "mentions_all.tsv", newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            mid = r.get("mention_id")
            if mid in want and (r.get("relation_sentence") or "").strip():
                sents.setdefault(mid, r["relation_sentence"].strip())

    # entry text is keyed by person_id; the review rows carry hub ids.
    def entry_for(hub_id):
        h = hubs.get(hub_id) or {}
        for pid in (h.get("entry_person_ids") or "").split("|"):
            if pid and pid in texts:
                return texts[pid]
        return ""

    items, missing_text, missing_sent = {}, [], []
    for mid, a in sorted(r2.items(), key=lambda kv: kv[1]["item"]):
        if a["decision"] != "unsure":
            continue
        b = r1[mid]
        hub = a.get("host_hub_id") or b.get("host_hub_id", "")
        txt = entry_for(hub)
        if not txt:
            missing_text.append(a["item"])
        if not sents.get(mid):
            missing_sent.append(a["item"])
        items[a["item"]] = {
            "item": a["item"],
            "mention_id": mid,
            "mention_name": a["mention_name"],
            "host_hub_id": hub,
            "host_heading": (hubs.get(hub) or {}).get("canonical_heading", ""),
            "host_entry": txt,
            "sentence": sents.get(mid, ""),
            # Both earlier readings, shown openly. This pass is NOT blind: the
            # question is which of two already-recorded readings the entry
            # supports, so hiding them would just re-run the round that produced
            # the unsure.
            "r1": {"decision": b["decision"], "reviewer": b.get("reviewer", ""),
                   "target_hub_id": b.get("target_hub_id", ""),
                   "kin_relation": b.get("kin_relation", ""),
                   "notes": b.get("notes", "")},
            "r2": {"reviewer": a.get("reviewer", ""), "notes": a.get("notes", "")},
        }

    OUT.mkdir(exist_ok=True)
    payload = {"items": items,
               "built_from": {"round2": "1_agreement_round_75.tsv",
                              "round1": "lp_review_decisions.tsv"}}
    (OUT / "data.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")

    print(f"{len(items)} items written to {OUT/'data.json'}")
    if missing_text:
        print(f"  !! {len(missing_text)} without entry text: {', '.join(missing_text)}")
    else:
        print("  entry text present on all of them")
    if missing_sent:
        print(f"  !! {len(missing_sent)} without the mention sentence: {', '.join(missing_sent)}")
    else:
        print("  mention sentence present on all of them")
    # the shape of what we are re-asking, for the record
    from collections import Counter
    c = Counter(i["r1"]["decision"] for i in items.values())
    print("  round-1 labels being re-asked:", dict(c))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
