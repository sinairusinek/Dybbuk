# TOWER review

Triage and review of Tomer's TOWER (Typed Open-World Entity Resolution) output over
the Zylbercweig person-mention layer. Four files arrived: `kg_with_tower.ttl.gz`,
`new_links.tsv`, `new_person_duplicates.tsv` and his README (kept here as
`TOWER_README_from_tomer.md`).

**Review GUI:** https://claude.ai/artifact/XacayFnBE84aqgn8EyF6yN

## The pipeline

| Step | Script | What it does |
|---|---|---|
| 1 | `prefilter.py` | Rule triage of the 501 duplicate clusters: placeholder/kin-term-only, given names that differ *as names* (consonant-skeleton rule, so matres lectionis don't mask a real difference), gender conflict, honorific mismatch, date span > 70y. |
| 2 | `crosscluster.py` | Finds clusters that should merge **with each other** — the defect Tomer's finder cannot see, since it only compares within a cluster it already formed. 28 pairs. |
| 3 | `judge.py` | Two independent LLM judges (Gemini Flash + Pro), temperature 0, per-mention subgroup partitions. Agreement 463/498 (93%). |
| 4 | `build_items.py` | Routes to `review_items.json`: agreement + clean rules → auto; disagreement or a rule flag → human. |
| 5 | `build_entries.py` | Rebuilds the entry-text shards the GUI fetches (derived; see below). |
| 6 | `apply_answers.py` | Writes reviewer answers into the durable TSVs. `unsure` is **not** an answer and returns to the queue. |

## Two traps worth knowing

**`full_name` is often the extractor's guess, not the words on the page** — it differs
from the surface `name` in 119 of 1,487 mentions, and in 16 clusters the judges say
those mentions are *different people*. There the inferred name is usually the wrong
person's: in DUP-0311 the father (`גוטמאַן`, a teacher in Grodno) was recorded under
his daughter's name, `בערטאַ גוטמאַן`. A dedupe verdict only answers *are these one
person* — answering "different" is correct and still leaves the wrong name attached.
So the GUI captures a name correction **with** the verdict; `apply_answers.py` writes
it through to `full_name` and logs it to `name_corrections.tsv` with its evidence.

**Joining a mention to its entry text** goes `mentions_all.host_heading_fill` →
`entry_texts.heading` (resolves 1,481/1,487 = 99.6%). `host_xml_id` looks like the
natural key and is populated for only 77 of them.

## Derived files (not committed)

`entries/` is 15MB of entry text reshuffled out of `Zylbercweig/people/entry_texts.tsv`,
which is already in the repo. It is git-ignored and rebuilt with:

    python3 build_entries.py

Rerun it after `review_items.json` changes, then republish the artifact with the
shards so the GUI and the repo agree.
