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
| 5 | `build_hubs.py` | Hub dossiers (`hubs.json`) for the 834 hubs the queues reference — entries, db rows, volumes, evidence, and each hub's own entry person_ids. A conflict needs these to be decidable. |
| 5b | `build_entries.py` | Rebuilds the entry-text shards the GUI fetches (derived; see below). **Reads `hubs.json`**, so it runs *after* `build_hubs.py`. |
| 5c | `build_extra_tasks.py` | Adds the `notperson`, `kin` and `sameas` queues to `review_items.json`. |
| 5d | `build_pennames.py` | Adds the `penname` queue. Run it **before** `build_hubs.py` and `build_entries.py`, which read it. |
| 6 | `apply_answers.py` | Writes reviewer answers into the durable TSVs. `unsure` is **not** an answer and returns to the queue. |

## The seven queues

| Tab | Items | What it asks |
|---|---|---|
| Duplicates | 51 of 501 | are these provisional new-persons one person? |
| Checker conflicts | 332 | TOWER contradicts a **checked** label — who is right? |
| Cross-cluster | 4 of 28 | should two clusters merge with each other? |
| Not a person | 527 groups / 776 rows | TOWER says this mention is not a person — is it? |
| Kin links | 534 | is the proposed family relation right? One person, or a group? |
| Contested merges | 917 | TOWER merges against a weaker prior — confirm or reject |
| Pen names | 233 | is this a pen or stage name of this person? **Not TOWER output** |

**Pen names** are the rows of `../pseudonyms_curated.tsv` that nobody has confirmed,
plus HUB-D3642, where the heading may be the pen name. `build_pennames.py` adds them.
Pen name and stage name are one answer (Sinai, 2026-12-20); "Name of a role" is separate.
`apply_answers.py` writes a confirmation to `confirmed_by` in the curated file. Every other
answer goes to `pennames_decided.tsv` for follow-up, and unsure to `pennames_open.tsv`.

**Not a person is grouped by the mention string**, because 776 rows collapse to
527 strings and most are collective nouns (`נאַציס`, `אַקטיאָרן`, `לערער`, `חזנים`)
recurring across entries. One verdict settles every row carrying that string, and
`apply_answers.py` fans it back out to one row per mention.

**Answers beyond the three** (Sinai, 2026-12-20). Each button shows only where it
makes sense; keys 4-6 pick them from left to right.

| Button | Stored as | Where | What `apply_answers.py` writes |
|---|---|---|---|
| Eponymous org | `eponym` | Duplicates, Checker conflicts, Not a person | `eponym_candidates.tsv` (not yet for Duplicates) |
| Refers to both | `both` | the 138 conflicts that offer two hubs | `link_both`, with both hubs in `link_to` |
| Records are one person | `one_person` | the same 138 | `merge_hubs`, and the pair in `conflict_hub_merges.tsv` |
| Someone else's pen name | `other_person` | Pen names | `someone_elses` in `pennames_decided.tsv` |
| Name of a role | `role` | Pen names | `role_name` |
| Other way round | `reversed` | Pen names | `real_name_of_heading` |
| Group: holds for all | `group` | Kin links | `relation_ok_group`: **one** group mention, no unnamed persons minted |

Conflict decisions go to `conflict_decided.tsv` and `conflict_open.tsv`. On Checker
conflicts, Kin links and Contested merges the script stops before writing anything if
it meets a verdict it has no rule for, or an item id that now belongs to another mention.

**5,921 `not_person` rows are excluded from review.** Their `mention_name` and
sentence are both empty and the judge's own reason reads "indicating an extraction
error". They are a data-quality finding, not review work, and sit in
`notperson_empty.tsv`. Reviewing them would have been 88% of that queue.

**The 3,623 uncontested `new` sameAs links are NOT a queue.** Only the 917
`status=differs` rows are, where TOWER contradicts an existing label. Ingesting
the uncontested ones is a single decision, not 3,623 reviews.

## Progress, 2026-12-20

| Queue | Answered | Still open |
|---|---|---|
| Duplicates | 24 of 51 (Sinai, Judith) | 25 not reached, 2 unsure |
| Checker conflicts | 1 of 332 | 331 |
| Cross-cluster | 24 of 28 | 4 unsure |
| Not a person | 1 of 527 (an eponymous org) | 526 |
| Kin links | 0 of 534 | 534 |
| Contested merges | 0 of 917 | 917 |
| Pen names | 0 of 233 | 233 |

DUP-0107 and DUP-0114 hold two people each, so their verdicts are written per
mention (`PARTIAL` in `apply_answers.py`), not as one yes or no for the cluster.
Rerun `apply_answers.py` on a clean `new_person_duplicates_prefiltered.tsv`: a second
run over its own output empties the `was` column of `name_corrections.tsv`.

## Flagged items (b24, 2026-12-27)

The "⚑ Flagged" button in the footer shows only the items in the page's `FLAGGED`
list, answered or not, with every answer saved for each, so a team meeting can
re-read and change them. Now flagged: DUP-0068, DUP-0351, DUP-0460, DUP-0461, DUP-0492.
Judith's note on each says two people while her verdict says same (Sinai: she
re-reviews them). DUP-0068 (President and Mrs. Coolidge, "the same couple") was
added on 12-27, found while scoring the judges against the human answers. `apply_answers.py` holds these five (`FLAG_HOLD`) until an answer
saved after the flag replaces them. To flag more, add the key to both lists.

## Two traps worth knowing

**`full_name` is often the extractor's guess, not the words on the page** — it differs
from the surface `name` in 119 of 1,487 mentions, and in 16 clusters the judges say
those mentions are *different people*. There the inferred name is usually the wrong
person's: in DUP-0311 the father (`גוטמאַן`, a teacher in Grodno) was recorded under
his daughter's name, `בערטאַ גוטמאַן`. A dedupe verdict only answers *are these one
person* — answering "different" is correct and still leaves the wrong name attached.
So the GUI captures a name correction **with** the verdict; `apply_answers.py` writes
it through to `full_name` and logs it to `name_corrections.tsv` with its evidence.

**A conflict needs the candidates' OWN entries, not just the host's.** The card
puts two hubs side by side, but until now the only readable text was the entry the
*mention* sits in. What the lexicon says about each candidate is usually what settles
it: for the two Trillings (`HUB-D3092` / `HUB-D3093`), Ilja's entry names his parents
as the actors Herman Berman and **Mirjam Trilling** — the other hub — which decides
the card outright. `entry_person_ids` in `person_hub.tsv` joins each hub to its own
entries on `person_id` (no heading fallback needed); 805 of the 834 hubs have one.
They ride in the same shards, keyed `P:<person_id>` under `entry_index.by_hub`, and
the GUI shows a **read this hub's entry** button on the card and in the details panel.

**Joining a mention to its entry text** goes `mentions_all.host_heading_fill` →
`entry_texts.heading` (resolves 1,481/1,487 = 99.6%). `host_xml_id` looks like the
natural key and is populated for only 77 of them.

## Derived files (not committed)

`entries/` is 15MB of entry text reshuffled out of `Zylbercweig/people/entry_texts.tsv`,
which is already in the repo. It is git-ignored and rebuilt with:

    python3 build_entries.py

Rerun it after `review_items.json` changes, then republish the artifact with the
shards so the GUI and the repo agree.
