# TOWER links for the Zylbercweig lexicon

This folder contains the output of TOWER (Typed Open-World Entity Resolution) run over the
person mentions of the *Leksikon fun Yidishn Teater*, built from the Dybbuk repository at
commit `604bdd8` (2026-12-13).

## Scope

All 38,269 person mentions in `people/mentions_all.tsv`, except the 1,847 with a human decision
in `people/mention_resolution_decisions.tsv`: **36,422 mentions**. Mentions with an LLM-checked
label (`checked_hub_id`) are included, so TOWER's answer can be compared with the checker's.
The TEI fix of issue #21 is not yet in this data.

## Method

For each mention, TOWER

1. **retrieves** up to eight candidate persons by fusing (reciprocal rank fusion) four retrievers:
   edit distance and Yiddish phonetic keys over names, graph neighbours (shared organisations and
   places), and given name plus kinship; and always adds the **subject of the entry** that contains
   the mention as a further candidate, marked as such;
2. **verbalises** the evidence: the mention's sentence, its extracted relation to the entry subject,
   dates, places and organisations, and for each candidate the name, dates, birthplace, roles and
   organisations;
3. **judges** it with a cascade: a decision model (Jev 1.14.0) answers first, and its answer is kept
   when its confidence is at least 0.8 and it picks a candidate or NOT_PERSON; all other mentions,
   including every NEW answer, go to a generative judge (gpt-6.1-terra, low reasoning effort), which
   can also name a kin relation between a new person and a candidate.

Possible answers: a candidate (**sameAs**), **NEW** (a real person without a record),
**FAMILY** (a member of a candidate family, but which one is undetermined), **NOT_PERSON**.

On the 292 long-tail mentions of review rounds 1 and 2 (gold version 3), this configuration
is correct for 91% of mentions (NEW precision and recall 0.91), and it resolved all three mentions
that refer to the entry subject by a partial name.

## This run in numbers

| | Mentions |
|---|---|
| In scope | 36,422 |
| sameAs an existing hub | 18,205 |
| NEW person | 11,208 (of which 501 suspected-duplicate clusters cover 1,487 mentions) |
| NOT_PERSON | 6,697 (5,921 of them have an empty mention name in `mentions_all.tsv`) |
| FAMILY (member undetermined) | 312 |
| The entry's own subject | 219 |
| Answered by the decision model / the generative judge | 12,971 / 23,451 |
| Confidence below 0.8 | 2,453 |

Agreement with the labels the source already had, where TOWER links the mention to a hub:
95% with the LLM checker (2,825 mentions), 97% with surface alignments (9,622), and 78% with
surname priors (2,135). `new_links.tsv` has 22,979 rows: 4,540 sameAs links (no or a different
existing label), 11,208 new persons, 222 kin links not already in the data, 6,697 NOT_PERSON and
312 FAMILY answers.

Data notes found during the run: 196 hubs added after 2026-11-24 have "Given Surname" headings
without a comma (e.g. `אידאַ קאַמינסקי`); retrieval now reads the last word as the surname. The hub
`טעאַטער-מוזיי א"נ פֿון אסתר-רחל קאַמינסקי ביים ייוו"א.` is a museum, not a person.

Cost: about $47 for the generative judge (OpenAI Batch API) and $7.60 for the decision model.

## Files

| File | Content |
|---|---|
| `new_links.tsv` | Only what is new with respect to the source data, in the source's IDs (see below). |
| `tower_links.tsv` | Every TOWER answer, including those that confirm an existing label. |
| `new_person_duplicates.tsv` | Suspected duplicates among the NEW persons, for human review. |
| `kg_with_tower.ttl` | The knowledge graph built from the source data, with the existing labels and all TOWER answers (Turtle). |

### `new_links.tsv`

One row per link. IDs are the source's: `mention_id` from `mentions_all.tsv`, hub IDs from
`person_hub.tsv`.

| Column | Meaning |
|---|---|
| `link_type` | `sameAs` (the mention is `target_hub_id`); `new_person` (a person with no hub, given a provisional `new_person_id`); `kin` (the new person is `relation` of `target_hub_id`); `not_person`; `family_member_undetermined` |
| `relation` | for `kin`: `parent`, `child`, `spouse` or `sibling`, read as "the mentioned person is the *relation* of the target" |
| `confidence` | the judge's confidence, 0–1 |
| `judge` | `jev` (decision model) or `gpt` (generative judge) |
| `status` | `new`: the mention had no label of any kind; `differs`: TOWER disagrees with the existing label |
| `existing_label`, `existing_label_tier` | the label the mention already had, and its kind: `checked` (LLM checker), `surface_alignment`, `surname_prior` |
| `judge_reason` | the generative judge's one-sentence reason (empty for the decision model) |

What counts as new:

* a `sameAs` link where the mention had no label, or a different one;
* every NEW person, NOT_PERSON and FAMILY answer;
* a `kin` link only if it is not already in the source data. Kin links between a mention and the
  subject of its own entry are dropped when they repeat the extracted relation (in review round 2,
  33 of 35 family ties found for new persons were of this kind).

Links that only confirm an existing label are in `tower_links.tsv` (`status_vs_existing = confirms`).

### `new_person_duplicates.tsv`

TOWER resolves each mention separately, so two mentions of the same unknown person in different
entries become two NEW persons. This file groups NEW persons that may be the same person:

* `same full name`: the same given name and surname (compared after removing vowel points and with
  a coarse phonetic key), anywhere in the lexicon;
* `same name in one entry`: the same single name mentioned more than once in one entry.

Each row shows the mention, its entry and sentence. Fill in `same_person` (yes/no) and `note`;
confirmed clusters can then be merged into one person.

### `kg_with_tower.ttl`

Namespace `https://tools.mehdie.org/zyl/` (prefix `z:`). The original graph (persons, mentions,
organisations, places, name keys, and typed mention–host relations) is followed by:

* `z:existingLabel` blank nodes holding each existing label and its tier;
* one `z:TowerLink` node per TOWER answer, with `z:mention`, `z:answer`, `z:target`,
  `z:newPerson`, `z:relation`, `z:relationTarget`, `z:confidence`, `z:judge`, `z:statusVsExisting`;
* shortcut triples `mention z:towerSameAs person` (or the new person);
* `z:NewPerson` nodes and `z:suspectedDuplicateCluster` for persons in a duplicate cluster.

## Caveats

* Confidence is the judge's own estimate. On the review set, the 17 answers with confidence
  below 0.8 were correct for 59%, against 93% for the rest; filter on `confidence` for
  high-precision use.
* NEW persons are provisional IDs; they are not merged until the duplicate review.
* Kin links come only from the generative judge, for mentions it answered NEW.
* Hubs created after 2026-12-13 are not in this run.
