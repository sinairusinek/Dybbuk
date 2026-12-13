# Round 2 — final statistics

Generated 2026-12-13. Source files: `1_agreement_round_75.tsv`, `2_new_items_91.tsv`,
`3_family_relations_56.tsv`. All three are on `main`.

## Task 1 — blind relabelling of 75 items (issue #22 agreement design)

75 items, each relabelled by a reviewer who did not label it in round 1. Reviewers:
Judith 55, Noa 18, Bella 1, Sinai 1.

| label | n |
|---|---|
| `non_family` | 36 |
| `same` | 14 |
| `new` | 7 |
| `kin` | 7 |
| `unsure` | 5 |
| `not_person` | 3 |
| `no_link` | 3 |

Agreement with round 1: **17/75 = 23%** raw (label and target agree on all 17).

That figure is dominated by a label-set change, not by annotator noise. 36 items were
labelled `non_family` — a class round 1 did not have — and 28 of those 36 had been
called `same` in round 1. Restricted to the 31 items whose round-2 label is inside
round 1's own vocabulary, agreement is **17/31 = 55%**.

### Confusion matrix (round 1 → round 2)

| round 1 | round 2 | n |
|---|---|---|
| same | **non_family** | 28 |
| same | same | 11 |
| new | **non_family** | 6 |
| new | kin | 4 |
| new | new | 4 |
| same | kin | 3 |
| new | unsure | 3 |
| unsure | new | 2 |
| not_person | not_person | 2 |
| new | same | 2 |
| (12 further cells) | | 1 each |

### Where `non_family` came from

The 45 items Judith first marked `unsure` were re-served on a page that offered a
non-kin relation button. She confirmed she had used `unsure` only for the missing
option. On the re-serve: 36 `non_family`, 3 `no_link` (the entry states no connection),
1 `kin` (father-in-law), 5 `unsure` (surname-only, genuinely undecidable).

She used the button for any non-kin tie. Her own notes break down as: troupe/
professional 13, artistic 11, social 5, bibliographical 3, teaching 1. We did not
subdivide it in the data — one label, with the prose note as the record.

`1_agreement_round_75.tsv` carries the final label. The audit trail is in
`reserve45_answers.tsv`, which holds all 45 re-served items with `stored_decision` (the
page's raw wording), `round1_decision`, `round2_decision` and a `correction` column
giving the reason — so nothing was silently rewritten and the original labels are
recoverable.

## Task 2 — the 91 `new` items, two questions

Q1: does this person have a hub after all? Q2: is there a family tie to the entry subject?
Reviewers: Judith 90, Sinai 1. 33 items have Q1 and Q2 answered by different people
(Bella/Sinai on Q1, Judith on Q2).

**Q1 — 8 of 91 carry a hub id.** Four are retrieval misses against hubs that existed
at review time:

| item | mention | hub | who |
|---|---|---|---|
| R2-0019 | סקולער | HUB-D2869 | סקולער צבי |
| R2-0034 | אוירווינג | HUB-D2054 | דזשייקאָבסאָן, אוירווינג |
| R2-0238 | קעלער | HUB-D3353 | זאַרזשעווסקאַ, פאַלינאַ [קעלער] |
| R2-0281 | אסתר | HUB-D2908 | שעפנער, אַסתר |

The other four point at hubs minted on 2026-12-13 (commit `0fa2212b1`), after round 1,
so retrieval could not have found them: HUB-D3872 Lessing (R2-0051, R2-0267),
HUB-D3886 Turgenev (R2-0119), HUB-D3856 Shakespeare (R2-0209).

So recall@8 on this set is 87/91 by the state of the index at review time, or 83/91
against the index as it stands now. 2 items are unanswered (R2-0059, R2-0180).

**Q2 — 54 of 91 have no family tie.** Of those with one: parent 9, spouse 8, child 7,
other 6, sibling 5.

## Task 3 — 57 extracted family relations

57 items, 84 answers; 27 double-reviewed (Judith 57, Sinai 27).

- `relation_correct = yes` on **84/84** answers. No extracted relation was rejected.
- Agreement on the 27 double-reviewed items: **27/27 = 100%**, including the
  corrected-relation field.

This is the clean agreement figure of the round. It is a narrow question — verify a
relation already extracted — which is itself the finding: the disagreement in this
corpus sits in identification, not in relation typing.

## Caveats

1. Task 1's 23% is a vocabulary result, not an annotator-reliability result. Quoting it
   as inter-annotator agreement without the confusion matrix would misrepresent it.
2. `non_family` and `no_link` exceed the agreed schema. Adopt or collapse them as you
   prefer; `reserve45_answers.tsv` lets you reconstruct the
   original four-label view.
3. Task 1 reviewer counts are uneven (Judith 55 of 75), because the re-serve went to the
   person whose `unsure` labels prompted it.
4. Two task-2 items are unanswered.
