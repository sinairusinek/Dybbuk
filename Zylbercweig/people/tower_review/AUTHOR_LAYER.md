# The citation-author layer

A distinct `author` node type over Zylbercweig's endnote apparatus, linked to
person hubs **only where the link is evidenced**.

Built by `build_author_layer.py` → `authors.tsv`, `author_citations.tsv`.

## Why it exists

5,921 person-mentions in `mentions_all.tsv` are empty — no name, no sentence, no
relation, sixteen fields blank. They are **not extraction noise**: 5,835 come
from `host_endnotes`, and 100% of those carry a citation signature. The extractor
ran its person pass over the bibliography, recognised a byline, and dropped it —
every one of the mention ids has a double hyphen where the name belongs.

`extraction_issue` reads `single-word name` on all of them, but that flag is not
the cause: 9,714 other rows carry it *and* have a name. It fires on the citation
byline form (`י. ליובאמירסקי`, `אב. קאַהאַן`) and in the endnote context the name
then failed to be written through.

## Why a separate node type

"Cited as an authority on Yiddish theatre" is not "was a figure in Yiddish
theatre". Some are both — Zylbercweig is cited 65 times in his own lexicon — but
most are not: **1,112 of 1,659 authors have no person hub at all**. Minting them
as persons would put reviewers, scholars and journalists into the theatre
personnel graph.

## Shape

| file | one row per | key columns |
|---|---|---|
| `authors.tsv` | author | `author_id`, `canonical_name`, `script`, `n_citations`, `n_spellings`, `spellings`, `person_link`, `link_tier`, `person_hub_id`, `merged_from` |
| `author_citations.tsv` | citation | `mention_id`, `author_id`, `author_surface`, `host_heading`, `endnote` |

`host_heading` is the lexicon entry the endnote hangs off, so the pair also
answers *who was written about by whom*.

## Link tiers — read these before using `person_hub_id`

| tier | n | meaning |
|---|---|---|
| `full` | 156 | byline and hub heading agree on both names. Usable. |
| `surname` | 136 | surname agrees and is unique in the hub table; **forename not compared**. A proposal, not a fact — review before use. |
| `ambig` | 255 | surname shared by several hubs; candidates listed in `person_hub_id`, pipe-separated. Unresolved. |
| *(empty)* | 1,112 | no hub. An author-only node. |

Only `full` is written as a fact. Nothing downstream should treat `surname` or
`ambig` as a person identity.

## Four things measured, not assumed

1. **A Hebrew-only identity skeleton collapses every Latin and Cyrillic byline
   into one cluster** — 698 authors silently merged into "one person", because
   stripping non-Hebrew leaves an empty key. `skel()` is script-aware and never
   returns a bare key.

2. **Variant spelling is the norm.** `אב. קאַהאַן` appears in 14 spellings over 177
   citations; `ל. פֿאָגעלמאַן` in 8. Grouping raw strings would have reported ~2,250
   authors instead of 1,659.

3. **Strict full-name matching finds only 156 hubs and misses obvious ones**,
   because a byline is `forename surname` while a hub heading is
   `surname, forename`, and Yiddish/Hebrew forenames alternate: `יאַנקעוו` and
   `יעקב באַטאָשאַנסקי` are one person (D1365). Hence the graded tiers.

4. **81 hubs were claimed by 250 separate author rows** — initials against a full
   forename (`י. ענטין` / `יואל ענטין`), an honorific (`ד"ר יעקב שאצקי`), or an OCR
   slip changing a consonant so the skeleton no longer matches (`יאַנקעוו` →
   `דאַנקעוו`, `יאַנקען`, `אַנקעוו`). These fold into the best-cited row, keeping
   every spelling; `merged_from` records what was folded in. Rows with no hub or
   an ambiguous one are left alone — nothing there licenses a merge.

## Verified

- 5,111 of 5,835 citations attributed; the rest have no parseable byline
  (276 lack a separator, 153 are punctuation-only, 262 are initials alone).
- 0 citations point at a missing author row.
- 0 authors whose declared `n_citations` disagrees with the citation file.

## Not done

- The `surname` and `ambig` tiers are unreviewed. 391 rows.
- Latin and Cyrillic bylines (362 + 36) are grouped but never matched to hubs.
- No write-back into the KG. This is a standalone layer pending review.
- Not reported to Tomer; the extractor bug is ours to raise when we choose.
