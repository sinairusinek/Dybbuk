# Theatre/troupe eponym audit — 2026-11-08

Gemini 3.1 Pro read all 1,732 live records typed Theatre (977), Traveling
Company (719) or Company on Tour (36), with their 7,345 lexicon mentions, from
origin/main on 8 November 2026. It labelled every mention House / Company /
Occasion / Person / Other / Unclear and gave a verdict per record. **Proposals
only — nothing has been written to core_db.**

## Why these files exist

The audit's scripts and `verdicts.jsonl` lived in a session scratch folder and
are **gone**; the scratch directories have since been cleared. The data survived
only in the Google Sheet, so it is pulled in here (2026-12-13) to stop it living
in one deletable place. `judge.py` itself is not recoverable — re-running or
extending the audit means rewriting it.

- `proposed_changes.tsv` — 631 rows where the verdict differs from the current type
- `all_records.tsv` — all 1,732 records
- Source: [Theatre_troupe_eponym_audit_2026-11-08](https://docs.google.com/spreadsheets/d/197XznrOvgPw_j4XICS2yEM3B43BH-5hox4boQZU2Ea0/edit)
- Write-up: [Eponymous theatres and troupes — categories and audit](https://docs.google.com/document/d/1El9R2imTCTywKE5brWGZDw8FtyTXJafUnKHSNTdN6LU/edit)

Columns: `db_id, current_type, proposed, suggested_type, decision, comment, name,
name_yiddish, eponym_person, other_proper_name, n_mentions, H, C, O, P, X, U,
places, span, reason, quotes, forms, grounding`. Every row carries `reason` and
verbatim `quotes`; `grounding` is the quote-check result. The `decision` column
is **empty** — Ruthie answered in the Doc, not per row.

## Verdict counts (match the write-up exactly)

| verdict | rows | meaning |
| --- | --- | --- |
| EPONYMOUS_COMPANY | 270 | group under a person's name, status not established |
| WRONG_TYPE | 196 | not a theatre or troupe at all |
| COMPANY_OK | 77 | typed Theatre, actually a standing company |
| MIXED_OTHER | 61 | several organisations conflated in one record |
| TENURE | 16 | a named house plus a person's management period |
| SPLIT_HOUSE_COMPANY | 9 | two linked records (the Gimpel pattern) |
| THEATRE_OK | 2 | typed as a company, actually a house |

## Ruthie's decisions (read off the Doc 2026-12-13)

She answered inline in the body, which is why the file's `modifiedTime` still
reads 8 November — check the text, not the timestamp
(cf. `feedback_yidracor_noa_answers_in_gdoc`).

1. **Name/definition** — "Eponymous Company", as proposed.
2. **Does Theatre mean a house or a standing institution?** — "Normally Theatre
   means a standing theatre institution but the 77 cases are indeed companies,
   Schwartz's Art Theatre is correctly split."
3. **Tenure model** — person-to-house relation with dates (new edge type).
4. **Splits** — "Approving." This is also the precedent `kaminski_merge_review.md`
   asks for, covering the Adler, Thomashefsky, Goldfaden and Kompaneyets clusters.
5. **The 214 single-mention eponyms** — retype to Eponymous Company now.
6. **Who reviews which part** — NOT ANSWERED: "Remind me where reviewing is
   done." She is blocked on the troupe-tagging half until someone tells her the
   surface. Her scope is troupe tags only, not org alignment
   (`feedback_ruthie_not_on_org_alignment`).

## Before applying any of this

Her approvals are of the **method**, not of 631 individual rows. The write-up's
own caveats still stand:

- The mention labels are a model's reading, **reviewed by nobody**. Only a
  12-record calibration sample was hand-checked; the full run has never been
  sampled.
- The mention-removal overlay was not applied, so a few already-removed mentions
  may appear.
- **214 of the 270 eponym retypes rest on a single mention**, so "status not
  established" often means "too little text to tell". Retyping is cheap, but it
  must be presented as a lack of evidence, not as a finding that the troupe was
  temporary.

A sample of the full run is worth the time before 631 records change type.
