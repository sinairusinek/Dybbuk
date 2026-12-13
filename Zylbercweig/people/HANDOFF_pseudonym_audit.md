# Handoff: curate the pseudonym layer across the whole Lexicon

Paste the section below into a new session in `~/Documents/GitHub/Dybbuk`.
Everything it needs is in the repo; nothing depends on the session that wrote it.

---

## The task

`Zylbercweig/people/people_aliases.tsv` holds 3,432 (primary_form, alias_form)
pairs mined from headings, subheadings and names_variants. Every pair is labelled
by **where** it was found (`heading_bracket`, `subheading_bracket`,
`names_variant`) and none by **what it is**. A spelling variant, a married name,
a stage name and a deliberate pen name are indistinguishable.

That is fine for the three consumers that read the file — `prepare_alignment.py`,
`find_dedup_candidates.py`, `TheAlbum/tagger/people.py` — which use it only to
block and score candidate pairs. It is wrong for the knowledge graph: *"published
under the pen name X"* is a different fact about a person than *"the surname is
also spelled X"*.

The Lexicon marks the difference explicitly. **Your job is to work through the
corpus-wide candidates and curate the real pseudonyms, one row at a time, with
evidence.**

## What already exists (read these first)

| File | What it is |
|---|---|
| `Zylbercweig/people/pseudonyms_curated.tsv` | the curated layer — **1 row so far**, the worked example |
| `Zylbercweig/people/apply_pseudonyms_curated.py` | stamps `alias_kind` onto `people_aliases.tsv`; `--check`, `--audit`, `--write` |
| `Zylbercweig/people/entry_texts.tsv` | 3,032 full entry texts — `person_id, volume, xml_id, heading, entry_text` |
| `Zylbercweig/people/person_hub_members.tsv` | hub ↔ entry ↔ surface membership |

Run `python3 apply_pseudonyms_curated.py --check` first to see the current state.

### The worked example (HUB-D1137)

The entry for אַלקאַן,יהושע says:

> אַ"פּ **י. עלקין** דעביוטירט אין 1914 מיט סקיצן און דערציילוננען אין „דאָס אידישע פֿאָלק"

`אַ"פּ` = `אונטערן פּסעוודאָנים`, "under the pseudonym". Two clauses later the same
entry contrasts it with `אונטערן אייגענעם נאָמען`, "under his own name" — the text
itself separates the pen name from the real one. That is the standard of evidence:
**the entry says it, and you quote the phrase that says it.**

## The candidates

Scan `entry_texts.tsv` for the markers. Corpus-wide totals (already measured —
confirm them, don't trust them blind):

| Marker | n | Reading |
|---|---|---|
| `א"פּ` | 57 | **strong** — explicit pseudonym abbreviation |
| `אַ"פּ` | 25 | **strong** |
| `פּסעוודאָנים` | 22 | **strong** — the word itself |
| `אונטערן פּסעוודאָנים` | 10 | **strong** |
| `אונטערן נאָמען` | 76 | **weak** — "under the name" |
| `אונטער דעם נאָמען` | 17 | **weak** |

**114 strong / 93 weak / 207 total**, of 3,032 entries.

Of the 114 strong, 93 already have at least one row in `people_aliases.tsv` (so
the stamp has somewhere to land) and **21 have no alias row at all** — for those
the pen name was never mined, and curating one means the alias is new information,
not just a relabel. Treat that 21 as a separate, more interesting pile.

### The strong/weak distinction matters

A marker is **not** proof. The weak ones usually name something other than a
person's pen name:

- `P-1-facs_160_r_4` — a play staged `אונטערן נאָמען „דער אָנדענק פון פּלעוונע“`
- `P-1-facs_108_tr_1740521022` — a troupe `אונטער דעם נאָמען „דאָס נייע אידישע קונסט-טעאַטער“`
- `HUB-D3432` — a musicology institute
- `HUB-D2130` — a drama club

Whereas the strong ones usually do name a person:

- `P-1-facs_107_tr_1740521172` בליישטיפט, משה → translated `אַ"פּ ב. שטיפט`
- `P-1-facs_111_tr_1740520942` בעל-מחשבות → wrote `א"פּ „איס. על.“`
- `P-1-facs_114_tr_1740520997` בעקערמאַן, בעריש → acted `אַ"פּ ב. בערקאָוויטש`
- `P-1-facs_119_tr_1740521161` בערנאַרדי בערל → appeared `א"פּ "בערנאָרדי“`

**Start with the 114 strong.** Do the weak 93 only if the strong pile goes
quickly, and expect most of them to be rejects.

## How to curate

Append to `pseudonyms_curated.tsv` (TSV, these columns):

```
hub_id  person_id  primary_form  alias_form  alias_kind  marker
evidence_quote  volume  source  confirmed_by  note
```

- `alias_kind` — `pseudonym` for a pen/stage name the text marks as such.
  Add other values only if you can define them; **do not invent a taxonomy**.
- `evidence_quote` — the Yiddish clause containing the marker, verbatim.
- `confirmed_by` — leave **empty** until a human confirms. An inferred row is not
  a curated row.
- `hub_id` — find it via `person_hub_members.tsv`; a pen name belongs to the
  *person*, so the stamp follows the hub and lands on every entry of it.

Then `python3 apply_pseudonyms_curated.py --write`.

## Constraints that will bite you

1. **`people_aliases.tsv` is CRLF.** Rewriting it as LF turns a two-cell edit
   into a 3,433-line diff. The script preserves line endings and asserts no mixed
   endings — don't bypass it with a csv-module rewrite of your own.
2. **`people_aliases.tsv` is DERIVED.** `mine_pseudonyms.py` rebuilds it from
   `people_extracted.tsv` and drops the `alias_kind` column. After any rebuild,
   re-run `apply_pseudonyms_curated.py --write`; `--check` tells you if the stamp
   is missing.
3. **A pen name spans entries.** HUB-D1137 has two entries carrying `י. עלקין`
   under different `person_id`s *and* different primary forms. Keying on either
   alone stamps one and silently misses the other. The script reads
   `person_hub_members.tsv` for this; keep that behaviour.
4. **The script never infers.** It applies only what a human curated, leaves
   3,430 rows with an empty `alias_kind`, and refuses to write when a curated row
   matches no alias row. Keep that: a guess that looks like a judgement is worse
   than a gap.
5. **Don't route text-decidable questions to the PI.** If reading the entry
   settles it, settle it and record the evidence. Ruthie's time is for scholarly
   calls, not for interpretation the text itself supplies.

## Definition of done

- Every strong-marker entry read and either curated or explicitly rejected
  (a rejects list is as valuable as the curated rows — it stops the next person
  re-reading the same 114).
- `--check` reports the stamp applied, with the curated count.
- A short note in the commit saying how many were real pseudonyms vs how many
  markers named a troupe, play or society.

## Out of scope

Don't touch the round-2 review work (`salvage_judith_task2.tsv`,
`task2_merged_answers.tsv`, the confirmation pages). That track is separate and
has its own state.
