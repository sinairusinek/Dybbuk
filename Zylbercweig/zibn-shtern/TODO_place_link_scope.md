# To do: should a place answer apply to every use of the spelling?

Raised by Sinai, 2026-12-20. Maaty's 44 Questions-tab answers were linked per entry
(`record_id` in `data/reference/place_qid_overrides.tsv`), not per spelling (`*`).
Are these names ambiguous, or should the links be general?

## What a first count shows (exact spelling, vowel points ignored)

- **Gazetteer:** nothing is left out today. The 44 spellings have only two uses outside the
  entries Maaty was asked about, and both already link to the same place: Orla in
  ORG-C00859, and Ostroh in 5-facs_188_tr_1736589047.
- **D-G stations:** one further use. דראַזשנע in 6-facs_392_r (Hershele Ostropoler) stands
  between Khmilnyk and Medzhybizh, so it is very probably the same Derazhnia, Q219775.

So the narrow scope costs almost nothing now. It matters for text extracted later.

## To check

1. Sort the 44 into safe to generalise (distinctive spelling) and ambiguous (a common name
   such as סטאָרע-מיאָסטאָ or דובראָווע, or a misprint such as הירש for Husi, which is also a
   personal name).
2. Give the safe ones `*`; keep the others per entry. Review גאָרוד and לייבון by hand.
3. Run the same check on the older per-entry rows in the overrides file.
4. Variant spellings of the same 44 places were not counted. Check those too.
5. The itinerary resolver does not read the overrides file. Decide whether it should. It
   falls back word by word, so a general rule is riskier there (bare יאָרק became York, Pa.).
