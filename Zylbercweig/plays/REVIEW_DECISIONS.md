# Lateiner/Hurwitz plays — decided review questions

The record of questions from `REVIEW_TASKS.md` that have been answered and
applied. Open questions stay in `REVIEW_TASKS.md`; the play each decision
touched and the date it was applied are also in `open_questions.tsv`
(`applied` column).

## 2026-11-08 (Sinai)

- **A1 — general rule for translated plays: accepted.** A production counts
  as the L/H version only when the sentence names Lateiner or Hurwitz, or it
  is their own troupe or theatre when their version was in the repertoire.
  Otherwise it is a production of the original, translator unknown.
- **A2 — ווילהעלם טעל is Lateiner's** (Joseph and Izela's 1896 translation),
  not Hurwitz's. PL-0174 re-ascribed; Hershele's 1929 translation (5 facts)
  excluded.
- **A4 — עתליהו: agreed.** All productions are Hurwitz's; ascription certain.
- **A5 — מאָנטע קריסטאָ: agreed.** Hurwitz's 1894 version kept; Yarikhovsky's
  1889 music and the unplaced Dina Feinman photo excluded.
- **A7 — קיען / ליבע און ליידנשאַפט: agreed.** The two Shor plays and the 1916
  Landau debut excluded.
- **P1 — confirmed.** The authorship rebuild and the curators' verdicts
  stand. The 1911 „דאָס יודישע קינד" printing is a false ascription that we
  chose to document rather than drop: `YiDraCor/data/editions.csv`
  author_certainty = false ascription (Lateiner's lexicon entry: written by
  Shomer-Shaykevitsh).
- **P3 — rule:** an unvetted ascription counts as certain when the catalogue
  does not mark it otherwise and the lexicon attests it. Applied to 15
  Hurwitz plays found in Hurwitz's lexicon entry: PL-0041, 0051, 0063, 0083,
  0138, 0155, 0161, 0175, 0184, 0190, 0215, 0217, 0233, 0240, 0253 (four of
  them, PL-0041/0051/0063/0083, had Lateiner as author from the corrupt
  export). The eight the lexicon does not attest went back to Ruthie with
  their sources (P3 in `REVIEW_TASKS.md`).
- **R1 — yes.** „מאַלווינאַ לאָבעלס ראָיאָל טעאַטער" = מאָלווינע לאָבעלס
  ראָיאַל-טעאַטער (core_db 2250); aligned in `kg_link_review.tsv`. Note: core_db
  also has **2909 „לאָבעלס ראָיאַל-טעאַטער"** for the same New York theatre — a
  duplicate to merge in Zalmen.
- **R7 — skipped** (optional trust check of automatic link decisions).

## Follow-ups done with these answers
- „די אלמנה" (PL-0071): 28 lexicon facts taken off — the 1854 Berdichev
  amateur play, and sentences where „די אלמנה" means "the widow" or names a
  role in another play. „די שטילע חתונה" (PL-0108): Bozilinsky's 1880 and
  Zolotarevsky's 1924 plays taken off. Whether the remaining 1906–08
  "Prof. Yakobi" facts are Hurwitz's is R6.

## 2026-11-30 (Ruthie, PI) — applied 2026-12-02

Answered in the [Google Doc](https://docs.google.com/document/d/1NYPJTWdP95GCjXBeSHQBl5bTdqRcvBab8FdmedhJuic/edit)
(her last edit 2026-11-30). All 14 questions answered; Q4 and Q8 only in part, and
the unanswered plays were split off as **Q15** and **Q16** so they stay open on the
pages rather than being buried in an "applied" question.

**Ascriptions rejected (9 plays).** Q1 „די קאמעליען דאמע" PL-0106 — "זה תרגום של מחזה
של דיומא": a Dumas translation, not Lateiner's (the Lexicon names Bukansky and
A.-D. Finkel). Q2 „דאָס לעבן אין ניו-יאָרק" PL-0053 — Shenkman's. Q3 „די אלמנה"
PL-0071, „די שטילע חתונה" PL-0108, „דער ייד אין סאָביעסקיס צייטן" PL-0141 —
"פרופ' יאקבי כתב את המחזה", so none is Hurwitz's. Q4 „דאס גאָלדענע קאלב" PL-0059 —
M. Kats's; „שלאמקע און ריקל" PL-0267 — Thomashefsky's adaptation of Lateiner's
„מיין ווייבס פריינד", kept as its own work. Q13 „אַ פֿונק ייִדישקייט" PL-0009 and
Q14 „אַ לוסטיקע מינוט" PL-0006 — both are **songs from a production**, not plays
(PL-0009 = Rosenfeld's song as „דאס פינטעלע ייד" in „גלות רוסלאנד").

**Ascriptions confirmed certain (3).** Q4 „יאַקאָב דער מוזיקאַנט" PL-0189 (the
unfinished MS under Lateiner's name, in the Gur archive) and „עזריה" PL-0235;
Q5 „משפּט שלמה" PL-0223 — one play, Lateiner's; Hurwitz wrote no Mishpet Shloyme.

⚠ **Author corrected on PL-0189 and PL-0235: 684 → 683.** Both carried Hurwitz
from `people_db.created_expressions`, the source whose alphabetical pooled list
was split at an arbitrary boundary between the two playwrights
(`fix_authorship_from_worksreport.py` docstring). `worksReport` — the authority —
leaves all seven Q4 plays **unattributed**, and both rows already carried the note
"author kept from (corrupt) created_expressions". Q4 asks about *Lateiner*
ascriptions throughout and Ruthie answered "Lateiner", so flipping the status to
`single` without fixing the author would have minted a confident `authored_by`
edge to the wrong playwright.

**Ascriptions contested (3).** Q7 „לומפּאַציוס וואַגאַבונדוס" PL-0209 — one text,
Lateiner's; Grodner's claim recorded as contested (our suggestion agreed verbatim).
Q8 „דער שטורמווינד" PL-0163 — "probably Bilder". Q12 „אליהו הנביא" PL-0019 —
"אי אפשר לדעת. מחזה אחד יכול להיות הבסיס לוריאציות רבות": undecidable, so recorded
as contested rather than left as an open question. A contested play **keeps** its
facts; only a rejected one loses them.

**Q6 „וויסטער אינזעל" PL-0175 — "yes, two translations."** Hurwitz's „די ווייסטע
אינזל" and Goldfaden's „די ווילדע אינזל" are two texts, so the 4 Goldfaden facts
(`P-1-facs_160_r_4:1#1..#4` — Goldfaden's own translation plus Grodner, Goldshteyn
and Mogulesko in it) are OTHER on PL-0175, which drops from 9 KG edges to 5.

**Q9 „ייִדעלע" PL-0200 — the catalogue stands.** "לפי העיתונות, הפיפלס טעאטער הציג
ראשון את המחזה. יכול להיות שגם הווינזאר הציג אותו": the People's premiere is right
and the Windsor is a possible *further* production, not a correction. No change.

**Q10 „די מחותנים" PL-0091 — "yes, one house."** The catalogue's "Thomashefsky
Theatre" is his National Theatre. No data change (the venue is already one node).

**Q11 „אשת חיל" — core_db merge applied.** "house = company (db 33), and db 3622 is
a duplicate". db 3622 „רומעניע-אָפּערע-הויז" deprecated with `merged_into=33`; its
cluster `ORG-C02149_Q02` moved onto db 33, which already held `ORG-C02149_Q01` —
the same cluster split by qualifier. The Yiddish name was kept on db 33 as
`name_yiddish` + `name_variants`. Backup: `core_db.tsv.pre_ruthie_q11_*`.

**Still open.** Q15 PL-0094 „די נייע פרימאַדאָנע", PL-0115 „דיא מייא בלומע",
PL-0119 „ד״ר דניאל" — left blank; "leave open until the copy is seen" (Gur
archive). Q16 PL-0177/PL-0176 „ווירדזשיניוס" — Ruthie answered only the
Der shturmvind half of Q8; is there a Hurwitz Virginius at all?

**Rebuild:** `build_kg --execute` (16,173 nodes / 36,601 edges; excluded facts
896 → 1,069, of which 158 `ascription_rejected`), `build_kg_viz`,
`build_kg_schema_page`, `kg_crosslink` (22 applied, 2 open), and YiDraCor
`build_entity_graph` / `build_entity_tree_data` / `build_schema_tab` /
`build_mandala` (`--check` clean). `verify_kg`: referential integrity OK.
