#!/usr/bin/env python3
"""Measure external (non-Yiddish-theatre) authors cited in the Zylbercweig entries.

READ-ONLY. Writes a TSV of candidate citations to the scratchpad; touches no repo file.

Why a citation FRAME and not a name list: several author surnames collide with
ordinary Yiddish words or with Jewish theatre people who share the surname.
  שילער   = "pupil" (246 of 302 occurrences) as well as Schiller
  געטע    = matches געטענהט "argued", געטער "gods"
  זאלא    = matches זאלאטארעווסקי etc.
  היינע   = matches היינע-חיימאוויטש, a Yiddish actor
So a hit counts only inside a frame that marks authorship.
"""
import csv, re, sys, pathlib, json
from collections import Counter, defaultdict

csv.field_size_limit(sys.maxsize)
BASE = pathlib.Path("/Users/sinairusinek/Documents/GitHub/Dybbuk/Zylbercweig")
OUT = pathlib.Path(__file__).parent

HEB = "א-תװ-ײ"

def strip_points(s):
    return "".join(c for c in (s or "") if not ("֑" <= c <= "ׇ"))

# unpointed surface -> canonical label. Variants listed per author.
AUTHORS = {
    "Shakespeare":  ["שעקספיר", "שייקספיר", "שעקספּיר"],
    "Schiller":     ["שילער"],
    "Gorky":        ["גארקי"],
    "Moliere":      ["מאליער"],
    "Tolstoy":      ["טאלסטאי", "טאלסטוי"],
    "Ostrovsky":    ["אסטראווסקי"],
    "Ibsen":        ["איבסען", "איבסן"],
    "Chekhov":      ["טשעכאוו"],
    "Strindberg":   ["סטרינדבערג", "שטרינדבערג"],
    "Hauptmann":    ["הויפטמאן"],
    "Sudermann":    ["זודערמאן"],
    "Dostoyevsky":  ["דאסטאיעווסקי"],
    "Andreyev":     ["אנדרעיעוו"],
    "Maeterlinck":  ["מעטערלינק"],
    "Lessing":      ["לעסינג"],
    "Goethe":       ["געטע"],
    "Scribe":       ["סקריב"],
    "Turgenev":     ["טורגעניעוו"],
    "Dickens":      ["דיקענס"],
    "Heine":        ["היינע"],
    "Pushkin":      ["פושקין"],
    "Hugo":         ["הוגא"],
    "Zola":         ["זאלא"],
    "Dumas":        ["דיומא", "דומא"],
    "Shaw":         ["שאו"],
    "Wilde":        ["ווילד"],
    "Byron":        ["ביראן"],
    "Sardou":       ["סארדו"],
    "Gogol":        ["גאגאל"],
    "Hamsun":       ["האמסון"],
    "Schnitzler":   ["שניצלער"],
    "Sienkiewicz":  ["סיענקיעוויטש"],
    "Przybyszewski":["פשיבישעווסקי"],
    "Wyspianski":   ["וויספיאנסקי"],
    "Calderon":     ["קאלדעראן"],
    "Lope":         ["לאפע דע וועגא"],
    "Rostand":      ["ראסטאן"],
    "Bjornson":     ["ביערנסאן"],
    "Verga":        ["ווערגא"],
    "Hebbel":       ["העבעל"],
    "Grillparzer":  ["גרילפארצער"],
}

# words that, right after the token, prove it is NOT the author
NOT_AUTHOR_SUFFIX = re.compile(rf"^(ין|קע|שע)?\s*(פון|פֿון|אין|ביי|פלעגן|פֿלעגן)\b")

def frames(tok, text):
    """Yield (kind, start, end) for occurrences of tok that look like an author citation."""
    for m in re.finditer(rf"(?<![{HEB}]){re.escape(tok)}(ס|ן|עס)?(?![{HEB}])", text):
        suf = m.group(1) or ""
        after = text[m.end():m.end() + 60]
        before = text[max(0, m.start() - 60):m.start()]
        # 1. genitive + opening quote:  <author>s „Work"
        if suf in ("ס", "עס") and re.match(r'\s*[„"״]', after):
            yield ("genitive_title", m.start(), m.end()); continue
        # 2. "fun <author>s" / "noch <author>"  -- adaptation or source-of
        if re.search(r"(פון|פֿון|נאך|נאָך|לויט)\s*$", before) and suf in ("ס", "ן", "עס", ""):
            yield ("source_of", m.start(), m.end()); continue
        # 3. "iberzetsn <author>n" -- translating the author
        if re.search(r"(איבערזעצ\w*|באארבעט\w*|אדאפטיר\w*)\s*$", before):
            yield ("translated", m.start(), m.end()); continue
        # 4. first name present immediately before
        if re.search(r"(פרידריך|וויליאם|מאקסים|לעאניד|אנטאן|היינריך|עמיל|גראף ל\. נ\.|אלעקסאנדער|הענריק|מאריס)\s*$", before):
            yield ("full_name", m.start(), m.end()); continue

def main():
    texts = list(csv.DictReader(open(BASE / "people/entry_texts.tsv", newline="", encoding="utf-8"),
                                delimiter="\t", quoting=csv.QUOTE_NONE))
    rows = []
    per_author = Counter(); per_author_entries = defaultdict(set); per_kind = Counter()
    for r in texts:
        t = strip_points(r["entry_text"])
        for canon, variants in AUTHORS.items():
            for v in variants:
                for kind, s, e in frames(v, t):
                    ctx = t[max(0, s - 70):e + 70].replace("\t", " ").replace("\n", " ")
                    rows.append({
                        "author": canon, "surface": t[s:e], "frame": kind,
                        "person_id": r["person_id"], "volume": r.get("volume", ""),
                        "heading": (r.get("heading") or "").replace("\t", " "),
                        "context": ctx,
                    })
                    per_author[canon] += 1
                    per_author_entries[canon].add(r["person_id"])
                    per_kind[kind] += 1
    out = OUT / "external_author_citations.tsv"
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["author","surface","frame","person_id","volume","heading","context"],
                           delimiter="\t", quoting=csv.QUOTE_MINIMAL)
        w.writeheader(); w.writerows(rows)
    print(f"entries scanned         : {len(texts)}")
    print(f"citations found         : {len(rows)}")
    print(f"distinct authors        : {len(per_author)}")
    print(f"distinct entries citing : {len({r['person_id'] for r in rows})}")
    print(f"\nframe mix: {dict(per_kind)}")
    print(f"\n{'author':15}{'cites':>7}{'entries':>9}")
    for a, c in per_author.most_common():
        print(f"  {a:13}{c:>7}{len(per_author_entries[a]):>9}")
    print(f"\n-> {out}")

main()
