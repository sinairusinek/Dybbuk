"""Add the pen-name queue to review_items.json.

NOT TOWER output. These are the rows of ../pseudonyms_curated.tsv, read out of the
entries on 2026-12-13, that no person has confirmed yet (`confirmed_by` empty). They
sit in this GUI because the reviewers are already here.

One card per (person, pen name). Pen name and stage name are ONE answer (Sinai,
2026-12-20). "Name of a role" is a different thing and has its own button, and so has
"the other way round": the heading is the pen name and this is the real name.

Item ids are a hash of hub + name, not a position, so a rebuild can never hand an
answer to another card. A row confirmed AFTER it entered the queue stays in it:
apply_answers.py looks every answer up here.

    python3 build_pennames.py       # then build_hubs.py, then build_entries.py
"""
import csv, sys, json, os, re, hashlib, collections, unicodedata

csv.field_size_limit(sys.maxsize)
T = os.path.dirname(os.path.abspath(__file__))
PEOPLE = os.path.dirname(T)
AROUND = 260          # characters of the entry shown on each side of the quote

rows = lambda p: list(csv.DictReader(open(p, encoding="utf-8-sig", newline=""),
                                     delimiter="\t"))
item_id = lambda hub, alias: "PN-" + hashlib.sha1(
    f"{hub}|{alias}".encode("utf-8")).hexdigest()[:5].upper()


def fold(t):
    """Letters and digits only, with each one's position in the original: the curated
    quotes differ from the entry text in spacing, pointing and quotation marks."""
    out, at = [], []
    for i, ch in enumerate(t):
        for d in unicodedata.normalize("NFKD", ch):
            if unicodedata.category(d)[0] in "LN":
                out.append(d); at.append(i)
    return "".join(out), at


def spans(text, needle):
    """Every place `needle` occurs in `text`, as [start, end) in `text`."""
    t, at = fold(text); n = fold(needle)[0]
    found, i = [], t.find(n) if n else -1
    while i >= 0:
        end = at[i + len(n) - 1] + 1
        while end < len(text) and unicodedata.category(text[end]) == "Mn":
            end += 1
        found.append([at[i], end]); i = t.find(n, i + 1)
    return found


QUOTES = "['\"\u05f3\u05f4\u2018\u2019\u201a\u201c\u201d\u201e`\u00b4]"
letter = lambda c: unicodedata.category(c)[0] in "LM"


def whole(text, found):
    """Drop matches that sit inside a longer word, unless nothing else is left."""
    ok = [[a, b] for a, b in found
          if not (a and letter(text[a - 1])) and not (b < len(text) and letter(text[b]))]
    return ok or found


# The one case where the HEADING is the pen name. It is in pseudonyms_rejected.tsv,
# because alias_kind has no value for "real name behind a pen name".
EXTRA = [{"hub_id": "HUB-D3642", "person_id": "P-5-facs_369_r",
          "primary_form": "קאָוואַ, שלמה-לייב", "alias_form": "משה יוסף דיקשטיין",
          "marker": "פּסעוודאָנים", "confirmed_by": "",
          "evidence_quote": "זיין פֿולער נאָמען איז שלמה לייב קאַוואַ. אָבער דאָס איז נאָר "
                            "אַ פּסעוודאָנים. זיין אַמתער נאָמען משה יוסף דיקשטיין",
          "ask": "Here it may be the other way round: the entry says the heading is the "
                 "pen name and this is the real name."}]

entry = {e["person_id"]: e for e in rows(PEOPLE + "/entry_texts.tsv")}
hub = {h["hub_id"]: h for h in rows(PEOPLE + "/person_hub.tsv")}
items = json.load(open(T + "/review_items.json", encoding="utf-8"))
queued = {it["item"] for it in items.get("penname", [])}
curated = rows(PEOPLE + "/pseudonyms_curated.tsv")

names_of = collections.defaultdict(list)
for r in curated:
    names_of[r["hub_id"]].append(r["alias_form"])

# who else carries the same name: the usual way a pen name turns out to be someone else's
words = lambda s: " ".join(sorted(w for w in (fold(x)[0] for x in
                 s.replace(",", " ").replace("-", " ").split()) if w))
bearers = collections.defaultdict(set)
for hid, h in hub.items():
    bearers[words(h["canonical_heading"])].add(hid)
for r in curated:
    bearers[words(r["alias_form"])].add(r["hub_id"])

queue, problems = [], []
for r in curated + EXTRA:
    iid = item_id(r["hub_id"], r["alias_form"])
    if r["confirmed_by"].strip() and iid not in queued:
        continue
    e = entry.get(r["person_id"])
    at = spans(e["entry_text"], r["evidence_quote"]) if e else []
    if len(at) != 1 or r["hub_id"] not in hub:
        problems.append((iid, r["hub_id"], r["alias_form"], len(at))); continue
    a, b = at[0]
    text = e["entry_text"]
    quote = text[a:b]
    alias = whole(quote, spans(quote, r["alias_form"]))
    # the marker with ITS quotation mark, whichever kind: without one it is two letters
    # that also occur inside ordinary words and names. Points vary, so they are optional.
    pat = "".join(QUOTES + "+" if re.match(QUOTES, c) else re.escape(c) + "[\u0591-\u05c7]*"
                  for c in unicodedata.normalize("NFD", r["marker"]) if letter(c) and
                  unicodedata.category(c) != "Mn" or re.match(QUOTES, c) or c == " ")
    marks = [[m.start(), m.end()] for m in re.finditer(pat, quote)]
    # the name nearest the marker, and the marker nearest that name
    pairs = [(x, m) for x in alias for m in marks
             if m[1] <= x[0] or m[0] >= x[1]]
    if not alias:
        problems.append((iid, r["hub_id"], r["alias_form"], "no name")); continue
    al, mk = min(pairs, key=lambda p: max(p[0][0] - p[1][1], p[1][0] - p[0][1]),
                 default=(alias[0], None))
    lo, hi = max(0, a - AROUND), min(len(text), b + AROUND)
    queue.append({
        "task": "penname", "item": iid, "route": "human",
        "why": "from our reading of the entries, not from TOWER",
        "name": r["alias_form"], "person": r["primary_form"], "hub_id": r["hub_id"],
        "person_id": r["person_id"], "entry": e["heading"], "volume": e["volume"],
        "ask": r.get("ask", "") or ("" if mk else
               "No pen-name marker stands next to this name in the quote. "
               "Read the entry: it may simply be the person's own name."),
        "before": ("…" if lo else "") + text[lo:a], "sentence": quote,
        "after": text[b:hi] + ("…" if hi < len(text) else ""),
        "alias_at": al, "marker_at": mk,
        "others": [n for n in names_of[r["hub_id"]] if n != r["alias_form"]],
        "also": [{"hub": h, "heading": hub[h]["canonical_heading"]}
                 for h in sorted(bearers[words(r["alias_form"])] - {r["hub_id"]})
                 if h in hub],
    })

if problems:
    sys.exit("not written; these rows could not be placed in their entry: %s" % problems)
if len({q["item"] for q in queue}) != len(queue):
    sys.exit("not written: two cards got the same id")

queue.sort(key=lambda q: (q["person"], q["name"]))
items["penname"] = queue
json.dump(items, open(T + "/review_items.json", "w", encoding="utf-8"),
          ensure_ascii=False, separators=(",", ":"))
print(f"penname   : {len(queue)} names over {len({q['hub_id'] for q in queue})} people; "
      f"{sum(bool(q['also']) for q in queue)} also name someone else on file")
