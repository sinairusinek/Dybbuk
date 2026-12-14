import json, os, sys, time, random
import google.generativeai as genai
T=os.path.dirname(os.path.abspath(__file__))
genai.configure(api_key=os.environ["GOOGLE_API_KEY"])

SYS = """You judge which mentions in a Yiddish theatre lexicon (Zylbercweig's Leksikon fun Yidishn Teater)
refer to the SAME person.

Each cluster groups provisional "new persons" that a NAME-STRING matcher thought might be one person.
The matcher compares names only, so it makes these mistakes:
- placeholder text treated as a name ("* ערשטע פרוי" = "first wife"; "פֿאָטער*" = "father")
- different given names collapsed by a phonetic key (לאָלאַ Lola vs לאה Leah)
- a surname INFERRED from the host entry, then matched on the surname alone
- a famous outsider cited as an AUTHOR (פֿון = "by") mistaken for a lexicon figure
- husband/wife or parent/child pairs sharing a surname (מרס. X vs פּרעזידענט X)

Yiddish orthography varies freely in the matres lectionis (א ה ו י ע): ליזאַ/ליזע, אַניאַ/אַניע,
בענאַ/בענאָ are ONE name spelled two ways. OCR also confuses similar letters (ג/נ, ד/ר).
A differing CONSONANT skeleton usually means a different name.
Honorifics (ר', ד"ר, מרס.) and hyphenation (בן-ציון / בן ציון) do NOT distinguish people.

A cluster may contain SEVERAL distinct people. Partition the mentions into groups, where each
group is one person. Put every mention id into exactly one group.

Return ONLY a JSON array, one object per cluster:
{"cluster": "<id>",
 "groups": [{"ids": ["NEWP-..."], "who": "<who this person is, in English>", "confidence": 0.0-1.0}],
 "needs_human": <true|false>,
 "reason": "<one short sentence in English>"}

Set needs_human true when: a mention name is a placeholder, the identification depends on outside
knowledge you are unsure of, the evidence conflicts, or any group's confidence is below 0.85.
Judge on the evidence given; do not invent facts."""

def run(model_name, payloads, tag, shuffle=False):
    model = genai.GenerativeModel(model_name, system_instruction=SYS)
    out, usage = [], [0,0]
    B = 25
    for i in range(0, len(payloads), B):
        batch = payloads[i:i+B]
        if shuffle:
            batch = [dict(p, mentions=random.sample(p['mentions'], len(p['mentions']))) for p in batch]
        for attempt in range(4):
            try:
                r = model.generate_content(json.dumps(batch, ensure_ascii=False),
                        generation_config={"temperature":0, "response_mime_type":"application/json"})
                got = json.loads(r.text)
                usage[0]+=r.usage_metadata.prompt_token_count; usage[1]+=r.usage_metadata.candidates_token_count
                out.extend(got); break
            except Exception as e:
                if attempt==3: print(f"  !! batch {i} failed: {str(e)[:100]}"); break
                time.sleep(3*(attempt+1))
        print(f"  {tag} {min(i+B,len(payloads))}/{len(payloads)}", flush=True)
    print(f"  {tag} tokens: in={usage[0]} out={usage[1]}")
    return out, usage

if __name__ == "__main__":
    src = sys.argv[1]; model = sys.argv[2]; tag = sys.argv[3]
    payloads = json.load(open(f"{T}/{src}"))
    res, usage = run(model, payloads, tag)
    json.dump({"model":model,"usage":{"in":usage[0],"out":usage[1]},"verdicts":res},
              open(f"{T}/verdicts_{tag}.json","w"), ensure_ascii=False, indent=1)
    print("wrote", f"{T}/verdicts_{tag}.json", "| clusters judged:", len(res))
