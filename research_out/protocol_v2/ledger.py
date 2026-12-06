"""Global ledger of every sealed experiment under research_out/ (Protocol v2, point 5): name, seal date, seal hash, number of
hypotheses k, and the official verdicts recorded for it. Regenerate any time: backend/.venv/bin/python research_out/protocol_v2/ledger.py

Which verdicts count (fixed 2026-12-06: until then every scalar "verdict" anywhere in RESULT*.json counted, so descriptive
per-window labels, v3 re-labels, data-contract PASSes and old result copies inflated PASS/WEAK):
  1. A top-level "final" block in RESULT.json — {"H1": {"verdict": "NULL"}, "H2": "WEAK", ...} — is the study's official
     verdict and the only thing read. Every new study writes one (sealed-study skill, references/study_layout.md).
  2. Else protocol_v2/ledger_official.json — official per-test verdicts of older studies, copied by hand from each study's
     RESULT.md headline where the JSON walk below disagreed with it (the "source" field quotes the headline).
  3. Else a walk of the RESULT JSON: a scalar "verdict", a pre-v2 {"PASS": true/false} (bare or under "verdict"), or a
     "tests" map of strings. A node with its own "verdict" is ONE
     test — its sub-nodes (windows, v3 re-labels, MINE+VERIFY, pooled …) are details and are not read. Sub-trees that
     never decide (descriptive, post-hoc, contract, first_test, windows, years, bands, tables …) are skipped. The root
     "verdict" counts only when nothing else is found.
  Only RESULT.json is read when it exists (RESULT_pre_*, RESULT_by_year, RESULT_run1_* … are old copies or add-ons).
`python ledger.py --audit` prints, per study, the verdicts the walk would give next to the ones the ledger uses."""
import os, re, sys, json, glob, hashlib
RO = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); rows = []
POSITIVE = ("PASS", "SUPPORTED", "FORWARD_CANDIDATE", "SEQ_CANDIDATE", "EDGE_SEQ", "AUTO_CANDIDATE")
SKIP = {"years", "yearly", "by_year", "table", "tables", "per_setup", "bands", "eras", "windows", "descriptive", "descriptives",
        "desc", "post_hoc", "posthoc", "post-hoc", "contract", "data_contract", "first_test", "diagnostic", "diagnostics",
        "placebo", "sensitivity"}
WINDOW = re.compile(r"^(MINE|VERIFY|HOLDOUT|MINE\+VERIFY|DESC(_.*)?|HOLDOUT_.*|v[23]_.*|verdict_.+)$", re.I)
OFFICIAL = json.load(open(f"{RO}/protocol_v2/ledger_official.json")) if os.path.exists(f"{RO}/protocol_v2/ledger_official.json") else {}


def find_k(sp):
    for path in (("tests", "k"), ("gates", "k"), ("k",), ("conditioners", "count")):
        x = sp
        try:
            for p in path: x = x[p]
            return int(x)
        except Exception:
            continue
    t = sp.get("tests"); return len([k for k in t if k != "k"]) if isinstance(t, dict) else None


def is_pos(v): return str(v).upper().startswith(POSITIVE)
def is_weak(v): return str(v).upper().startswith("WEAK")


def final_block(d):
    f = d.get("final") if isinstance(d, dict) else None
    if not isinstance(f, dict): return None
    out = {}
    for t, v in f.items():
        if isinstance(v, dict) and not isinstance(v.get("verdict"), (dict, list)) and "verdict" in v: out[t] = v["verdict"]
        elif isinstance(v, str) and t not in ("note", "notes", "comment"): out[t] = v
    return out or None


def walk_verdicts(d):
    out = {}
    def walk(x, pre):
        if not isinstance(x, dict): return
        for k, v in x.items():
            if str(k).lower() in SKIP or WINDOW.match(str(k)): continue
            if k == "tests" and isinstance(v, dict) and v and all(isinstance(z, str) for z in v.values()):
                out.update({f"{pre}{a}": b for a, b in v.items() if a not in ("k", "alpha")}); continue
            if k == "tests" and not isinstance(v, (dict, list)): out[f"{pre}tests"] = v; continue
            if isinstance(v, dict):
                vv = v.get("verdict")
                if "verdict" in v and not isinstance(vv, (dict, list)): out[f"{pre}{k}"] = vv                       # one test
                elif isinstance(vv, dict) and isinstance(vv.get("PASS"), bool): out[f"{pre}{k}"] = "PASS" if vv["PASS"] else "NULL"
                elif isinstance(v.get("PASS"), bool): out[f"{pre}{k}"] = "PASS" if v["PASS"] else "NULL"         # pre-v2 studies
                else: walk(v, f"{pre}{k}.")
    walk(d, "")
    if not out and isinstance(d, dict) and "verdict" in d and not isinstance(d["verdict"], (dict, list)): out["verdict"] = d["verdict"]
    return out


def result_files(sd):
    return [f"{sd}/RESULT.json"] if os.path.exists(f"{sd}/RESULT.json") else sorted(glob.glob(f"{sd}/RESULT_*.json"))


def study_verdicts(sd):
    """(verdicts, source) for one study directory."""
    docs = []
    for rp in result_files(sd):
        try: docs.append(json.load(open(rp)))
        except Exception: pass
    for doc in docs:
        f = final_block(doc)
        if f: return f, "final"
    o = OFFICIAL.get(os.path.basename(sd))
    if o: return dict(o["verdicts"]), "official"
    V = {}
    for doc in docs: V.update(walk_verdicts(doc))
    return V, "walk" if V else "none"


AUDIT = "--audit" in sys.argv
for sp in sorted(glob.glob(f"{RO}/*/spec.json")):
    sd = os.path.dirname(sp); d = os.path.basename(sd)
    if d.endswith("__v3"):                                               # v3 re-run sandboxes are copies, not experiments
        continue
    try:
        S = json.load(open(sp))
    except Exception:
        continue
    seal = hashlib.sha256(open(sp, "rb").read()).hexdigest()[:16]
    V, src = study_verdicts(sd)
    rows.append({"dir": d, "name": S.get("name", d), "sealed": S.get("sealed", ""), "seal": seal, "k": find_k(S), "n_verdicts": len(V),
                 "pass": sum(1 for v in V.values() if is_pos(v)), "weak": sum(1 for v in V.values() if is_weak(v)), "source": src, "verdicts": V})
    if AUDIT:
        W = {}
        for rp in result_files(sd):
            try: W.update(walk_verdicts(json.load(open(rp))))
            except Exception: pass
        print(f"{d}\t{src}\tP{rows[-1]['pass']} W{rows[-1]['weak']}\twalk P{sum(map(is_pos, W.values()))} W{sum(map(is_weak, W.values()))}")
if AUDIT:
    sys.exit(0)
json.dump(rows, open(f"{RO}/protocol_v2/ledger.json", "w"), indent=1, default=str)
tot_k = sum(r["k"] or 0 for r in rows)
with open(f"{RO}/LEDGER.md", "w") as f:
    f.write(f"# Research ledger — {len(rows)} sealed experiments, Σk = {tot_k} pre-registered hypotheses\n\n"
            "Generated by research_out/protocol_v2/ledger.py from every research_out/*/spec.json and its official verdicts: the "
            "RESULT.json `final` block, else protocol_v2/ledger_official.json (older studies, copied from the RESULT.md headline), "
            "else a walk of RESULT.json that skips descriptive, window and post-hoc labels. "
            "Every new sealed study adds to this family; a PASS is read against the whole ledger, not only its own k.\n\n"
            "| sealed | experiment | seal | k | verdicts | PASS/SUPPORTED | WEAK |\n|---|---|---|---|---|---|---|\n")
    for r in sorted(rows, key=lambda r: (r["sealed"], r["name"])):
        f.write(f"| {r['sealed']} | {r['name']} | `{r['seal']}` | {r['k'] if r['k'] is not None else '?'} | {r['n_verdicts']} | {r['pass']} | {r['weak']} |\n")
print(len(rows), "experiments; Σk", tot_k, "; with any PASS", sum(1 for r in rows if r["pass"]), "; total PASS verdicts", sum(r["pass"] for r in rows),
      "; total WEAK", sum(r["weak"] for r in rows), "; sources", {s: sum(1 for r in rows if r["source"] == s) for s in ("final", "official", "walk", "none")})
