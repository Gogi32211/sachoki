"""Export approved per-code v2 arrow rules → backend/tz_arrows_v2_rules.json. usage: export_rules.py Z6:up [Z4:up,dn …] [Z5:up,dn:forced]
Each code reads research_out/tz_arrows_v2/RESULT_<code>_auto.json (families with members 'atom [win]'); 'up'/'dn' = which arrows show."""
import os, sys, json, re
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
out = {"version": "TZ_ARROWS_V2", "rule": "score = #up families present − #down families present (family present if any member atom is on t, or within t-5..t for [t-5..t] members); ↑ score ≥ +2, ↓ score ≤ −2", "codes": {}}
for arg in sys.argv[1:]:
    parts = arg.split(":"); code, show = parts[0], parts[1]; tag = parts[2] if len(parts) > 2 else "auto"   # Z5:up,dn:forced = exploratory
    R = json.load(open(f"{H}/RESULT_{code}_{tag}.json"))
    fams = []
    for f in R["families"]:
        mem = []
        for m in f["members"]:
            g = re.match(r"^(.*) \[(t|t-5\.\.t)\]$", m); mem.append([g.group(1), g.group(2)])
        fams.append({"sign": f["sign"], "lead": f["lead"], "members": mem})
    e = R["real"]["eras"]
    out["codes"][code] = {"threshold_t": R["threshold"], "show": show.split(","), "families": fams, "status": "exploratory (user-forced threshold)" if tag == "forced" else "passed",
                          "test": {k: {a: (e[k][a] and {kk: e[k][a][kk] for kk in ("d_mean", "d_median", "win", "win_none", "n")}) for a in ("up", "dn")} for k in ("1", "2")}}
json.dump(out, open(f"{ROOT}/backend/tz_arrows_v2_rules.json", "w"), indent=1, ensure_ascii=False)
print({c: (len(v["families"]), v["show"]) for c, v in out["codes"].items()})
