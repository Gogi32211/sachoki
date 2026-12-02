"""Export ALL decided arrows (decisions.json, BATCH_RULE.md) → backend/tz_arrows_v2_rules.json + frontend/src/data/tz_arrow_info.json.
Per code: show = sides with status passed | exploratory; status per side; families from RESULT_<code>_<tag>.json. Georgian tooltip text generated."""
import os, json, re
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
D = json.load(open(f"{H}/decisions.json"))
ORDER = ["Z6", "Z2G", "Z9"]                       # sealed first (frozen families unchanged)
rules = {"version": "TZ_ARROWS_V2", "rule": "score = #up families present − #down families present (family present if any member atom is on t, or within t-5..t for [t-5..t] members); ↑ score ≥ +2, ↓ score ≤ −2; status per side: passed (sealed forward) | exploratory (⚠️, BATCH_RULE.md)", "codes": {}}
info = {}
def short(lead):
    x = re.sub(r" \[(t|t-5\.\.t)\]$", "", lead); x = re.sub(r"^T\|[^|]+\|", "", x); x = re.sub(r"^(EDGE|v4|TOP·58|combo_sig|sig)[:_]", "", x)
    return x[:28]
f2 = lambda v: "—" if v is None else f"{v:+.2f}"
for code in sorted(D, key=lambda c: (c not in ORDER, ORDER.index(c) if c in ORDER else 0, c)):
    d = D[code]; show = [s for s in ("up", "dn") if d["sides"].get(s, {}).get("status") in ("passed", "exploratory", "weak")]
    if not show: continue
    R = json.load(open(f"{H}/RESULT_{code}_{d['tag']}.json"))
    fams = []
    for f in R["families"]:
        fams.append({"sign": f["sign"], "lead": f["lead"], "members": [list(re.match(r"^(.*) \[(t|t-5\.\.t)\]$", m).groups()) for m in f["members"]]})
    e = R["real"]["eras"]
    rules["codes"][code] = {"threshold_t": R["threshold"], "show": show, "families": fams,
                            "status": {s: d["sides"][s]["status"] for s in show},
                            "test": {k: {a: (e[k][a] and {kk: e[k][a][kk] for kk in ("d_mean", "d_median", "win", "win_none", "n")}) for a in ("up", "dn")} for k in ("1", "2")}}
    info[code] = {}
    for s in show:
        x = d["sides"][s]; sg = 1 if s == "up" else -1; ar = "↑" if s == "up" else "↓"; E1, E2 = x["E1"], x["E2"]
        leads = list(dict.fromkeys(short(f["lead"]) for f in R["families"] if f["sign"] == sg))[:6]
        expl = x["status"] in ("exploratory", "weak"); lbl = "საცდელი" if x["status"] == "exploratory" else "სუსტი"
        fail = [f"შერჩევა ვერ გაიარა — 2004-12-ზე {R['selected_atoms']} ნიშანი vs {R['selected_atoms_shuffled']} შემთხვევით"] if d["tag"] == "forced" else []
        for nm, E in (("2013-21", E1), ("2022-26", E2)):
            if E is None or E["n"] < 300: fail.append(f"{nm} ცოტაა"); continue
            if sg * E["d_mean"] <= 0: fail.append(f"{nm} საპირისპიროა"); continue
            if sg * E["d_mean"] < 0.19 or sg * E["d_median"] <= 0: fail.append(f"{nm} სუსტია")
            if E["liquid_d_mean"] is None or sg * E["liquid_d_mean"] <= 0: fail.append(f"{nm} ლიკვიდურ 500-ზე არ მუშაობს")
        if x["years_ok"] < 9: fail.append(f"14-დან მხოლოდ {x['years_ok']} წელი")
        why = "; ".join(fail) or "წესი ვერ გაიარა"
        t = (("⚠️ " if expl else "") + f"{code} {ar} — " + (lbl + " (" + why + "). " if expl else "") +
             f"ამ ბარზე {'კარგი' if sg > 0 else 'ცუდი'} ნიშნების ოჯახები {'ცუდზე' if sg > 0 else 'კარგზე'} მინიმუმ 2-ით მეტია ({len(fams)} ოჯახიდან: {', '.join(leads)} …); {code}-ის ~{round(x['share_E2'] * 100)} %. " +
             f"ნიშნები არჩეულია მხოლოდ 2004-12-ზე; 20 დღეში ისრის გარეშე {code}-თან (იგივე ATR და ფასის ზოლი): " +
             (f"{f2(E1['d_mean'])} (მედიანა {f2(E1['d_median'])}) 2013-21 · " if E1 else "2013-21 — ცოტაა · ") +
             (f"{f2(E2['d_mean'])} ({f2(E2['d_median'])}) 2022-26" if E2 else "2022-26 — ცოტაა") +
             (f"; ლიკვიდურ 500-ზე {f2(E1['liquid_d_mean']) if E1 else '—'} / {f2(E2['liquid_d_mean']) if E2 else '—'}" ) +
             f"; {x['years_n']}-დან {x['years_ok']} წელი {'დადებითი' if sg > 0 else 'უარყოფითი'}. " +
             ("ჩარტზე სანახავად — არა სიგნალად." if expl else "აღწერითია — forward-ტესტი დალუქულია (ვერდიქტი 2029-12-31)."))
        info[code][s] = t
json.dump(rules, open(f"{ROOT}/backend/tz_arrows_v2_rules.json", "w"), indent=1, ensure_ascii=False)
os.makedirs(f"{ROOT}/frontend/src/data", exist_ok=True)
json.dump(info, open(f"{ROOT}/frontend/src/data/tz_arrow_info.json", "w"), indent=1, ensure_ascii=False)
print({c: v["status"] for c, v in rules["codes"].items()})
