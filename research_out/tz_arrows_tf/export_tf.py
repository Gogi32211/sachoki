"""Export ALL decided 1W / 1M arrows (decisions.json per TF, BATCH_RULE.md) → backend/tz_arrows_tf_rules.json + frontend/src/data/tz_arrow_tf_info.json.
User 2026-12-02: '9-ive gamoachine … calke xazi … W da M isrebi … Sesabamis kvirisas'. Display only (none passed). Georgian tooltip text generated."""
import os, json, re
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
TFN = {"1w": ("კვირის", 20, "20 დღეში (≈ 4 კვირა)"), "1m": ("თვის", 63, "63 დღეში (≈ 3 თვე)")}
SEL = {"1w": "1W-ზე ნიშნების შერჩევამ შემთხვევითს მხოლოდ 25-დან 3 კოდზე აჯობა", "1m": "1M-ზე ნიშნების შერჩევამ შემთხვევითს არცერთ კოდზე არ აჯობა"}
rules = {"version": "TZ_ARROWS_TF", "rule": "DISPLAY 2026-12-02 (user): one family is enough — ↑ / ↓ at score ±1, ↑↑ / ↓↓ at ±2 (the research rule). weekly (Mon-Fri) / monthly bars from the lake's daily bars, complete periods only, codes = signal_engine; stamped on the period's last trading day. score = #up families − #down families present (member atom on the period's last day [t] or its last 6 days [t-5..t]); ↑ score ≥ +2, ↓ ≤ −2. Status per side exploratory | weak (BATCH_RULE.md) — display only.", "tf": {}}
INFO = f"{ROOT}/frontend/src/data/tz_arrow_tf_info.json"
info = json.load(open(INFO)) if os.path.exists(INFO) else {}   # keep 4h / 1h (export_intra.py)
info["levels"] = info.get("levels", {})
def short(lead):
    x = re.sub(r" \[(t|t-5\.\.t)\]$", "", lead); x = re.sub(r"^T\|[^|]+\|", "", x); x = re.sub(r"^(EDGE|v4|TOP·58|combo_sig|sig)[:_]", "", x)
    return x[:28]
f2 = lambda v: "—" if v is None else f"{v:+.2f}"
for tf in ("1w", "1m"):
    D = json.load(open(f"{H}/{tf}/decisions.json")); rules["tf"][tf] = {}; info[tf] = {}
    info["levels"][tf] = {}
    nm_tf, hor, hor_t = TFN[tf]
    for code in sorted(D):
        d = D[code]; show = [s for s in ("up", "dn") if d["sides"].get(s, {}).get("status") in ("passed", "exploratory", "weak")]
        if not show: continue
        R = json.load(open(f"{H}/{tf}/RESULT_{code}_{d['tag']}.json"))
        fams = [{"sign": f["sign"], "lead": f["lead"], "members": [list(re.match(r"^(.*) \[(t|t-5\.\.t)\]$", m).groups()) for m in f["members"]]} for f in R["families"]]
        e = R["real"]["eras"]
        rules["tf"][tf][code] = {"threshold_t": R["threshold"], "tag": d["tag"], "show": show, "families": fams, "status": {s: d["sides"][s]["status"] for s in show},
                                 "test": {k: {a: (e[k][a] and {kk: e[k][a][kk] for kk in ("d_mean", "d_median", "win", "win_none", "n")}) for a in ("up", "dn")} for k in ("1", "2")}}
        info[tf][code] = {}
        lv = R["real"]["score_levels"]; info["levels"][tf][code] = {sd: {str(L): [lv[e].get(str(sg_ * L), [None, None])[1] for e in ("1", "2")] for L in (1, 2)} for sd, sg_ in (("up", 1), ("dn", -1)) if sd in show}
        for s in show:
            x = d["sides"][s]; sg = 1 if s == "up" else -1; ar = "↑" if s == "up" else "↓"; E1, E2 = x["E1"], x["E2"]
            leads = list(dict.fromkeys(short(f["lead"]) for f in R["families"] if f["sign"] == sg))[:6]
            lbl = {"exploratory": "საცდელი", "weak": "სუსტი"}.get(x["status"], x["status"])
            fail = [f"შერჩევა ვერ გაიარა — 2004-12-ზე {R['selected_atoms']} ნიშანი vs {R['selected_atoms_shuffled']} შემთხვევით"] if d["tag"] == "forced" else []
            for nm, E in (("2013-21", E1), ("2022-26", E2)):
                if E is None or E["n"] < 300: fail.append(f"{nm} ცოტაა"); continue
                if sg * E["d_mean"] <= 0: fail.append(f"{nm} საპირისპიროა"); continue
                if sg * E["d_mean"] < 0.19 or sg * E["d_median"] <= 0: fail.append(f"{nm} სუსტია")
                if E["liquid_d_mean"] is None or sg * E["liquid_d_mean"] <= 0: fail.append(f"{nm} ლიკვიდურ 500-ზე არ მუშაობს")
            if E1 and E2 and sg * E1["d_mean"] * sg * E2["d_mean"] < 0: fail.append("ეპოქებს შორის ნიშანს იცვლის")
            why = "; ".join(fail) or "წესი ვერ გაიარა"
            t = (f"⚠️ {nm_tf} {code} {ar} ({tf.upper()}) — {lbl} ({why}). " +
                 f"ამ {nm_tf} ბარზე {'კარგი' if sg > 0 else 'ცუდი'} ნიშნების ოჯახები {'ცუდზე' if sg > 0 else 'კარგზე'} მინიმუმ 2-ით მეტია ({len(fams)} ოჯახიდან: {', '.join(leads)} …). " +
                 f"ნიშნები არჩეულია მხოლოდ 2004-12-ზე; {hor_t} ისრის გარეშე {nm_tf} {code}-თან (იგივე ATR და ფასის ზოლი): " +
                 (f"{f2(E1['d_mean'])} (მედიანა {f2(E1['d_median'])}, n {E1['n']}) 2013-21 · " if E1 else "2013-21 — ცოტაა · ") +
                 (f"{f2(E2['d_mean'])} ({f2(E2['d_median'])}, n {E2['n']}) 2022-26" if E2 else "2022-26 — ცოტაა") +
                 f"; ლიკვიდურ 500-ზე {f2(E1['liquid_d_mean']) if E1 else '—'} / {f2(E2['liquid_d_mean']) if E2 else '—'}; {x['years_n']}-დან {x['years_ok']} წელი {'დადებითი' if sg > 0 else 'უარყოფითი'}. " +
                 f"{SEL[tf]} (1D-ზე 16/25). ჩარტზე სანახავად — არა სიგნალად.")
            info[tf][code][s] = t
json.dump(rules, open(f"{ROOT}/backend/tz_arrows_tf_rules.json", "w"), indent=1, ensure_ascii=False)
json.dump(info, open(INFO, "w"), indent=1, ensure_ascii=False)
print({tf: {c: v["status"] for c, v in rules["tf"][tf].items()} for tf in rules["tf"]})
