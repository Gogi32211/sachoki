"""Export the decided 4H / 1H arrows (decisions.json per TF, BATCH_RULE.md) → backend/tz_arrows_intra_rules.json and add '4h' / '1h' tooltip
texts to frontend/src/data/tz_arrow_tf_info.json. User 2026-12-02 'ki, samive gaakete' (show 4H / 1H arrows). Display only (1H Z6 ↑ passed → forward Z6_1H_FWD_V1)."""
import os, json, re
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
TFN = {"4h": ("4H", "20 4H-ბარში (≈ 10 დღე)"), "1h": ("1H", "20 1H-ბარში (≈ 3 დღე)")}
rules = {"version": "TZ_ARROWS_INTRA", "rule": "regular-session bars 09:30-16:00 ET (4H ×2, 1H ×7), codes = signal_engine on the carried-factor series; family present if any member atom is on the PREVIOUS lake day [t] or its previous 6 days [t-5..t] (P: dense = previous day; C:bin = the bar of the day); ↑ score ≥ +2, ↓ ≤ −2. Status per side passed | exploratory | weak (BATCH_RULE.md) — display only.", "tf": {}}
INFO = f"{ROOT}/frontend/src/data/tz_arrow_tf_info.json"; info = json.load(open(INFO))
def short(lead):
    x = re.sub(r" \[(t|t-5\.\.t)\]$", "", lead); x = re.sub(r"^T\|[^|]+\|", "", x); x = re.sub(r"^(EDGE|v4|TOP·58|combo_sig|sig)[:_]", "", x)
    return x[:28]
f2 = lambda v: "—" if v is None else f"{v:+.2f}"
for tf in ("4h", "1h"):
    D = json.load(open(f"{H}/{tf}/decisions.json")); rules["tf"][tf] = {}; info[tf] = {}; nm_tf, hor_t = TFN[tf]
    for code in sorted(D):
        d = D[code]; show = [s for s in ("up", "dn") if d["sides"].get(s, {}).get("status") in ("passed", "exploratory", "weak")]
        if not show: continue
        R = json.load(open(f"{H}/{tf}/RESULT_{code}_{d['tag']}.json"))
        fams = [{"sign": f["sign"], "lead": f["lead"], "members": [list(re.match(r"^(.*) \[(t|t-5\.\.t)\]$", m).groups()) for m in f["members"]]} for f in R["families"]]
        rules["tf"][tf][code] = {"threshold_t": R["threshold"], "tag": d["tag"], "show": show, "families": fams, "status": {s: d["sides"][s]["status"] for s in show}}
        info[tf][code] = {}
        for s in show:
            x = d["sides"][s]; sg = 1 if s == "up" else -1; ar = "↑" if s == "up" else "↓"; E1, E2 = x["E1"], x["E2"]
            leads = list(dict.fromkeys(short(f["lead"]) for f in R["families"] if f["sign"] == sg))[:6]
            st = x["status"]; lbl = {"passed": "გავიდა", "exploratory": "საცდელი", "weak": "სუსტი"}[st]
            fail = [] if st == "passed" else ([f"შერჩევა ვერ გაიარა — 2004-12-ზე {R['selected_atoms']} ნიშანი vs {R['selected_atoms_shuffled']} შემთხვევით"] if d["tag"] == "forced" else [])
            if st != "passed":
                for nm, E in (("2013-21", E1), ("2022-26", E2)):
                    if E is None or E["n"] < 300: fail.append(f"{nm} ცოტაა"); continue
                    if sg * E["d_mean"] <= 0: fail.append(f"{nm} საპირისპიროა"); continue
                    if sg * E["d_mean"] < 0.19 or sg * E["d_median"] <= 0: fail.append(f"{nm} სუსტია")
                if x["years_ok"] < 9: fail.append(f"14-დან მხოლოდ {x['years_ok']} წელი")
            head = ("" if st == "passed" else "⚠️ ") + f"{nm_tf} {code} {ar} — {lbl}" + (f" ({'; '.join(fail) or 'წესი ვერ გაიარა'})" if fail or st != "passed" else "") + ". "
            t = (head + f"ბარი 09:30-16:00 სესიიდან; წინა დღის დღიურ ნიშნებში {'კარგი' if sg > 0 else 'ცუდი'} ოჯახები {'ცუდზე' if sg > 0 else 'კარგზე'} მინიმუმ 2-ით მეტია ({len(fams)} ოჯახიდან: {', '.join(leads)} …). "
                 f"ნიშნები არჩეულია მხოლოდ 2004-12-ზე, წინა დღის ლიკვიდურ 500-ზე; {hor_t} ისრის გარეშე {nm_tf} {code}-თან (იგივე ATR და ფასის ზოლი): "
                 + (f"{f2(E1['d_mean'])} (მედიანა {f2(E1['d_median'])}, n {E1['n']}) 2013-21 · " if E1 else "2013-21 — ცოტაა · ")
                 + (f"{f2(E2['d_mean'])} ({f2(E2['d_median'])}, n {E2['n']}) 2022-26" if E2 else "2022-26 — ცოტაა")
                 + f"; {x['years_n']}-დან {x['years_ok']} წელი {'დადებითი' if sg > 0 else 'უარყოფითი'}. "
                 + ("forward-ტესტი დალუქულია (Z6_1H_FWD_V1, პასუხი 2029-12-31)." if st == "passed" else "ჩარტზე სანახავად — არა სიგნალად."))
            info[tf][code][s] = t
json.dump(rules, open(f"{ROOT}/backend/tz_arrows_intra_rules.json", "w"), indent=1, ensure_ascii=False)
json.dump(info, open(INFO, "w"), indent=1, ensure_ascii=False)
print({tf: {c: v["status"] for c, v in rules["tf"][tf].items()} for tf in rules["tf"]})
