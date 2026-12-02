"""TZ_ARROWS_TF summary: per code and side, the BATCH_RULE status and test-era numbers on 1D (tz_arrows_v2/decisions.json), 1W and 1M,
plus the move-phase atlas pooled line per TF. Descriptive. usage: compare_tf.py → COMPARE.json + printed table"""
import os, json
H = os.path.dirname(os.path.abspath(__file__))
CODES = ["T1G", "T1", "T2G", "T2", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1G", "Z1", "Z2G", "Z2", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]
SRC = {"1d": f"{H}/../tz_arrows_v2/decisions.json", "1w": f"{H}/1w/decisions.json", "1m": f"{H}/1m/decisions.json"}
DEC = {tf: json.load(open(p)) if os.path.exists(p) else {} for tf, p in SRC.items()}
PH = {tf: json.load(open(f"{H}/{tf}/move_phase.json")) for tf in ("1w", "1m") if os.path.exists(f"{H}/{tf}/move_phase.json")}
PH1 = json.load(open(f"{H}/../tz_arrows_v2/move_phase_all.json"))
out = {}
def cell(d, s):
    v = d.get("sides", {}).get(s)
    if not v: return {"status": "—"}
    e1, e2 = v.get("E1") or {}, v.get("E2") or {}
    return {"status": v["status"], "tag": d.get("tag"), "E1": [e1.get("d_mean"), e1.get("d_median"), e1.get("liquid_d_mean"), e1.get("n")],
            "E2": [e2.get("d_mean"), e2.get("d_median"), e2.get("liquid_d_mean"), e2.get("n")], "years": f"{v['years_ok']}/{v['years_n']}"}
for cd in CODES:
    out[cd] = {tf: {s: cell(DEC[tf].get(cd, {}), s) for s in ("up", "dn")} for tf in SRC}
    out[cd]["phase"] = {"1d": PH1["codes"].get(cd, {}).get("all", {}).get("pooled")} | {tf: PH[tf]["codes"].get(cd, {}).get("all", {}).get("pooled") for tf in PH}
json.dump(out, open(f"{H}/COMPARE.json", "w"), indent=1)
ab = {"passed": "✅", "exploratory": "⚠️s", "weak": "⚠️w", "none": "·", "—": "—"}
def f(c):
    if c["status"] in ("—",) or c.get("E1") is None: return f"{ab[c['status']]:>3}"
    e1, e2 = c["E1"], c["E2"]
    fm = lambda v: "  n/a" if v is None else f"{v:+5.2f}"
    return f"{ab[c['status']]:>3} {fm(e1[0])}/{fm(e2[0])} {c['years']:>5}"
print(f"{'code':5} {'side':4} | {'1D  13-21 / 22-26  yrs':28} | {'1W':28} | {'1M':28}")
for cd in CODES:
    for s in ("up", "dn"):
        print(f"{cd:5} {'↑' if s == 'up' else '↓':4} | " + " | ".join(f"{f(out[cd][tf][s]):28}" for tf in ("1d", "1w", "1m")))
print("\nphase pooled (pre % · pos in range · median r · win %):")
for cd in CODES:
    p = out[cd]["phase"]
    print(f"{cd:5} " + " | ".join(f"{tf} " + (f"pre {p[tf]['pre' if tf != '1d' else 'pre20']:+6.2f} pos {p[tf]['pos' if tf != '1d' else 'pos60']:5.1f} r {p[tf]['r_med' if tf != '1d' else 'r20_med']:+5.2f} win {p[tf]['win']:4.1f}" if p.get(tf) else "—") for tf in ("1d", "1w", "1m")))
