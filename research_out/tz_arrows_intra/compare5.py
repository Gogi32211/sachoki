"""Six-TF picture (1M · 1W · 1D · 4H · 1H · 15m; 15m added 2026-12-03) of the T/Z arrows research: per code and side the BATCH_RULE status, how many codes'
sign selection beat chance, and the move-phase line (where the code sits; its next-move median vs that TF's own market, years beating).
Descriptive. usage: compare5.py → COMPARE6.json + printed tables"""
import os, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
CODES = ["T1G", "T1", "T2G", "T2", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1G", "Z1", "Z2G", "Z2", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]
TFS = ["1m", "1w", "1d", "4h", "1h", "15m"]
DDIR = {"1m": f"{RO}/tz_arrows_tf/1m", "1w": f"{RO}/tz_arrows_tf/1w", "1d": f"{RO}/tz_arrows_v2", "4h": f"{H}/4h", "1h": f"{H}/1h", "15m": f"{H}/15m"}
DEC = {tf: json.load(open(f"{DDIR[tf]}/decisions.json")) for tf in TFS}
def auto_ok(tf, cd):
    f = f"{DDIR[tf]}/RESULT_{cd}_auto.json"
    return os.path.exists(f) and json.load(open(f)).get("threshold") is not None
PH = {tf: json.load(open(f"{DDIR[tf]}/move_phase.json")) for tf in ("1m", "1w", "4h", "1h", "15m")}
P1 = json.load(open(f"{RO}/tz_arrows_v2/move_phase_all.json"))
out = {"beat_chance": {tf: sum(auto_ok(tf, c) for c in CODES) for tf in TFS},
       "status_counts": {tf: {s: sum(1 for v in DEC[tf].values() for x in v["sides"].values() if x["status"] == s) for s in ("passed", "exploratory", "weak")} for tf in TFS},
       "codes": {}}
ab = {"passed": "✅", "exploratory": "⚠s", "weak": "⚠w", "none": "·"}
print("sign selection beat chance:", out["beat_chance"]); print("statuses:", out["status_counts"])
print(f"\n{'code':5}" + "".join(f"{tf:>12}" for tf in TFS))
for cd in CODES:
    row = {}
    for tf in TFS:
        sd = DEC[tf].get(cd, {}).get("sides", {})
        row[tf] = {s: sd.get(s, {}).get("status", "none") for s in ("up", "dn")}
    out["codes"][cd] = {"status": row, "auto": {tf: auto_ok(tf, cd) for tf in TFS}}
    cell = lambda tf: ("*" if auto_ok(tf, cd) else " ") + f"↑{ab[row[tf]['up']]} ↓{ab[row[tf]['dn']]}"
    print(f"{cd:5}" + "".join(f"{cell(tf):>12}" for tf in TFS))
print("\nmove phase — median position in the range (pos) · next-move median minus the TF's market median · years beating:")
mk1 = P1["market"]["all"]["r20_med"]
for cd in CODES:
    ph = {}
    p = P1["codes"][cd]["all"]["pooled"]; ph["1d"] = {"pos": p["pos60"], "pre": p["pre20"], "r_ex": round(p["r20_med"] - mk1, 2), "beat": None}
    for tf in ("1m", "1w", "4h", "1h", "15m"):
        R = PH[tf]["codes"].get(cd)
        if not R: continue
        p = R["all"]["pooled"]; yb = R["years_beat"]
        ph[tf] = {"pos": p["pos"], "pre": p["pre"], "r_ex": round(p["r_med"] - PH[tf]["market"]["all"]["r_med"], 2), "beat": f"{sum(v > 0 for v in yb.values())}/{len(yb)}"}
    out["codes"][cd]["phase"] = ph
    print(f"{cd:5}" + " | ".join(f"{tf} pos {ph[tf]['pos']:4.0f} ex {ph[tf]['r_ex']:+.2f} {ph[tf]['beat'] or '':>5}" for tf in TFS if tf in ph))
json.dump(out, open(f"{H}/COMPARE6.json", "w"), indent=1, ensure_ascii=False)
