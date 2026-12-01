"""TZ_SCORE_V1 — chip score for one TZ code (user 2026-12-02 "ki gaakete es Z10 qula"). Honest design: chips are selected on
2004-12 ONLY (from <CODE>_DISCRIMINATORS_V1 RESULT.json, era 0), the score is then read on 2013-21 and 2022-26 (not used to select).
Selection: window t or t-5..t, share of the code's events 0.5-50 % in 2004-12, n ≥ 300 in 2004-12, |Δ 2004-12| ≥ 0.25 → +1 / −1;
aliases (identical Δ triple) counted once. score = Σ signs on the bar. Outcome h20 market-excess (entry open t+1), full + liquid-500.
usage: run.py Z10|Z6"""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
CODE = sys.argv[1]; THR = float(sys.argv[2]) if len(sys.argv) > 2 else 0.25; NMIN = int(sys.argv[3]) if len(sys.argv) > 3 else 300; ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
R = json.load(open(f"{ROOT}/research_out/{CODE.lower()}_discriminators_v1/RESULT.json"))[CODE]
tot0 = R["base"]["0"][0] if "0" in R["base"] else R["base"][0][0]
sel, seen = [], set()
for r in sorted(R["atoms"], key=lambda r: -abs(r["d0"])):
    sh0 = r["n0"] / tot0
    if not (0.005 <= sh0 <= 0.5) or r["n0"] < NMIN or abs(r["d0"]) < THR: continue
    k = (round(r["d0"], 3), round(r["d1"], 3), round(r["d2"], 3))
    if k in seen: continue
    seen.add(k); sel.append((r["atom"], r["win"], 1 if r["d0"] > 0 else -1))
print(CODE, "chips selected on 2004-12:", len(sel), "(+", sum(s[2] > 0 for s in sel), "/ −", sum(s[2] < 0 for s in sel), ")", flush=True)
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "close", "avg_vol_20d"])
key = pd.DataFrame({"sym": Bx.sym.astype(str).to_numpy(), "d": Bx.d.astype(str).str[:10].to_numpy(), "i": np.arange(N)})
o, c, av = (Bx[k].to_numpy(float) for k in ("open", "close", "avg_vol_20d")); del Bx
zz = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
zz = zz[zz.tz.astype(str) == CODE]; zz["sym"] = zz.sym.astype(str); zz["d"] = zz.d.astype(str).str[:10]
EV = np.zeros(N, bool); EV[key.merge(zz[["sym", "d"]], on=["sym", "d"]).i.to_numpy()] = True; del key, zz
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); UL = U & (rk <= 500)
ev = np.flatnonzero(EV & U); score = np.zeros(len(ev), int); buf = np.zeros(N, bool)
for nm, win, sg in sel:
    if nm.startswith(("P:", "C:")):
        a, v = nm.split("="); has = np.asarray(st.dense_arr(a))[ev] == int(v)
    else:
        rows = st.atom_rows(nm); buf[rows] = True; has = buf[ev].copy()
        if win != "t":
            for k in range(1, 6):
                i2 = ev - k; ok = i2 >= 0; i3 = np.where(ok, i2, 0); has |= ok & buf[i3] & (tid[i3] == tid[ev])
        buf[rows] = False
    score += sg * has.astype(int)
ERA = np.where(yr[ev] <= 2012, "2004-12 (selection)", np.where(yr[ev] <= 2021, "2013-21 (test)", "2022-26 (test)"))
bk = np.clip(score, -3, 3)
res = {"code": CODE, "chips": sel, "tables": {}}
for un, UU in (("all", U), ("liquid500", UL)):
    m = UU[ev]; T = {}
    print(f"\n######## {CODE} score · {un}  (h20 vs mkt · win% · n)")
    for b in range(-3, 4):
        row = {}
        for e in ("2004-12 (selection)", "2013-21 (test)", "2022-26 (test)"):
            k = m & (bk == b) & (ERA == e); x = EX[ev][k]; r = r20[ev][k]
            row[e] = None if k.sum() < 30 else {"n": int(k.sum()), "vsM": round(float(x.mean()), 2), "win": round(float((r > 0).mean() * 100), 1), "med": round(float(np.median(r)), 2)}
        T[str(b)] = row
        lab = ("≤−3" if b == -3 else "≥+3" if b == 3 else f"{b:+d}")
        print(f"  score {lab:>4}  " + " | ".join(f"{row[e]['vsM']:+.2f} {row[e]['win']:.0f}% n{row[e]['n']}" if row[e] else "    n<30    " for e in row))
    res["tables"][un] = T
json.dump(res, open(f"{H}/RESULT_{CODE}_thr{THR}.json", "w"), indent=1, ensure_ascii=False); print("wrote")
