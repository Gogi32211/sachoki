"""TZ_ARROWS_V2 per-code forward read (generic, arms from spec.json). usage: backend/.venv/bin/python research_out/<dir>/test.py <seal16> [--dry <from> <to>] [--interim]"""
import os, sys, json, hashlib, datetime
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 2 / SP["tests"]["k"]
sys.path[:0] = [H, f"{ROOT}/backend", f"{RO}/protocol_v2"]
import arrows_frozen as arrows
from analytics import paths
from analytics.engine import Store
from book2 import block_bound, day_bound
DRY = "--dry" in sys.argv; INTERIM = "--interim" in sys.argv
if INTERIM:
    LO, HI = SP["windows"]["FORWARD"][0], "2099-12-31"
    if datetime.date.today().isoformat() < "2027-12-31": sys.exit("REFUSED: interim read date is 2027-12-31")
elif DRY:
    i = sys.argv.index("--dry"); LO, HI = sys.argv[i + 1], sys.argv[i + 2]
else:
    LO, HI = SP["windows"]["FORWARD"][0], "2099-12-31"
    rd = "2029-12-31"
    if datetime.date.today().isoformat() < rd:
        sys.exit(f"REFUSED: read date is {rd}")
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days)
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "close", "avg_vol_20d"]); o, c, av = (Bx[k].to_numpy(float) for k in ("open", "close", "avg_vol_20d")); del Bx
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); UL = U & (rk <= 500)
A = arrows.compute(st, paths, since=LO)
A = A[(A.d >= LO) & (A.d <= HI)]
r = A.row.to_numpy(); arw = A.arrow.to_numpy(); dd = A.d.to_numpy(); code = A.code.to_numpy(); score = A.score.to_numpy()
atrq = np.asarray(st.dense_arr("C:atrq")).astype(int); band = np.asarray(st.dense_arr("C:band")).astype(int)
def arm(label, side, Uv):
    ok = Uv[r]; ctl = ok & (arw == ""); a = np.flatnonzero(ok & (arw == label))
    cm = pd.Series(EX[r[ctl]]).groupby(dd[ctl]).mean()
    mu = cm.reindex(dd[a]).to_numpy(); k = np.isfinite(mu); a = a[k]; x = EX[r[a]] - mu[k]
    out = {"events": int(len(a)), "days": int(len(np.unique(dd[a]))), "tickers": int(len(np.unique(tid[r[a]]))),
           "share": round(float((ok & (arw == label)).sum() / max(ok.sum(), 1)), 3)}
    if len(a) < 30: return out | {"verdict": "UNDERPOWERED (n<30)"}
    rr = r20[r[a]]; dl = float(x.mean()); bb = block_bound(x, dd[a], ALPHA, side=side); db = day_bound(x, dd[a], ALPHA, side=side)
    if out["days"] < 300 or out["tickers"] < 100: v = "UNDERPOWERED"
    elif INTERIM or DRY: v = "DESCRIPTIVE (" + ("interim" if INTERIM else "dry") + ")"
    elif side * dl >= 0.19 and side * bb > 0: v = "CONFIRMED"
    elif side * dl >= 0.095 and side * db > 0: v = "WEAK"
    else: v = "NULL"
    per_code = pd.Series(x).groupby(code[a]).mean().round(2).to_dict()
    mon = pd.Series(x).groupby(pd.Series(dd[a]).str[:7].to_numpy()).mean().round(2).to_dict()
    ca = pd.Series(EX[r[ctl]]).groupby([atrq[r[ctl]] * 10 + band[r[ctl]]]).mean()
    mm = ca.reindex(atrq[r[a]] * 10 + band[r[a]]).to_numpy(); km = np.isfinite(mm)
    dose = {int(s_): round(float(np.nanmean(EX[r[ok & (np.clip(score, -3, 4) == s_)]])), 3) for s_ in range(-3, 5) if (ok & (np.clip(score, -3, 4) == s_)).sum() >= 30}
    return out | {"delta": round(dl, 3), "matched_delta": round(float((EX[r[a]][km] - mm[km]).mean()), 3), "score_dose_EX": dose, "block_bound": round(bb, 3), "day_bound": round(db, 3), "median_resid": round(float(np.median(x)), 3),
                  "raw": {"win%": round(float((rr > 0).mean() * 100), 1), "mean": round(float(rr.mean()), 2), "median": round(float(np.median(rr)), 2)},
                  "per_code": per_code, "monthly": mon, "verdict": v}
res = {"name": SP["name"], "seal": SEAL, "mode": "DRY" if DRY else ("INTERIM" if INTERIM else "READ"), "window": [LO, HI], "run": datetime.datetime.now().isoformat(timespec="seconds")}
for hname, label, side in SP["arms"]:
    res[hname] = {"full": arm(label, side, U), "liquid500_descriptive": arm(label, side, UL)}
    f = res[hname]["full"]; l = res[hname]["liquid500_descriptive"]
    print(hname, {k: f.get(k) for k in ("events", "days", "tickers", "share", "delta", "block_bound", "day_bound", "verdict")}, "| liquid Δ", l.get("delta"))
fn = f"DRY_{LO}_{HI}.json" if DRY else (f"INTERIM_{datetime.date.today().isoformat()}.json" if INTERIM else f"READ_{datetime.date.today().isoformat()}.json")
json.dump(res, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False); print("wrote", fn)
