"""ARROW_ABC_FWD_V1 forward read. usage: backend/.venv/bin/python research_out/arrow_abc_fwd_v1/test.py <seal16> [--dry <from> <to>] [--interim]"""
import os, sys, json, hashlib, datetime
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 2 / SP["tests"]["k"]
FP = hashlib.sha256(open(f"{RO}/row_score3/frozen_points.json", "rb").read()).hexdigest()[:16]
assert FP == SP["data"]["abc_points_sha16"], f"ABC points changed: {FP}"
sys.path[:0] = [H, f"{ROOT}/backend", f"{RO}/protocol_v2"]
import arrows_frozen as arrows
from analytics import paths
from analytics.engine import Store
from book2 import block_bound, day_bound
DRY = "--dry" in sys.argv; INTERIM = "--interim" in sys.argv
if DRY:
    i = sys.argv.index("--dry"); LO, HI = sys.argv[i + 1], sys.argv[i + 2]
else:
    LO, HI = SP["windows"]["FORWARD"][0], "2099-12-31"
    rd = "2027-07-01" if INTERIM else "2027-12-31"
    if datetime.date.today().isoformat() < rd:
        sys.exit(f"REFUSED: {'interim ' if INTERIM else ''}read date is {rd}")
st = Store.get(); tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "close"])
tick = Bx.sym.astype(str).str.split("~").str[0].to_numpy(); dd = Bx.d.astype(str).str[:10].to_numpy(); o = Bx.open.to_numpy(float); c = Bx.close.to_numpy(float); del Bx


@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out


r20 = np.clip(fwd(o, c, tid, 20), -95, 300)
R = pd.read_parquet(f"{ROOT}/data/row_score.parquet", columns=["sym", "d", "A_dec"]); R["t"] = R.sym.astype(str).str.split("~").str[0]; R["d"] = R.d.astype(str).str[:10]
K = pd.DataFrame({"t": tick, "d": dd, "i": np.arange(len(tick))}); K = K[(K.d >= LO) & (K.d <= HI)]
J = K.merge(R[["t", "d", "A_dec"]], on=["t", "d"]).drop_duplicates("i")
Adec = np.zeros(len(tick), np.int8); Adec[J.i.to_numpy()] = J.A_dec.to_numpy()
U = (Adec > 0) & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
A = arrows.compute(st, paths, since=LO); A = A[(A.d >= LO) & (A.d <= HI)]
row = A.row.to_numpy(np.int64); arw = A.arrow.to_numpy()
ok = U[row]; row = row[ok]; arw = arw[ok]; ad = Adec[row]
UP10 = row[(arw == "up") & (ad == 10)]; UPLO = row[(arw == "up") & (ad <= 7)]; N10 = row[(arw == "") & (ad == 10)]


def contrast(arm, ctl):
    cm = pd.Series(EX[ctl]).groupby(day[ctl]).mean(); mu = cm.reindex(day[arm]).to_numpy(); k = np.isfinite(mu); a = arm[k]; x = EX[a] - mu[k]
    out = {"events": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
    if len(a) < 30: return out | {"verdict": "UNDERPOWERED (n<30)"}
    dl = float(x.mean()); bb = block_bound(x, day[a], ALPHA, side=1); db = day_bound(x, day[a], ALPHA, side=1)
    if out["days"] < 200 or out["tickers"] < 100: v = "UNDERPOWERED"
    elif INTERIM or DRY: v = "DESCRIPTIVE (" + ("interim" if INTERIM else "dry") + ")"
    elif dl >= 0.19 and bb > 0: v = "CONFIRMED"
    elif dl >= 0.095 and db > 0: v = "WEAK"
    else: v = "NULL"
    rr = r20[a]
    return out | {"delta": round(dl, 3), "median": round(float(np.median(x)), 3), "block_bound": round(bb, 3), "day_bound": round(db, 3),
                  "raw": {"win%": round(float((rr > 0).mean() * 100), 1), "mean": round(float(rr.mean()), 2), "median": round(float(np.median(rr)), 2)},
                  "monthly": pd.Series(x).groupby(pd.Series(dd[a]).str[:7].to_numpy()).mean().round(2).to_dict(), "verdict": v}


res = {"name": SP["name"], "seal": SEAL, "mode": "DRY" if DRY else ("INTERIM" if INTERIM else "READ"), "window": [LO, HI], "run": datetime.datetime.now().isoformat(timespec="seconds"),
       "counts": {"UP10": int(len(UP10)), "UP_A1-7": int(len(UPLO)), "noarrow_A10": int(len(N10))},
       "arm_means_EX": {k: round(float(np.nanmean(EX[v])), 3) for k, v in (("UP10", UP10), ("UP_A1-7", UPLO), ("noarrow_A10", N10))},
       "H1": contrast(UP10, UPLO), "H2": contrast(UP10, N10)}
for h in ("H1", "H2"): print(h, {k: res[h].get(k) for k in ("events", "days", "tickers", "delta", "block_bound", "verdict")})
print("arm means", res["arm_means_EX"])
fn = f"DRY_{LO}_{HI}.json" if DRY else (f"INTERIM_{datetime.date.today().isoformat()}.json" if INTERIM else f"READ_{datetime.date.today().isoformat()}.json")
json.dump(res, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False); print("wrote", fn)
