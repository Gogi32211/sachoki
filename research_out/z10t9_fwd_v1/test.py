"""Z10T9_FWD_V1 forward read. usage: backend/.venv/bin/python research_out/z10t9_fwd_v1/test.py <seal16> [--dry <from> <to>] [--interim]"""
import os, sys, json, hashlib, datetime
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 2 / SP["tests"]["k"]
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
from analytics import paths
from analytics.engine import Store
from book2 import block_bound, day_bound
DRY = "--dry" in sys.argv; INTERIM = "--interim" in sys.argv
if DRY:
    i = sys.argv.index("--dry"); LO, HI = sys.argv[i + 1], sys.argv[i + 2]
else:
    LO, HI = SP["windows"]["FORWARD"][0], "2099-12-31"
    rd = "2027-12-31" if INTERIM else "2029-12-31"
    if datetime.date.today().isoformat() < rd:
        sys.exit(f"REFUSED: {'interim ' if INTERIM else ''}read date is {rd}")
st = Store.get(); tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days)
dstr = np.asarray([str(x)[:10] for x in st.days])
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "close", "avg_vol_20d"]); o, c, av = (Bx[k].to_numpy(float) for k in ("open", "close", "avg_vol_20d")); del Bx


@njit(cache=False)
def fwd(o, c, tid, h):
    n = len(c); r = np.full(n, np.nan); mx = np.full(n, np.nan); mn = np.full(n, np.nan)
    for i in range(n - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0:
            r[i] = (c[i + h] / o[i + 1] - 1) * 100
            a = -1e18; b = 1e18
            for j in range(i + 1, i + h + 1):
                a = max(a, c[j]); b = min(b, c[j])
            mx[i] = a / o[i + 1]; mn[i] = b / o[i + 1]
    return r, mx, mn


@njit(cache=False)
def codes(o, c, tid):
    # frozen formulas (spec.json definitions); returns Z10, T9, IN per row
    n = len(c); z10 = np.zeros(n, np.bool_); t9 = np.zeros(n, np.bool_); inn = np.zeros(n, np.bool_)
    for i in range(1, n):
        if tid[i] != tid[i - 1]:
            continue
        o1 = o[i - 1]; c1 = c[i - 1]; ct = max(o[i], c[i]); cb = min(o[i], c[i]); pt = max(o1, c1); pb = min(o1, c1)
        eng = abs(c[i] - o[i]) / max(abs(c1 - o1), 1e-10) >= 1.0 and ct >= pt and pb >= cb
        ins = ct <= pt and cb >= pb and not eng
        inn[i] = ins
        if c1 <= o1 and ins:
            z10[i] = c[i] < o[i]; t9[i] = c[i] > o[i]
    return z10, t9, inn


r20, mx, mn = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd)
EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); UL = U & (rk <= 500)
z10, t9, inn = codes(o, c, tid)
prev_same = np.r_[False, tid[1:] == tid[:-1]]
z10p = np.r_[False, z10[:-1]] & prev_same; innp = np.r_[False, inn[:-1]] & prev_same
EV = t9 & z10p; CT = inn & ~innp
dd = dstr[day]; W = (dd >= LO) & (dd <= HI)
band = np.where(c < 21, "<21", np.where(c < 89, "21-89", ">=89"))


def arm(Uv):
    a = np.flatnonzero(EV & Uv & W); ct = CT & Uv & W
    out = {"events": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
    if len(a) < 30:
        return out | {"verdict": "UNDERPOWERED (n<30)"}
    x = EX[a]; dl = float(x.mean()); bb = block_bound(x, day[a], ALPHA, side=1); db = day_bound(x, day[a], ALPHA, side=1)
    cm = pd.Series(EX[ct]).groupby(day[ct]).mean(); mu = cm.reindex(day[a]).to_numpy(); k = np.isfinite(mu)
    dctl = float((x[k] - mu[k]).mean()) if k.any() else float("nan")
    up_r = float((mx[a] >= 1.2).mean() * 100); dn_r = float((mn[a] <= 0.8).mean() * 100)
    up_c = float((mx[ct] >= 1.2).mean() * 100); dn_c = float((mn[ct] <= 0.8).mean() * 100)
    if out["days"] < 200 or out["tickers"] < 100: v = "UNDERPOWERED"
    elif INTERIM or DRY: v = "DESCRIPTIVE (" + ("interim" if INTERIM else "dry") + ")"
    elif dl >= 0.19 and bb > 0: v = "CONFIRMED"
    elif dl >= 0.095 and db > 0: v = "WEAK"
    else: v = "NULL"
    rr = r20[a]
    return out | {"mean_EX": round(dl, 3), "median_EX": round(float(np.median(x)), 3), "block_bound": round(bb, 3), "day_bound": round(db, 3),
                  "raw": {"win%": round(float((rr > 0).mean() * 100), 1), "mean": round(float(rr.mean()), 2), "median": round(float(np.median(rr)), 2)},
                  "delta_vs_single_inside": round(dctl, 3), "label": "adds over a single inside bar" if dctl >= 0.19 else "≈ control",
                  "bigup%": round(up_r, 2), "bigup%_ctrl": round(up_c, 2), "bigdn%": round(dn_r, 2), "bigdn%_ctrl": round(dn_c, 2),
                  "bands": {b: [round(float(EX[a][band[a] == b].mean()), 3), int((band[a] == b).sum())] for b in ("<21", "21-89", ">=89") if (band[a] == b).sum()},
                  "monthly": pd.Series(x).groupby(pd.Series(dd[a]).str[:7].to_numpy()).mean().round(2).to_dict(), "verdict": v}


res = {"name": SP["name"], "seal": SEAL, "mode": "DRY" if DRY else ("INTERIM" if INTERIM else "READ"), "window": [LO, HI],
       "lake_last_day": str(dstr[-1]), "run": datetime.datetime.now().isoformat(timespec="seconds"),
       "H1_ALL": arm(U), "H2_L500": arm(UL)}
for h in ("H1_ALL", "H2_L500"):
    f = res[h]; print(h, {k: f.get(k) for k in ("events", "days", "tickers", "mean_EX", "median_EX", "block_bound", "delta_vs_single_inside", "verdict")})
fn = f"DRY_{LO}_{HI}.json" if DRY else (f"INTERIM_{datetime.date.today().isoformat()}.json" if INTERIM else f"READ_{datetime.date.today().isoformat()}.json")
json.dump(res, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False); print("wrote", fn)
