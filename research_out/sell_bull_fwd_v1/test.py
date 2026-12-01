"""SELL_BULL_FWD_V1 — the forward read. usage:
  backend/.venv/bin/python research_out/sell_bull_fwd_v1/test.py <seal16> H1|H2          (real read; refuses before its read date)
  backend/.venv/bin/python research_out/sell_bull_fwd_v1/test.py <seal16> --dry <from> <to>   (pipeline check on a past window)"""
import os, sys, json, hashlib, datetime
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 2
sys.path[:0] = [H, f"{ROOT}/backend", f"{RO}/protocol_v2"]
import frozen_rules as F
from analytics import paths
from book2 import block_bound, day_bound
DRY = "--dry" in sys.argv
if DRY:
    i = sys.argv.index("--dry"); LO, HI = sys.argv[i + 1], sys.argv[i + 2]; WHICH = ("H1", "H2")
else:
    WHICH = (sys.argv[2],); LO, HI = SP["windows"]["FORWARD"][0], "2099-12-31"
    rd = {"H1": SP["windows"]["READ_H1"][:10], "H2": SP["windows"]["READ_H2"][:10]}[WHICH[0]]
    if datetime.date.today().isoformat() < rd:
        sys.exit(f"REFUSED: {WHICH[0]} read date is {rd}")
B = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "high", "low", "close", "avg_vol_20d"], filters=[("d", ">=", "2023-01-02")])
el = pd.read_parquet(paths.OUTCOMES, columns=["d", "eligible"])
el = el[el.d.astype(str) >= "2023-01-02"].eligible.to_numpy(bool)
assert len(el) == len(B), "lake BARS / OUTCOMES row mismatch"
B["sym"] = B.sym.astype(str).str.split("~").str[0]; B["d"] = B.d.astype(str).str[:10]
tick = B.sym.to_numpy(); grp = np.r_[0, np.flatnonzero(tick[1:] != tick[:-1]) + 1, len(B)]
V4 = F.v4_keys_for(sorted(set(tick)), path=f"{ROOT}/data/v4_signals.parquet")   # frozen default path points at research_out/data
o, h, l, c, d = (B[k].to_numpy() for k in ("open", "high", "low", "close", "d"))
EV = np.zeros(len(B), bool); SELL = np.zeros(len(B), bool); BULL = np.zeros(len(B), bool); R20 = np.full(len(B), np.nan)
for a, b in zip(grp[:-1], grp[1:]):
    oo, hh, ll, cc = o[a:b].astype(float), h[a:b].astype(float), l[a:b].astype(float), c[a:b].astype(float)
    vk = V4.get(tick[a], {}); codes = F.script_s(oo, hh, ll, cc, [vk.get(x) for x in d[a:b]])
    EV[a:b] = F.events(oo, hh, ll, cc)
    SELL[a:b] = [("SELL" in z) for z in codes]; BULL[a:b] = [("BULL" in z) for z in codes]
    n = b - a
    if n > 21:
        r = np.full(n, np.nan); r[:n - 20] = (cc[20:] / oo[1:n - 19] - 1) * 100; R20[a:b] = r
U = el & np.isfinite(R20)
day = pd.factorize(d)[0]; nd = day.max() + 1
cnt = np.bincount(day[U], minlength=nd); sm = np.bincount(day[U], R20[U], minlength=nd)
EX = R20 - np.divide(sm, cnt, out=np.full(nd, np.nan), where=cnt > 0)[day]
av = B.avg_vol_20d.to_numpy(float); rk = pd.Series(c * av).where(U).groupby(d).rank(ascending=False, method="first").to_numpy(); L500 = U & (rk <= 500)
W = (d >= LO) & (d <= HI)
def arm(flag, side, Uv):
    ev = EV & Uv & W; ctl = ev & ~flag; a = np.flatnonzero(ev & flag)
    cm = pd.Series(EX[ctl]).groupby(d[ctl]).mean()
    mu = cm.reindex(d[a]).to_numpy(); k = np.isfinite(mu); a = a[k]; x = EX[a] - mu[k]
    out = {"events": int(len(a)), "days": int(len(np.unique(d[a]))), "tickers": int(len(np.unique(tick[a])))}
    if len(a) < 30:
        return out | {"verdict": "UNDERPOWERED (n<30)"}
    r = R20[a]; rc = R20[np.flatnonzero(ctl)]
    dl = float(x.mean()); bb = block_bound(x, d[a], ALPHA, side=side); db = day_bound(x, d[a], ALPHA, side=side)
    if out["days"] < 100 or out["tickers"] < 100: v = "UNDERPOWERED"
    elif side * dl >= 0.19 and side * bb > 0: v = "CONFIRMED"
    elif side * dl >= 0.095 and side * db > 0: v = "WEAK"
    else: v = "NULL"
    mon = pd.Series(x).groupby(pd.Series(d[a]).str[:7].to_numpy()).mean().round(2).to_dict()
    return out | {"delta": round(dl, 3), "block_bound": round(bb, 3), "day_bound": round(db, 3), "median_resid": round(float(np.median(x)), 3),
                  "arm_raw": {"win%": round(float((r > 0).mean() * 100), 1), "mean": round(float(r.mean()), 2), "median": round(float(np.median(r)), 2)},
                  "ctrl_raw": {"win%": round(float((rc > 0).mean() * 100), 1), "mean": round(float(rc.mean()), 2)}, "monthly": mon, "verdict": v}
res = {"name": SP["name"], "seal": SEAL, "mode": "DRY" if DRY else "READ", "window": [LO, HI], "run": datetime.datetime.now().isoformat(timespec="seconds")}
for hname in WHICH:
    flag, side = (SELL, -1) if hname == "H1" else (BULL, +1)
    res[hname] = {"full": arm(flag, side, U), "liquid500_descriptive": arm(flag, side, L500)}
    print(hname, json.dumps(res[hname]["full"], ensure_ascii=False)[:600]); print("  liquid", json.dumps(res[hname]["liquid500_descriptive"], ensure_ascii=False)[:300])
fn = f"DRY_{LO}_{HI}.json" if DRY else f"READ_{WHICH[0]}_{datetime.date.today().isoformat()}.json"
json.dump(res, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False); print("wrote", fn)
