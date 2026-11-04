"""HORIZON_RECHECK_V1 — post-hoc, descriptive (no seal): do the last five sealed nulls hide a SHORT-horizon effect?
User 2026-11-04: "ramdenad eg datvlis metodi sworia?" → the Book21 60-bar trail exit is one estimand; WICK patterns are 1-5 bar
ideas. Same events (same features, same 20-bar cooldown) measured at fixed horizons h = 1 / 5 / 10 / 20 bars:
R_h = close[t+h] / open[t+1] − 1 − 2 × 0.15 % (enter next open, exit at the close h bars after the signal bar), excess = R_h −
same-date × price band × ATR-quintile mean over every eligible bar (the A2 control, fixed horizon). Book60 = A2 for reference.
Per event set × horizon: mean, median, win % (excess > 0), day-cluster 95 % CI, eras, + years, persistence. Anything that shows up
here can only become a NEW sealed test."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S = 0.0015
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; EL = bk.ok & np.isfinite(bk.A2)
el = np.flatnonzero(EL)
q = bk.aq(el)
HZ = (1, 5, 10, 20)
X = {"Book60": bk.A2}
for h in HZ:
    ex = el + h
    ok = ex < bk.ends_of[el]
    r = np.full(len(el), np.nan)
    r[ok] = (bk.c[ex[ok]] / bk.o[el[ok] + 1] - 1 - 2 * S) * 100
    C = pd.DataFrame({"d": D[el], "b": bk.band[el], "q": q, "r": r})
    cm = C.groupby(["d", "b", "q"]).r.transform("mean").to_numpy()
    a = np.full(n, np.nan); a[el] = r - cm; X[f"h{h}"] = a
    log("horizon", h, "valid", int(np.isfinite(a).sum()))
Y = pd.Series(D).str[:4].to_numpy()


def flags(path, cols):
    F = pd.read_parquet(path, columns=["ticker", "d"] + list(cols)); r = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
    F = F[r >= 0]; r = r[r >= 0]; out = {}
    for k in cols:
        a = np.zeros(n, bool); a[r] = F[k].to_numpy(bool); out[k] = a
    return out


A = flags(f"{RO}/wick_seq3_v1/data/seq.parquet", ("wp_up", "wp_dn", "udu", "dud"))
B = flags(f"{RO}/wick_trap_v1/data/trap.parquet", ("wcu_dn", "wcu_up", "wcd_up", "bo_up", "wrc", "chain"))
C_ = flags(f"{RO}/furie_ema_x_v1/data/cross.parquet", ("fx_up_32", "fx_dn_32", "fx_up_128", "fx_dn_128", "px_up_20"))
EV = {"WP↑": A["wp_up"], "WP↓": A["wp_dn"], "↑↓↑": A["udu"], "↓↑↓": A["dud"],
      "bear trap WP↓→WC↑": B["wcu_dn"], "WC↑ after WP↑": B["wcu_up"], "bull trap WP↑→WC↓": B["wcd_up"], "screenshot chain": B["chain"],
      "plain breakout": B["bo_up"], "WRC": B["wrc"],
      "FURIE32↑EMA20": C_["fx_up_32"], "FURIE32↓EMA20": C_["fx_dn_32"], "FURIE128↑EMA200": C_["fx_up_128"], "FURIE128↓EMA200": C_["fx_dn_128"],
      "price↑EMA20": C_["px_up_20"]}
del A, B, C_


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r_ in rows:
        if tk[r_] != last_t or r_ - last_i > gap:
            keep[r_] = True; last_t, last_i = tk[r_], r_
    return keep


def cell(m, x):
    v = x[m]; f = np.isfinite(v); v = v[f]; d = D[m][f]
    if len(v) < 30:
        return None
    dm = pd.Series(v).groupby(d).mean(); se = dm.std(ddof=1) / np.sqrt(len(dm))
    return {"n": int(len(v)), "mean": round(float(v.mean()), 3), "median": round(float(np.median(v)), 3), "win": round(float((v > 0).mean() * 100), 1),
            "day_mean": round(float(dm.mean()), 3), "lo": round(float(dm.mean() - 1.96 * se), 3), "hi": round(float(dm.mean() + 1.96 * se), 3)}


def years(m, x):
    ys = sorted(set(Y[m])); v = []
    for y in ys:
        c = cell(m & (Y == y), x)
        if c:
            v.append(c["day_mean"])
    v = np.array(v)
    eras = {}
    for a, b in (("2004", "2007"), ("2008", "2014"), ("2015", "2021"), ("2022", "2026")):
        c = cell(m & (Y >= a) & (Y <= b), x); eras[f"{a}-{b[2:]}"] = c["day_mean"] if c else None
    return {"pos": f"{int((v > 0).sum())}/{len(v)}", "same_sign_next": round(float(np.mean(np.sign(v[:-1]) == np.sign(v[1:]))), 2), "eras": eras}


R = {}
for name, raw in EV.items():
    m = cooldown(raw & EL)
    R[name] = {}
    for k, x in X.items():
        c = cell(m, x)
        if c:
            c.update(years(m, x))
        R[name][k] = c
    log(name, int(m.sum()), {k: (v["mean"], v["median"], v["win"], f"[{v['lo']},{v['hi']}]", v["pos"], v["same_sign_next"]) for k, v in R[name].items() if v})
base = {k: cell(EL, x) for k, x in X.items()}
R["_all eligible bars"] = base
log("all bars", {k: (v["mean"], v["median"], v["win"]) for k, v in base.items()})
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
log("done")
