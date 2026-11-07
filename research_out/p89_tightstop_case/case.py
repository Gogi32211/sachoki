"""P89 + tight stop under the cross (descriptive, user 2026-11-07: 'stop kvetis qvemodan → minimaluri wageba, tu moigo didi').
Entry next open; initial stop = (A) low of the P89 bar, (B) EMA89 on the P89 bar; then Book trail clip(12×ATR%,15,60) below the
highest high, effective stop = max(initial, trail); 60-bar time stop at the close; gap through a stop exits at the open; 10 bp each side.
CONTROL = the same rule on random liquid bars of the same day (stop at that bar's low / its EMA89) → is it P89 or just the stop shape?"""
import numpy as np, pandas as pd
from numba import njit
B = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet",
                    columns=["ticker", "d", "open", "high", "low", "close", "atr_14", "avg_vol_20d"])
B = B.sort_values(["ticker", "d"]).reset_index(drop=True)
tk = B.ticker.to_numpy(); newt = np.r_[True, tk[1:] != tk[:-1]]; gid = np.cumsum(newt) - 1
starts = np.flatnonzero(newt); ends = np.r_[starts[1:], len(B)]; end_of = ends[gid]; age = np.arange(len(B)) - starts[gid]
o, h, l, c = (B[k].to_numpy(np.float64) for k in ("open", "high", "low", "close"))
E89 = B.close.groupby(gid).transform(lambda s: s.ewm(span=89, adjust=False).mean()).to_numpy()
atrp = (B.atr_14 / B.close).to_numpy()
liq = (c >= 5) & (B.avg_vol_20d.to_numpy() * c >= 5e6) & (age >= 89) & np.isfinite(atrp)
yr = B.d.astype(str).str[:4].astype(int).to_numpy(); D = B.d.astype(str).str[:10].to_numpy()
P89 = liq & (o < E89) & (c > E89)
ok = liq & (np.arange(len(B)) + 61 < end_of) & (D <= "2026-08-01")


@njit(cache=False)
def sim(idx, stop0, o, h, l, c, atrp, end_of, S):
    n = len(idx); ret = np.full(n, np.nan); R = np.full(n, np.nan); hit = np.zeros(n, np.bool_); risk = np.full(n, np.nan)
    for k in range(n):
        b = idx[k]
        if b + 1 >= end_of[b]: continue
        e = o[b + 1]
        if not (e > stop0[k]) or not (stop0[k] > 0): continue          # opens below the stop → no trade
        tr = min(max(atrp[b] * 12.0, 0.15), 0.60); hh = e; end = min(b + 61, end_of[b]); x = np.nan; st = stop0[k]
        for q in range(b + 1, end):
            ts = max(st, hh * (1 - tr))
            if q > b + 1 and o[q] <= ts: x = o[q]; hit[k] = ts == st; break
            if l[q] <= ts: x = ts; hit[k] = ts == st; break
            hh = max(hh, h[q])
        if x != x: x = c[end - 1]
        ret[k] = (x * (1 - S) / (e * (1 + S)) - 1) * 100; risk[k] = (e - stop0[k]) / e * 100; R[k] = ret[k] / risk[k]
    return ret, R, hit, risk


rng = np.random.default_rng(20261124)
ctrl = ok & ~P89 & (rng.random(len(B)) < 0.05)
out = {}
for nm, st in (("A: stop = P89 bar low", l), ("B: stop = EMA89", E89)):
    for arm, m in (("P89", P89 & ok), ("CONTROL", ctrl)):
        idx = np.flatnonzero(m)
        r, RR, hit, risk = sim(idx.astype(np.int64), st[idx] * 0.999, o, h, l, c, atrp, end_of, 0.001)
        f = np.isfinite(r)
        out[(nm, arm)] = pd.DataFrame({"d": D[idx][f], "y": yr[idx][f], "r": r[f], "R": RR[f], "hit": hit[f], "risk": risk[f]})
for nm in ("A: stop = P89 bar low", "B: stop = EMA89"):
    print(f"\n=== {nm} ===")
    for arm in ("P89", "CONTROL"):
        X = out[(nm, arm)]; win = X.r > 0
        print(f"{arm:8s} n {len(X):7d} | stop dist median {X.risk.median():.1f}% | stopped at the initial stop {X.hit.mean()*100:.0f}% "
              f"| win {win.mean()*100:.0f}% | avg win {X.r[win].mean():+.1f}% avg loss {X.r[~win].mean():+.1f}% | mean {X.r.mean():+.2f}% "
              f"median {X.r.median():+.2f}% | mean R {X.R.mean():+.2f}")
    P = out[(nm, "P89")]; C = out[(nm, "CONTROL")]
    cd = C.groupby("d").r.mean(); P["ex"] = P.r - P.d.map(cd)
    py = P.groupby("y").ex.mean()
    print("P89 minus same-day control (pp): mean", round(P.ex.mean(), 2), "| 04-12", round(P[P.y <= 2012].ex.mean(), 2),
          "13-21", round(P[(P.y > 2012) & (P.y <= 2021)].ex.mean(), 2), "22-26", round(P[P.y >= 2022].ex.mean(), 2),
          "| years +", (py > 0).sum(), "/", len(py))
    print("by year P89 mean %:", P.groupby("y").r.mean().round(1).to_dict())
