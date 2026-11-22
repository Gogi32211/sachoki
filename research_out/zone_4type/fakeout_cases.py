"""ZONE_FAKEOUT case look — every zone-v2 exit on a few well-known tickers (illustration, anecdotal; all years shown for these names only).
Writes fakeout_cases.csv. Raw returns from the next open (no market adjustment)."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
from spring_zone import zones_v2  # noqa: E402
CH = {"AMD": "AMD", "NVDA": "NVDA", "TSLA": "TSLA", "AAPL": "AAPL", "MSFT": "MSFT", "META": "FB", "PLTR": "PLTR", "RKLB": "VACQ", "SMCI": "SMCI~1"}
B = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet", columns=["ticker", "d", "open", "high", "low", "close", "volume", "atr_14"]).sort_values(["ticker", "d"]).reset_index(drop=True)
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy(); o, h, l, c = (B[x].to_numpy(float) for x in ("open", "high", "low", "close")); v = np.nan_to_num(B.volume.to_numpy(float))
atr = B.atr_14.to_numpy(float) / c
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = np.arange(n) - starts[sid]; eos = np.repeat(ends, np.diff(np.r_[starts, n]))
zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI))
e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
pc = np.r_[np.nan, c[:-1]]; pc[starts] = np.nan; red = c < pc; csv = np.r_[0, np.cumsum(v)]; csr = np.r_[0, np.cumsum(v * red)]
s0 = Z0 - 19; dvs = (csr[Z0 + 1] - csr[s0]) / np.where(csv[Z0 + 1] - csv[s0] > 0, csv[Z0 + 1] - csv[s0], np.nan)
ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet"); assert (ZT.z0_d.to_numpy() == D[Z0]).all()
ctx = np.where(pos[Z0] < 250, "NA", np.where((c[Z0] < e200[Z0]) & (ZT.offhi.to_numpy() >= 0.25), "DOWN", np.where((c[Z0] > e200[Z0]) & (ZT.r120.to_numpy() >= 0.20), "UP", "NEUTRAL")))
side = pd.Series(dvs).groupby(pd.Series(D[Z0]).str[:4]).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=["DEMAND", "MIXED", "SUPPLY"])).astype(str).to_numpy()
TT = {("DOWN", "DEMAND"): "ACC", ("DOWN", "SUPPLY"): "REDIST", ("UP", "DEMAND"): "REACC", ("UP", "SUPPLY"): "DIST"}
mg = 0.5 * atr * c
inv = {v_: k for k, v_ in CH.items()}; rows = []


def ret(i, k):
    j = i + 1
    return np.nan if j + k - 1 >= eos[i] else (c[j + k - 1] / o[j] - 1) * 100


for k in np.flatnonzero(np.isin(tk[Z0], list(CH.values())) & (ZL != 0) & (ZB >= 0)):
    b = ZB[k]; e = eos[b]; up = ZL[k] == 1; r_ = -1
    for L in range(1, 6):
        if b + L >= e:
            break
        if (c[b + L] <= ZHI[k]) if up else (c[b + L] >= ZLO[k]):
            r_ = b + L; break
    nxt = "-"; nd = ""
    t0 = r_ if r_ >= 0 else min(b + 5, e - 1)      # held: measured from b+5 (the first day it is KNOWN that it held 5 bars)
    for q in range(t0 + 1, min(t0 + 21, e)) if r_ >= 0 else []:
        if c[q] > ZHI[k] + mg[q]:
            nxt = "re-break UP" if up else "opposite UP"; nd = D[q]; break
        if c[q] < ZLO[k] - mg[q]:
            nxt = "opposite DOWN" if up else "re-break DOWN"; nd = D[q]; break
    j = t0 + 1
    mfe = (h[j:min(j + 20, e)].max() / o[j] - 1) * 100 if j < e else np.nan; mae = (l[j:min(j + 20, e)].min() / o[j] - 1) * 100 if j < e else np.nan
    rows.append({"ticker": inv[tk[b]], "zone_from": D[s0[k]], "box_lo": round(ZLO[k], 2), "box_hi": round(ZHI[k], 2), "box_w%": round((ZHI[k] / ZLO[k] - 1) * 100, 1),
                 "type": TT.get((ctx[k], side[k]), f"{ctx[k]}_{side[k]}"), "exit": D[b], "dir": "UP" if up else "DOWN", "exit_close": round(c[b], 2),
                 "returned": D[r_] if r_ >= 0 else "", "lag": (r_ - b) if r_ >= 0 else None, "next_20b": nxt if r_ >= 0 else "held 5 bars", "next_date": nd,
                 "r5": round(ret(t0, 5), 1), "r20": round(ret(t0, 20), 1), "r60": round(ret(t0, 60), 1), "mfe20": round(mfe, 1), "mae20": round(mae, 1)})
R = pd.DataFrame(rows).sort_values(["ticker", "exit"]); R.to_csv(f"{H}/fakeout_cases.csv", index=False)
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 500); pd.set_option("display.max_columns", 30)
R["failed"] = R.returned != ""
S = R.groupby(["ticker", "dir"]).apply(lambda g: pd.Series({"exits": len(g), "failed%": round(g.failed.mean() * 100), "n_fail": int(g.failed.sum()),
                                                            "fail→same%": round((g[g.failed].next_20b.str.startswith("re-break")).mean() * 100) if g.failed.any() else None,
                                                            "fail→opp%": round((g[g.failed].next_20b.str.startswith("opposite")).mean() * 100) if g.failed.any() else None,
                                                            "fail r20": round(g[g.failed].r20.mean(), 1), "held r20": round(g[~g.failed].r20.mean(), 1)}))
print(S.to_string())
print(R[R.failed & R.ticker.isin(["AMD", "NVDA", "TSLA"])].drop(columns=["failed", "exit_close"]).to_string(index=False))
