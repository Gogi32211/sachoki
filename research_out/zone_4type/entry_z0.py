"""ZONE_4TYPE step 2 — DESCRIPTIVE, MINE 2004-12 only: ENTER AT ZONE START (row Z0, next open, Book60) by type known at Z0.
Type = context at Z0 × down-candle volume share over box bars s0..Z0 (tercile within year). Compare with all zone starts in the same cell
(year × band × ATR q × $vol q) and report M itself (= vs the same-day market)."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound  # noqa: E402
from spring_zone import zones_v2  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
MINE = ("2004-01-02", "2012-12-31")


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first="2003-09-10", last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; o = bk.o; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); av = bk.B["avg_vol_20d"].to_numpy(float); v = np.nan_to_num(bk.B["volume"].to_numpy(float))
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; ends_of = bk.ends_of
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, bk.atrp, starts, ends); Z0, ZB, ZL = map(np.asarray, (Z0, ZB, ZL))
    ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet"); assert (ZT.z0_d.to_numpy() == D[Z0]).all()
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    pc = np.r_[np.nan, c[:-1]]; pc[starts] = np.nan; red = c < pc
    csv = np.r_[0, np.cumsum(v)]; csr = np.r_[0, np.cumsum(v * red)]
    s0 = Z0 - 19; ze = Z0 + 1
    dvs = (csr[ze] - csr[s0]) / np.where(csv[ze] - csv[s0] > 0, csv[ze] - csv[s0], np.nan)
    ctx = np.where(pos[Z0] < 250, "NA", np.where((c[Z0] < e200[Z0]) & (ZT.offhi.to_numpy() >= 0.25), "DOWN",
                   np.where((c[Z0] > e200[Z0]) & (ZT.r120.to_numpy() >= 0.20), "UP", "NEUTRAL")))
    inM = bk.in_window(Z0, *MINE) & EL[Z0]
    Z = pd.DataFrame({"t": Z0, "ZL": ZL, "ctx": ctx, "dvs": dvs, "old": ZT.TYPE.to_numpy()})[inM].copy()
    t = Z.t.to_numpy(); Z["yr"] = pd.Series(D[t]).str[:4].to_numpy(); Z["d"] = D[t]
    Z["side"] = Z.groupby("yr").dvs.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=["DEMAND", "MIXED", "SUPPLY"])).astype(str)
    T = {("DOWN", "DEMAND"): "ACC", ("DOWN", "SUPPLY"): "REDIST", ("UP", "DEMAND"): "REACC", ("UP", "SUPPLY"): "DIST"}
    Z["type"] = [T.get((a, b), f"{a}_{b}") for a, b in zip(Z.ctx, Z.side)]
    yrsall = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(Z.yr):
        g_ = np.flatnonzero(EL & (yrsall == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    band = np.asarray(bk.band)
    Z["band"] = band[t]; Z["cell"] = pd.Series(Z.yr.to_numpy()).str.cat([pd.Series(band[t]).astype(str), pd.Series(np.asarray(bk.aq(t))).astype(str), pd.Series(dvq[t]).astype(str)], sep="_").to_numpy()
    Z["M"] = M[t]; Z["raw60"] = bk.R2[t]; Z["x"] = Z.M - Z.groupby("cell").M.transform("mean")
    ru = np.full(len(t), np.nan); dd_ = np.full(len(t), np.nan)
    for i, r in enumerate(t):
        e_ = min(r + 61, ends_of[r])
        if r + 1 < e_:
            ru[i] = (h[r + 1:e_].max() / o[r + 1] - 1) * 100; dd_[i] = (l[r + 1:e_].min() / o[r + 1] - 1) * 100
    Z["runup60"] = ru; Z["dd60"] = dd_
    rows = []
    order = ["ACC", "REDIST", "DOWN_MIXED", "REACC", "DIST", "UP_MIXED", "NEUTRAL_DEMAND", "NEUTRAL_MIXED", "NEUTRAL_SUPPLY", "NA_DEMAND", "NA_MIXED", "NA_SUPPLY", "ALL"]
    for ty in order:
        g = Z if ty == "ALL" else Z[Z.type == ty]
        if len(g) < 30:
            continue
        x = g.x.to_numpy(); dd = g.d.to_numpy(); yd = g.groupby("yr").x.mean()
        r = {"type": ty, "n": int(len(g)), "P_up_exit": r3((g.ZL == 1).mean() * 100), "M": r3(g.M.mean()), "M_med": r3(g.M.median()), "x": r3(x.mean()), "x_med": r3(np.median(x)),
             "x_lo95": r3(block_bound(x, dd, 0.025, +1, nb=2000)), "x_hi95": r3(block_bound(x, dd, 0.025, -1, nb=2000)), "yrs_pos": f"{int((yd > 0).sum())}/{len(yd)}",
             "raw60": r3(g.raw60.mean()), "runup_med": r3(g.runup60.median()), "dd_med": r3(g.dd60.median()), "P30": r3((g.runup60 >= 30).mean() * 100)}
        for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
            q = g[g.band == b]; r[f"x_{bn}"] = (r3(q.x.mean()), int(len(q)))
        r["years"] = yd.round(2).to_dict(); rows.append(r)
    # contrasts DEMAND − SUPPLY within each context
    con = {}
    for cx in ("DOWN", "UP", "NEUTRAL", "NA"):
        a = Z[(Z.ctx == cx) & (Z.side == "DEMAND")]; b = Z[(Z.ctx == cx) & (Z.side == "SUPPLY")]
        con[f"{cx}: DEMAND−SUPPLY"] = {"D": r3(a.x.mean() - b.x.mean()), "years_pos": f"{int(((a.groupby('yr').x.mean() - b.groupby('yr').x.mean()) > 0).sum())}/9", "n": (int(len(a)), int(len(b)))}
    a = Z[Z.type == "REACC"]; b = Z[Z.type == "ACC"]
    con["REACC−ACC"] = {"D": r3(a.x.mean() - b.x.mean()), "years_pos": f"{int(((a.groupby('yr').x.mean() - b.groupby('yr').x.mean()) > 0).sum())}/9"}
    R = {"n_zone_starts_MINE": int(len(Z)), "table": rows, "contrasts": con}
    json.dump(R, open(f"{H}/ENTRY_Z0_MINE.json", "w"), indent=1, default=str)
    for r in rows:
        print({k: v for k, v in r.items() if k != "years"})
    print(json.dumps(con, indent=1))


if __name__ == "__main__":
    main()
