"""FAKE_BREAK_LTF_V2 — features (NO outcomes). User 2026-12-11 ("ki, daბeჭde da gaushvi").
For every app ▭ box exit (research_out/fake_break_v1/data/exits_real.parquet, liquid-500 days, 2004-01-02 … 2026-09-21):
the exit-day 15m features of FAKE_BREAK_LTF_V1 (same code path) and the first hour of the next session, plus the RAW (unscaled)
next-session 10:30 price and last 15m close (the test scales them with the daily close of t+1 — an outcome-side input).
Sources: 2004-21 research_out/fake_break_ltf_v1/data/bars15.parquet (hist_15m.duckdb extract);
         2022-26 /Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/15m/<sym>.parquet (regular session, 26 bins).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/fake_break_ltf_v2/features.py"""
import os, sys, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/15m"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def feats(e, t, nx):
    """t / nx: DataFrames of the exit day / next day 15m bins in time order (open, high, low, close, volume), raw prices."""
    if len(t) < 13: return None
    f = e.close / t.close.iat[-1]
    s = 1.0 if e.up else -1.0; L = e.ceil if e.up else e.floor; A = e.atr
    o, h, l, c = (t[k].to_numpy(float) * f for k in ("open", "high", "low", "close")); v = t.volume.to_numpy(float)
    ext = h if e.up else l; adv = l if e.up else h
    Bx = s * (ext - L) / A; Bc = s * (c - L) / A; Ba = s * (adv - L) / A
    cross = np.flatnonzero(Bx > 0); fc = int(cross[0]) if len(cross) else -1
    n = len(t); V = v.sum() if v.sum() > 0 else np.nan
    r = {"basis": f, "nbins": n, "gap_open": float(s * (o[0] - L) / A), "first_cross": fc / (n - 1) if fc >= 0 else np.nan,
         "bins_beyond": float((Bc > 0).mean()), "max_beyond": float(Bx.max()), "close_beyond": float(Bc[-1]), "giveback": float(Bx.max() - Bc[-1]),
         "last30": float(s * (c[-1] - c[-3]) / A), "last_hour": float(s * (c[-1] - c[-5]) / A), "first_hour": float(s * (c[3] - o[0]) / A),
         "vol_last_hour": float(v[-4:].sum() / V), "vol_first_hour": float(v[:4].sum() / V),
         "vol_cross_bin": float(v[fc] / (V / n)) if fc >= 0 else np.nan,
         "retest_hold": float((fc >= 0) and (Ba[fc + 1:].min() <= 0.10 if fc + 1 < n else False) and Bc[-1] > 0),
         "t_extreme": float(np.argmax(Bx) / (n - 1)), "range_atr": float((h.max() - l.min()) / A)}
    if nx is not None and len(nx) >= 4:
        on, cn = nx.open.to_numpy(float) * f, nx.close.to_numpy(float) * f
        an = (nx.low if e.up else nx.high).to_numpy(float) * f
        r["NEXT_gap"] = float(s * (on[0] - c[-1]) / A); r["NEXT_first_hour"] = float(s * (cn[3] - on[0]) / A)
        r["NEXT_back_in_box_1h"] = float((s * (an[:4] - L) / A).min() < 0)
        r["NEXT_raw_1030"] = float(nx.close.iat[3]); r["NEXT_raw_last"] = float(nx.close.iat[-1]); r["NEXT_nbins"] = int(len(nx))
    return r


def main():
    X = pd.read_parquet(f"{RO}/fake_break_v1/data/exits_real.parquet").reset_index(drop=True)
    X["key"] = X.sym.astype(str) + "|" + X.d
    rows = []
    # ── 2004-21: the V1 extract ──
    E1 = pd.read_parquet(f"{RO}/fake_break_ltf_v1/data/events.parquet")
    B = pd.read_parquet(f"{RO}/fake_break_ltf_v1/data/bars15.parquet"); B["day"] = B.day.astype(str)
    G = dict(tuple(B.groupby("eid", sort=False)))
    for e in E1.itertuples(index=False):
        g = G.get(e.eid)
        if g is None: continue
        days = sorted(g.day.unique())
        if days[0] != e.d: continue
        r = feats(e, g[g.day == e.d], g[g.day == days[1]] if len(days) > 1 else None)
        if r: rows.append({"key": f"{e.sym}|{e.d}", "src": "hist", **r})
    log("2004-21 features", len(rows))
    # ── 2022-26: bars_from_1m per symbol ──
    P = X[X.d >= "2022-01-01"]; n0 = len(rows); miss = 0
    for sym, grp in P.groupby("sym"):
        fp = f"{M1}/{sym}.parquet"
        if not os.path.exists(fp): miss += len(grp); continue
        S = pd.read_parquet(fp, columns=["day", "b", "open", "high", "low", "close", "volume"]); S["day"] = S.day.astype(str)
        S = S.sort_values(["day", "b"]); days = np.array(sorted(S.day.unique())); by = dict(tuple(S.groupby("day", sort=False)))
        for e in grp.itertuples(index=False):
            if e.d not in by: miss += 1; continue
            j = int(np.searchsorted(days, e.d)); nxd = days[j + 1] if j + 1 < len(days) else None
            r = feats(e, by[e.d], by.get(nxd) if nxd else None)
            if r: rows.append({"key": e.key, "src": "massive", **r})
    log("2022-26 features", len(rows) - n0, "| exits without 15m", miss)
    F = pd.DataFrame(rows)
    assert not F.key.duplicated().any()
    os.makedirs(f"{H}/data", exist_ok=True)
    F.to_parquet(f"{H}/data/features.parquet", index=False)
    log("saved", len(F), "| basis |log f| p50 / p99 by src", F.groupby("src").basis.apply(lambda b: np.round(np.nanpercentile(np.abs(np.log(b)), [50, 99]), 4).tolist()).to_dict())


if __name__ == "__main__":
    main()
