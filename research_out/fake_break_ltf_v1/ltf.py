"""FAKE_BREAK_LTF_V1 — descriptive (not sealed). User 2026-12-10: "study the fake-breakout bars on lower timeframes (1H, 15m) —
maybe there is a law that separates fake from real breakouts".
Events: research_out/fake_break_v1/data/exits_real.parquet (app ▭ boxes, liquid-500 days) dated 2004-01-02 … 2021-12-31.
FAKE = the daily close is back inside the box within 5 sessions (k ≤ 5); HELD = otherwise.
Intraday: /Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_15m.duckdb (regular session, 26 bins, UTC stamps),
read-only; prices put on the daily basis by the exit day's close ratio (daily close / last 15m close).
Features of the EXIT DAY t (known at the close of t) and of the first hour of t+1 (known at 10:30 ET of t+1, labelled NEXT).
Screening on MINE 2004-12 ONLY; 2013-21 is kept for a sealed test of whatever the screen suggests.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/fake_break_ltf_v1/ltf.py extract | analyze"""
import os, sys, time, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_15m.duckdb"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def extract():
    X = pd.read_parquet(f"{RO}/fake_break_v1/data/exits_real.parquet")
    X = X[X.d <= "2021-12-31"].reset_index(drop=True); X["eid"] = np.arange(len(X))
    ev = pd.DataFrame({"eid": X.eid, "sym": X.sym.astype(str), "d0": pd.to_datetime(X.d), "d1": pd.to_datetime(X.d) + pd.Timedelta(days=6)})
    con = duckdb.connect(DB, read_only=True); con.execute("SET threads TO 4"); con.execute("SET memory_limit='4GB'")
    con.register("ev", ev)
    log("events", len(ev), "| querying 15m bars (exit day … +6 calendar days)")
    B = con.execute("""SELECT e.eid, CAST(b.date AS DATE) AS day, b.date AS ts, b.open, b.high, b.low, b.close, b.volume
                       FROM bars b JOIN ev e ON b.ticker = e.sym AND b.date >= e.d0 AND b.date < e.d1
                       ORDER BY e.eid, b.date""").fetchdf()
    log("15m rows", len(B), "| events with data", B.eid.nunique())
    os.makedirs(f"{H}/data", exist_ok=True)
    B.to_parquet(f"{H}/data/bars15.parquet", index=False); X.to_parquet(f"{H}/data/events.parquet", index=False)
    log("saved")


def features():
    X = pd.read_parquet(f"{H}/data/events.parquet"); B = pd.read_parquet(f"{H}/data/bars15.parquet")
    B["day"] = B.day.astype(str); rows = []
    G = dict(tuple(B.groupby("eid", sort=False)))
    for e in X.itertuples(index=False):
        g = G.get(e.eid)
        if g is None: continue
        days = sorted(g.day.unique())
        if days[0] != e.d: continue
        t = g[g.day == e.d]; nx = g[g.day == days[1]] if len(days) > 1 else None
        if len(t) < 13: continue
        f = e.close / t.close.iat[-1]                                       # daily basis ratio for this day
        s = 1.0 if e.up else -1.0; L = e.ceil if e.up else e.floor; A = e.atr
        o, h, l, c, v = (t[k].to_numpy(float) * (f if k != "volume" else 1.0) for k in ("open", "high", "low", "close", "volume"))
        ext = h if e.up else l; adv = l if e.up else h                       # favourable / adverse extreme per bin
        Bx = s * (ext - L) / A; Bc = s * (c - L) / A; Ba = s * (adv - L) / A
        cross = np.flatnonzero(Bx > 0); fc = int(cross[0]) if len(cross) else -1
        n = len(t); V = v.sum() if v.sum() > 0 else np.nan
        r = {"eid": e.eid, "basis": f, "nbins": n,
             "gap_open": float(s * (o[0] - L) / A),
             "first_cross": fc / (n - 1) if fc >= 0 else np.nan,
             "bins_beyond": float((Bc > 0).mean()),
             "max_beyond": float(Bx.max()), "close_beyond": float(Bc[-1]), "giveback": float(Bx.max() - Bc[-1]),
             "last30": float(s * (c[-1] - c[-3]) / A) if n >= 3 else np.nan,
             "last_hour": float(s * (c[-1] - c[-5]) / A) if n >= 5 else np.nan,
             "first_hour": float(s * (c[3] - o[0]) / A),
             "vol_last_hour": float(v[-4:].sum() / V), "vol_first_hour": float(v[:4].sum() / V),
             "vol_cross_bin": float(v[fc] / (V / n)) if fc >= 0 else np.nan,
             "retest_hold": float((fc >= 0) and (Ba[fc + 1:].min() <= 0.10 if fc + 1 < n else False) and Bc[-1] > 0),
             "t_extreme": float(np.argmax(Bx) / (n - 1)),
             "range_atr": float((h.max() - l.min()) / A)}
        if nx is not None and len(nx) >= 4:
            on, cn, an = nx.open.to_numpy(float) * f, nx.close.to_numpy(float) * f, (nx.low if e.up else nx.high).to_numpy(float) * f
            r["NEXT_gap"] = float(s * (on[0] - c[-1]) / A); r["NEXT_first_hour"] = float(s * (cn[3] - on[0]) / A)
            r["NEXT_back_in_box_1h"] = float((s * (an[:4] - L) / A).min() < 0)
        rows.append(r)
    F = pd.DataFrame(rows)
    F.to_parquet(f"{H}/data/features.parquet", index=False)
    log("features", len(F), "| basis |log f| p50 / p99", np.round(np.nanpercentile(np.abs(np.log(F.basis)), [50, 99]), 4).tolist())
    return F


def analyze():
    X = pd.read_parquet(f"{H}/data/events.parquet")
    F = pd.read_parquet(f"{H}/data/features.parquet") if os.path.exists(f"{H}/data/features.parquet") else features()
    D = X.merge(F, on="eid")
    D = D[np.abs(np.log(D.basis)) < 0.02]                                  # basis guard (corp-action seams)
    D["fake"] = (D.k <= 5).astype(float)
    M = D[D.d <= "2012-12-31"].copy()                                       # MINE only
    log("MINE events with intraday", len(M), "| fake rate up / down", round(M[M.up].fake.mean() * 100, 1), round(M[~M.up].fake.mean() * 100, 1),
        "| match rate of MINE exits", round(len(M) / int((X.d <= "2012-12-31").sum()), 3))
    # geometry cell: direction × close-beyond-edge (dist) quintile × box height tercile
    M["cell"] = (M.up.astype(int).astype(str) + "_" + pd.qcut(M.dist, 5, labels=False, duplicates="drop").astype(str) + "_"
                 + pd.qcut(M.hpct, 3, labels=False, duplicates="drop").astype(str))
    feats = ["gap_open", "first_cross", "bins_beyond", "max_beyond", "giveback", "last30", "last_hour", "first_hour", "vol_last_hour",
             "vol_first_hour", "vol_cross_bin", "retest_hold", "t_extreme", "range_atr", "NEXT_gap", "NEXT_first_hour", "NEXT_back_in_box_1h"]
    out = {}
    rng = np.random.default_rng(20261210)
    for side, S_ in (("up", M[M.up]), ("down", M[~M.up]), ("both", M)):
        res = {}
        for ft in feats:
            Z = S_[np.isfinite(S_[ft])].copy()
            if len(Z) < 500: continue
            if Z[ft].nunique() <= 2:
                Z["q"] = Z[ft].astype(int)
                lo, hi = 0, 1
            else:
                Z["q"] = Z.groupby("cell")[ft].transform(lambda x: pd.qcut(x.rank(method="first"), 3, labels=False) if len(x) >= 9 else np.nan)
                lo, hi = 0, 2
            Z = Z[Z.q.isin([lo, hi])]
            def wdiff(W):
                g = W.groupby(["cell", "q"]).fake.agg(["mean", "size"]).unstack("q")
                g = g.dropna()
                if g.empty: return np.nan
                w = np.minimum(g[("size", lo)], g[("size", hi)])
                return float(((g[("mean", hi)] - g[("mean", lo)]) * w).sum() / w.sum())
            d = wdiff(Z)
            days = Z.d.unique(); boot = []
            for _ in range(300):
                pick = rng.choice(days, len(days)); W = Z.set_index("d").loc[pick].reset_index()
                boot.append(wdiff(W))
            era = {e: wdiff(Z[(Z.d >= a) & (Z.d <= b)]) for e, (a, b) in {"2004-08": ("2004", "2008-12-31"), "2009-12": ("2009", "2012-12-31")}.items()}
            raw = float(Z[Z.q == hi].fake.mean() - Z[Z.q == lo].fake.mean())
            res[ft] = {"n": int(len(Z)), "fake_hi_minus_lo_pp (within cells)": round(d * 100, 1),
                       "ci90": [round(float(np.nanpercentile(boot, 5)) * 100, 1), round(float(np.nanpercentile(boot, 95)) * 100, 1)],
                       "raw_pp": round(raw * 100, 1), "eras_pp": {k: round(v * 100, 1) if np.isfinite(v) else None for k, v in era.items()},
                       "fake_rate_lo / hi": [round(float(Z[Z.q == lo].fake.mean()) * 100, 1), round(float(Z[Z.q == hi].fake.mean()) * 100, 1)]}
            r = res[ft]
            log(f"{side:4s} {ft:20s} n {r['n']:6d} | within-cell hi−lo {r['fake_hi_minus_lo_pp (within cells)']:+6.1f} pp ci90 {r['ci90']} | raw {r['raw_pp']:+6.1f} | eras {r['eras_pp']} | fake lo/hi {r['fake_rate_lo / hi']}")
        out[side] = res
    json.dump({"note": "MINE 2004-12 only, descriptive; hi = top tercile of the feature within its geometry cell (binary: 1 vs 0)", "results": out},
              open(f"{H}/screen_MINE.json", "w"), indent=1, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    {"extract": extract, "features": features, "analyze": analyze}[sys.argv[1]]()
