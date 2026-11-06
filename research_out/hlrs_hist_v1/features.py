"""HLRS_HIST_V1 — features, NO outcomes. Rebuilds ▽△ Bottom-Anatomy and HL💪🏆 for 2003-21 from the Massive 1-minute archive
the way the app builds them on 2021-26 (backend/anatomy_build.py + backend/anat_hl.py, definitions unchanged):

  intraday  1m (split-adjusted, regular session 09:30-16:00 America/New_York) → 1H bars (09:30, 10:30 … 15:30 buckets) and 15m
            bars; T/Z codes = signal_engine.compute_signals on each series' own continuous bars (the app's stored 1H/15m T/Z agree
            with this engine on ~95 % of bars, AAPL check 2026-11-06); session shape exactly as anatomy_build._hourly / _m15
  daily     rename-stitched frame (chain = ticker); rows with close >= 5 (anatomy_build PX_MIN) → location_axis (imported),
            up, 💪 rs = close/SPY above its EMA (alpha 2/201, >= 120 bars); SPY + sector ETFs from the hist DB (2003-21),
            data/etf_px.parquet after 2021-07
  verdict   rev / shake / cont / '' — anatomy_build.build, unchanged
  HL💪🏆     anat_hl.compute: bottom = v in (rev, shake) AND 💪 AND 🏆 (close / sector ETF > EWM span 200, min 120; sector from
            data/sector_map.json, SPY when the name has no sector or the ETF has no price yet — XLC before 2018, XLRE before 2015,
            every delisted name); HL at t = bottom[t] AND a bottom in t-30 .. t-10 (bars of the full daily series) AND
            low[t] > the lowest low of those; pct = low[t] / that low - 1; '+10%+' when pct >= 10
Outputs data/sessions_<src>.parquet, data/anat_<src>.parquet (series, d, v, rs), data/hl_<src>.parquet (ticker, series, sym, d,
hl, pct). src = A (2003-21, the study) or B22 (2022 sample of 1,000 prod tickers — data contract only).
usage: backend/.venv/bin/python research_out/hlrs_hist_v1/features.py [A|B22] [intraday|daily|all]"""
import os, sys, json, time
from multiprocessing import Pool
import numpy as np, pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); DD = f"{H}/data"; os.makedirs(DD, exist_ok=True)
ROOT = os.path.dirname(os.path.dirname(H)); sys.path.insert(0, os.path.join(ROOT, "backend"))
M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
HISTDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
ABSZ = ("Z1", "Z1G", "Z2", "Z2G", "Z5", "Z9", "Z10", "Z11")
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
       "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU",
       "Communication Services": "XLC", "Real Estate": "XLRE"}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)


def _bars(glob_):
    import duckdb
    c = duckdb.connect(); c.execute("SET TimeZone='America/New_York'"); c.execute("SET threads=1")
    q = f"""with m as (select t, o, h, l, c, v, to_timestamp(t / 1000) ts from read_parquet('{glob_}')),
            r as (select *, hour(ts) * 60 + minute(ts) - 570 mm, cast(ts as date) d from m)
            select d, mm // {{w}} b, arg_min(o, t) "open", max(h) "high", min(l) "low", arg_max(c, t) "close", sum(v) "volume"
            from r where mm between 0 and 389 group by d, b order by d, b"""
    h1 = c.execute(q.replace("{w}", "60")).fetchdf(); m15 = c.execute(q.replace("{w}", "15")).fetchdf()
    return h1, m15


def _tz(df):
    from signal_engine import compute_signals
    r = compute_signals(df[["open", "high", "low", "close"]].copy())
    name = r["sig_name"].astype(str).to_numpy()
    return (r["is_bull"].to_numpy(bool) & pd.Series(name).str.startswith("T").to_numpy()), (r["is_bear"].to_numpy(bool) & np.isin(name, ABSZ))


def one(args):
    series, glob_ = args
    try:
        h1, m15 = _bars(glob_)
    except Exception as e:
        return series, None, str(e)[:120]
    if len(h1) < 40:
        return series, None, "short"
    # ── 1H session shape (anatomy_build._hourly) ──
    isT, isZ = _tz(h1)
    v = h1.volume.astype(float); vb = v.rolling(20, min_periods=20).mean().to_numpy(); vs = v.rolling(20, min_periods=20).std(ddof=0).to_numpy()
    hv = np.where(np.isnan(vb), False, v.to_numpy() >= vb + vs)
    h1 = h1.assign(isT=isT, isZ=isZ, hv=hv); g = h1.groupby("d", sort=True)
    m = g.size(); rn = g.cumcount().to_numpy(); mm = h1.d.map(m).to_numpy(); third = np.maximum(1, mm // 3)
    first = rn < third; last = rn >= mm - third
    lo_rn = g.low.transform(lambda s: int(np.argmin(s.to_numpy()))).to_numpy()
    agg = pd.DataFrame({"d": h1.d, "zf": h1.isZ & first, "tl": h1.isT & last, "thv": h1.isT & h1.hv & last}).groupby("d").any()
    S = pd.DataFrame({"m1h": m, "d_hi": g.high.max(), "d_lo": g.low.min(), "d_c": g.close.last(), "o0": g.open.first(),
                      "z1h": g.isZ.sum(), "t1h": g.isT.sum(), "lo_rn": pd.Series(lo_rn).groupby(h1.d.to_numpy()).first()})
    rng = S.d_hi - S.d_lo; pos_c = np.where(rng > 0, (S.d_c - S.d_lo) / rng.replace(0, np.nan), np.nan)
    S["low_early"] = S.lo_rn <= (S.m1h - 1) / 2.0
    S["close_upper"] = np.where(rng > 0, pos_c >= 0.5, False); S["close_weak"] = np.where(rng > 0, pos_c <= 0.40, False)
    S["z_first_t_last"] = agg.zf & agg.tl; S["down_day"] = S.d_c < S.o0; S["t_close_hv_1h"] = agg.thv
    # ── 15m absorption + late hi-vol T (anatomy_build._m15) ──
    isT15, isZ15 = _tz(m15)
    v15 = m15.volume.astype(float); vm = v15.rolling(21, min_periods=1).mean().to_numpy(); vsd = v15.rolling(21, min_periods=1).std(ddof=0).fillna(0).to_numpy()
    g15 = m15.groupby("d", sort=True); rn1 = g15.cumcount().to_numpy() + 1; m15n = m15.d.map(g15.size()).to_numpy()
    late = (rn1 > m15n - np.ceil(m15n / 3.0)) & isT15 & (v15.to_numpy() > vm + vsd)
    Z = pd.DataFrame({"d": m15.d, "z15": isZ15.astype(int), "t15hv": late}).groupby("d").agg(z15=("z15", "sum"), t15hv=("t15hv", "any"))
    S = S.join(Z, how="left"); S["z15"] = S.z15.fillna(0).astype(int); S["t15hv"] = S.t15hv.fillna(False).astype(bool)
    S = S.drop(columns=["d_hi", "d_lo", "d_c", "o0", "lo_rn"]).reset_index().rename(columns={"index": "d"})
    S["d"] = S.d.astype(str); S.insert(0, "series", series)
    return series, S, None


def intraday(src):
    if src == "A":
        S = sorted(x for x in os.listdir(f"{M1}/A") if not x.startswith("ETF_"))
        jobs = [(s, f"{M1}/A/{s}/*.parquet") for s in S]
    else:                                                                       # B22: 1,000 random prod tickers, 2021-07..2022-12 (warm-up + contract)
        S = sorted(x for x in os.listdir(f"{M1}/B") if not x.startswith("ETF_") and os.path.exists(f"{M1}/B/{x}/2022.parquet"))
        S = sorted(np.random.default_rng(20261124).choice(S, 1000, replace=False).tolist())
        jobs = [(s, f"{M1}/B/{s}/2022.parquet") for s in S]
    log(src, "series", len(jobs)); parts, bad = [], {}
    with Pool(8) as P:
        for i, (s, out, err) in enumerate(P.imap_unordered(one, jobs, chunksize=4)):
            if out is not None:
                parts.append(out)
            else:
                bad[s] = err
            if (i + 1) % 500 == 0:
                log(f"{i + 1}/{len(jobs)}")
    X = pd.concat(parts, ignore_index=True); X.to_parquet(f"{DD}/sessions_{src}.parquet", index=False)
    json.dump({"series": len(jobs), "built": len(parts), "failed": bad}, open(f"{DD}/sessions_{src}.json", "w"), indent=0)
    log(src, "sessions", len(X), "failed", len(bad))


def _etf():
    import duckdb
    c = duckdb.connect(HISTDB, read_only=True)
    E = c.execute("select cast(date as varchar)[:10] d, ticker, any_value(close) c from bars where ticker in ('SPY','XLK','XLV','XLF','XLI','XLB','XLY','XLP','XLE','XLU','XLRE','XLC') group by 1, 2").fetchdf()
    px = E.pivot(index="d", columns="ticker", values="c")
    p2 = pd.read_parquet(os.path.join(ROOT, "data", "etf_px.parquet")); p2.index = p2.index.astype(str).str[:10]
    return pd.concat([px, p2[~p2.index.isin(px.index)]]).sort_index()


def daily(src):
    from anatomy_build import location_axis
    I = pd.read_parquet(f"{DD}/sessions_{src}.parquet")
    keep = I.series.unique()
    import duckdb
    lo, hi = ("2003-01-01", "2021-12-31") if src == "A" else ("2021-01-01", "2022-12-31")
    col = "series" if src == "A" else "sym"
    F = duckdb.sql(f"select ticker, series, sym, d, open, high, low, close from '{STITCHED}' where d between '{lo}' and '{hi}'").df()
    F = F[F[col].isin(keep)].sort_values(["ticker", "d"]).reset_index(drop=True); F["key"] = F[col]
    px = _etf(); spy = px["SPY"]
    # 💪 rs + location on close >= 5 rows (anatomy_build._daily)
    D5 = F[F.close >= 5.0].rename(columns={"d": "session"}).reset_index(drop=True)
    D5["held"], D5["key5"], D5["pos"] = location_axis(D5)
    D5["up"] = D5.close.to_numpy() >= D5.open.to_numpy()
    ratio = D5.close.to_numpy(float) / D5.session.map(spy).to_numpy(float); a = 2.0 / 201; rs = np.zeros(len(D5), bool)
    tk = D5.ticker.to_numpy(); prev = None; cnt = 0; cur = None
    for i in range(len(D5)):
        if cur != tk[i]:
            cur, prev, cnt = tk[i], None, 0
        r = ratio[i]
        if r == r:
            prev = r if prev is None else a * r + (1 - a) * prev; cnt += 1
            if cnt >= 120 and r > prev:
                rs[i] = True
    D5["rs"] = rs
    X = D5.merge(I.rename(columns={"series": "key", "d": "session"}), on=["key", "session"], how="inner")
    X["a_loc"] = X.held.astype(int) + X.key5.astype(int)
    X["a_abs"] = (X.z1h >= 1).astype(int) + (X.z1h >= 3).astype(int) + (X.z15 >= 4).astype(int)
    X["a_rev"] = X.low_early.astype(int) + X.close_upper.astype(int) + X.z_first_t_last.astype(int)
    at_floor = X.held.to_numpy() | ((X.pos.to_numpy() < 0.40) & (X.key5.to_numpy() | (X.a_abs.to_numpy() >= 2)))
    thv = X.t_close_hv_1h.to_numpy() | X.t15hv.to_numpy()
    rev = at_floor & (X.a_abs.to_numpy() >= 1) & (X.a_rev.to_numpy() >= 2)
    shake = at_floor & X.down_day.to_numpy() & X.close_weak.to_numpy() & thv & ~rev
    cont = (X.pos.to_numpy() >= 0.6) & X.up.to_numpy() & X.close_upper.to_numpy() & (X.t1h.to_numpy() >= X.z1h.to_numpy()) & ~X.held.to_numpy() & ~rev & ~shake
    v = np.full(len(X), "", dtype=object); v[cont] = "cont"; v[shake] = "shake"; v[rev] = "rev"; X["v"] = v
    X["s"] = X.a_loc + X.a_abs + X.a_rev
    AN = X[["ticker", "key", "sym", "session", "v", "s", "rs"]].rename(columns={"session": "d"}); AN.to_parquet(f"{DD}/anat_{src}.parquet", index=False)
    log(src, "anatomy rows", len(AN), AN.v.value_counts().to_dict(), "rs", round(float(AN.rs.mean()), 3))
    # HL💪🏆 (anat_hl.compute) on the full daily series of each chain
    sm = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))
    am = AN.set_index(["ticker", "d"])
    vv = am.v.reindex(pd.MultiIndex.from_arrays([F.ticker, F.d])).fillna("").to_numpy()
    rr = am.rs.reindex(pd.MultiIndex.from_arrays([F.ticker, F.d])).fillna(False).to_numpy(bool)
    sec = np.zeros(len(F), bool); out = []
    for t_, g in F.groupby("ticker", sort=False):
        ix = g.index.to_numpy(); et = S2E.get(sm.get(str(g.sym.iloc[-1]), ""), None)
        b = g.d.map(px[et]).to_numpy(float) if (et and et in px.columns) else np.full(len(g), np.nan)
        b = np.where(np.isnan(b), g.d.map(spy).to_numpy(float), b)               # SPY where no sector / ETF not yet listed
        ratio = g.close.to_numpy(float) / b
        ema = pd.Series(ratio).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
        sec[ix] = (ratio > ema) & ~np.isnan(ema) & ~np.isnan(ratio)
        bottom = np.isin(vv[ix], ["rev", "shake"]) & rr[ix] & sec[ix]; low = g.low.to_numpy(float)
        for i in np.flatnonzero(bottom):
            lo_j, hi_j = max(0, i - 30), i - 10
            if hi_j < lo_j:
                continue
            cand = [j for j in range(lo_j, hi_j + 1) if bottom[j]]
            if cand:
                j = min(cand, key=lambda q: low[q]); pct = 100 * (low[i] / low[j] - 1)
                out.append((t_, g.series.iat[i], g.sym.iat[i], g.d.iat[i], bool(low[i] > low[j]), round(pct, 2)))
    HL = pd.DataFrame(out, columns=["ticker", "series", "sym", "d", "hl", "pct"]); HL.to_parquet(f"{DD}/hl_{src}.parquet", index=False)
    log(src, "HL rows", int(HL.hl.sum()), "HL +10%+", int((HL.hl & (HL.pct >= 10)).sum()), "LL", int((~HL.hl).sum()),
        "by year +10", HL[HL.hl & (HL.pct >= 10)].d.str[:4].value_counts().sort_index().to_dict())


if __name__ == "__main__":
    src = sys.argv[1] if len(sys.argv) > 1 else "A"; what = sys.argv[2] if len(sys.argv) > 2 else "all"
    if what in ("intraday", "all"):
        intraday(src)
    if what in ("daily", "all"):
        daily(src)
