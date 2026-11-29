"""ROWS_A_HIST stage 7 (group B, 2026-11-30, user "gaagrzele b") — the 20-year (hist) era of the intraday-built daily rows:
  🔄%            turn_pct_build.frame/build (TURN_PCT_V1 p0 + TURN_BOOST_V1 turn_plus) on the 20-year 15m / 1h / 4h stores + 1D DB
  🔄30m / 🔄1H    cooccur_v3/build_extra_rows.tf (15m bars summed into 30 / 60-minute blocks → tf_state_codes / tf_turn_pct / turn_plus tf model)
  💥30m / 💥1H    the same blocks → lib/vol15.js VOL_TH zones / O≥lime / M>sky / C>1.3× norm (build_extra_rows.tf)
  RITA          backend/rita.compute (1D + 4H + 1H), as rita_build.py
  💥15m / 🎨15m   v15_turn20_v1/data/v15_norms.parquet (ALREADY 2003-26 from the 1m archive, keys match the lake 100 %) → the
                build_table_marks.vol15 tokens and the cooccur_v3 EXTRA 🎨15m SQL, unchanged except the date window
Every rule is the app's own code (imported) or copied verbatim from the prod builder named above. Prod keeps its stores.
Inputs (read-only): hist 1D DB, /Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_{15m,1h,4h}.duckdb (UTC, regular session,
26 × 15m bins, same ticker ids as the hist 1D DB — lake key match 100 %).
Output: cooccur_v3/data_extra/table_parts_hist/rowsB_s7_*.parquet (ticker, date, row, token), dates 2004-01-02 … 2021-12-31.
usage: backend/.venv/bin/python research_out/rows_a_hist/build_s7.py hist [--tickers A,B] [--out DIR]
"""
import os
for _v in ("VECLIB_MAXIMUM_THREADS", "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ.setdefault(_v, "1")

import sys, time, glob
from multiprocessing import Pool
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); BK = f"{ROOT}/backend"
sys.path.insert(0, BK); os.chdir(BK)
ERA = sys.argv[1]; assert ERA == "hist", "stage 7 writes the hist era only (prod = the app's stores)"
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
IDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_{tf}.duckdb"
LO, HI = "2004-01-02", "2021-12-31"
OUT = sys.argv[sys.argv.index("--out") + 1] if "--out" in sys.argv else f"{ROOT}/research_out/cooccur_v3/data_extra/table_parts_hist"
V15 = f"{ROOT}/research_out/v15_turn20_v1/data/v15_norms.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
# lib/vol15.js VOL_TH (copied from build_extra_rows.py, which copied the JS — the JS file is the source of truth)
VOL_TH = {"30m": dict(O_blue=3.81, M_blue=2.07, C_blue_fallback=2.99, dl_zone=0.25, dlo_zone=0.2, O_lime=2.62, M_sky=2.25),
          "1h": dict(O_blue=3.29, M_blue=1.55, C_blue_fallback=1.57, dl_zone=0.09, dlo_zone=0.13, O_lime=2.35, M_sky=1.64)}


def _con15(tks):
    c = duckdb.connect(); c.execute(f"ATTACH '{IDB.format(tf='15m')}' AS q (READ_ONLY)")
    c.register("tk", pd.DataFrame({"ticker": tks}))
    c.execute("CREATE TEMP VIEW bars AS SELECT b.* FROM q.bars b JOIN tk USING (ticker)")
    return c


def _v15(c):
    """turn_pct_build.frame()'s 15m SQL, verbatim."""
    V = c.execute("""
        WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars WHERE volume > 0),
        g AS (SELECT ticker, d, min(t) tf, max(t) tl, count(*) n, sum(v) sv,
                     arg_min(v, t) vf, arg_max(v, t) vl FROM b GROUP BY ticker, d HAVING count(*) >= 3),
        mm AS (SELECT b.ticker, b.d, max(b.v) midmax FROM b JOIN g USING (ticker, d)
               WHERE b.t > g.tf AND b.t < g.tl GROUP BY b.ticker, b.d)
        SELECT g.ticker, CAST(g.d AS VARCHAR) d,
               g.vf / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) o,
               g.vl / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) c,
               mm.midmax / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) m
        FROM g LEFT JOIN mm USING (ticker, d) ORDER BY g.ticker, g.d""").fetchdf()
    V = V.sort_values(["ticker", "d"]).reset_index(drop=True)
    gc = V.groupby("ticker", sort=False).c
    V["crel"] = V.c / gc.transform(lambda s: s.shift(1).rolling(60, min_periods=40).median())
    V["cp"] = gc.shift(1)
    return V


def _vblk(c, mins):
    """build_extra_rows.tf()'s 30 / 60-minute block SQL, verbatim."""
    q = c.execute(f"""
            WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars WHERE volume > 0),
            f AS (SELECT ticker, d, min(t) t0 FROM b GROUP BY ticker, d),
            k AS (SELECT b.ticker, b.d, date_diff('minute', f.t0, b.t) // {mins} blk, sum(b.v) v
                  FROM b JOIN f USING (ticker, d) GROUP BY 1, 2, 3),
            g AS (SELECT ticker, d, count(*) n, sum(v) sv, arg_min(v, blk) vf, arg_max(v, blk) vl, min(blk) b0, max(blk) b1
                  FROM k GROUP BY 1, 2 HAVING count(*) >= 3),
            mm AS (SELECT k.ticker, k.d, max(k.v) midmax FROM k JOIN g USING (ticker, d) WHERE k.blk > g.b0 AND k.blk < g.b1 GROUP BY 1, 2)
            SELECT g.ticker, CAST(g.d AS VARCHAR) d,
                   g.vf / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) o,
                   g.vl / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) c,
                   mm.midmax / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) m
            FROM g LEFT JOIN mm USING (ticker, d) ORDER BY g.ticker, g.d""").fetchdf()
    q = q[(q.o > 0) & (q.c > 0) & q.m.notna()].reset_index(drop=True)
    gc = q.groupby("ticker", sort=False).c
    q["crel"] = q.c / gc.transform(lambda s: s.shift(1).rolling(60, min_periods=40).median())
    q["cp"] = gc.shift(1)
    return q


def _daily(tks):
    from studio.db import UNIVERSE_PRIORITY_SQL as UPS
    con = duckdb.connect(HDB, read_only=True)
    try:
        con.register("tk", pd.DataFrame({"ticker": tks}))
        return con.execute(f"""SELECT b.ticker, CAST(b.date AS VARCHAR)[:10] d, b.open, b.high, b.low, b.close, b.volume, b.atr_14, b.rsi_14,
                      coalesce(b.rsi2_state, '') rsi2, b.cci_20 FROM bars b JOIN tk USING (ticker) WHERE b.universe <> 'index'
                      QUALIFY row_number() OVER (PARTITION BY b.ticker, b.date ORDER BY {UPS}) = 1
                      ORDER BY b.ticker, b.date""").fetchdf()
    finally:
        con.close()


def _intra_day(tf, tks):
    import turn_pct as tp
    c = duckdb.connect(); c.execute(f"ATTACH '{IDB.format(tf=tf)}' AS q (READ_ONLY)")
    c.register("tk", pd.DataFrame({"ticker": tks}))
    c.execute("CREATE TEMP VIEW bars AS SELECT b.* FROM q.bars b JOIN tk USING (ticker)")
    I = c.execute(tp.INTRADAY_DAY_SQL.format(where="TRUE")).fetchdf()
    R = c.execute("SELECT ticker, CAST(date AS VARCHAR) ts, open o, high h, low l, close c FROM bars ORDER BY ticker, date").fetchdf()
    c.close()
    bars = {t: {"d": g.ts.str[:10].to_numpy(), "o": g.o.to_numpy(float), "h": g.h.to_numpy(float), "l": g.l.to_numpy(float),
                "c": g.c.to_numpy(float)} for t, g in R.groupby("ticker", sort=False)}
    return I.rename(columns={k: f"{k}_{tf}" for k in ("rsi_last", "green_last", "rsi_min", "rev")}), bars


def _bins(v, nm):
    v = np.asarray(v, float)
    return np.where(v >= 50, f"{nm}≥50", np.where(v >= 40, f"{nm}40-49", np.where(v >= 30, f"{nm}30-39", "")))


def work(args):
    k, tks = args
    import logging; logging.disable(logging.WARNING)
    import turn_pct as tp, rita
    parts = []
    add = lambda tk, d, row, tok, m: parts.append(pd.DataFrame({"ticker": np.asarray(tk)[m], "date": np.asarray(d)[m], "row": row,
                                                                "token": np.asarray(tok, dtype=object)[m]}))
    c = _con15(tks); V = _v15(c); Q = {"30m": _vblk(c, 30), "1h": _vblk(c, 60)}; c.close()
    V["state"] = tp.state_codes(V.o, V.c, V.m, V.crel, V.cp)
    D = _daily(tks)
    if D.empty:
        return k, 0, {}
    D["st"] = np.concatenate([tp.location_codes(g.high.to_numpy(), g.low.to_numpy(), g.close.to_numpy())
                              for _, g in D.groupby("ticker", sort=False)])
    D["pc"] = D.groupby("ticker", sort=False).close.shift(1)
    I1, B1 = _intra_day("1h", tks); I4, B4 = _intra_day("4h", tks)
    DI = D.merge(I1, on=["ticker", "d"], how="left").merge(I4, on=["ticker", "d"], how="left")
    # 🔄% — turn_pct_build.frame() + build()
    X = DI.merge(V[["ticker", "d", "state"]], on=["ticker", "d"], how="inner").reset_index(drop=True)
    if len(X):
        X["p0"], X["base"] = tp.turn_p(X.st.to_numpy(), X.state.to_numpy())
        F = tp.plus_features(X.open, X.high, X.low, X.close, X.pc, X.atr_14, X.rsi_14, X.rsi2, X.cci_20,
                             X.rsi_last_1h, X.rsi_last_4h, X.rsi_min_1h, X.rev_1h, X.rev_4h, X.green_last_1h)
        X = pd.concat([X[["ticker", "d", "close", "st", "state", "p0", "base"]], F], axis=1).dropna(subset=["p0"]).reset_index(drop=True)
        tpct = np.round(X.p0 * 100)
        pp, _ = tp.turn_plus(X.st.to_numpy(), X.p0.to_numpy(), X)
        for nm, v in (("pct", tpct), ("plus", pd.array(pp, dtype="Float64").to_numpy(float, na_value=np.nan))):
            t = _bins(v, nm); add(X.ticker, X.d, "🔄%", t, t != "")
    # 💥30m/1H + 🔄30m/1H — build_extra_rows.tf()
    for tf_, q in Q.items():
        T = VOL_TH[tf_]; r2 = lambda x: np.round(x.to_numpy(float), 2)
        o, cc, m = r2(q.o), r2(q.c), r2(q.m); dl = np.round(m - cc, 2); dlo = np.round(o - m, 2)
        light = np.where(q.crel.notna(), q.crel < 0.8, cc < T["C_blue_fallback"])
        blue = (o >= T["O_blue"]) & (m >= T["M_blue"]) & light
        inD = np.abs(dl) <= T["dl_zone"]; inDO = np.abs(dlo) <= T["dlo_zone"]
        zone = np.where(blue, "b🟦", np.where(inD & inDO, "o🟧", np.where(inD, "f🟪", "")))
        lab = "💥30m" if tf_ == "30m" else "💥1H"
        for tok, msk in (("zone", zone != ""), ("O≥lime", o >= T["O_lime"]), ("M>sky", m > T["M_sky"]), ("C>1.3× norm", (q.crel > 1.3).to_numpy())):
            add(q.ticker, q.d, lab, zone if tok == "zone" else np.full(len(q), tok, dtype=object), msk)
        X = DI.merge(q[["ticker", "d", "o", "c", "m", "crel", "cp"]], on=["ticker", "d"], how="inner").reset_index(drop=True)
        if not len(X):
            continue
        sx = tp.tf_state_codes(X.o, X.c, X.m, X.crel, X.cp, tf_)
        st = X.st.to_numpy()
        p, _, _ = tp.tf_turn_pct(st, sx, tf_)
        Fx = tp.plus_features(X.open, X.high, X.low, X.close, X.pc, X.atr_14, X.rsi_14, X.rsi2, X.cci_20, X.rsi_last_1h,
                              X.rsi_last_4h, X.rsi_min_1h, X.rev_1h, X.rev_4h, X.green_last_1h)
        pt = tp.tf_turn_p(st, sx, tf_)
        pq, _ = tp.turn_plus(st, pt, Fx, model=tp.plus_tf_model()[tf_])
        lab = "🔄30m" if tf_ == "30m" else "🔄1H"
        for nm, v in (("pct", np.asarray(p, float)), ("plus", np.asarray(pq, float))):
            t = _bins(v, nm); add(X.ticker, X.d, lab, t, t != "")
    # RITA — rita_build.main()
    rt, rd, rc = [], [], []
    for tk, g in D.groupby("ticker", sort=False):
        ev = rita.compute(g.d.to_numpy(), g.open.to_numpy(float), g.high.to_numpy(float), g.low.to_numpy(float),
                          g.close.to_numpy(float), g.volume.to_numpy(float), B4.get(tk), B1.get(tk))
        for d, e in zip(g.d.to_numpy(), ev):
            for code in (e or []):
                rt.append(tk); rd.append(d); rc.append(code)
    if rt:
        parts.append(pd.DataFrame({"ticker": rt, "date": rd, "row": "RITA", "token": rc}))
    df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=["ticker", "date", "row", "token"])
    df["date"] = df.date.astype(str).str[:10]
    df = df[(df.date >= LO) & (df.date <= HI)]
    df.to_parquet(f"{OUT}/rowsB_s7_{k:04d}.parquet", index=False)
    return k, len(df), df.row.value_counts().to_dict()


def vol15_hist(tks=None):
    """💥15m (build_table_marks.vol15 tokens) + 🎨15m (cooccur_v3 EXTRA SQL) from the 20-year v15_norms."""
    c = duckdb.connect()
    w = f"d between '{LO}' and '{HI}'" + (" and sym in (" + ",".join(f"'{t}'" for t in tks) + ")" if tks else "")
    V = c.execute(f"select sym ticker, d date, o, m, c, crel from '{V15}' where {w} and o is not null and m is not null and c is not null").fetchdf()
    pk = np.maximum.reduce([V.o, V.m, V.c])
    toks = [("O≥3 lime", V.o >= 3.0), ("M>3.3 sky", V.m > 3.3), ("C>1.3× norm amber", V.crel > 1.3),
            ("peak<2.5", pk < 2.5), ("peak2.5-4", (pk >= 2.5) & (pk < 4)), ("peak4-6", (pk >= 4) & (pk < 6)), ("peak≥6", pk >= 6)]
    parts = [pd.DataFrame({"ticker": V.ticker[m], "date": V.date[m], "row": "💥15m", "token": t}) for t, m in toks]
    G = c.execute(f"""select sym ticker, d date, unnest(list_filter([
        case when o >= 4.5 and m >= 3.0 and (case when crel is not null then crel < 0.8 else c < 4.0 end) then 'b🟦' end,
        case when oq is not null and mq is not null and crel < 0.8 and o >= oq and m >= mq then 'r🩵' end,
        case when round(m - c, 1) >= 0 and not (abs(round(m - c, 1)) <= 0.8 and abs(round(o - m, 1)) <= 0.8) and crel < 0.8 then 'f🟪' end,
        case when abs(round(m - c, 1)) <= 0.8 and abs(round(o - m, 1)) <= 0.8 then 'y🟨' end], x -> x is not null)) token
        from '{V15}' where {w} and o is not null and m is not null and c is not null""").fetchdf()
    G["row"] = "🎨15m"; parts.append(G[["ticker", "date", "row", "token"]])
    df = pd.concat(parts, ignore_index=True); df["date"] = df.date.astype(str).str[:10]
    df.to_parquet(f"{OUT}/rowsB_s7_v15.parquet", index=False)
    log("v15 rows", df.row.value_counts().to_dict())


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    con = duckdb.connect(HDB, read_only=True)
    tks = con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' ORDER BY 1").fetchdf().ticker.tolist(); con.close()
    sel = None
    if "--tickers" in sys.argv:
        tks = sel = sys.argv[sys.argv.index("--tickers") + 1].split(",")
    else:
        for _f in glob.glob(f"{OUT}/rowsB_s7_*.parquet"): os.remove(_f)
    vol15_hist(sel)
    chunks = [(k, tks[i:i + 100]) for k, i in enumerate(range(0, len(tks), 100))]
    log("hist tickers", len(tks), "chunks", len(chunks))
    tot = {}
    with Pool(1 if sel else 5) as pool:
        for j, (k, n, vc) in enumerate(pool.imap_unordered(work, chunks), 1):
            for r, x in vc.items(): tot[r] = tot.get(r, 0) + x
            if j % 10 == 0: log("chunk", j, tot)
    log("end hist", tot)
