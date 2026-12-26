"""ROWS_A_HIST stage 4 — 🏆 RS დღე, 523 (ACC# steps) and 📈E1 for both eras.
  🏆 RS დღე  anat_hl rule: ratio = close / sector ETF (data/sector_map.json, SPY fallback), sector-RS = ratio > EWM span 200
             (min 120, adjust False); age = consecutive bars with sector-RS. ETF closes = the 20-year DB (≤ 2021) + the app DB (2022 →),
             so both eras are warmed. Tokens BINNED (the UI prints the exact age): 🏆1-5 · 🏆6-20 · 🏆21-60 · 🏆61+ (RS_AGE_V1 cut at 21).
  523        acc_steps rule: wyc_phase turns to ACC_TR = an onset; onsets within 60 bars of the previous one chain → ACC#1, #2, …
             tokens ACC#1 · ACC#2 · ACC#3 · ACC#4+ on the onset bar. (The row's wy523 swing chips need main's compute_signals pipeline —
             NOT built here.)
  📈E1       hist: earn_timing HIGH events (research_out/earn_stage0_v1) on the bars_hist_2026 frame, AR = (c / c_prev − 1 − SPY) / ATR%_prev,
             E1 = AR ≥ 2.9523 else ER (EARN_E123 / E1_BOOK_V1 construction, research_out/e1_book_v1/shocks.py); dates ≤ 2021-12-31.
             prod: data/e1_events.parquet (the app's nightly store) — e1 → E1, else ER.
usage: backend/.venv/bin/python research_out/rows_a_hist/build_s4.py hist|prod"""
import os
for _v in ("VECLIB_MAXIMUM_THREADS", "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ.setdefault(_v, "1")          # 6 worker processes × BLAS threads oversubscribed the CPU (~70× slower, 2026-11-29)

import os, sys, time, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); RO = f"{ROOT}/research_out"
sys.path.insert(0, f"{ROOT}/backend")
from hist_build import era
ERA = sys.argv[1]; assert ERA in ("hist", "prod")
HDB = era.HDB; ADB = f"{ROOT}/data/studio_analytics.duckdb"
DB = HDB if ERA == "hist" else ADB
LO, HI = (era.LO, era.HI_D) if ERA == "hist" else ("2021-07-01", "2100-01-01")
OUT = os.environ.get("ROWSA_OUT") or (era.TABLE if ERA == "hist" else f"{RO}/cooccur_v3/data_extra/table_parts")
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
from studio.db import UNIVERSE_PRIORITY_SQL as UPS
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB", "Consumer Discretionary": "XLY",
       "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU", "Communication Services": "XLC", "Real Estate": "XLRE"}
rows = []
# ── ETF closes, both DBs ──
etf = []
for db, w in ((era.INDEX_HDB, "date <= '2021-12-31'"), (ADB, "date >= '2022-01-01'")):
    c = duckdb.connect(db, read_only=True)
    etf.append(c.execute(f"select ticker, cast(date as varchar)[:10] d, any_value(close) c from bars where universe = 'index' and ticker in ('SPY',{','.join(repr(v) for v in S2E.values())}) and {w} group by 1, 2").fetchdf()); c.close()
EP = pd.concat(etf).pivot(index="d", columns="ticker", values="c").sort_index()
smap = json.load(open(f"{ROOT}/data/sector_map.json"))
con = duckdb.connect(DB, read_only=True)
B = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, close c, wyc_phase w FROM bars WHERE universe <> 'index'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UPS}) = 1 ORDER BY ticker, date""").fetchdf(); con.close()
if ERA == "prod":
    sys.path.insert(0, H); import warm; B = warm.prepend(B)                # 3-year lake warm-up before the app DB start (warm.py)
log(ERA, "bars", len(B))
for tk, g in B.groupby("ticker", sort=False):
    d = g.d.to_numpy(); cl = g.c.to_numpy(float)
    col = S2E.get(smap.get(tk, ""), "SPY")
    if col not in EP.columns: col = "SPY"
    b = EP[col].reindex(d).to_numpy(float)
    if not np.isfinite(b).sum() and col != "SPY": b = EP["SPY"].reindex(d).to_numpy(float)
    ratio = cl / b
    ema = pd.Series(ratio).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
    sec = (ratio > ema) & ~np.isnan(ema) & ~np.isnan(ratio)
    idx = np.arange(len(sec)); st_ = sec & ~np.r_[False, sec[:-1]]
    age = np.where(sec, idx - np.maximum.accumulate(np.where(st_, idx, 0)) + 1, 0)
    for i in np.flatnonzero(age > 0):
        a = age[i]; rows.append((tk, d[i], "🏆 RS დღე", "🏆1-5" if a <= 5 else "🏆6-20" if a <= 20 else "🏆21-60" if a <= 60 else "🏆61+"))
    w = g.w.to_numpy(object); prev = None; step = 0
    for k in range(len(w)):
        if w[k] == "ACC_TR" and (k == 0 or w[k - 1] != "ACC_TR"):
            step = step + 1 if (prev is not None and k - prev <= 60) else 1; prev = k
            rows.append((tk, d[k], "523", f"ACC#{step}" if step <= 3 else "ACC#4+"))
log("RS age + ACC rows", len(rows))
if ERA == "hist":
    sys.path.insert(0, f"{RO}/protocol_v2")
    import logging; logging.disable(logging.WARNING)
    from book2 import Book2
    bk = Book2(first="2004-01-02", last=era.HI_D, hist="/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet")
    tk = bk.tk; D = bk.D; c = bk.c
    same_prev = np.r_[False, tk[1:] == tk[:-1]]
    spy = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").set_index("d").close
    Dprev = np.r_[np.array([""], dtype=object), D[:-1]]
    spy_r = spy.reindex(D).to_numpy() / spy.reindex(Dprev).to_numpy() - 1
    AR = np.where(same_prev, (c / np.r_[np.nan, c[:-1]] - 1 - spy_r) / np.r_[np.nan, bk.atrp[:-1]], np.nan)
    E = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet"); E = E[E.timing_class == "HIGH"]
    sym = bk.B.sym.to_numpy(); key = pd.Series(np.arange(bk.n), index=pd.MultiIndex.from_arrays([sym, D])); key = key[~key.index.duplicated()]
    r = key.reindex(pd.MultiIndex.from_arrays([E.ticker_asof_event.to_numpy(), E.reaction_session.astype(str).str[:10].to_numpy()])).to_numpy()
    r = r[np.isfinite(r)].astype(np.int64); r = np.unique(r); r = r[np.isfinite(AR[r])]
    if era.FILL:                                       # keyed by symbol here; the E1 extra row (prod: data/e1_events.parquet) gets its own token too
        E1 = era.to_chain(pd.DataFrame({"ticker": sym[r], "date": D[r].astype(str), "row": "📈E1", "token": np.where(AR[r] >= 2.9523, "E1", "ER")}))
        E2 = E1.assign(row="E1", token=E1.token.map({"E1": "E1", "ER": "earn-react"}))
        rows += list(pd.concat([E1, E2])[["ticker", "date", "row", "token"]].itertuples(index=False, name=None))
    else:
        for i in r: rows.append((tk[i], D[i], "📈E1", "E1" if AR[i] >= 2.9523 else "ER"))
    log("E1 hist events", len(r), "E1", int((AR[r] >= 2.9523).sum()))
else:
    e = pd.read_parquet(f"{ROOT}/data/e1_events.parquet")
    for t_, d_, e1 in zip(e.ticker, e.d.astype(str).str[:10], e.e1.astype(bool)): rows.append((t_, d_, "📈E1", "E1" if e1 else "ER"))
import glob as _g
for _f in _g.glob(f"{OUT}/{'rowsA_s4_'}*.parquet"): os.remove(_f)                     # own parts only
df = pd.DataFrame(rows, columns=["ticker", "date", "row", "token"]); df = df[(df.date >= LO) & (df.date <= HI)]
df.to_parquet(f"{OUT}/rowsA_s4_0000.parquet", index=False)
log("end", ERA, df.groupby("row").size().to_dict())
