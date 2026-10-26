"""GATES_HIST_V1b — build the phase-1b stores for 2003-2021 in an ISOLATED data dir (never touches production data/):
  hist_data/ = symlinks studio_analytics.duckdb → 20-year 1D DB (now with SPY/ETF 'index' rows), studio_{1h,15m,4h}.duckdb →
  hist intraday v2 DBs; anatomy_build (DATA_DIR env) → hist_data/anatomy_signals.parquet; turn_pct_build (OUT patched) →
  hist_data/turn_pct.parquet; MTF REV store (same REV definition as mtf_rev_build/_mtf_echo_map, full history, no gaps
  in the hist DBs → covered = mature after REV_MIN bars) → hist_data/mtf_rev_signals.parquet; evidence_build (DATA/OUT
  patched, Edge hits = EDGE_HIST_V1+V2 fires) → hist_data/evidence.parquet. Outcome-free.
usage (from backend/): SACHOKI_DATA_DIR=<hist_data> STUDIO_DB_PATH=<hist DB> .venv/bin/python ../research_out/gates_hist_v1b/build_stores.py"""
import os, sys, time, shutil
HD = "/Volumes/QUANT_RESEARCH/source_data/hist_1d"; HDATA = f"{HD}/hist_data"
assert os.environ.get("SACHOKI_DATA_DIR") == HDATA, "run with SACHOKI_DATA_DIR=hist_data"
B = "/Users/sachoki/Desktop/sachoki-desktop/backend"; sys.path.insert(0, B); os.chdir(B)
import numpy as np, pandas as pd, duckdb
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

import anatomy_build
assert anatomy_build.OUT.startswith(HDATA), anatomy_build.OUT
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fast_hourly import make_hourly          # vectorised, ticker-chunked _hourly (100 % parity on production)
anatomy_build._hourly = make_hourly(f"{HDATA}/studio_1h.duckdb", anatomy_build.ABSZ)
if not os.path.exists(anatomy_build.OUT):
    anatomy_build.build(log=log)
log("anatomy done")

import turn_pct_build
turn_pct_build.OUT = f"{HDATA}/turn_pct.parquet"
from studio.paths import ANALYTICS_DB; assert ANALYTICS_DB.startswith(HDATA), ANALYTICS_DB
if not os.path.exists(turn_pct_build.OUT):
    turn_pct_build.build()
log("turn_pct done")

REV_MIN = 30
def rev_days(tf):
    con = duckdb.connect(f"{HDATA}/studio_{tf}.duckdb", read_only=True)
    tks = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars ORDER BY 1").fetchall()]
    out = []
    for i0 in range(0, len(tks), 300):
        sub = tks[i0:i0 + 300]; ph = ",".join("?" * len(sub))
        df = con.execute(f"SELECT ticker, date, close FROM bars WHERE ticker IN ({ph}) ORDER BY ticker, date", sub).fetchdf()
        for tk, g in df.groupby("ticker", sort=False):
            c_all = g["close"].astype(float).reset_index(drop=True)
            d = c_all.diff(); up = d.clip(lower=0); dn = (-d).clip(lower=0)
            ru = up.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean(); rd = dn.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean()
            rsi_all = (100 - 100 / (1 + ru / rd.replace(0, 1e-10))).round(1)
            keep = (c_all >= 5).to_numpy(); idx = np.flatnonzero(keep)
            rev = np.zeros(len(g), bool); mature = np.arange(len(g)) >= REV_MIN
            if len(idx) >= 6:
                c = c_all.to_numpy()[keep]; r = rsi_all.to_numpy()[keep]
                m5 = pd.Series(r).rolling(5, min_periods=2).min().shift(1).to_numpy()
                upc = np.r_[False, c[1:] > c[:-1]]; ri = np.r_[False, r[1:] > r[:-1]]
                mm = (m5 < 38) & (r >= 30) & (r <= 55) & upc & ri; mm[np.isnan(m5)] = False
                rev[idx] = mm
            day = pd.to_datetime(g["date"]).dt.date.to_numpy()
            t = pd.DataFrame({"day": day, "rev": rev, "mature": mature}).groupby("day").agg(rev=("rev", "max"), mature=("mature", "max"))
            t["ticker"] = tk; out.append(t.reset_index())
        log(f"  rev {tf} {min(i0 + 300, len(tks))}/{len(tks)}")
    con.close()
    R = pd.concat(out, ignore_index=True); R[f"covered_{tf}"] = True
    return R.rename(columns={"rev": f"rev_{tf}", "mature": f"mature_{tf}"})
F = {} if os.path.exists(f"{HDATA}/mtf_rev_signals.parquet") else {tf: rev_days(tf) for tf in ("4h", "1h", "15m")}
if F:
  M = F["4h"].merge(F["1h"], on=["ticker", "day"], how="outer")
  for tf in ("4h", "1h"):
      for col in (f"covered_{tf}", f"mature_{tf}"): M[col] = M[col].fillna(False).astype(bool)
      M[f"rev_{tf}"] = M[f"rev_{tf}"].where(M[f"covered_{tf}"] & M[f"mature_{tf}"], other=pd.NA).astype("boolean")
  M = M.rename(columns={"day": "date"})[["ticker", "date", "rev_4h", "rev_1h", "covered_4h", "covered_1h", "mature_4h", "mature_1h"]]
  M.to_parquet(f"{HDATA}/mtf_rev_signals.parquet", index=False)
  E15 = F["15m"].rename(columns={"day": "date"})[["ticker", "date", "rev_15m", "mature_15m"]]
  E15.to_parquet(f"{HDATA}/rev_15m.parquet", index=False)
  log("mtf rev done", len(M))

import evidence_build
evidence_build.DATA = HDATA; evidence_build.OUT = f"{HDATA}/evidence.parquet"
FI = pd.concat([pd.read_parquet(f"/Users/sachoki/Desktop/sachoki-desktop/research_out/{v}/fires.parquet", columns=["ticker", "d"])
                for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
evidence_build._edge_hits = lambda: pd.MultiIndex.from_arrays([FI.ticker.to_numpy(), FI.d.to_numpy()])
# evidence — same as evidence_build.main() but each 150-ticker chunk is written to disk (the in-memory concat of all
# chunks was killed on the 20-year table); identical per-chunk computation (_chunk is the production function).
import conf_score, glob as _g
raw = conf_score.needed_raw_columns()
rawsel = ", ".join(f'coalesce(CAST("{c}" AS TINYINT),0) AS "{c}"' for c in raw)
EH = evidence_build._edge_hits()
con = duckdb.connect(f"{HDATA}/studio_analytics.duckdb", read_only=True)
spy = con.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY'").fetchdf()
spym = dict(zip(spy.d, spy.close.astype(float)))
tickers = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE universe<>'index' ORDER BY 1").fetchall()]
A_ = pd.read_parquet(f"{HDATA}/anatomy_signals.parquet", columns=["ticker", "date", "v", "rs"])
A_ = A_[(A_.v == "rev") & A_.rs.fillna(False).astype(bool)]; AN = pd.MultiIndex.from_arrays([A_.ticker, A_.date.astype(str).str[:10]]); del A_
M_ = pd.read_parquet(f"{HDATA}/mtf_rev_signals.parquet"); M_["d"] = M_.date.astype(str).str[:10]
cov = M_[M_.mature_4h & M_.mature_1h & M_.rev_4h.notna() & M_.rev_1h.notna()]
MCOV = pd.MultiIndex.from_arrays([cov.ticker, cov.d]); both = cov[cov.rev_4h.astype(bool) & cov.rev_1h.astype(bool)]
MBOTH = pd.MultiIndex.from_arrays([both.ticker, both.d]); del M_, cov, both
T_ = pd.read_parquet(f"{HDATA}/turn_pct.parquet", columns=["ticker", "date", "turn_plus"])
TP = pd.Series(T_.turn_plus.to_numpy(float), index=pd.MultiIndex.from_arrays([T_.ticker, T_.date.astype(str).str[:10]])); del T_
TP = TP[~TP.index.duplicated()]
PD = f"{HDATA}/evidence_parts"; os.makedirs(PD, exist_ok=True)
for i in range(0, len(tickers), 150):
    pth = f"{PD}/part_{i // 150:04d}.parquet"
    if os.path.exists(pth): continue
    evidence_build._chunk(con, tickers[i:i + 150], rawsel, spym, EH, AN, MCOV, MBOTH, TP).to_parquet(pth, index=False)
    if (i // 150) % 10 == 0: log("evidence chunk", i // 150 + 1)
con.close()
duckdb.connect().execute(f"COPY (SELECT * FROM read_parquet('{PD}/*.parquet')) TO '{HDATA}/evidence.parquet' (FORMAT PARQUET)")
log("evidence done")
