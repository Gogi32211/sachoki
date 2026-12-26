"""hist_build/edge_codes_hist.py — Superchart EDGE chips on the 20-year DB (2004-2021), phase 2 of the full-history build
(user 2026-11-27 "superchartze rame signali ar aris istoriulad awyobili yvela avawyot").

Same path as research_out/edge_hist_v2/run.py (which proved it): edge_replay._pull/_prep unchanged on the 20-year DB in
4 overlapping time chunks, intraday loaders fed from hist_{1h,15m}.duckdb + h1_capit_build, RS from the grouped-daily
sector ETFs, causal order-block days. The difference: instead of the research SETUPS names, every bar gets the Superchart
chips exactly as edge_replay._edges_from_group assigns them (DISPLAY_SETUPS + _collapse_codes, the same (·, 3M) floor),
plus the 📐 div_buy days (E_rsidiv_rs).
Output: data/hist/edge_codes_hist.parquet (ticker, d, codes) · data/hist/div_buy_hist.parquet (ticker, d)
usage (from backend/): nice -n 10 .venv/bin/python hist_build/edge_codes_hist.py"""
import os, sys, json, glob, gzip, time
HERE = os.path.dirname(os.path.abspath(__file__)); BK = os.path.dirname(HERE)
sys.path.insert(0, BK)
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
import warnings; warnings.filterwarnings("ignore")
import edge_replay as er
import ai_journal.db as ajdb
from studio.paths import DATA_DIR
from hist_build import era

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
HDB = era.HDB
OUTD = era.DIR; os.makedirs(OUTD, exist_ok=True)
CHUNKS = [("2003-09-10", "2008-12-31", "2004-01-02", "2008-12-31"), ("2008-01-02", "2012-12-31", "2009-01-01", "2012-12-31"),
          ("2012-01-03", "2016-12-30", "2013-01-01", "2016-12-31"), ("2016-01-04", "2021-12-31", "2017-01-03", "2021-12-31")]
if era.FILL:                                         # ≥ 1 year of warm-up before the first written day
    CHUNKS = [("2019-01-02", "2025-12-31", "2021-07-01", "2025-12-31")]
HI = era.HI
H1DB, M15DB = f"{HI}/hist_1h.duckdb", f"{HI}/hist_15m.duckdb"
import studio.db as sdb, studio.paths as spaths
_tf0, _db0 = sdb.tf_db_path, spaths.db_path
sdb.tf_db_path = lambda tf, *a, **k: H1DB if tf == "1h" else (M15DB if tf == "15m" else _tf0(tf, *a, **k))
spaths.db_path = lambda name: H1DB if name in ("studio_1h.duckdb", "1h") else (M15DB if name in ("studio_15m.duckdb", "15m") else _db0(name))
_c = duckdb.connect(M15DB, read_only=True)
_t = _c.execute("SELECT ticker, CAST(CAST(date - INTERVAL 5 HOUR AS DATE) AS VARCHAR) d, min(rsi_14) rsi15 FROM bars GROUP BY 1, 2").fetchdf(); _c.close()
M15RSI = pd.Series(_t["rsi15"].to_numpy(), index=(_t["ticker"] + "|" + _t["d"]).to_numpy()); del _t
er._load_m15rsi = lambda *a, **k: M15RSI
import h1_capit_build
H1EV = h1_capit_build.build()["events"]
er._load_h1 = lambda *a, **k: H1EV
for L in ["_load_qzcap", "_load_m15_zdom", "_load_h1_quiet", "_load_h1_dr", "_load_intraday_lines"]:
    v = getattr(er, L)(); setattr(er, L, (lambda v: (lambda *a, **k: v))(v))
_vr = er._load_vix_ref()
er._load_vix_ref = (lambda v: (lambda *a, **k: v))(_vr.iloc[0:0] if hasattr(_vr, "iloc") else _vr)
ETF = ["SPY", "XLK", "XLV", "XLF", "XLI", "XLB", "XLY", "XLP", "XLE", "XLU"]; px = {e: {} for e in ETF}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    d = os.path.basename(p)[:10]
    if era.FILL and d < "2018-06-01":
        continue
    if d > ("2026-01-31" if era.FILL else "2022-01-31"):
        break
    for r in json.load(gzip.open(p)):
        if r["T"] in px: px[r["T"]][d] = r["c"]
PX = pd.DataFrame(px).sort_index()
smap_prod = json.load(open(os.path.join(DATA_DIR, "sector_map.json")))
sym = duckdb.connect(HDB, read_only=True).execute("SELECT DISTINCT ticker FROM bars").fetchdf().ticker
SMAP = {t: smap_prod.get(t.split("~")[0], "") for t in sym}
er._load_rs_ref = lambda *a, **k: (PX, SMAP)
log("refs ready; m15rsi", len(M15RSI), "h1 capit", len(H1EV), "ETF rows", len(PX))


def ob_causal(raw, W=8):
    out = set()
    for tk, k in raw.groupby("ticker", sort=False):
        o = k["open"].to_numpy(float); cl = k["close"].to_numpy(float); lo = k["low"].to_numpy(float)
        ds = k["date"].astype(str).str[:10].to_numpy(); n = len(k); ob = np.zeros(n, bool)
        for j in range(1, n - 3):
            if cl[j] < o[j] and (cl[j + 3] / cl[j] - 1) > 0.04: ob[j] = True
        recent = []
        for i in range(n):
            recent = [(hh, ll, a + 1) for (hh, ll, a) in recent if a + 1 <= W]
            if i >= 3 and ob[i - 3]: recent.append((max(o[i - 3], cl[i - 3]), min(o[i - 3], cl[i - 3]), 3))
            for (hh, ll, a) in recent:
                if lo[i] <= hh and cl[i] >= ll: out.add(f"{tk}|{ds[i]}"); break
    return frozenset(out)


rows, divs = [], []
for lo_, hi_, k0, k1 in CHUNKS:
    def conn(*a, **k):
        c = duckdb.connect(":memory:"); c.execute(f"ATTACH '{HDB}' AS h (READ_ONLY)")
        c.execute(f"CREATE VIEW bars AS SELECT * FROM h.bars WHERE date BETWEEN DATE '{lo_}' AND DATE '{hi_}'"); return c
    ajdb.get_analytics_conn = conn
    raw = er._pull(80, 3_000_000); raw = raw[0] if isinstance(raw, tuple) else raw
    S = ob_causal(raw); er._load_ob_days = (lambda s: (lambda *a, **k: s))(S)
    F = er._prep(raw)
    n0 = len(rows)
    for tk, g in F.groupby("ticker", sort=False):
        g = g.reset_index(drop=True)
        for d, codes in er._edges_from_group(g).items():
            if k0 <= d <= k1 and codes:
                rows.append((tk, d, " ".join(codes)))
        if "E_rsidiv_rs" in g:
            dd = g["date"].astype(str).str[:10].to_numpy()[g["E_rsidiv_rs"].fillna(False).to_numpy(bool)]
            divs += [(tk, d) for d in dd if k0 <= d <= k1]
    log(f"chunk {k0}..{k1}: frame rows {len(F):,}, OB days {len(S):,}, chip days {len(rows) - n0:,}")
    del F, raw
E = pd.DataFrame(rows, columns=["ticker", "d", "codes"]).drop_duplicates(["ticker", "d"], keep="last")
E.to_parquet(os.path.join(OUTD, "edge_codes_hist.parquet"), index=False)
pd.DataFrame(divs, columns=["ticker", "d"]).drop_duplicates().to_parquet(os.path.join(OUTD, "div_buy_hist.parquet"), index=False)
from collections import Counter
cnt = Counter(c for s in E.codes for c in s.split())
log("wrote", len(E), "chip days ·", len(divs), "div days · codes", dict(cnt.most_common(40)))
