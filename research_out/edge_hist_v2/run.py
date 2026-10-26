"""EDGE_HIST_V2 — the 31 intraday-dependent Edge setups on 2004-2021 (20-year 1D + 1H/15m DBs). See spec.json.
usage: backend/.venv/bin/python research_out/edge_hist_v2/run.py <seal16>"""
import os, sys, json, hashlib, glob, gzip, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
import warnings; warnings.filterwarnings("ignore")
import edge_replay as er
import ai_journal.db as ajdb
from hbook import HBook

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
TEST = json.load(open(f"{H}/setups.json"))["intraday_setups"]
COL = {nm: col for nm, col in er.SETUPS}; TCOLS = [COL[n] for n in TEST]
CHUNKS = [("2003-09-10", "2008-12-31", "2004-01-02", "2008-12-31"), ("2008-01-02", "2012-12-31", "2009-01-01", "2012-12-31"),
          ("2012-01-03", "2016-12-30", "2013-01-01", "2016-12-31"), ("2016-01-04", "2021-12-31", "2017-01-03", "2021-09-30")]


def emptied(x):
    if isinstance(x, (pd.Series, pd.DataFrame)): return x.iloc[0:0]
    if isinstance(x, dict): return {}
    if isinstance(x, (set, frozenset)): return type(x)()
    if isinstance(x, tuple): return tuple(emptied(v) for v in x)
    if isinstance(x, list): return []
    return x


HI = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"
H1DB, M15DB = f"{HI}/hist_1h.duckdb", f"{HI}/hist_15m.duckdb"
import studio.db as sdb, studio.paths as spaths
_tf0, _db0 = sdb.tf_db_path, spaths.db_path
sdb.tf_db_path = lambda tf, *a, **k: H1DB if tf == "1h" else (M15DB if tf == "15m" else _tf0(tf, *a, **k))
spaths.db_path = lambda name: H1DB if name in ("studio_1h.duckdb", "1h") else (M15DB if name in ("studio_15m.duckdb", "15m") else _db0(name))
_c = duckdb.connect(M15DB, read_only=True)
_t = _c.execute("SELECT ticker, CAST(CAST(date - INTERVAL 5 HOUR AS DATE) AS VARCHAR) d, min(rsi_14) rsi15 FROM bars GROUP BY 1, 2").fetchdf(); _c.close()
M15RSI = pd.Series(_t["rsi15"].to_numpy(), index=(_t["ticker"] + "|" + _t["d"]).to_numpy())
er._load_m15rsi = lambda *a, **k: M15RSI
import h1_capit_build
H1EV = h1_capit_build.build()["events"]
er._load_h1 = lambda *a, **k: H1EV
for L in ["_load_qzcap", "_load_m15_zdom", "_load_h1_quiet", "_load_h1_dr", "_load_intraday_lines"]:
    v = getattr(er, L)(); setattr(er, L, (lambda v: (lambda *a, **k: v))(v))
    log(L, "size", len(v) if hasattr(v, "__len__") else "?", [len(x) for x in v] if isinstance(v, tuple) else "")
er._load_vix_ref = (lambda v: (lambda *a, **k: v))(er._load_vix_ref().iloc[0:0] if hasattr(er._load_vix_ref(), "iloc") else er._load_vix_ref())
log("m15rsi", len(M15RSI), "h1 capit tickers", len(H1EV))
# RS reference from the grouped-daily store (XLRE / XLC left out → SPY fallback for those sectors, see spec)
ETF = ["SPY", "XLK", "XLV", "XLF", "XLI", "XLB", "XLY", "XLP", "XLE", "XLU"]; px = {e: {} for e in ETF}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    d = os.path.basename(p)[:10]
    for r in json.load(gzip.open(p)):
        if r["T"] in px: px[r["T"]][d] = r["c"]
PX = pd.DataFrame(px).sort_index()
smap_prod = json.load(open("/Users/sachoki/Desktop/sachoki-desktop/data/sector_map.json"))
sym = duckdb.connect(HDB, read_only=True).execute("SELECT DISTINCT ticker FROM bars").fetchdf().ticker
SMAP = {t: smap_prod.get(t.split("~")[0], "") for t in sym}
er._load_rs_ref = lambda *a, **k: (PX, SMAP)
log("refs ready; ETF rows", len(PX))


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


FIRES = []
for lo_, hi_, k0, k1 in CHUNKS:
    def conn(*a, **k):
        c = duckdb.connect(":memory:"); c.execute(f"ATTACH '{HDB}' AS h (READ_ONLY)")
        c.execute(f"CREATE VIEW bars AS SELECT * FROM h.bars WHERE date BETWEEN DATE '{lo_}' AND DATE '{hi_}'"); return c
    ajdb.get_analytics_conn = conn
    raw = er._pull(80, 3_000_000); raw = raw[0] if isinstance(raw, tuple) else raw
    S = ob_causal(raw); er._load_ob_days = (lambda s: (lambda *a, **k: s))(S)
    F = er._prep(raw); ds = F["date"].astype(str).str[:10]
    keep = (ds >= k0) & (ds <= k1)
    for nm, c in zip(TEST, TCOLS):
        m = keep & F[c].fillna(False).astype(bool)
        FIRES.append(pd.DataFrame({"setup": nm, "ticker": F.ticker[m].to_numpy(), "d": ds[m].to_numpy()}))
    log(f"chunk {k0}..{k1}: rows {len(F):,}, OB days {len(S):,}, fires {sum(len(x) for x in FIRES[-len(TEST):]):,}")
    del F, raw
FIRES = pd.concat(FIRES, ignore_index=True).drop_duplicates()
FIRES.to_parquet(f"{H}/fires.parquet")

Bk = HBook(seed=20261110, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
FIRES["i"] = pos.reindex(pd.MultiIndex.from_arrays([FIRES.ticker, FIRES.d])).to_numpy()
FIRES = FIRES[FIRES.i.notna()].copy(); FIRES["i"] = FIRES.i.astype(np.int64); FIRES = FIRES[Bk.ok[FIRES.i.to_numpy()]]
U = np.unique(FIRES.i.to_numpy()); RET = np.full(Bk.n, np.nan); ADJ = np.full(Bk.n, np.nan)
RET[U] = Bk.ret(U); ADJ[U] = RET[U] - Bk.cm.reindex(pd.MultiIndex.from_arrays([Bk.D[U], Bk.band[U], Bk.aq(U)])).to_numpy()
FIRES["ret"] = RET[FIRES.i.to_numpy()]; FIRES["adj"] = ADJ[FIRES.i.to_numpy()]; FIRES = FIRES[np.isfinite(FIRES.adj)]
FIRES["y"] = FIRES.d.str[:4]; FIRES["m"] = FIRES.d.str[5:7].astype(int)
log("fires with outcomes", len(FIRES), "unique ticker-days", FIRES.i.nunique())
YEARS = [str(y) for y in range(2004, 2022)]; GOOD, BAD = (4, 5, 6, 9, 10, 11), (12, 1, 2, 3)

# ── A season (pooled unique ticker-days) ──
P = FIRES.drop_duplicates("i")
gb = lambda df: (df.ret[df.m.isin(GOOD)].mean(), df.ret[df.m.isin(BAD)].mean())
by_y = {}
for y in YEARS:
    g, b = gb(P[P.y == y]); by_y[y] = {"GOOD": round(float(g), 3), "BAD": round(float(b), 3), "BAD_minus_GOOD": round(float(b - g), 3)}
g, b = gb(P); n_bad_lower = sum(v["BAD_minus_GOOD"] < 0 for v in by_y.values())
A = {"pooled_GOOD_ret": round(float(g), 3), "pooled_BAD_ret": round(float(b), 3), "years_BAD_below_GOOD": f"{n_bad_lower}/18",
     "pooled_adj_GOOD": round(float(P.adj[P.m.isin(GOOD)].mean()), 3), "pooled_adj_BAD": round(float(P.adj[P.m.isin(BAD)].mean()), 3),
     "monthly_ret": {int(mm): round(float(P.ret[P.m == mm].mean()), 3) for mm in range(1, 13)}, "by_year": by_y,
     "verdict": "descriptive only (veto verdict = EDGE_HIST_V1 A)"}
A["per_setup"] = {s: {"GOOD": round(float(df.ret[df.m.isin(GOOD)].mean()), 2), "BAD": round(float(df.ret[df.m.isin(BAD)].mean()), 2), "n": int(len(df))}
                  for s, df in FIRES.groupby("setup") if len(df) >= 100}
log("A", {k: v for k, v in A.items() if k not in ("by_year", "per_setup", "monthly_ret")})

# ── B per setup ──
rng = np.random.default_rng(20261110); K = len(TEST); LV = 100 * 0.05 / K
def lb(x, d, lvl):
    days, ix = np.unique(d, return_inverse=True); s_ = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (5000, len(days))); return float(np.percentile(s_[I].sum(1) / w[I].sum(1), lvl))
B = {}
for s in TEST:
    df = FIRES[FIRES.setup == s]; n = len(df)
    if n < 100:
        B[s] = {"n": n, "verdict": "THIN"}; continue
    x, d = df.adj.to_numpy(), df.d.to_numpy(); mean = float(x.mean())
    yrs = {y: round(float(g.adj.mean()), 2) for y, g in df.groupby("y") if len(g) >= 10}
    pos_y = sum(v > 0 for v in yrs.values()); lbk, lb95 = lb(x, d, LV), lb(x, d, 5)
    bnd = Bk.band[df.i.to_numpy()]; bands = {lab: round(float(df.adj[bnd == bb].mean()), 2) for bb, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (bnd == bb).sum() >= 20}
    v = "HOLDS" if (mean >= 1.0 and lbk > 0 and pos_y >= 12 and len(yrs) >= 10) else ("WEAK" if (mean > 0 and lb95 > 0) else "FAILS")
    B[s] = {"n": n, "days": int(df.d.nunique()), "mean_adj": round(mean, 3), "lb_corr": round(lbk, 3), "lb95": round(lb95, 3),
            "mean_ret": round(float(df.ret.mean()), 3), "years_pos": f"{pos_y}/{len(yrs)}", "years": yrs, "bands": bands, "verdict": v}
import collections
summary = collections.Counter(v["verdict"] for v in B.values())
json.dump({"seal": SEAL, "A_season": A, "B_setups": B, "summary": summary}, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("B summary", dict(summary))
for s, v in sorted(B.items(), key=lambda kv: -kv[1].get("mean_adj", -99)):
    print(f"  {v['verdict']:6s} {s:28s} n {v['n']:6d} adj {v.get('mean_adj')} lb {v.get('lb_corr')} yrs {v.get('years_pos')}")
