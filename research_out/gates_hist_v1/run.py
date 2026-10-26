"""GATES_HIST_V1 — Brain gates (phase 1a) on 2004-2021, with the production 2021-26 frame side by side. See spec.json.
usage: backend/.venv/bin/python research_out/gates_hist_v1/run.py <seal16>"""
import os, sys, json, hashlib, glob, gzip, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
import warnings; warnings.filterwarnings("ignore")
import edge_replay as er
import ai_journal.db as ajdb
from hbook import HBook

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SETS = [(nm, col) for nm, col in er.SETUPS]
GATES = ["G1_sub200", "G2_no_vol_event", "G3_vol_extreme", "G4_hurst_smooth", "G5_pinned", "G6_h1_dr", "G7_lead_in_lag",
         "G8_vspike", "G9_not_conso", "G10_rs_broken", "G11_t1_nb", "G12_adx_trend_up"]
CLAIM = {"G6_h1_dr": +1, "G7_lead_in_lag": +1, "G8_vspike": +1}             # others: on is worse (−1)
LAGS = (1, 2, 4, 8); XC = np.log(np.asarray(LAGS, float)); XC = XC - XC.mean(); DEN = float((XC ** 2).sum())


def gate_cols(F):
    F = F.sort_values(["ticker", "date"]).reset_index(drop=True); g = F.groupby("ticker", sort=False)
    c = F["close"].astype(float)
    e = {s: g["close"].transform(lambda x, s=s: x.ewm(span=s, adjust=False).mean()) for s in (9, 20, 50, 200)}
    n_in = g.cumcount() + 1
    out = pd.DataFrame(index=F.index)
    out["G1_sub200"] = (c < e[200]) & (e[9] > e[20]) & (e[20] > e[50]) & (n_in >= 200)
    out["G2_no_vol_event"] = F["iv_dry"].astype(bool)
    out["G3_vol_extreme"] = F["supp"].astype(int) == 1
    lp = np.log(c.replace(0, np.nan)); num = 0.0
    for j, k in enumerate(LAGS):
        sd = lp.groupby(F.ticker).diff(k).groupby(F.ticker).transform(lambda x: x.rolling(60, min_periods=30).std())
        num = num + XC[j] * np.log(sd.where(sd > 0))
    hurst = num / DEN
    out["G4_hurst_smooth"] = (hurst > 0.65) & (n_in >= 60)
    r20 = (g["close"].transform(lambda x: x.rolling(20).max()) - g["close"].transform(lambda x: x.rolling(20).min())) / c
    out["G5_pinned"] = (r20 <= 0.03) & (F["atr_14"] / c <= 0.015)
    out["G6_h1_dr"] = F["h1_dr"].astype(bool)
    out["G7_lead_in_lag"] = F["lead_in_lag"].astype(bool)
    out["G8_vspike"] = F["iv_vspike"].astype(bool)
    out["G9_not_conso"] = ~F["conso"].astype(bool)
    out["G10_rs_broken"] = ~F["rs_intact"].astype(bool)
    out["G11_t1_nb"] = (F["t"] == "T1") & (F["fsfx"] == "NB")
    out["G12_adx_trend_up"] = F["adx_trend_up"].astype(bool) if "adx_trend_up" in F else False
    return F, out


def collect(F, keep):
    F, G = gate_cols(F); ds = F["date"].astype(str).str[:10]
    kp = keep(ds); rows = []
    for nm, col in SETS:
        m = (kp & F[col].fillna(False).astype(bool)).to_numpy()
        if m.any():
            d = pd.DataFrame({"setup": nm, "ticker": F.ticker.to_numpy()[m], "d": ds.to_numpy()[m]})
            for gname in GATES: d[gname] = G[gname].to_numpy()[m]
            rows.append(d)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


# ═════ hist: loaders → hist DBs (same as EDGE_HIST_V2) ═════
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
HI = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"; H1DB, M15DB = f"{HI}/hist_1h.duckdb", f"{HI}/hist_15m.duckdb"
import studio.db as sdb, studio.paths as spaths
_prod_loaders = {L: getattr(er, L) for L in ["_load_h1", "_load_m15rsi", "_load_qzcap", "_load_m15_zdom", "_load_h1_quiet",
                                             "_load_h1_dr", "_load_intraday_lines", "_load_vix_ref", "_load_rs_ref", "_load_ob_days"]}
# production frame first (descriptive side), with the production loaders untouched
from common import Book, window
raw = er._pull(60, 3_000_000); raw = raw[0] if isinstance(raw, tuple) else raw
PF = collect(er._prep(raw), lambda ds: (ds >= "2021-10-04") & (ds <= "2026-07-20")); del raw
BkP = Book(seed=20261111); ip = BkP.index_of(PF.ticker, PF.d); PF = PF[~np.isnan(ip)].copy(); PF["i"] = ip[~np.isnan(ip)].astype(np.int64)
PF = PF[BkP.ok[PF.i.to_numpy()]]; UP = np.unique(PF.i.to_numpy()); AP = np.full(BkP.n, np.nan); AP[UP] = BkP.adj(UP)
PF["adj"] = AP[PF.i.to_numpy()]; PF = PF[np.isfinite(PF.adj)]; log("production fires", len(PF))

_tf0, _db0 = sdb.tf_db_path, spaths.db_path
sdb.tf_db_path = lambda tf, *a, **k: H1DB if tf == "1h" else (M15DB if tf == "15m" else _tf0(tf, *a, **k))
spaths.db_path = lambda name: H1DB if name in ("studio_1h.duckdb", "1h") else (M15DB if name in ("studio_15m.duckdb", "15m") else _db0(name))
for v in ("_M15RSI", "_QZCAP", "_M15_ZDOM", "_H1_QUIET", "_H1_DR", "_IV_LINES"):
    if hasattr(er, v): setattr(er, v, None)
_c = duckdb.connect(M15DB, read_only=True)
_t = _c.execute("SELECT ticker, CAST(CAST(date - INTERVAL 5 HOUR AS DATE) AS VARCHAR) d, min(rsi_14) rsi15 FROM bars GROUP BY 1, 2").fetchdf(); _c.close()
M15RSI = pd.Series(_t["rsi15"].to_numpy(), index=(_t["ticker"] + "|" + _t["d"]).to_numpy()); er._load_m15rsi = lambda *a, **k: M15RSI
import h1_capit_build
H1EV = h1_capit_build.build()["events"]; er._load_h1 = lambda *a, **k: H1EV
for L in ["_load_qzcap", "_load_m15_zdom", "_load_h1_quiet", "_load_h1_dr", "_load_intraday_lines"]:
    v = _prod_loaders[L](); setattr(er, L, (lambda v: (lambda *a, **k: v))(v))
vx = _prod_loaders["_load_vix_ref"](); er._load_vix_ref = (lambda v: (lambda *a, **k: v))(vx.iloc[0:0] if hasattr(vx, "iloc") else vx)
ETF = ["SPY", "XLK", "XLV", "XLF", "XLI", "XLB", "XLY", "XLP", "XLE", "XLU"]; px = {e_: {} for e_ in ETF}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    d = os.path.basename(p)[:10]
    for r in json.load(gzip.open(p)):
        if r["T"] in px: px[r["T"]][d] = r["c"]
PX = pd.DataFrame(px).sort_index()
smap_prod = json.load(open("/Users/sachoki/Desktop/sachoki-desktop/data/sector_map.json"))
sym = duckdb.connect(HDB, read_only=True).execute("SELECT DISTINCT ticker FROM bars").fetchdf().ticker
SMAP = {t: smap_prod.get(t.split("~")[0], "") for t in sym}; er._load_rs_ref = lambda *a, **k: (PX, SMAP)
log("hist loaders ready")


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


CHUNKS = [("2003-09-10", "2008-12-31", "2004-01-02", "2008-12-31"), ("2008-01-02", "2012-12-31", "2009-01-01", "2012-12-31"),
          ("2012-01-03", "2016-12-30", "2013-01-01", "2016-12-31"), ("2016-01-04", "2021-12-31", "2017-01-03", "2021-09-30")]
HF = []
for lo_, hi_, k0, k1 in CHUNKS:
    def conn(*a, **k):
        c = duckdb.connect(":memory:"); c.execute(f"ATTACH '{HDB}' AS h (READ_ONLY)")
        c.execute(f"CREATE VIEW bars AS SELECT * FROM h.bars WHERE date BETWEEN DATE '{lo_}' AND DATE '{hi_}'"); return c
    ajdb.get_analytics_conn = conn
    raw = er._pull(80, 3_000_000); raw = raw[0] if isinstance(raw, tuple) else raw
    S = ob_causal(raw); er._load_ob_days = (lambda s: (lambda *a, **k: s))(S)
    HF.append(collect(er._prep(raw), lambda ds, k0=k0, k1=k1: (ds >= k0) & (ds <= k1))); del raw
    log(f"chunk {k0}..{k1} fires {len(HF[-1]):,}")
HF = pd.concat(HF, ignore_index=True)
Bk = HBook(seed=20261111, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
HF["i"] = pos.reindex(pd.MultiIndex.from_arrays([HF.ticker, HF.d])).to_numpy(); HF = HF[HF.i.notna()].copy(); HF["i"] = HF.i.astype(np.int64)
HF = HF[Bk.ok[HF.i.to_numpy()]]; U = np.unique(HF.i.to_numpy()); A = np.full(Bk.n, np.nan)
A[U] = Bk.ret(U) - Bk.cm.reindex(pd.MultiIndex.from_arrays([Bk.D[U], Bk.band[U], Bk.aq(U)])).to_numpy()
HF["adj"] = A[HF.i.to_numpy()]; HF = HF[np.isfinite(HF.adj)]; log("hist fires with outcomes", len(HF))

rng = np.random.default_rng(20261111); LV = 100 * 0.05 / len(GATES)


def cells(df, gname):
    """(setup,on) cell id, day id, per-record sums for a fast exact day-clustered bootstrap."""
    on = df[gname].to_numpy(bool); s = df.setup.to_numpy()
    cnt = pd.DataFrame({"s": s, "on": on}).groupby(["s", "on"]).size().unstack(fill_value=0)
    keep = set(cnt.index[(cnt.get(True, 0) >= 20) & (cnt.get(False, 0) >= 20)])
    m = np.isin(s, list(keep)); sub = pd.DataFrame({"s": s[m], "on": on[m], "d": df.d.to_numpy()[m], "x": df.adj.to_numpy()[m]})
    agg = sub.groupby(["s", "on", "d"]).x.agg(["sum", "size"]).reset_index()
    sc, si = np.unique(agg.s.to_numpy(), return_inverse=True)
    return si * 2 + agg.on.to_numpy().astype(int), agg.d.to_numpy(), agg["sum"].to_numpy(float), agg["size"].to_numpy(float), len(sc)


def stat_from(c, dw, sx, sn, ns):
    S = np.bincount(c, dw * sx, 2 * ns); N = np.bincount(c, dw * sn, 2 * ns)
    with np.errstate(invalid="ignore", divide="ignore"):
        m = (S / N).reshape(-1, 2); n_on = N.reshape(-1, 2)[:, 1]
    ok = np.isfinite(m).all(1) & (n_on > 0)
    return float((n_on[ok] * (m[ok, 1] - m[ok, 0])).sum() / n_on[ok].sum()) if ok.any() else np.nan


def evaluate(df, boot=True):
    res = {}
    for gname in GATES:
        c, d, sx, sn, ns = cells(df, gname)
        if ns == 0:
            res[gname] = {"diff": None, "share_on": round(float(df[gname].mean()), 4), "verdict": "NO_CELLS"}; continue
        days, di = np.unique(d, return_inverse=True)
        est = stat_from(c, np.ones(len(c)), sx, sn, ns)
        rec = {"diff": round(est, 3), "share_on": round(float(df[gname].mean()), 4)}
        if boot:
            sg = CLAIM.get(gname, -1)
            bb = np.array([stat_from(c, np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)).astype(float)[di], sx, sn, ns)
                           for _ in range(2000)])
            rec["bound_corr"] = round(float(np.nanpercentile(bb, LV if sg > 0 else 100 - LV)), 3)
            rec["bound_95"] = round(float(np.nanpercentile(bb, 5 if sg > 0 else 95)), 3)
            yy = np.array([str(x)[:4] for x in d]); yrs = {}
            for y in sorted(set(yy)):
                v = stat_from(c, (yy == y).astype(float), sx, sn, ns)
                if v == v: yrs[y] = round(v, 2)
            ny = sum(sg * v > 0 for v in yrs.values()); rec["years"] = yrs; rec["years_claimed_sign"] = f"{ny}/{len(yrs)}"
            sup = sg * est >= 0.5 and sg * rec["bound_corr"] > 0 and ny >= 12 and len(yrs) >= 10
            rec["verdict"] = "SUPPORTED" if sup else ("WEAK" if (sg * est > 0 and sg * rec["bound_95"] > 0) else "NOT_SUPPORTED")
        res[gname] = rec; log(gname, rec.get("diff"), rec.get("verdict"))
    return res


R = {"seal": SEAL, "hist_2004_2021": evaluate(HF), "production_2021_2026": evaluate(PF, boot=False)}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for g in GATES:
    h, p = R["hist_2004_2021"][g], R["production_2021_2026"][g]
    print(f"{g:18s} hist {h['diff']} [{h.get('bound_corr')}] yrs {h.get('years_claimed_sign')} {h.get('verdict')} | prod {p['diff']} | on {h['share_on']}")
