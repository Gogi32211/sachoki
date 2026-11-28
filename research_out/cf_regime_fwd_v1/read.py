"""CF_REGIME_FWD_V1 — the forward read (ONCE). usage (repo root):
    backend/.venv/bin/python research_out/cf_regime_fwd_v1/read.py <seal16>                  (final; refuses before read_on_or_after; writes READ_LEDGER.json)
    backend/.venv/bin/python research_out/cf_regime_fwd_v1/read.py --interim <seal16>        (first year, numbers only, no verdict)
    backend/.venv/bin/python research_out/cf_regime_fwd_v1/read.py --dry LO HI               (pre-seal dry run on PAST fires: power / code check)"""
import os, sys, json, hashlib, time
H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_); ROOT = os.path.dirname(RO)
MODE = "dry" if sys.argv[1] == "--dry" else ("interim" if sys.argv[1] == "--interim" else "final")
if MODE == "dry":
    LO, HI = sys.argv[2], sys.argv[3]
else:
    SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[-1], SEAL
    SPEC = json.load(open(f"{H_}/spec.json")); W = SPEC["windows"]
    if MODE == "interim":
        LO, HI = W["interim_window"]; assert time.strftime("%Y-%m-%d") >= W["interim_on_or_after"], "too early"
    else:
        LO, HI = W["FORWARD"]; assert time.strftime("%Y-%m-%d") >= W["read_on_or_after"], "too early"
        assert not os.path.exists(f"{H_}/READ_LEDGER.json"), "already read"
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd, duckdb
from analytics.engine import Store
from analytics import paths
import studio.paths as SP_
st = Store.get(); N = st.N; days = np.asarray(st.days).astype(str); day = np.asarray(st.day).astype(np.int64); elig = np.asarray(st.elig)
B = pd.read_parquet(paths.BARS, columns=["ticker", "open", "close"]); assert len(B) == N
o, c = B.open.to_numpy(float), B.close.to_numpy(float)
tkr = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tkr[1:] != tkr[:-1]) + 1]; ends = np.r_[starts[1:], N]
ends_of = np.repeat(ends, ends - starts).astype(np.int64)
idx = np.arange(N); lo, hi = np.searchsorted(days, LO), np.searchsorted(days, HI, side="right")
ok = elig & (day >= lo) & (day < hi) & (idx + 20 < ends_of)                     # 20-bar horizon inside the series (not right-censored)
el = np.flatnonzero(ok)
R = (c[el + 20] / o[el + 1] - 1) * 100; D = day[el]
M = R - pd.Series(R).groupby(D).transform("mean").to_numpy()                   # same-day market = every eligible lake bar
# SPY regime (close vs EMA200, span 200) from the 20-year DB + the app DB
con = duckdb.connect()
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)"); con.execute(f"ATTACH '{SP_.ANALYTICS_DB}' AS ap (READ_ONLY)")
S = con.execute("select cast(date as varchar) d, any_value(close) cl from hh.bars where ticker='SPY' and date <= '2021-12-31' group by 1 union all "
                "select cast(date as varchar) d, any_value(close) cl from ap.bars where ticker='SPY' and date >= '2022-01-01' group by 1").fetchdf()
S = S.drop_duplicates("d").sort_values("d").set_index("d").cl
UPd = (S > S.ewm(span=200, adjust=False).mean()).reindex(days).to_numpy()
fr = st.atom_rows("EDGEP:🧊CF"); isf = np.isin(el, fr)
up = isf & (UPd[D] == True); dn = isf & (UPd[D] == False)
def boot(ru, rd, nb=2000, mb=20, seed=20261124):
    du, dd = D[ru], D[rd]; dys = np.unique(np.r_[du, dd]); m = len(dys); iu = np.searchsorted(dys, du); id_ = np.searchsorted(dys, dd)
    su = np.bincount(iu, M[ru], m); wu = np.bincount(iu, None, m).astype(float); sd = np.bincount(id_, M[rd], m); wd = np.bincount(id_, None, m).astype(float)
    rng = np.random.default_rng(seed); out = []
    for _ in range(nb):
        ix = np.empty(m, np.int64); j = 0
        while j < m:
            a = rng.integers(m); L = rng.geometric(1 / mb); k = min(L, m - j); ix[j:j + k] = (a + np.arange(k)) % m; j += k
        A, Bw = wu[ix].sum(), wd[ix].sum()
        if A and Bw: out.append(su[ix].sum() / A - sd[ix].sum() / Bw)
    return float(np.percentile(out, 5)), float(np.std(out))
ru, rd = np.flatnonzero(up), np.flatnonzero(dn)
mu, md = float(M[ru].mean()) if len(ru) else float("nan"), float(M[rd].mean()) if len(rd) else float("nan")
ndu, ndd = len(np.unique(D[ru])), len(np.unique(D[rd]))
lb, se = boot(ru, rd) if len(ru) and len(rd) else (float("nan"), float("nan"))
diff = mu - md
v = None if MODE != "final" else ("INCONCLUSIVE (fewer than 40 down-regime fire days)" if ndd < 40 else
                                   "CONFIRMED" if diff >= 0.19 and lb > 0 and mu > 0 else "WEAK" if diff > 0 else "NULL")
Rz = {"mode": MODE, "window": [LO, HI], "lake_built": st.built, "fires_up": int(len(ru)), "fires_down": int(len(rd)), "fire_days_up": ndu, "fire_days_down": ndd,
      "M_up": round(mu, 3), "M_down": round(md, 3), "median_up": round(float(np.median(M[ru])), 3) if len(ru) else None,
      "median_down": round(float(np.median(M[rd])), 3) if len(rd) else None, "diff": round(diff, 3), "block_lb_5pct": round(lb, 3),
      "boot_se": round(se, 3), "mde_80pct": round(se * (1.645 + 0.84), 3), "verdict": v}
print(json.dumps(Rz, indent=1))
if MODE == "final":
    Rz["seal"] = SEAL; Rz["read"] = time.strftime("%FT%T"); json.dump(Rz, open(f"{H_}/READ_LEDGER.json", "w"), indent=1)
