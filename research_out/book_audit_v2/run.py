"""BOOK_AUDIT_V2 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
from bottom_cluster_forward import ATR_CUTS
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015

@njit(cache=True)
def pathsim(o, h, l, c, atrp, starts, ends):
    n = len(o); ps = np.full(n, np.nan)
    for k in range(len(starts)):
        i, j = starts[k], ends[k] - 1
        for b in range(i, j):
            e = o[b + 1] * (1 + S_)
            if not (e > 0): continue
            tr = atrp[b] * 12.0
            if not (tr == tr): continue
            tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, j + 1); r = np.nan; done = False
            for q in range(b + 1, end):
                if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S_; done = True; break
                if l[q] <= hd: r = -0.15 - S_; done = True; break
                pk = max(pk, h[q]); ts = pk * (1 - tr)
                if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S_; done = True; break
                if l[q] <= ts: r = ts / e - 1 - S_; done = True; break
            ps[b] = r if done else c[end - 1] / e - 1 - S_
    return ps

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, atr_14 atr FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
o, h, l, c = (B[x].to_numpy(float) for x in ("o", "h", "l", "c")); atr = B.atr.to_numpy(float); atrp = atr / c
ret = pathsim(o, h, l, c, atrp, starts, ends); log("pathsim", n)
g = B.groupby("ticker", sort=False)
up = (g.c.transform(lambda s: s.ewm(span=50, adjust=False).mean()) > g.c.transform(lambda s: s.ewm(span=200, adjust=False).mean())).to_numpy()
B["ret"] = ret; B["up"] = up; B["ab"] = np.digitize(np.nan_to_num(atrp), ATR_CUTS); B["clv"] = (c - l) / atr; B["yr"] = B.d.str[:4]
B["dv"] = B.v * c
E = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_ax"]).rename(columns={"date": "d"})
E["n7"] = E.ev_ax.fillna("").str.replace("E", "", regex=False).str.len()
B = B.merge(E[["ticker", "d", "n7"]], on=["ticker", "d"], how="left")
# hav-like liquidity filter as the book: dollar volume >= 3M
B = B[(B.dv >= 3e6) & np.isfinite(B.ret)].copy()
B["xa"] = B.ret - B.groupby(["d", "ab"]).ret.transform("mean")
B["xb"] = B.xa - B.groupby(["up", "yr"]).xa.transform("mean")
V = B[B.d >= "2024-01-01"]; cq = np.quantile(V.clv.dropna(), [.25, .5, .75])
B["cq"] = np.digitize(B.clv.fillna(0), cq); B["nb"] = np.select([B.n7 <= 1, B.n7 <= 3], [0, 1], 2)
B["xc"] = B.xb - B.groupby(["up", "nb", "cq", "yr"]).xb.transform("mean"); log("baselines", len(B))
O = pd.read_parquet(f"{R}/data/opportunities_pprtv_fixed_2026-10-11.parquet", columns=["ticker", "sig_date", "sig_close", "family"])
O = O[(O.sig_close >= 21)].drop_duplicates(["ticker", "sig_date", "family"]); O["d"] = O.sig_date.astype(str).str[:10]
M = O.merge(B[["ticker", "d", "xa", "xb", "xc", "up", "nb"]], on=["ticker", "d"], how="inner"); M = M[M.d >= "2024-01-01"]
fams = [f for f, n_ in M.family.value_counts().items() if n_ >= 200]; Fk = len(fams); Q = 0.05 / (2 * Fk) / 2 * 100; rng = np.random.default_rng(1022)
log("families", Fk, "VERIFY fires", len(M))
days = np.unique(M.d); dix = pd.Series(np.arange(len(days)), index=days)
def mci(x, dd, q=Q):
    i = dix[dd].to_numpy(); ys = np.bincount(i, weights=x, minlength=len(days)); ns = np.bincount(i, minlength=len(days)); keep = ns > 0; ys, ns = ys[keep], ns[keep]
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1); return float(x.mean()), *np.percentile(bs, [q, 100 - q])
rows = []
for f in fams:
    m = M[M.family == f]; dd = m.d.to_numpy()
    A = mci(m.xa.to_numpy(), dd, 2.5); Bq = mci(m.xb.to_numpy(), dd); C = mci(m.xc.to_numpy(), dd)
    yrs = {yy: float(m.xc[m.d.str[:4] == yy].mean()) if (m.d.str[:4] == yy).sum() >= 30 else np.nan for yy in ("2024", "2025", "2026")}
    lab = "WEAK" if not A[1] > 0 else "REGIME-CARRIED" if not Bq[1] > 0 else "CLUSTER-CARRIED" if not C[1] > 0 else "ROBUST"
    if C[0] > A[0] + 0.005 and C[1] > 0: lab = "UNDERRATED"
    rows.append({"family": f, "n": len(m), "up%": m.up.mean() * 100, "N4+%": (m.nb == 2).mean() * 100, "a_xbook": A[0] * 100, "a_lo": A[1] * 100,
                 "b_regime": Bq[0] * 100, "b_lo": Bq[1] * 100, "c_cluster": C[0] * 100, "c_lo": C[1] * 100, "c_hi": C[2] * 100, **{k: v * 100 for k, v in yrs.items()}, "label": lab})
T = pd.DataFrame(rows).sort_values("c_cluster", ascending=False); T.to_parquet(f"{H}/result_families.parquet", index=False)
pd.set_option("display.width", 260); pd.set_option("display.max_rows", 200); print(T.round(2).to_string(index=False))
print("labels:", T.label.value_counts().to_dict())
# ── identification block: piv3 lift with candle x location stratum
X = pd.read_parquet(f"{S}/ocm_pivot/rows.parquet", columns=["ticker", "d", "c", "piv3", "st", "O", "C", "M", "close_x", "open_x", "mid_x"])
X = X.sort_values(["ticker", "d"]).reset_index(drop=True); X = X.merge(B[["ticker", "d", "clv", "yr"]], on=["ticker", "d"], how="inner")
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
UD = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, coalesce(u_sig,'') u, coalesce(dn_sig,'') dn FROM bars WHERE universe<>'index' AND date>='2024-01-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1""").fetchdf(); a.close()
X = X.merge(UD, on=["ticker", "d"], how="left")
TP = pd.read_parquet(f"{R}/data/turn_pct.parquet", columns=["ticker", "date", "turn_plus"]).rename(columns={"date": "d"}); TP["d"] = TP.d.astype(str).str[:10]; X = X.merge(TP, on=["ticker", "d"], how="left")
AN = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "v", "rs"]).rename(columns={"date": "d"}); AN["d"] = AN.d.astype(str).str[:10]
X = X.merge(AN, on=["ticker", "d"], how="left"); X = X[X.d >= "2024-01-01"].reset_index(drop=True)
gx = X.groupby("ticker", sort=False)
X["crel"] = X.close_x / gx.close_x.transform(lambda s: s.shift(1).rolling(60, min_periods=40).median())
X["oq"] = gx.open_x.transform(lambda s: s.shift(1).rolling(120, min_periods=60).quantile(0.7)); X["mq"] = gx.mid_x.transform(lambda s: s.shift(1).rolling(120, min_periods=60).quantile(0.7))
light = np.where(X.crel.notna(), X.crel < 0.8, X.C < 4); D_ = (X.M - X.C).round(1); DO = (X.O - X.M).round(1); gold = (D_.abs() <= 0.8) & (DO.abs() <= 0.8)
cells = {"TURN+ top decile": X.turn_plus >= np.nanquantile(X.turn_plus, 0.9), "anatomy rev+RS": (X.v == "rev") & X.rs.fillna(False).astype(bool),
         "U7-9": X.u.isin(["U7", "U8", "U9"]), "U1-3": X.u.isin(["U1", "U2", "U3"]), "DN7-9": X.dn.isin(["DN7", "DN8", "DN9"]), "DN1-3": X.dn.isin(["DN1", "DN2", "DN3"]),
         "BLUE": (X.O >= 4.5) & (X.M >= 3) & light, "CYAN": (X.O >= X.oq) & (X.M >= X.mq) & (X.crel < 0.8), "FUCHSIA": (D_ >= 0) & ~gold & (X.crel < 0.8)}
y = X.piv3.to_numpy(float); st_loc = X.st.to_numpy(); cq2 = np.digitize(X.clv.fillna(0), cq); yr2 = X.yr.to_numpy()
st_c = st_loc * 1000 + cq2 * 10 + (yr2.astype(int) - 2024); st_n = st_loc * 1000 + (yr2.astype(int) - 2024)
dayx, dixx = np.unique(X.d.to_numpy(), return_inverse=True); Qi = 0.05 / 9 / 2 * 100
def lift_ci(m, st_):
    e = pd.Series(st_).map(pd.Series(y).groupby(st_).mean()).to_numpy(); s = m & np.isfinite(e)
    ys = np.bincount(dixx[s], weights=y[s], minlength=len(dayx)); es = np.bincount(dixx[s], weights=e[s], minlength=len(dayx)); keep = es > 0; ys, es = ys[keep], es[keep]
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / es[I].sum(1); return y[s].sum() / es.sum(), *np.percentile(bs, [Qi, 100 - Qi])
rows2 = []
for name, m in cells.items():
    m = m.fillna(False).to_numpy(bool); ln = lift_ci(m, st_n); lc = lift_ci(m, st_c)
    rows2.append({"layer": name, "n": int(m.sum()), "lift_location": ln[0], "lift_loc+candle": lc[0], "lo": lc[1], "hi": lc[2], "label": "SURVIVES" if lc[1] > 1 else ("CANDLE-CARRIED" if ln[0] > 1.05 else "NULL")})
T2 = pd.DataFrame(rows2); T2.to_parquet(f"{H}/result_layers.parquet", index=False); print(T2.round(3).to_string(index=False))
