"""STATE_RETEST_V1 — descriptive follow-up (user 2026-11-01: "jer ubralod wlebis mixedvit. an kvartlebis mixedvitac"). No test, no verdict."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, block_bound, day_bound                                   # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 40
STATES = ("BULL_LO", "BULL_HI", "BEAR_LO", "BEAR_HI")
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
U = b.ok & np.isfinite(A2); idx_all = np.arange(n)
WI = np.full(n, -1, np.int8)
for wi, (w, r) in enumerate(WIN.items()):
    WI[b.in_window(idx_all, *r)] = wi
log("Book21 eligible", int(U.sum()))

# ---- SPY state per session (t-1), identical to REGIME_STYLE_V1
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
days = np.unique(D); ND = len(days); sp_ = spy.reindex(days).ffill()
ema = sp_.ewm(span=200, adjust=False, min_periods=120).mean()
lr = np.log(sp_).diff(); rv = lr.rolling(20).std() * np.sqrt(252); rvmed = rv.rolling(252, min_periods=200).median()
bull_t = (sp_ > ema).shift(1).fillna(False).astype(bool).to_numpy(); hi_t = (rv > rvmed).shift(1).fillna(False).astype(bool).to_numpy()
known = (ema.notna() & rvmed.notna()).shift(1, fill_value=False).to_numpy()
ST_D = np.where(~known, -1, np.where(bull_t, 0, 2) + np.where(hi_t, 1, 0)).astype(np.int64)   # 0 BULL_LO 1 BULL_HI 2 BEAR_LO 3 BEAR_HI
DI = np.searchsorted(days, D)
log("state days", {s: int((ST_D == i).sum()) for i, s in enumerate(STATES)}, "unknown", int((ST_D < 0).sum()))

# ---- signals
SIG, cov = {}, {}
for src, pth in (("v1", f"{RO}/edge_hist_v1/fires.parquet"), ("v2", f"{RO}/edge_hist_v2/fires.parquet")):
    F = pd.read_parquet(pth); fi = b.rows_of("sym", F.ticker.to_numpy(), F.d.astype(str).str[:10].to_numpy())
    cov[src] = {"fires": int(len(F)), "matched": int((fi >= 0).sum()), "eligible": int(((fi >= 0) & U[np.maximum(fi, 0)]).sum())}
    for su, g in F.assign(fi=fi).groupby("setup"):
        x = g.fi.to_numpy(); x = np.unique(x[x >= 0]); SIG[f"{src}:{su}"] = x[U[x]]
    del F
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
con.close()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
cov["tz"] = {"rows": int(len(X)), "matched": int(k.sum()), "shape_ok": int(shp.sum())}
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; del X; CODE = CODE.astype("U4")
for cd in "T1 T1G T2 T2G T3 T4 T5 T6 T9 T10 T11 T12 Z1 Z1G Z2 Z2G Z3 Z4 Z5 Z6 Z7 Z9 Z10 Z11 Z12".split():
    SIG[cd] = np.flatnonzero(U & (CODE == cd))
del CODE
names = list(SIG); NS = len(names)
log("signals", NS, "coverage", cov)
assert NS == 132, NS


# ---- year / quarter tables (descriptive)
Yr = D.astype("U4"); Qn = ((pd.Series(D).str[5:7].astype(int) - 1) // 3 + 1).astype(str).to_numpy()
Qt = np.char.add(np.char.add(Yr, "Q"), Qn.astype("U1"))
rows_y, rows_q = [], []
for nm in names:
    x = SIG[nm]
    g = pd.DataFrame({"y": Yr[x], "q": Qt[x], "a": A2[x], "d": D[x], "t": tk[x]})
    for key, out in (("y", rows_y), ("q", rows_q)):
        a = g.groupby(key).agg(A2=("a", "mean"), n=("a", "size"), days=("d", "nunique"), tickers=("t", "nunique"), med=("a", "median"), win=("a", lambda v: float((v > 0).mean())))
        a["signal"] = nm; out.append(a.reset_index().rename(columns={key: "period"}))
Ytab = pd.concat(rows_y); Qtab = pd.concat(rows_q)
Ytab.to_parquet(f"{H}/years.parquet"); Qtab.to_parquet(f"{H}/quarters.parquet")
# market context per year / quarter
spd = sp_.copy(); spd.index = pd.Index(days)
ctx = []
for key, lab in (("y", Yr), ("q", Qt)):
    per = pd.Series(lab).groupby(DI).first(); per.index = days[per.index]
    for p_, dd in pd.Series(per.index, index=per.values).groupby(level=0):
        dl = dd.to_numpy(); s0, s1 = spd.loc[dl[0]], spd.loc[dl[-1]]
        stv = ST_D[np.searchsorted(days, dl)]
        ctx.append({"kind": key, "period": p_, "spy_ret": round(float(s1 / s0 - 1) * 100, 1),
                    **{f"share_{s}": round(float((stv == i).mean()), 3) for i, s in enumerate(STATES)},
                    "n_bars": int((U & np.isin(DI, np.searchsorted(days, dl))).sum()) if False else None})
pd.DataFrame(ctx).to_parquet(f"{H}/period_context.parquet")
log("written years / quarters", len(Ytab), len(Qtab))
