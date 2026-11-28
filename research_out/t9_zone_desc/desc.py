"""T9_ZONE_DESC — descriptive (not sealed). User 2026-11-28 (AMD 1D 2026-03-16 / 03-31): T9 inside the Feb-Mar accumulation zone
started the rise. On AMD's 17 T9 bars the winners sat in a tight 25-day range after Z-absorption days, with L34 on the T9 bar,
RSI 40-55 and △ 1H reversal; the losers had 4H ▲ + a strong BUY in deep oversold. Questions (all fixed before outcomes):
  Q1 does T9 inside the zone (ACC / ACC2, as research_out/mtf_nest_acc) beat the zone itself (ACC days without T9)?
  Q2 L34 on the T9 bar vs not.  Q3 4H ▲ (x_h4_rev_today) / BUY 🟢 (x_rev_buy_*) on the T9 bar as a warning.
  Also: ≥ 2 Z-absorption days in the 4 bars before T9, RSI bands, △ 1H, the full AMD-like combination.
Liquid-500 point-in-time, M20 = h20 − same-day L500 mean; 2004-21 and 2022-26 shown apart; price bands; A2 (ATR-matched)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c))
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
def hz(k):
    i = np.arange(n); j = i + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; return x
H20 = hz(20)
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
k_ = L500 & np.isfinite(H20); M20 = H20 - pd.Series(H20[k_]).groupby(D[k_]).mean().reindex(D).to_numpy()
# ── marks from the two DBs (hist ≤ 2021 by series, app ≥ 2022 by symbol) ──
import studio.paths as P
con = duckdb.connect(); con.execute("SET memory_limit='4GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)")
con.execute(f"ATTACH '{P.ANALYTICS_DB}' AS ap (READ_ONLY)")
def mark(where_h, where_p, label):
    m = np.zeros(n, bool)
    X = con.execute(f"select ticker, cast(date as varchar) d from hh.bars where {where_h} and date >= '2003-11-01' and date <= '2021-12-31'").fetchdf()
    r = bk.rows_of("series", X.ticker.to_numpy(), X.d.to_numpy()); m[r[r >= 0]] = True; a = (r >= 0).mean()
    X = con.execute(f"select distinct ticker, cast(date as varchar) d from ap.bars where {where_p} and date >= '2022-01-01'").fetchdf()
    r = bk.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); m[r[r >= 0]] = True
    log(label, "hist match", round(a, 3), "prod match", round((r >= 0).mean(), 3), "rows", int(m.sum())); return m
ZA = "('Z1','Z1G','Z2','Z2G','Z5','Z10','Z11')"
za = mark(f"z_sig in {ZA}", f"z_sig in {ZA}", "Z-absorb")
T9 = mark("t_sig = 'T9'", "t_sig = 'T9'", "T9")
L34 = mark("regexp_matches(coalesce(l_sig,''), '(^|[^0-9])34([^0-9]|$)')", "regexp_matches(coalesce(l_sig,''), '(^|[^0-9])34([^0-9]|$)')", "L34")
log("l_sig sample", con.execute("select l_sig, count(*) n from hh.bars where l_sig like '%34%' group by 1 order by 2 desc limit 6").fetchall())
def v4key(key):
    m = np.zeros(n, bool)
    for f, how, lo, hi in ((f"{ROOT}/data/hist/v4_signals_hist.parquet", "series", "2003-11-01", "2021-12-31"),
                           (f"{ROOT}/data/v4_signals.parquet", "sym", "2022-01-01", "2026-12-31")):
        X = con.execute(f"select ticker, cast(date as varchar) d from '{f}' where list_contains(string_split(v4_keys,' '), '{key}') and date between '{lo}' and '{hi}'").fetchdf()
        r = bk.rows_of(how, X.ticker.to_numpy(), X.d.to_numpy()); m[r[r >= 0]] = True
    log("v4", key, int(m.sum())); return m
H4 = v4key("x_h4_rev_today"); H1 = v4key("x_h1_rev_today")
BUY = v4key("x_rev_buy_echo") | v4key("x_rev_buy_noecho")
# ── RSI14 (Wilder) per chain, ACC zones, Z-run before ──
dc = np.r_[np.nan, np.diff(c)]; dc[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
up = pd.Series(np.clip(dc, 0, None)); dn = pd.Series(np.clip(-dc, 0, None))
ew = lambda s: s.groupby(tk).transform(lambda x: x.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean())
RSI = (100 - 100 / (1 + ew(up) / ew(dn))).to_numpy()
hi25 = pd.Series(h).groupby(tk).rolling(25, min_periods=25).max().reset_index(level=0, drop=True).sort_index().to_numpy()
lo25 = pd.Series(l).groupby(tk).rolling(25, min_periods=25).min().reset_index(level=0, drop=True).sort_index().to_numpy()
idx = np.arange(n); cnt = np.zeros(n, np.int16); zr4 = np.zeros(n, np.int16)
for k in range(25):
    j = idx - k; ok = (j >= 0); ok[ok] &= tk[j[ok]] == tk[ok]; jj = np.where(ok, j, 0)
    cnt += (ok & za[jj] & (l[jj] <= 1.06 * lo25)).astype(np.int16)
    if 1 <= k <= 4: zr4 += (ok & za[jj]).astype(np.int16)
RNG = hi25 / lo25 - 1
ACC = (RNG <= 0.35) & (cnt >= 2); ACC2 = (RNG <= 0.20) & (cnt >= 3)
ZRUN = zr4 >= 2
log("L500 shares: ACC", round(float(ACC[L500].mean()), 3), "ACC2", round(float(ACC2[L500].mean()), 3), "T9", round(float(T9[L500].mean()), 4))
yr = D.astype("U4").astype(int); px = c
def stats(m):
    out = {}
    for w, (a, b) in {"04-21": (2004, 2021), "22-26": (2022, 2026)}.items():
        r = np.flatnonzero(m & L500 & np.isfinite(M20) & (yr >= a) & (yr <= b))
        if len(r) < 40: out[w] = {"n": int(len(r))}; continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(400)]
        top = pd.Series(M20[r], index=tk[r]).groupby(level=0).sum().sort_values(ascending=False)
        bands = {bn: round(float(M20[r][(px[r] >= lo) & (px[r] < hi_)].mean()), 2) if ((px[r] >= lo) & (px[r] < hi_)).sum() >= 30 else None
                 for bn, lo, hi_ in (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))}
        out[w] = {"n": int(len(r)), "days": int(len(d)), "tk": int(len(np.unique(tk[r]))), "dm": round(float(d.mean()), 2),
                  "ci": [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)],
                  "med": round(float(np.median(M20[r])), 2), "top10out": round(float(M20[r][~np.isin(tk[r], top.index[:10])].mean()), 2),
                  "A2": round(float(np.nanmean(bk.A2[r])), 2), "up%": round(float((H20[r] > 0).mean() * 100), 1),
                  "yrs+": f"{int((yy > 0).sum())}/{len(yy)}", "bands": bands}
    return out
R40 = (RSI >= 40) & (RSI < 55); RLO = RSI < 40
arms = {
 "all L500": np.ones(n, bool), "ACC zone": ACC, "ACC2 zone": ACC2,
 "T9": T9, "T9 ∧ ACC": T9 & ACC, "ACC ∧ ¬T9": ACC & ~T9, "T9 ∧ ACC2": T9 & ACC2, "ACC2 ∧ ¬T9": ACC2 & ~T9, "T9 ∧ ¬ACC": T9 & ~ACC,
 "T9 ∧ Zrun(≥2 Z in 4 before)": T9 & ZRUN, "T9 ∧ ¬Zrun": T9 & ~ZRUN, "T9 ∧ ACC ∧ Zrun": T9 & ACC & ZRUN,
 "T9 ∧ L34": T9 & L34, "T9 ∧ ¬L34": T9 & ~L34, "L34 ∧ ¬T9": L34 & ~T9, "T9 ∧ ACC ∧ L34": T9 & ACC & L34, "T9 ∧ ACC ∧ ¬L34": T9 & ACC & ~L34,
 "T9 ∧ 4H▲": T9 & H4, "T9 ∧ ¬4H▲": T9 & ~H4, "T9 ∧ BUY🟢": T9 & BUY, "T9 ∧ 4H▲ ∧ BUY🟢": T9 & H4 & BUY, "T9 ∧ 4H▲ ∧ RSI<40": T9 & H4 & RLO,
 "T9 ∧ △1H": T9 & H1, "T9 ∧ ¬△1H": T9 & ~H1,
 "T9 ∧ RSI<40": T9 & RLO, "T9 ∧ RSI 40-55": T9 & R40, "T9 ∧ RSI≥55": T9 & (RSI >= 55),
 "AMD-like: T9∧ACC2∧Zrun∧L34∧RSI40-55∧¬4H▲": T9 & ACC2 & ZRUN & L34 & R40 & ~H4,
 "AMD-like loose: T9∧ACC∧Zrun∧RSI40-55∧¬4H▲": T9 & ACC & ZRUN & R40 & ~H4,
 "zone-only twin: ACC∧Zrun∧RSI40-55∧¬4H▲∧¬T9": ACC & ZRUN & R40 & ~H4 & ~T9,
 "BUY🟢 (any bar)": BUY, "BUY🟢 ∧ ¬T9": BUY & ~T9, "BUY🟢 ∧ 4H▲ ∧ ¬T9": BUY & H4 & ~T9, "△1H ∧ ¬T9": H1 & ~T9,
}  # BUY / △1H controls added after the first run (post-hoc)
res = {k: stats(m) for k, m in arms.items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
for k, s in res.items():
    for w in ("04-21", "22-26"):
        x = s[w]
        if "dm" in x: print(f"{k:46s} {w} n={x['n']:7d} d={x['days']:4d} tk={x['tk']:4d} | dm {x['dm']:+.2f} {x['ci']} med {x['med']:+.2f} top10out {x['top10out']:+.2f} A2 {x['A2']:+.2f} up {x['up%']}% yrs {x['yrs+']} | {x['bands']}")
        else: print(f"{k:46s} {w} n={x['n']}")
log("end")
