"""RS_BENCHMARK_CHECK — POST-HOC, DESCRIPTIVE ONLY (no verdict, no k). User 2026-10-22: "what if the stock is Nasdaq?"
Re-reads two findings measured with SPY-RS under three benchmarks, same formula (ratio > EWM span 200, min 120):
  SPY   every stock vs SPY (what ▽△ 💪 uses)
  SEC   stock vs its sector ETF (XL*), SPY fallback (what the edges' 🏆RS uses)
  QQQ   NASDAQ-listed stocks vs QQQ, everyone else vs SPY
Findings re-read (both on data whose outcomes were already read — second look):
  (1) RS_TURN_ADJ: ▽△ 🔻 → 🔺 next bar, split by RS at the bottom bar, vs 🔺 with no bottom in 10 bars
  (2) BASE_BUILD:  BASE ladder (axes A1-A6, A7 dropped) top(5+) − bottom(≤1) inside RS-intact vs RS-broken names"""
import os, sys, io, json, contextlib, runpy, numpy as np, pandas as pd
R = "/Users/sachoki/Desktop/sachoki-desktop"; BB = f"{R}/research_out/base_build_v1"
sys.argv = ["run.py", open(f"{BB}/seal.txt").read().strip()]
with contextlib.redirect_stdout(io.StringIO()):
    g = runpy.run_path(f"{BB}/run.py")
F, tk, D, c, v, n, rng = g["F"], g["tk"], g["D"], g["c"], g["v"], g["n"], np.random.default_rng(7)
import duckdb
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path
px = pd.read_parquet(f"{R}/data/etf_px.parquet"); px.index = px.index.astype(str).str[:10]
qqq = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True).execute(
    "SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) FROM bars WHERE ticker='QQQ' GROUP BY 1").fetchall()
px["QQQ"] = pd.Series(dict(qqq))
smap = json.load(open(f"{R}/data/sector_map.json"))
info = json.load(open(f"{R}/data/ticker_info_cache.json"))
exch = {t: (x[0] if isinstance(x, list) else x).get("exchange", "") for t, x in info.items()}
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
       "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU",
       "Communication Services": "XLC", "Real Estate": "XLRE"}
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
RS = {k: np.zeros(n, bool) for k in ("SPY", "SEC", "QQQ")}; is_nq = np.zeros(n, bool)


def intact(cl, b):
    with np.errstate(invalid="ignore", divide="ignore"):
        r = cl / b
    e = pd.Series(r).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
    return (r > e) & ~np.isnan(e)


for s, e in zip(starts, ends):
    t = tk[s]; ds = pd.Index(D[s:e]); cl = c[s:e]
    spy = intact(cl, px["SPY"].reindex(ds).to_numpy(float)); RS["SPY"][s:e] = spy
    et = S2E.get(smap.get(t, ""), None)
    RS["SEC"][s:e] = intact(cl, px[et].reindex(ds).to_numpy(float)) if et in px.columns else spy
    nq = exch.get(t, "") == "NASDAQ"; is_nq[s:e] = nq
    RS["QQQ"][s:e] = intact(cl, px["QQQ"].reindex(ds).to_numpy(float)) if nq else spy
F = F.copy(); i = F.i.to_numpy(); F["nq"] = is_nq[i]
print(f"bars {len(F):,} · NASDAQ-listed share {F.nq.mean()*100:.0f}% · RS-intact share  SPY {RS['SPY'][i].mean()*100:.0f}%  SEC {RS['SEC'][i].mean()*100:.0f}%  QQQ {RS['QQQ'][i].mean()*100:.0f}%")
print(f"agreement with SPY-RS:  SEC {np.mean(RS['SEC'][i] == RS['SPY'][i])*100:.0f}%  QQQ (NASDAQ names only) {np.mean(RS['QQQ'][i][F.nq] == RS['SPY'][i][F.nq])*100:.0f}%")


def ci(x, d, nb=1000):
    days, ix = np.unique(d, return_inverse=True); sx = np.bincount(ix, x); nx = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); return np.percentile(sx[I].sum(1) / nx[I].sum(1), [2.5, 97.5])


def diff(G, ma, mb, nb=1000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy()
    sa = np.bincount(ix, x * ma, len(days)); na = np.bincount(ix, ma.astype(float), len(days))
    sb = np.bincount(ix, x * mb, len(days)); nbb = np.bincount(ix, mb.astype(float), len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    lo, hi = np.percentile(sa[I].sum(1) / na[I].sum(1) - sb[I].sum(1) / nbb[I].sum(1), [2.5, 97.5])
    return x[ma].mean() - x[mb].mean(), lo, hi, int(ma.sum())


# (1) turn after a bottom, split by RS at the bottom bar
cont = v == "cont"; bot = (v == "rev") | (v == "shake")
same1 = np.r_[False, tk[1:] == tk[:-1]]; prev_v = np.r_[np.array([""], dtype=object), v[:-1]]
adj_ = cont & same1 & (prev_v == "rev")
recent = np.zeros(n, bool)
for k in range(1, 11):
    sh = np.zeros(n, bool); sh[k:] = bot[:-k]; recent |= sh & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
nob = cont & ~recent
print("\n===== (1) 🔻 → 🔺 next bar, split by RS at the 🔻 bar, Δ vs 🔺 with no bottom (adj book-exit pp, 95% CI) =====")
for subset, msk in (("all $21+", np.ones(len(F), bool)), ("NASDAQ-listed", F.nq.to_numpy()), ("other", ~F.nq.to_numpy())):
    for bench in ("SPY", "SEC", "QQQ"):
        if bench == "QQQ" and subset == "other": continue
        rsb = np.r_[False, RS[bench][:-1]][i]
        line = f"{subset:14s} {bench}"
        for w_ in ("MINE", "VERIFY"):
            G = F[msk & (F.w == w_).to_numpy()]; ig = G.i.to_numpy(); rb = np.r_[False, RS[bench][:-1]][ig]
            A = adj_[ig]; NB = nob[ig]
            d1, l1, h1, n1 = diff(G, A & ~rb, NB); d2, l2, h2, n2 = diff(G, A & rb, NB)
            line += f" | {w_}: noRS {d1:+.2f} [{l1:+.2f},{h1:+.2f}] n{n1}  RS {d2:+.2f} [{l2:+.2f},{h2:+.2f}] n{n2}"
        print(line)

# (2) BASE ladder (A1-A6, no A7) inside RS-intact vs RS-broken
s6 = (F[["A1_spring", "A2_floor_rs", "A3_edge_fam", "A4_evidence", "A5_absorb", "A6_base"]].sum(axis=1)).to_numpy()
top = s6 >= 5; bottom = s6 <= 1
print("\n===== (2) BASE (A1-A6) top 5+ − bottom ≤1, inside RS-intact vs RS-broken (adj book-exit pp, 95% CI) =====")
for subset, msk in (("all $21+", np.ones(len(F), bool)), ("NASDAQ-listed", F.nq.to_numpy()), ("other", ~F.nq.to_numpy())):
    for bench in ("SPY", "SEC", "QQQ"):
        if bench == "QQQ" and subset == "other": continue
        line = f"{subset:14s} {bench}"
        for w_ in ("MINE", "VERIFY"):
            m0 = msk & (F.w == w_).to_numpy(); G = F[m0]; rb = RS[bench][G.i.to_numpy()]
            t_, b_ = top[m0], bottom[m0]
            d1, l1, h1, n1 = diff(G, t_ & rb, b_ & rb); d2, l2, h2, n2 = diff(G, t_ & ~rb, b_ & ~rb)
            line += f" | {w_}: RS✓ {d1:+.2f} [{l1:+.2f},{h1:+.2f}]  RS✗ {d2:+.2f} [{l2:+.2f},{h2:+.2f}] (top n {n2})"
        print(line)
    if subset == "all $21+":
        for bench in ("SPY", "SEC", "QQQ"):
            rb = RS[bench][i]
            print(f"   level, {bench}: RS✓ mean adj {F.adj[rb].mean():+.2f} · RS✗ {F.adj[~rb].mean():+.2f} · gap {F.adj[rb].mean() - F.adj[~rb].mean():+.2f}")
