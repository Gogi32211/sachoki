"""ANAT_RS_QUAD_V1 — sealed (k=2). usage: python run.py <seal16>"""
import os, sys, io, json, hashlib, contextlib, runpy, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; BB = f"{R}/research_out/base_build_v1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
argv0 = sys.argv
sys.argv = ["run.py", open(f"{BB}/seal.txt").read().strip()]
with contextlib.redirect_stdout(io.StringIO()):
    g = runpy.run_path(f"{BB}/run.py")
sys.argv = argv0
F, tk, D, c, v, rs_spy, n = g["F"], g["tk"], g["D"], g["c"], g["v"], g["rs"], g["n"]
rng = np.random.default_rng(20261022); Q = 0.05 / 2 / 2 * 100

px = pd.read_parquet(f"{R}/data/etf_px.parquet"); px.index = px.index.astype(str).str[:10]
smap = json.load(open(f"{R}/data/sector_map.json"))
info = json.load(open(f"{R}/data/ticker_info_cache.json"))
exch = {t: (x[0] if isinstance(x, list) else x).get("exchange", "") for t, x in info.items()}
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
       "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU",
       "Communication Services": "XLC", "Real Estate": "XLRE"}
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
rs_sec = np.zeros(n, bool); nq = np.zeros(n, bool)


def intact(cl, b):
    with np.errstate(invalid="ignore", divide="ignore"):
        r = cl / b
    e = pd.Series(r).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
    return (r > e) & ~np.isnan(e)


for s, e in zip(starts, ends):
    t = tk[s]; ds = pd.Index(D[s:e]); cl = c[s:e]
    et = S2E.get(smap.get(t, ""), None)
    rs_sec[s:e] = intact(cl, px[et if et in px.columns else "SPY"].reindex(ds).to_numpy(float))
    nq[s:e] = exch.get(t, "") == "NASDAQ"


def quad(ix):
    sp, se = rs_spy[ix], rs_sec[ix]
    return np.select([se & ~sp, ~se & sp, se & sp], ["LEADER", "LAGGARD", "BOTH"], "NONE")


i = F.i.to_numpy()
cont = v == "cont"; bot = (v == "rev") | (v == "shake")
recent = np.zeros(n, bool)
for k in range(1, 11):
    sh = np.zeros(n, bool); sh[k:] = bot[:-k]; recent |= sh & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
same1 = np.r_[False, tk[1:] == tk[:-1]]
isrev = v[i] == "rev"
istrap = cont[i] & same1[i] & (v[np.maximum(i - 1, 0)] == "rev")
isnob = cont[i] & ~recent[i]
F = F.assign(q_now=quad(i), q_prev=quad(np.maximum(i - 1, 0)), nq=nq[i])


def diff(G, ma, mb, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy()
    sa = np.bincount(ix, x * ma, len(days)); na = np.bincount(ix, ma.astype(float), len(days))
    sb = np.bincount(ix, x * mb, len(days)); nbb = np.bincount(ix, mb.astype(float), len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    lo, hi = np.percentile(sa[I].sum(1) / na[I].sum(1) - sb[I].sum(1) / nbb[I].sum(1), [Q, 100 - Q])
    return x[ma].mean() - x[mb].mean(), lo, hi


res = {}
for test, pop, qcol, title in (("A", isrev, "q_now", "▽△ 🔻 bars, RS at the bar"),
                               ("B", istrap, "q_prev", "🔻→🔺 trap events, RS at the 🔻 bar")):
    print(f"\n===== TEST {test} · {title} · quadrant levels (adj pp) and LEADER − LAGGARD =====")
    for sub, sm in (("all $21+", np.ones(len(F), bool)), ("$21-89", (F.band == "21-89").to_numpy()), ("$89+", (F.band == "89+").to_numpy()),
                    ("NASDAQ", F.nq.to_numpy()), ("other", ~F.nq.to_numpy())):
        line = f"{sub:9s}"
        for w_ in ("MINE", "VERIFY"):
            m0 = pop & sm & (F.w == w_).to_numpy(); G = F[m0]; qv = G[qcol].to_numpy()
            lv = " ".join(f"{q_}:{G.adj[qv == q_].mean():+.2f}(n{(qv == q_).sum()})" for q_ in ("LEADER", "BOTH", "NONE", "LAGGARD"))
            if test == "B":
                nb_ = F[isnob & sm & (F.w == w_).to_numpy()].adj.mean()
                lv += f" | 🔺no-bottom {nb_:+.2f}"
            ma, mb = qv == "LEADER", qv == "LAGGARD"
            if ma.sum() < 300 or mb.sum() < 300:
                line += f"\n   {w_:6s} {lv} | THIN"; continue
            d_, lo, hi = diff(G, ma, mb)
            yrs = {y: G.adj[(G.yr == y).to_numpy() & ma].mean() - G.adj[(G.yr == y).to_numpy() & mb].mean()
                   for y in sorted(G.yr.unique()) if ((G.yr == y).to_numpy() & ma).sum() >= 30 and ((G.yr == y).to_numpy() & mb).sum() >= 30}
            line += f"\n   {w_:6s} {lv} | LEADER−LAGGARD {d_:+.2f} [{lo:+.2f},{hi:+.2f}] {' '.join(f'{y[2:]}:{x:+.2f}' for y, x in yrs.items())}"
            if sub == "all $21+": res[(test, w_)] = dict(d=d_, lo=lo, hi=hi, yrs=yrs)
        print(line)

print("\n===== VERDICT ($21+, k=2) =====")
for test in ("A", "B"):
    if (test, "MINE") not in res or (test, "VERIFY") not in res:
        print(f"{test}: THIN — no verdict"); continue
    m_, v_ = res[(test, "MINE")], res[(test, "VERIFY")]
    yv = sum(v_["yrs"].get(y, -1) > 0 for y in ("2024", "2025", "2026"))
    ok_ = v_["d"] > 0 and v_["lo"] > 0 and m_["d"] > 0 and yv >= 2
    print(f"{test}: MINE {m_['d']:+.2f} · VERIFY {v_['d']:+.2f} [{v_['lo']:+.2f},{v_['hi']:+.2f}] · VERIFY yrs>0 {yv}/3 → {'PASS' if ok_ else 'NULL'}")
