"""SECTOR_STYLE_V1 — the sealed run (SPEC.md, 61d551f). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/e1_sector_hedge_v1")
from book2 import Book21                                                          # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 4
ETFS = ["XLK", "XLF", "XLE", "XLV", "XLI", "XLY", "XLP", "XLB", "XLU"]
wname = lambda d: "MINE" if d <= "2012-12-31" else ("VERIFY" if d <= "2021-12-31" else "HOLDOUT")
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261124)


def sic_label(s):        # copied verbatim from e1_sector_hedge_v1/run.py (importing it would execute that study)
    try: s = int(s)
    except (TypeError, ValueError): return "SPY"
    R = [((100, 999), "XLP"), ((1000, 1099), "XLB"), ((1400, 1499), "XLB"), ((1200, 1399), "XLE"), ((1500, 1799), "XLI"), ((2000, 2199), "XLP"),
         ((2200, 2399), "XLY"), ((2400, 2499), "XLB"), ((2600, 2699), "XLB"), ((2500, 2599), "XLY"), ((2700, 2799), "COMM"), ((2800, 2829), "XLB"),
         ((2850, 2899), "XLB"), ((2830, 2839), "XLV"), ((2840, 2849), "XLP"), ((2900, 2999), "XLE"), ((3000, 3099), "XLB"), ((3200, 3399), "XLB"),
         ((3100, 3199), "XLY"), ((3400, 3569), "XLI"), ((3570, 3579), "XLK"), ((3580, 3629), "XLI"), ((3630, 3659), "XLY"), ((3660, 3679), "XLK"),
         ((3680, 3699), "XLI"), ((3710, 3719), "XLY"), ((3720, 3799), "XLI"), ((3800, 3819), "XLI"), ((3820, 3829), "XLK"), ((3830, 3859), "XLV"),
         ((3860, 3999), "XLY"), ((4000, 4799), "XLI"), ((4800, 4899), "COMM"), ((4920, 4925), "XLE"), ((4950, 4961), "XLI"), ((4900, 4999), "XLU"),
         ((5120, 5129), "XLV"), ((5140, 5149), "XLP"), ((5170, 5179), "XLE"), ((5000, 5199), "XLI"), ((5400, 5499), "XLP"), ((5910, 5919), "XLP"),
         ((5200, 5999), "XLY"), ((6798, 6798), "REIT"), ((6500, 6599), "REIT"), ((6000, 6499), "XLF"), ((6700, 6799), "XLF"), ((7000, 7299), "XLY"),
         ((7310, 7319), "COMM"), ((7370, 7379), "XLK"), ((7300, 7399), "XLI"), ((7500, 7599), "XLY"), ((7800, 7899), "COMM"), ((7900, 7999), "XLY"),
         ((8000, 8099), "XLV"), ((8200, 8299), "XLY"), ((8000, 8999), "XLI")]
    for (a, b_), lab in R:
        if a <= s <= b_: return lab
    return "SPY"


b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
idx = np.arange(n); days = np.unique(D)
# ---- sector of each bar
ref = pd.read_parquet(f"{RO}/delist_v1/data/ref_tickers.parquet"); ref = ref[ref.cik.notna()]
SIC = pd.read_parquet(f"{H}/data/cik_sic_all.parquet").set_index("cik").sic.to_dict()
ref["lab"] = [sic_label(SIC.get(str(x).zfill(10))) for x in ref.cik]
ref["lab"] = ref.lab.replace({"COMM": "XLK", "REIT": "XLF"})
g = ref.groupby("ticker").lab.agg(lambda s: s.iloc[0] if s.nunique() == 1 else "CONFLICT")
sym = b.B["sym"].to_numpy().astype(str)
SEC = pd.Series(sym).map(g).fillna("SPY").to_numpy().astype("U8")
SEC = np.where(np.isin(SEC, ETFS), SEC, "")
# ---- ETF / SPY closes
con = duckdb.connect()
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
PX = {}
for e in ETFS + ["SPY"]:
    Sx = con.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='{e}' AND date<='2021-12-31'
                         QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
    Px = con.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='{e}'
                         QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
    ov = Sx.merge(Px, on="d", suffixes=("_h", "_p")); sc = float((ov.close_h / ov.close_p).median())
    PX[e] = pd.concat([Sx.set_index("d").close, Px[Px.d >= "2022-01-01"].set_index("d").close * sc]).sort_index().reindex(days).ffill()
con.close()


def state(px):
    ema = px.ewm(span=200, adjust=False, min_periods=120).mean(); lr = np.log(px).diff()
    rv = lr.rolling(20).std(); med = rv.rolling(252, min_periods=200).median()
    known = (ema.notna() & med.notna()).shift(1, fill_value=False).astype(bool)
    bull = (px > ema).shift(1).fillna(False).astype(bool); hi = (rv > med).shift(1).fillna(False).astype(bool)
    return pd.DataFrame({"known": known, "bull": bull, "hi": hi, "above": (px > ema) & ema.notna()}, index=days)


STATE = {e: state(PX[e]) for e in ETFS}; SPYS = state(PX["SPY"])
# per-bar sector state
dpos = np.searchsorted(days, D)
SB = np.zeros(n, bool); SH = np.zeros(n, bool); SK = np.zeros(n, bool)
for e in ETFS:
    m = SEC == e; st = STATE[e]
    SK[m] = st.known.to_numpy()[dpos[m]]; SB[m] = st.bull.to_numpy()[dpos[m]]; SH[m] = st.hi.to_numpy()[dpos[m]]
spy_bull = SPYS.bull.to_numpy()[dpos] & SPYS.known.to_numpy()[dpos]
# ---- styles
G = pd.Series(tk); ratio = c / PX["SPY"].reindex(D).to_numpy(float)
remA = pd.Series(ratio).groupby(G).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
RS = np.isfinite(remA) & np.isfinite(ratio) & (ratio > remA)
rsi = b.rsi.astype(float); tp = pd.Series((h + l + c) / 3.0)
sma = tp.groupby(G).transform(lambda s: s.rolling(20, min_periods=20).mean())
md = (tp - sma).abs().groupby(G).transform(lambda s: s.rolling(20, min_periods=20).mean())
cci = ((tp - sma) / (0.015 * md.replace(0, 1e-10))).to_numpy()
U = b.ok & np.isfinite(A2)
UM = U & (SEC != "") & SK
OS = UM & ((rsi < 30) | (cci < -200)); MOM = UM & RS & (rsi >= 60)
res = {"spec": "SPEC.md (61d551f)", "protocol": b.protocol,
       "coverage": {"eligible": int(U.sum()), "with_sector": int((U & (SEC != "")).sum()), "share": round(float((U & (SEC != "")).sum() / U.sum()), 3),
                    "by_sector": {e: int((U & (SEC == e)).sum()) for e in ETFS}, "conflict_tickers": int((g == "CONFLICT").sum())}, "tests": {}}
log("coverage", res["coverage"])


def runs(mask):
    out = []; i = 0; m = mask
    while i < len(m):
        if m[i]:
            j = i
            while j + 1 < len(m) and m[j + 1]: j += 1
            out.append((i, j)); i = j + 1
        else: i += 1
    return out


def ep_rows(state_fn):
    rows = []
    for e in ETFS:
        st = STATE[e]; mk = (st.known & state_fn(st)).to_numpy()
        se = SEC == e
        dO = pd.DataFrame({"p": dpos[OS & se], "a": A2[OS & se]}).groupby("p").a.agg(["sum", "count"]).reindex(range(len(days)), fill_value=0)
        dM = pd.DataFrame({"p": dpos[MOM & se], "a": A2[MOM & se]}).groupby("p").a.agg(["sum", "count"]).reindex(range(len(days)), fill_value=0)
        for i, j in runs(mk):
            L = j - i + 1
            if L < 10: continue
            no, nm = int(dO["count"].iloc[i:j + 1].sum()), int(dM["count"].iloc[i:j + 1].sum())
            if no < 30 or nm < 30: continue
            s = dO["sum"].iloc[i:j + 1].sum() / no - dM["sum"].iloc[i:j + 1].sum() / nm
            rows.append({"etf": e, "start": days[i], "end": days[j], "len": L, "n_os": no, "n_mom": nm, "s": round(float(s), 3), "win": wname(days[i])})
    return pd.DataFrame(rows)


def ep_test(name, T, side):
    out = {}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        x = T[T.win == w].s.to_numpy()
        out[w] = {"n_ep": int(len(x)), "mean_s": round(float(x.mean()), 3) if len(x) else None, "share_right": round(float((side * x > 0).mean()), 3) if len(x) else None}
    stop = (out["MINE"]["share_right"] or 0) < 0.5
    x = T[T.win.isin(["MINE", "VERIFY"])].s.to_numpy()
    bs = np.array([x[rng.integers(0, len(x), len(x))].mean() for _ in range(5000)])
    bound = float(np.percentile(bs, 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)))
    share = float((side * x > 0).mean()); mean = float(x.mean())
    sup = (not stop) and share >= 0.65 and side * mean >= 0.5 and side * bound > 0 and side * out["MINE"]["mean_s"] > 0 and side * out["VERIFY"]["mean_s"] > 0
    weak = (not stop) and side * mean >= 0.3 and share >= 0.60
    out.update({"MV_n_ep": int(len(x)), "MV_mean_s": round(mean, 3), "MV_share_right": round(share, 3), "MV_bound": round(bound, 3), "STOP": bool(stop),
                "verdict": "SUPPORTED" if sup else ("WEAK" if weak else "NULL"),
                "per_sector_MV": {e: {"n": int((T.etf == e).sum()), "mean_s": round(float(T[(T.etf == e) & T.win.isin(['MINE', 'VERIFY'])].s.mean()), 3)} for e in ETFS},
                "episodes": T.to_dict("records")})
    log(name, out["verdict"], "MV", out["MV_mean_s"], out["MV_share_right"], out["MV_bound"], "M", out["MINE"], "V", out["VERIFY"], "H", out["HOLDOUT"])
    return out


res["tests"]["H1_sector_bear_hi_OS"] = ep_test("H1", ep_rows(lambda st: (~st.bull) & st.hi), +1)
res["tests"]["H2_sector_bull_lo_MOM"] = ep_test("H2", ep_rows(lambda st: st.bull & ~st.hi), -1)


# ---- H3 diff-in-diff on SPY-bull days
def cellsum(mask):
    return pd.DataFrame({"p": dpos[mask], "a": A2[mask]}).groupby("p").a.agg(["sum", "count"]).reindex(range(len(days)), fill_value=0)


base = spy_bull & SK
cO_b, cM_b = cellsum(OS & base & ~SB), cellsum(MOM & base & ~SB)
cO_u, cM_u = cellsum(OS & base & SB), cellsum(MOM & base & SB)
okd = (cO_b["count"] >= 5) & (cM_b["count"] >= 5) & (cO_u["count"] >= 5) & (cM_u["count"] >= 5)
dd = ((cO_b["sum"] / cO_b["count"] - cM_b["sum"] / cM_b["count"]) - (cO_u["sum"] / cO_u["count"] - cM_u["sum"] / cM_u["count"]))[okd]
dd.index = days[dd.index]
def blk_mean_bound(x, alpha, mb=20, nb=5000):
    N = len(x); out = np.empty(nb)
    for q in range(nb):
        ii = np.empty(N, np.int64); i = 0
        while i < N:
            s0 = rng.integers(N); L_ = rng.geometric(1 / mb); kk = min(L_, N - i); ii[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        out[q] = x[ii].mean()
    return float(np.percentile(out, 100 * alpha))
wv = np.array([wname(d) for d in dd.index])
h3 = {w: {"days": int((wv == w).sum()), "mean": round(float(dd[wv == w].mean()), 3) if (wv == w).any() else None} for w in ("MINE", "VERIFY", "HOLDOUT")}
x = dd[np.isin(wv, ["MINE", "VERIFY"])].to_numpy(); mean3 = float(x.mean()); bnd3 = blk_mean_bound(x, ALPHA)
plain3 = float(np.percentile([x[rng.integers(0, len(x), len(x))].mean() for _ in range(5000)], 100 * ALPHA))
stop3 = (h3["MINE"]["mean"] or -1) < 0
sup3 = (not stop3) and mean3 >= 0.5 and bnd3 > 0 and h3["MINE"]["mean"] > 0 and h3["VERIFY"]["mean"] > 0
res["tests"]["H3_sector_beyond_SPY"] = {**h3, "MV_mean": round(mean3, 3), "MV_block_bound": round(bnd3, 3), "MV_plain_bound": round(plain3, 3), "STOP": bool(stop3),
                                        "cells_MV": {k_: round(float(A2[m & np.isin(D, dd.index[np.isin(wv, ['MINE', 'VERIFY'])])].mean()), 3) for k_, m in
                                                     (("OS_sector_bear", OS & base & ~SB), ("MOM_sector_bear", MOM & base & ~SB), ("OS_sector_bull", OS & base & SB), ("MOM_sector_bull", MOM & base & SB))},
                                        "verdict": "SUPPORTED" if sup3 else ("WEAK" if ((not stop3) and mean3 >= 0.3 and plain3 > 0) else "NULL")}
log("H3", res["tests"]["H3_sector_beyond_SPY"])


# ---- H4 break-outs / break-downs
def cross_events(up):
    eps = []
    for e in ETFS:
        ab = STATE[e].above.to_numpy(); kn = STATE[e].known.to_numpy()
        for i in range(21, len(days) - 11):
            if not kn[i]: continue
            if up and ab[i] and not ab[i - 1] and not ab[i - 20:i].any():
                eps.append((e, i))
            if (not up) and (not ab[i]) and ab[i - 1] and ab[i - 20:i].all():
                eps.append((e, i))
    rows = []
    for e, i in eps:
        m = U & (SEC == e) & (dpos >= i + 1) & (dpos <= i + 10)
        if m.sum() < 30: continue
        rows.append({"etf": e, "date": days[i], "n": int(m.sum()), "A2": round(float(A2[m].mean()), 3), "win": wname(days[i])})
    return pd.DataFrame(rows)


def mean_test(T, name, side=+1, decide=True):
    out = {w: {"n_ep": int((T.win == w).sum()), "mean": round(float(T[T.win == w].A2.mean()), 3) if (T.win == w).any() else None} for w in ("MINE", "VERIFY", "HOLDOUT")}
    x = T[T.win.isin(["MINE", "VERIFY"])].A2.to_numpy(); mean = float(x.mean())
    bs = np.array([x[rng.integers(0, len(x), len(x))].mean() for _ in range(5000)]); bound = float(np.percentile(bs, 100 * ALPHA))
    stop = (out["MINE"]["mean"] or -1) <= 0
    sup = (not stop) and mean >= 0.5 and bound > 0 and out["MINE"]["mean"] > 0 and out["VERIFY"]["mean"] > 0
    out.update({"MV_n_ep": int(len(x)), "MV_mean": round(mean, 3), "MV_bound": round(bound, 3), "share_pos": round(float((x > 0).mean()), 3), "STOP": bool(stop),
                "verdict": "SUPPORTED" if sup else ("WEAK" if ((not stop) and mean >= 0.3 and bound > 0) else "NULL"), "episodes": T.to_dict("records")})
    log(name, out["verdict"] if decide else "(descriptive)", "MV", out["MV_mean"], out["MV_bound"], "M", out["MINE"], "V", out["VERIFY"], "H", out["HOLDOUT"])
    return out


res["tests"]["H4_sector_breakout"] = mean_test(cross_events(True), "H4")
bd = mean_test(cross_events(False), "breakdown"); bd.pop("verdict"); bd.pop("STOP"); res["breakdown_descriptive"] = bd

# ---- descriptive: SPY-state style spread on the same mapped stocks, pooled
spy_hi = SPYS.hi.to_numpy()[dpos]
WM = {w: b.in_window(idx, *r) for w, r in {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}.items()}
mA = lambda m: round(float(A2[m].mean()), 3) if m.any() else None
res["pooled"] = {}
for nm, msk in (("SECTOR bear_hi", ~SB & SH), ("SECTOR bull_lo", SB & ~SH), ("SPY bear_hi", ~spy_bull & spy_hi), ("SPY bull_lo", spy_bull & ~spy_hi),
                ("SPY bull & SECTOR bear", spy_bull & ~SB), ("SPY bull & SECTOR bull", spy_bull & SB)):
    res["pooled"][nm] = {w: [mA(OS & msk & M), mA(MOM & msk & M)] for w, M in WM.items()}
    log("pooled OS/MOM", nm, res["pooled"][nm])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
