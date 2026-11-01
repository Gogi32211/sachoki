"""FOURIER_CYCLES_V1 — the sealed run (SPEC.md, 735ae8d). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, verdict_v2                                              # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 4
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
prnd = lambda x: int(np.floor(x + 0.5))                                            # Pine math.round (half up)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; c = b.c
idx = np.arange(n); sp = np.r_[False, tk[1:] == tk[:-1]]
assert (np.diff(np.flatnonzero(~sp)) > 0).all()
start = np.maximum.accumulate(np.where(~sp, idx, 0)); pos = idx - start
LEN = b.ends_of - start
G = pd.Series(tk)
log("frame", n, "tickers", int((~sp).sum()))

def ema(L):
    return pd.Series(c).groupby(G, sort=False).transform(lambda s: s.ewm(span=L, adjust=False).mean()).to_numpy()

PH = {}
for p in (200, 40, 55, 70, 13, 18, 23):
    raw = ema(max(2, prnd(p * 0.6))) - ema(prnd(p * 1.5))
    amp = pd.Series(raw).groupby(G, sort=False).transform(lambda s: s.rolling(p, min_periods=p).std(ddof=0)).to_numpy()
    PH[p] = np.where(amp > 1e-10, raw / np.where(amp > 1e-10, amp, 1), 0.0).astype(np.float32)
    PH[p][np.isnan(amp)] = np.nan
    log("phase", p)
lag = lambda x, k: np.where(pos >= k, np.r_[np.full(k, np.nan, np.float32), x[:-k]], np.nan)
WARM = pos >= 300


def sigs(thr, p2, p3):
    c1, c2, c3 = PH[200], PH[p2], PH[p3]; c2a, c2b, c3a = lag(c2, 1), lag(c2, 2), lag(c3, 1)
    c2_tr = (c2 < -thr) & (c2 > c2a) & (c2a <= c2b); c3_tr = (c3 < -thr) & (c3 > c3a)
    c2_cr = (c2 > thr) & (c2 < c2a) & (c2a >= c2b); c3_cr = (c3 > thr) & (c3 < c3a)
    su = WARM & c2_tr & c3_tr; sd = WARM & c2_cr & c3_cr
    return {"SYNC_UP": su, "STRONG_UP": su & (c1 < -0.5), "STRONG_DOWN": sd & (c1 > 0.5)}

# ---- RS (close/SPY > EWM200 of the ratio) and RSI-matched same-day control
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
con.close()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
ratio = c / pd.Series(D).map(spy).to_numpy(float)
rse = pd.Series(ratio).groupby(G, sort=False).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
rsi = b.rsi.astype(float)
U = b.ok & np.isfinite(A2) & np.isfinite(rsi)
RSP = U & np.isfinite(rse) & np.isfinite(ratio) & (ratio > rse)
du, di = np.unique(D, return_inverse=True); bk = np.digitize(rsi, [30, 40, 50, 60, 70]); key = di * 6 + np.where(np.isfinite(rsi), bk, 0)
def excess(base):
    s = np.bincount(key[base], A2[base], len(du) * 6); w = np.bincount(key[base], None, len(du) * 6)
    m = np.where(w > 0, s / np.maximum(w, 1), np.nan); return np.where(base, A2 - m[key], np.nan)
EX = excess(U); EXR = excess(RSP)
WIN = {w: b.in_window(idx, *r) for w, r in W.items()}; MV = WIN["MINE"] | WIN["VERIFY"]
log("controls done")
mE = lambda m, X=EX: round(float(np.nanmean(X[m])), 3) if m.any() else None

# ---- T0
rng = np.random.default_rng(20261101); base = sigs(0.70, 55, 18)
res = {"spec": "SPEC.md (735ae8d)", "protocol": b.protocol, "T0": {}, "tests": {}, "grid": {}, "descriptive": {}}
stop_all = True
for nm in ("STRONG_UP", "SYNC_UP"):
    E = np.flatnonzero(base[nm] & U); Em = E[WIN["MINE"][E]]; d = float(np.nanmean(EX[Em]))
    okL = LEN[E] >= 180; Ep = E[okL]; pl = []
    for _ in range(200):
        tko = {}
        off = rng.integers(60, np.maximum(LEN[Ep] - 60, 61))
        # one offset per ticker: use the offset drawn for the ticker's first event
        first = np.r_[True, tk[Ep][1:] != tk[Ep][:-1]]; grp = np.cumsum(first) - 1; off = off[first][grp]
        sh = start[Ep] + (pos[Ep] + off) % LEN[Ep]
        sh = sh[U[sh] & WIN["MINE"][sh]]; pl.append(float(np.nanmean(EX[sh])))
    p95 = float(np.percentile(pl, 95)); fail = (d < 0.30) or (d <= p95); stop_all &= fail
    res["T0"][nm] = {"n_MINE": int(len(Em)), "d_MINE": round(d, 3), "placebo_mean": round(float(np.mean(pl)), 3), "placebo_p95": round(p95, 3),
                     "raw_A2_MINE": mE(np.isin(idx, Em), A2), "fails": bool(fail)}
    log("T0", nm, res["T0"][nm])
res["T0"]["STOP"] = bool(stop_all)

# ---- main tests + grid (tables always written; verdicts only if not STOP)
HYP = {"H1_STRONG_UP": ("STRONG_UP", +1, None), "H2_SYNC_UP": ("SYNC_UP", +1, None), "H4_SYNC_UP_in_RS": ("SYNC_UP", +1, "RS"), "H5_STRONG_DOWN_avoid": ("STRONG_DOWN", -1, None)}
GRID = [(t, p2, p3) for t in (0.5, 0.7, 0.9) for p2, p3 in ((40, 13), (55, 18), (70, 23))]
GS = {g: sigs(*g) for g in GRID}
for hn, (sg, side, ctx) in HYP.items():
    X = EXR if ctx == "RS" else EX; uni = RSP if ctx == "RS" else U
    E = base[sg] & uni
    cells = {f"thr{g[0]}_C2{g[1]}_C3{g[2]}": {w: mE(GS[g][sg] & uni & WIN[w], X) for w in ("MINE", "VERIFY", "HOLDOUT")} | {"n_V": int((GS[g][sg] & uni & WIN["VERIFY"]).sum())} for g in GRID}
    plateau = sum(1 for v in cells.values() if v["VERIFY"] is not None and side * v["VERIFY"] > 0)
    m = E & MV
    rec = verdict_v2(X[m], D[m], tk[m], ALPHA, side=side)
    mine, ver, hol = mE(E & WIN["MINE"], X), mE(E & WIN["VERIFY"], X), mE(E & WIN["HOLDOUT"], X)
    rec.update({"MINE": mine, "VERIFY": ver, "HOLDOUT_nonindependent": hol, "raw_A2_MV": mE(m, A2), "plateau_VERIFY": f"{plateau}/9",
                "median_A2_MV": round(float(np.nanmedian(A2[m])), 2), "win_MV": round(float((A2[m] > 0).mean() * 100), 1),
                "bands_MV": {bl: mE(m & (b.band == bd), X) for bd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))},
                "yearly": pd.Series(X[m]).groupby(D[m].astype("U4")).mean().round(2).to_dict()})
    v2 = rec["verdict"]
    sup = v2 == "SUPPORTED" and mine is not None and ver is not None and side * mine > 0 and side * ver > 0 and plateau >= 7
    rec["verdict_v2_raw"] = v2
    rec["verdict"] = "NOT JUDGED (T0 STOP)" if stop_all else ("SUPPORTED" if sup else ("WEAK" if v2 in ("WEAK", "SUPPORTED") else "NULL"))
    res["tests"][hn] = rec; res["grid"][hn] = cells
    log(hn, rec["verdict"], "M/V/H", mine, ver, hol, "MV", rec["mean"], "bb", rec["block_bound"], "yrs", rec["years_sign"], "plateau", rec["plateau_VERIFY"], "n", rec["n"])

# ---- descriptive: signal frequency and context
res["descriptive"]["events_all_U"] = {k: int((v & U).sum()) for k, v in base.items()}
res["descriptive"]["rsi_at_signal_median"] = {k: round(float(np.nanmedian(rsi[v & U])), 1) for k, v in base.items()}

# ---- Slutsky check: real vs return-permuted synthetic price, same filter
def ph_np(x, p):
    def e(L):
        a = 2 / (L + 1); out = np.empty_like(x); out[0] = x[0]
        for i in range(1, len(x)): out[i] = a * x[i] + (1 - a) * out[i - 1]
        return out
    raw = e(max(2, prnd(p * 0.6))) - e(prnd(p * 1.5)); amp = pd.Series(raw).rolling(p, min_periods=p).std(ddof=0).to_numpy()
    return np.where(amp > 1e-10, raw / np.where(amp > 1e-10, amp, 1), np.nan)
def stats(x):
    c1, c2, c3 = ph_np(x, 200), ph_np(x, 55), ph_np(x, 18)
    c2a, c2b, c3a = np.r_[np.nan, c2[:-1]], np.r_[np.nan, np.nan, c2[:-2]], np.r_[np.nan, c3[:-1]]
    c2tr = (c2 < -0.7) & (c2 > c2a) & (c2a <= c2b); su = c2tr & (c3 < -0.7) & (c3 > c3a); st = su & (c1 < -0.5)
    w = np.arange(len(x)) >= 300; tr = np.flatnonzero(c2tr & w); s2 = pd.Series(c2[w])
    return [su[w].mean() * 1000, st[w].mean() * 1000, float(np.median(np.diff(tr))) if len(tr) > 2 else np.nan, s2.autocorr(27), s2.autocorr(55)]
firsts = np.flatnonzero(~sp); firsts = firsts[LEN[firsts] >= 1500]; pick = np.random.default_rng(20261101).choice(firsts, 300, replace=False)
R, Sy = [], []; rr = np.random.default_rng(20261101)
for s0 in pick:
    x = c[s0:s0 + LEN[s0]].astype(float); r = np.diff(np.log(x)); r = r[np.isfinite(r)]
    if len(r) < 1400: continue
    R.append(stats(np.exp(np.r_[0, np.cumsum(r)]))); Sy.append(stats(np.exp(np.r_[0, np.cumsum(rr.permutation(r))])))
R, Sy = np.array(R), np.array(Sy); cols = ["SYNC_UP_per_1000", "STRONG_UP_per_1000", "median_C2_trough_spacing", "C2_autocorr_lag27", "C2_autocorr_lag55"]
res["slutsky"] = {"tickers": len(R), "real": dict(zip(cols, np.round(np.nanmedian(R, 0), 3).tolist())), "synthetic": dict(zip(cols, np.round(np.nanmedian(Sy, 0), 3).tolist()))}
log("slutsky", res["slutsky"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
