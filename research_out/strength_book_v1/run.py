"""STRENGTH_BOOK_V1 — the sealed run (SPEC.md, cf4d550). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 3; AR_CUT = 2.9523
W = {"MINE": ("2013-01-02", "2018-12-31"), "VERIFY": ("2019-01-02", "2023-12-29"), "HOLDOUT": ("2024-01-02", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
prnd = lambda x: int(np.floor(x + 0.5))

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; c = b.c
idx = np.arange(n); sp = np.r_[False, tk[1:] == tk[:-1]]
start = np.maximum.accumulate(np.where(~sp, idx, 0)); pos = idx - start
G = pd.Series(tk)

def shift_within(flag, k):                                   # flag at t-k, same ticker
    out = np.zeros(n, bool); out[k:] = flag[:-k] if k else flag; out &= pos >= k; return out

# ---- CR: crest sync (FOURIER_CYCLES_V1 STRONG_DOWN, defaults)
def ema(L): return pd.Series(c).groupby(G, sort=False).transform(lambda s: s.ewm(span=L, adjust=False).mean()).to_numpy()
PH = {}
for p in (200, 55, 18):
    raw = ema(max(2, prnd(p * 0.6))) - ema(prnd(p * 1.5))
    amp = pd.Series(raw).groupby(G, sort=False).transform(lambda s: s.rolling(p, min_periods=p).std(ddof=0)).to_numpy()
    ph = np.where(amp > 1e-10, raw / np.where(amp > 1e-10, amp, 1), 0.0); ph[np.isnan(amp)] = np.nan; PH[p] = ph
lag = lambda x, k: np.where(pos >= k, np.r_[np.full(k, np.nan), x[:-k]], np.nan)
c1, c2, c3 = PH[200], PH[55], PH[18]; c2a, c2b, c3a = lag(c2, 1), lag(c2, 2), lag(c3, 1)
crest = (pos >= 300) & (c2 > 0.7) & (c2 < c2a) & (c2a >= c2b) & (c3 > 0.7) & (c3 < c3a) & (c1 > 0.5)
CR = np.zeros(n, bool)
for k in range(5): CR |= shift_within(crest, k)
log("CR done", int(crest.sum()))

# ---- E1 (EARN_E123_V1 definition, frozen cut)
spy = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").set_index("d").close
Dprev = np.r_[np.array([""], dtype=object), D[:-1]]
spy_r = spy.reindex(D).to_numpy() / spy.reindex(Dprev).to_numpy() - 1
cp = np.r_[np.nan, c[:-1]]; atr_prev = np.r_[np.nan, b.atrp[:-1]]
AR = np.where(sp, (c / cp - 1 - spy_r) / atr_prev, np.nan)
E = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet")
E = E[(E.timing_class == "HIGH") & E.reaction_session.notna() & E.ticker_asof_event.notna()]
r = b.rows_of("sym", E.ticker_asof_event.to_numpy(), E.reaction_session.astype(str).str[:10].to_numpy()); r = np.unique(r[r >= 0])
r = r[np.isfinite(AR[r]) & b.ok[r]]; e1d = r[AR[r] >= AR_CUT]
e1 = np.zeros(n, bool); e1[e1d] = True
E1 = np.zeros(n, bool)
for k in range(20): E1 |= shift_within(e1, k)
log("E1 reaction days", len(e1d), "mapped HIGH events", len(r), "E1 window bars", int(E1.sum()))

# ---- RS + controls
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
con.close()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy2 = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
ratio = c / pd.Series(D).map(spy2).to_numpy(float)
rse = pd.Series(ratio).groupby(G, sort=False).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
rsi = b.rsi.astype(float)
U = b.ok & np.isfinite(A2) & np.isfinite(rsi) & (D >= "2013-01-02") & np.isfinite(rse) & np.isfinite(ratio)
RS = U & (ratio > rse)
du, di = np.unique(D, return_inverse=True); bk = np.digitize(rsi, [30, 40, 50, 60, 70]); key = di * 6 + np.where(np.isfinite(rsi), bk, 0)
def excess(base):
    s = np.bincount(key[base], A2[base], len(du) * 6); w = np.bincount(key[base], None, len(du) * 6)
    m = np.where(w > 0, s / np.maximum(w, 1), np.nan); return np.where(U, A2 - m[key], np.nan)
EX = excess(U); EXR = excess(RS)
E1 &= U; CR &= U
WIN = {w: b.in_window(idx, *rg) for w, rg in W.items()}; MV = WIN["MINE"] | WIN["VERIFY"]
Y = D.astype("U4")
mE = lambda m, X=EX: round(float(np.nanmean(X[m])), 3) if m.any() else None
log("controls done; U", int(U.sum()), "RS", int(RS.sum()), "E1", int(E1.sum()), "CR", int(CR.sum()))


def contrast(xa, da, xb, db_, alpha, nb=5000, mb=20, seed=20261124, block=True):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for bb in range(nb):
        if block:
            ii = np.empty(N, np.int64); i = 0
            while i < N:
                s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); ii[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        else:
            ii = rng.integers(0, N, N)
        out[bb] = sa[ii].sum() / max(wa[ii].sum(), 1e-9) - sb[ii].sum() / max(wb[ii].sum(), 1e-9)
    return float(np.percentile(out, 100 * alpha))


def judge(A, B, X=EX, extra_ok=True):
    a, bb_ = A & MV, B & MV
    dl = float(np.nanmean(X[a]) - np.nanmean(X[bb_]))
    mine = float(np.nanmean(X[A & WIN["MINE"]]) - np.nanmean(X[B & WIN["MINE"]])); ver = float(np.nanmean(X[A & WIN["VERIFY"]]) - np.nanmean(X[B & WIN["VERIFY"]]))
    hol = float(np.nanmean(X[A & WIN["HOLDOUT"]]) - np.nanmean(X[B & WIN["HOLDOUT"]])) if (A & WIN["HOLDOUT"]).any() else None
    yy = (pd.Series(X[a]).groupby(Y[a]).mean() - pd.Series(X[bb_]).groupby(Y[bb_]).mean()).dropna()
    pos_ = yy.clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
    bound = contrast(X[a], D[a], X[bb_], D[bb_], ALPHA); dbound = contrast(X[a], D[a], X[bb_], D[bb_], ALPHA, block=False)
    nd = (len(np.unique(D[a])), len(np.unique(D[bb_]))); nt = (len(np.unique(tk[a])), len(np.unique(tk[bb_])))
    sup = extra_ok and dl >= 0.5 and bound > 0 and mine > 0 and ver > 0 and int((yy > 0).sum()) >= 8 and share <= 0.25 and min(nd) >= 200 and min(nt) >= 100
    return {"delta_MV": round(dl, 3), "MINE": round(mine, 3), "VERIFY": round(ver, 3), "HOLDOUT_nonindependent": None if hol is None else round(hol, 3),
            "block_bound": round(bound, 3), "day_bound": round(dbound, 3), "years": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3),
            "days": nd, "tickers": nt, "n": [int(a.sum()), int(bb_.sum())], "yearly": {k_: round(float(v), 2) for k_, v in yy.items()},
            "bands_MV": {bl: round(float(np.nanmean(X[a & (b.band == bd)]) - np.nanmean(X[bb_ & (b.band == bd)])), 3) for bd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))},
            "verdict": "SUPPORTED" if sup else ("WEAK" if (dl >= 0.3 and dbound > 0) else "NULL")}


res = {"spec": "SPEC.md (cf4d550)", "protocol": b.protocol, "counts": {"E1_reaction_days": int(len(e1d)), "U": int(U.sum()), "RS": int(RS.sum()), "E1": int(E1.sum()), "CR": int(CR.sum())}}
# ---- T0
M = WIN["MINE"]
add_E1 = mE(E1 & RS & M, EXR); add_CR = mE(CR & RS & M, EXR)
res["T0"] = {"add_E1_over_RS_MINE": add_E1, "add_CR_over_RS_MINE": add_CR, "STOP": bool((add_E1 or -9) < 0.15 and (add_CR or -9) < 0.15),
             "n": [int((E1 & RS & M).sum()), int((CR & RS & M).sum())]}
log("T0", res["T0"])

# ---- descriptive cells
cells = {}
for e in (0, 1):
    for r_ in (0, 1):
        for cr in (0, 1):
            m = U & (E1 == bool(e)) & (RS == bool(r_)) & (CR == bool(cr))
            cells[f"E1{e}_RS{r_}_CR{cr}"] = {w: {"n": int((m & WIN[w]).sum()), "EX": mE(m & WIN[w]), "A2": mE(m & WIN[w], A2),
                                                 "med": round(float(np.nanmedian(A2[m & WIN[w]])), 2) if (m & WIN[w]).any() else None,
                                                 "win": round(float((A2[m & WIN[w]] > 0).mean() * 100), 1) if (m & WIN[w]).any() else None} for w in W}
res["cells"] = cells
F = {"RS": RS, "E1": E1, "CR": CR}
res["overlap_P_col_given_row_MV"] = {a: {bn: round(float((F[a] & F[bn] & MV).sum() / max((F[a] & MV).sum(), 1)), 3) for bn in F} for a in F}
L = RS.astype(int) + E1.astype(int) + CR.astype(int)
res["ladder"] = {w: {int(k_): {"n": int((U & WIN[w] & (L == k_)).sum()), "EX": mE(U & WIN[w] & (L == k_)), "raw_R2": mE(U & WIN[w] & (L == k_), b.R2),
                             "events_per_day": round(float((U & WIN[w] & (L == k_)).sum() / max(len(np.unique(D[U & WIN[w]])), 1)), 2)} for k_ in range(4)} for w in W}
log("ladder", {w: [v["EX"] for v in res["ladder"][w].values()] for w in W})

if not res["T0"]["STOP"]:
    res["tests"] = {}
    singles = {"RS_only": RS & ~E1 & ~CR, "E1_only": E1 & ~RS & ~CR, "CR_only": CR & ~RS & ~E1}
    best = max(singles, key=lambda s: mE(singles[s] & M) if mE(singles[s] & M) is not None else -9)
    r1 = judge(RS & E1 & CR, singles[best]); r1["best_single_MINE"] = best; res["tests"]["H1_additivity"] = r1
    mono = {w: all(res["ladder"][w][k_]["EX"] < res["ladder"][w][k_ + 1]["EX"] for k_ in range(3)) for w in ("MINE", "VERIFY")}
    r2 = judge(U & (L == 3), U & (L == 1), extra_ok=all(mono.values())); r2["monotone"] = mono; res["tests"]["H2_ladder"] = r2
    res["tests"]["H3_E1_x_RS"] = judge(E1 & RS, E1 & ~RS)
    for k_, v in res["tests"].items(): log(k_, v["verdict"], "MV", v["delta_MV"], "M/V/H", v["MINE"], v["VERIFY"], v["HOLDOUT_nonindependent"], "bb", v["block_bound"], "yrs", v["years"], "n", v["n"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
