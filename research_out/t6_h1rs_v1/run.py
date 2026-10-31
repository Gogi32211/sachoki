"""T6_H1RS_V1 — the sealed run (SPEC.md, 1aed2fb). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 3
WA = {"MINE": ("2021-07-02", "2023-12-29"), "VERIFY": ("2024-01-02", "2026-10-28")}
WB = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
idx = np.arange(n); log("Book21 eligible", int(b.ok.sum()))

# ---- 1D codes
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; del X; CODE = CODE.astype("U4")
sp = np.r_[False, tk[1:] == tk[:-1]]; PREV = np.where(sp, np.r_[[""], CODE[:-1]], "")
U = b.ok & (CODE != "") & np.isfinite(A2)
E = U & (CODE == "T6") & np.char.startswith(PREV, "T")
log("E", int(E.sum()))

# ---- SPY chained + RS
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
con.close()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
spy_x = pd.Series(D).map(spy).to_numpy(float)
ratio = c / spy_x
ema = pd.Series(ratio).groupby(pd.Series(tk)).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
RS = np.isfinite(ratio) & np.isfinite(ema) & (ratio > ema); RSk = np.isfinite(ema)
res = {"spec": "SPEC.md (1aed2fb)", "protocol": b.protocol, "spy_scale_overlap_days": int(len(ov)), "spy_scale": round(scale, 4)}

# ---- 1H first / last bar
x = duckdb.connect(f"{APP}/studio_1h.duckdb", read_only=True)
Hh = x.execute("""WITH b AS (SELECT ticker, date ts, CAST(date AS DATE) d, open, close, coalesce(nullif(t_sig,''), nullif(z_sig,''), '') code
                             FROM bars QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe)=1)
                  SELECT ticker, CAST(d AS VARCHAR) d, arg_min(code, ts) c_first, arg_min(open, ts) o_first,
                         arg_max(code, ts) c_last, arg_max(close, ts) cl_last, count(*) nb
                  FROM b GROUP BY ticker, d""").fetchdf()
x.close(); log("1H days", len(Hh))
fi = b.rows_of("sym", Hh.ticker.to_numpy(), Hh.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
ok1 = k & (np.abs(Hh.o_first.to_numpy() / o[j] - 1) < 0.01) & (np.abs(Hh.cl_last.to_numpy() / c[j] - 1) < 0.01)
F1 = np.full(n, "", dtype=object); L1 = np.full(n, "", dtype=object)
F1[fi[ok1]] = Hh.c_first.to_numpy()[ok1]; L1[fi[ok1]] = Hh.c_last.to_numpy()[ok1]
HAS1 = np.zeros(n, bool); HAS1[fi[ok1]] = True
F1 = F1.astype("U4"); L1 = L1.astype("U4")
res["h1_join"] = {"days": int(len(Hh)), "matched": int(k.sum()), "price_ok": int(ok1.sum())}
del Hh


def contrast(xa, da, xb, db_, alpha, side, nb=5000, mb=20, seed=20261124, block=True):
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
    return float(np.percentile(out, 100 * alpha if side > 0 else 100 * (1 - alpha)))


Y = D.astype("U4"); mA = lambda m: round(float(A2[m].mean()), 3) if m.any() else None


def test(name, A, B, W, side, min_years, min_days, extra_ok=True):
    WIN = {w: b.in_window(idx, *r) for w, r in W.items()}
    mine = float(A2[A & WIN["MINE"]].mean() - A2[B & WIN["MINE"]].mean())
    stop = (side * mine) < 0.3
    MV = WIN["MINE"] | WIN["VERIFY"]; a, bb_ = A & MV, B & MV
    dl = float(A2[a].mean() - A2[bb_].mean()); ver = float(A2[A & WIN["VERIFY"]].mean() - A2[B & WIN["VERIFY"]].mean())
    yy = (pd.Series(A2[a]).groupby(Y[a]).mean() - pd.Series(A2[bb_]).groupby(Y[bb_]).mean()).dropna()
    pos_ = (side * yy).clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
    bound = contrast(A2[a], D[a], A2[bb_], D[bb_], ALPHA, side); dbound = contrast(A2[a], D[a], A2[bb_], D[bb_], ALPHA, side, block=False)
    nd = (len(np.unique(D[a])), len(np.unique(D[bb_]))); nt = (len(np.unique(tk[a])), len(np.unique(tk[bb_])))
    sup = (not stop) and side * dl >= 0.5 and side * bound > 0 and side * mine > 0 and side * ver > 0 and int((side * yy > 0).sum()) >= min_years \
        and share <= 0.25 and min(nd) >= min_days and min(nt) >= 100 and extra_ok
    weak = (not stop) and side * dl >= 0.3 and side * dbound > 0
    r = {"first_test_MINE_delta": round(mine, 3), "STOP": bool(stop), "n": [int(a.sum()), int(bb_.sum())], "delta": round(dl, 3),
         "MINE": round(mine, 3), "VERIFY": round(ver, 3), "block_bound": round(bound, 3), "day_bound": round(dbound, 3),
         "years": f"{int((side * yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "days": nd, "tickers": nt,
         "arm_A2": {w: [mA(A & M), mA(B & M), int((A & M).sum()), int((B & M).sum())] for w, M in WIN.items()},
         "yearly_delta": {k_: round(float(v), 2) for k_, v in yy.items()},
         "verdict": "SUPPORTED" if sup else ("WEAK" if weak else "NULL")}
    if "HOLDOUT" in WIN:
        r["HOLDOUT_delta"] = round(float(A2[A & WIN["HOLDOUT"]].mean() - A2[B & WIN["HOLDOUT"]].mean()), 3)
    pb = {}
    for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89")):
        m1, m2 = a & (b.band == bnd), bb_ & (b.band == bnd)
        pb[bl] = {"n": [int(m1.sum()), int(m2.sum())], "delta": round(float(A2[m1].mean() - A2[m2].mean()), 3) if m1.any() and m2.any() else None}
    r["price_bands_MV"] = pb
    log(name, r["verdict"], "Δ", r["delta"], "M/V", r["MINE"], r["VERIFY"], "bound", r["block_bound"], "yrs", r["years"], "n", r["n"])
    return r, WIN


res["tests"] = {}
EA = E & HAS1
res["coverage_a"] = {"E_2021_07_plus": int((E & (D >= "2021-07-02")).sum()), "E_with_1H": int(EA.sum())}
r1, WINA = test("H1_first1H_T6", EA & (F1 == "T6"), EA & (F1 != "T6"), WA, +1, 4, 100); res["tests"]["H1_first1H_T6"] = r1
LZ = np.char.startswith(L1, "Z")
r2, _ = test("H2_last1H_Z", EA & LZ, EA & ~LZ, WA, -1, 4, 100); res["tests"]["H2_last1H_Z"] = r2
# H3 extra: T6 adds over RS alone (MINE ∪ VERIFY, point)
WINB = {w: b.in_window(idx, *r) for w, r in WB.items()}; MVB = WINB["MINE"] | WINB["VERIFY"]
over_rs = float(A2[E & RS & RSk & MVB].mean() - A2[U & RS & RSk & MVB].mean())
r3, _ = test("H3_RS", E & RS & RSk, E & ~RS & RSk, WB, +1, 12, 200, extra_ok=over_rs > 0)
r3["T6RS_minus_allRS_MV"] = round(over_rs, 3); res["tests"]["H3_RS"] = r3

# ---- descriptive controls
WAx = {w: b.in_window(idx, *r) for w, r in WA.items()}
res["ctrl_first1H_T6_nonT6_days"] = {w: {"A2": mA(U & HAS1 & (CODE != "T6") & (F1 == "T6") & M), "all_with_1H": mA(U & HAS1 & M),
                                         "n": int((U & HAS1 & (CODE != "T6") & (F1 == "T6") & M).sum())} for w, M in WAx.items()}
clv = np.where(h > l, (c - l) / np.where(h > l, h - l, 1), 0.5)
qq = np.quantile(clv[EA], [1 / 3, 2 / 3]); tert = np.searchsorted(qq, clv)
MVA = WAx["MINE"] | WAx["VERIFY"]
res["ctrl_H2_within_CLV_tercile"] = {f"T{t+1}": {"lastZ": mA(EA & MVA & LZ & (tert == t)), "notZ": mA(EA & MVA & ~LZ & (tert == t)),
                                                 "n": [int((EA & MVA & LZ & (tert == t)).sum()), int((EA & MVA & ~LZ & (tert == t)).sum())]} for t in range(3)}
res["ctrl_RS_all_bars"] = {w: {"RS": mA(U & RS & RSk & M), "notRS": mA(U & ~RS & RSk & M)} for w, M in WINB.items()}
res["E_share_first1H_T6"] = round(float((EA & (F1 == "T6")).sum() / max(EA.sum(), 1)), 3)
res["E_share_last1H_Z"] = round(float((EA & LZ).sum() / max(EA.sum(), 1)), 3)
res["E_share_RS"] = round(float((E & RS & RSk).sum() / max((E & RSk).sum(), 1)), 3)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
