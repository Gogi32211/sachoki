"""Z46_SAME_V1 — the sealed run (SPEC.md). One run; families Z4 (after T*) and Z6 (after Z*), all hypotheses long side."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, verdict_v2                                              # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 8
W20 = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
W1H = {"MINE": ("2021-07-02", "2023-12-29"), "VERIFY": ("2024-01-02", "2026-10-28")}
RB, CB = [40, 50, 60, 70], [-100, 0, 100]
RL = ["R<40", "R40-50", "R50-60", "R60-70", "R>=70"]; CL = ["C<-100", "C-100..0", "C0..100", "C>=100"]
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; R2 = b.R2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
idx = np.arange(n); Y = D.astype("U4"); log("Book21 eligible", int(b.ok.sum()))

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
# SPY chained
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
con.close()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
ratio = c / pd.Series(D).map(spy).to_numpy(float)
G = pd.Series(tk)
ema = pd.Series(ratio).groupby(G).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
RSk = np.isfinite(ema) & np.isfinite(ratio); RS = RSk & (ratio > ema)
# RSI / CCI
rsi = b.rsi.astype(float); tp = pd.Series((h + l + c) / 3.0)
sma = tp.groupby(G).transform(lambda s: s.rolling(20, min_periods=20).mean())
md = (tp - sma).abs().groupby(G).transform(lambda s: s.rolling(20, min_periods=20).mean())
cci = ((tp - sma) / (0.015 * md.replace(0, 1e-10))).to_numpy()
U = b.ok & (CODE != "") & np.isfinite(A2)
UI = U & np.isfinite(rsi) & np.isfinite(cci)
# ---- H3 first 1H bar
x = duckdb.connect(f"{APP}/studio_1h.duckdb", read_only=True)
Hh = x.execute("""WITH b AS (SELECT ticker, date ts, CAST(date AS DATE) d, open, close, coalesce(nullif(t_sig,''), nullif(z_sig,''), '') code
                             FROM bars QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe)=1)
                  SELECT ticker, CAST(d AS VARCHAR) d, arg_min(code, ts) c_first, arg_min(open, ts) o_first, arg_max(close, ts) cl_last
                  FROM b GROUP BY ticker, d""").fetchdf()
x.close()
fi = b.rows_of("sym", Hh.ticker.to_numpy(), Hh.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
ok1 = k & (np.abs(Hh.o_first.to_numpy() / o[j] - 1) < 0.01) & (np.abs(Hh.cl_last.to_numpy() / c[j] - 1) < 0.01)
F1 = np.full(n, "", dtype=object); F1[fi[ok1]] = Hh.c_first.to_numpy()[ok1]; F1 = F1.astype("U4")
HAS1 = np.zeros(n, bool); HAS1[fi[ok1]] = True; del Hh

def run_family(FCODE, FPREV):
    E = U & (CODE == FCODE) & np.char.startswith(PREV, FPREV)
    EI = E & UI
    CELL = np.searchsorted(RB, rsi, side="right") * 4 + np.searchsorted(CB, cci, side="right")
    WIN = {w: b.in_window(idx, *r) for w, r in W20.items()}; MV = WIN["MINE"] | WIN["VERIFY"]
    mA = lambda m: round(float(A2[m].mean()), 3) if m.any() else None
    res = {"family": FCODE, "n_E": {w: int((E & M).sum()) for w, M in WIN.items()},
           "E_A2": {w: mA(E & M) for w, M in WIN.items()}, "U_A2": {w: mA(U & M) for w, M in WIN.items()}, "tests": {}}
    log("E", res["n_E"], res["E_A2"])


    def boot1(x, d, alpha, side=1, nb=5000, mb=20, seed=20261124, block=True):
        days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix).astype(float)
        rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
        for bb in range(nb):
            if block:
                ii = np.empty(N, np.int64); i = 0
                while i < N:
                    s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); ii[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
            else:
                ii = rng.integers(0, N, N)
            out[bb] = s[ii].sum() / w[ii].sum()
        return float(np.percentile(out, 100 * alpha if side > 0 else 100 * (1 - alpha)))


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


    # ---- grid
    grid = {}
    for w, M in WIN.items():
        grid[w] = {}
        for r in range(5):
            for q in range(4):
                cm = CELL == r * 4 + q; e = EI & M & cm; z = UI & M & cm
                grid[w][f"{RL[r]}|{CL[q]}"] = {"n": int(e.sum()), "A2": mA(e), "zone_A2": mA(z)}
    res["grid"] = grid

    # ---- H1
    cand = {k_: v for k_, v in grid["MINE"].items() if v["n"] >= 300}
    spread = max(v["A2"] for v in cand.values()) - min(v["A2"] for v in cand.values())
    best = max(cand.items(), key=lambda kv: kv[1]["A2"])[0]; worst = min(cand.items(), key=lambda kv: kv[1]["A2"])[0]
    r_, q_ = RL.index(best.split("|")[0]), CL.index(best.split("|")[1]); cm = CELL == r_ * 4 + q_
    e = EI & WIN["VERIFY"] & cm; z = UI & WIN["VERIFY"] & cm; x = A2[e]
    yy = pd.Series(x).groupby(Y[e]).mean(); pos_ = yy.clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
    mean = float(x.mean()); bound = boot1(x, D[e], ALPHA); dbound = boot1(x, D[e], ALPHA, block=False); lift = mean - float(A2[z].mean())
    stop1 = spread < 0.5
    sup = (not stop1) and mean >= 0.5 and bound > 0 and int((yy > 0).sum()) >= 6 and share <= 0.25 and len(np.unique(D[e])) >= 100 and len(np.unique(tk[e])) >= 100 and lift > 0
    res["tests"]["H1_grid"] = {"first_test_spread": round(spread, 3), "STOP": bool(stop1), "cell": best, "worst_cell": worst, "MINE": grid["MINE"][best],
                               "n": int(e.sum()), "mean": round(mean, 3), "block_bound": round(bound, 3), "day_bound": round(dbound, 3),
                               "years": f"{int((yy > 0).sum())}/{len(yy)}", "zone_A2": round(float(A2[z].mean()), 3), "lift_over_zone": round(lift, 3),
                               "HOLDOUT": grid["HOLDOUT"][best],
                               "verdict": "SUPPORTED" if sup else ("WEAK" if (not stop1 and mean >= 0.3 and dbound > 0) else "NULL")}
    log("H1", res["tests"]["H1_grid"])

    # ---- H2 deep oversold
    cell2 = (rsi < 40) & (cci < -100); E2 = EI & cell2
    m1 = float(A2[E2 & WIN["MINE"]].mean()); stop2 = m1 < 0.3
    m = E2 & MV; r2 = verdict_v2(A2[m], D[m], tk[m], ALPHA, mine_sign=np.sign(m1))
    r2.update({w: mA(E2 & M) for w, M in WIN.items()}); r2["n_w"] = {w: int((E2 & M).sum()) for w, M in WIN.items()}
    r2["zone"] = {w: mA(UI & cell2 & M) for w, M in WIN.items()}
    lift2 = float(A2[m].mean() - A2[UI & cell2 & MV].mean()); r2["lift_over_zone_MV"] = round(lift2, 3); r2["STOP"] = bool(stop2)
    r2["yearly"] = {k_: round(float(v), 2) for k_, v in pd.Series(A2[m]).groupby(Y[m]).mean().items()}
    if stop2:
        r2["verdict"] = "NULL"
    elif not (r2["MINE"] > 0 and r2["VERIFY"] > 0 and lift2 > 0):
        r2["verdict"] = "WEAK" if r2["verdict"] in ("SUPPORTED", "WEAK") and r2["mean"] >= 0.3 else "NULL"
    r2["prev_split_MV"] = {pc: {"n": int((m & (PREV == pc)).sum()), "A2": mA(m & (PREV == pc))} for pc in pd.Series(PREV[m]).value_counts().head(8).index}
    r2["price_bands_MV"] = {bl: mA(m & (b.band == bnd)) for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))}
    res["tests"]["H2_deep_oversold"] = r2; log("H2", {k_: r2[k_] for k_ in ("MINE", "VERIFY", "HOLDOUT", "mean", "block_bound", "years_sign", "lift_over_zone_MV", "verdict")})


    def two_arm(name, A, B, W, side, min_years, min_days, extra_ok=True):
        WW = {w: b.in_window(idx, *r) for w, r in W.items()}
        mine = float(A2[A & WW["MINE"]].mean() - A2[B & WW["MINE"]].mean()); stop = (side * mine) < 0.3
        M2 = WW["MINE"] | WW["VERIFY"]; a, bb_ = A & M2, B & M2
        dl = float(A2[a].mean() - A2[bb_].mean()); ver = float(A2[A & WW["VERIFY"]].mean() - A2[B & WW["VERIFY"]].mean())
        yy = (pd.Series(A2[a]).groupby(Y[a]).mean() - pd.Series(A2[bb_]).groupby(Y[bb_]).mean()).dropna()
        pos_ = (side * yy).clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
        bound = contrast(A2[a], D[a], A2[bb_], D[bb_], ALPHA, side); dbound = contrast(A2[a], D[a], A2[bb_], D[bb_], ALPHA, side, block=False)
        nd = (len(np.unique(D[a])), len(np.unique(D[bb_]))); nt = (len(np.unique(tk[a])), len(np.unique(tk[bb_])))
        sup = (not stop) and side * dl >= 0.5 and side * bound > 0 and side * mine > 0 and side * ver > 0 and int((side * yy > 0).sum()) >= min_years \
            and share <= 0.25 and min(nd) >= min_days and min(nt) >= 100 and extra_ok
        r = {"first_test_MINE_delta": round(mine, 3), "STOP": bool(stop), "n": [int(a.sum()), int(bb_.sum())], "delta": round(dl, 3),
             "MINE": round(mine, 3), "VERIFY": round(ver, 3), "block_bound": round(bound, 3), "day_bound": round(dbound, 3),
             "years": f"{int((side * yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3),
             "arm_A2": {w: [mA(A & M), mA(B & M), int((A & M).sum()), int((B & M).sum())] for w, M in WW.items()},
             "yearly_delta": {k_: round(float(v), 2) for k_, v in yy.items()},
             "verdict": "SUPPORTED" if sup else ("WEAK" if ((not stop) and side * dl >= 0.3 and side * dbound > 0) else "NULL")}
        if "HOLDOUT" in WW:
            r["HOLDOUT_delta"] = round(float(A2[A & WW["HOLDOUT"]].mean() - A2[B & WW["HOLDOUT"]].mean()), 3)
        r["price_bands_MV"] = {bl: round(float(A2[a & (b.band == bnd)].mean() - A2[bb_ & (b.band == bnd)].mean()), 3)
                               for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))}
        log(name, r["verdict"], "Δ", r["delta"], "M/V", r["MINE"], r["VERIFY"], "bound", r["block_bound"], "yrs", r["years"], "H", r.get("HOLDOUT_delta"))
        return r


    EA = E & HAS1
    res["coverage_1H"] = {"E_2021_07_plus": int((E & (D >= "2021-07-02")).sum()), "E_with_1H": int(EA.sum()), "share_first1H_same": round(float((EA & (F1 == FCODE)).sum() / max(EA.sum(), 1)), 3)}
    res["tests"]["H3_first1H"] = two_arm("H3", EA & (F1 == FCODE), EA & (F1 != FCODE), W1H, +1, 4, 100)
    # ---- H4 RS
    over = float(A2[E & RS & MV].mean() - A2[U & RS & MV].mean())
    r4 = two_arm("H4", E & RS, E & RSk & ~RS, W20, +1, 12, 200, extra_ok=over > 0); r4["ZRS_minus_allRS_MV"] = round(over, 3)
    res["tests"]["H4_RS"] = r4
    res["ctrl_RS_all_bars"] = {w: {"RS": mA(U & RS & M), "notRS": mA(U & RSk & ~RS & M)} for w, M in WIN.items()}
    return res


OUT = {"spec": "SPEC.md", "protocol": b.protocol}
for fc, fp in (("Z4", "T"), ("Z6", "Z")):
    log("=== family", fc); OUT[fc] = run_family(fc, fp)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
