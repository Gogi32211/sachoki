"""SUPERTREND_HIST_V1 — data contract BEFORE sealing. Reads no outcome (Book21 is built for its eligibility mask; R2/M2/A2 are never read).
usage (repo root): taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/supertrend_hist_v1/contract.py > research_out/supertrend_hist_v1/contract.out 2>&1"""
import os, sys, json, time, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [H, f"{RO}/protocol_v2", f"{ROOT}/backend"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from features import supertrend, PERIOD, MULT
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
C = {}
META = json.load(open(f"{H}/data/features_meta.json"))
assert hashlib.sha256(open(f"{H}/data/st.parquet", "rb").read()).hexdigest()[:16] == META["st_sha16"]
ST = pd.read_parquet(f"{H}/data/st.parquet")
C["features"] = {**META, "dup_ticker_d": int(ST.duplicated(["ticker", "d"]).sum())}
log("features", C["features"])

# 1. row alignment with the Book21 frame (same parquet, same sort)
bk = Book21(first="2004-01-02", last="2026-10-28")
C["align"] = {"rows_equal": bool(len(bk.tk) == len(ST)), "ticker_equal": bool((bk.tk == ST.ticker.to_numpy()).all()),
              "d_equal": bool((bk.D.astype(str) == ST.d.to_numpy()).all())}
log("align", C["align"]); assert all(C["align"].values())

# 2. causality: recompute on series truncated at a random bar t → values at t must be identical (no input later than t)
rng = np.random.default_rng(20261124); h, l, c = bk.h, bk.l, bk.c
starts = np.r_[0, np.flatnonzero(bk.tk[1:] != bk.tk[:-1]) + 1]; ends = np.r_[starts[1:], len(bk.tk)]
long = np.flatnonzero(ends - starts > 300); bad = 0
for j in rng.choice(long, 300, replace=False):
    s, e = starts[j], ends[j]; t = int(rng.integers(s + 60, e - 1))
    u, d_, tr, b, sl, _, _ = supertrend(h[s:t + 1], l[s:t + 1], c[s:t + 1], np.array([0]), np.array([t + 1 - s]), PERIOD, MULT)
    full = ST.iloc[t]
    if not (tr[-1] == full.trend and b[-1] == full.buy and np.isclose(u[-1], full.up, rtol=1e-6) and np.isclose(d_[-1], full.dn, rtol=1e-6)):
        bad += 1
C["causality"] = {"checked": 300, "mismatch": bad}
log("causality", C["causality"])

# 3. universe: eligible (Book21 ok) → liquid-500 = top 500 by close × avg_vol_20d per day among eligible rows
ok = bk.ok.copy(); dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
E = pd.DataFrame({"d": bk.D.astype(str)[ok], "dv": dv[ok]}, index=np.flatnonzero(ok))
L500 = np.zeros(len(ok), bool); L500[E.index[E.groupby("d").dv.rank(ascending=False, method="first").to_numpy() <= 500]] = True
buy = ST.buy.to_numpy() & (ST.age.to_numpy() >= 50)
C["warmup"] = {"buy_age_lt50_eligible": int((ST.buy.to_numpy() & (ST.age.to_numpy() < 50) & ok).sum()), "rule": "age ≥ 50 bars"}
# bad prints within the 10 bars before a flip (they can fake a flip; the Book21 bad_window only covers t..t+61)
same = np.r_[False, bk.tk[1:] == bk.tk[:-1]]; pc = np.r_[np.nan, bk.c[:-1]]; pc[~same] = np.nan
lo_ref = np.fmin(pc, bk.c); hi_ref = np.fmax(pc, bk.c)
bp = same & ((bk.o < 0.5 * lo_ref) | (bk.o > 2 * hi_ref) | (bk.l < 0.5 * lo_ref) | (bk.h > 2 * hi_ref))
cs = np.r_[0, np.cumsum(bp)]; i = np.arange(len(bp)); prior = (cs[i + 1] - cs[np.maximum(i - 10, 0)]) > 0
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
cnt = {}
for w, (lo, hi) in W.items():
    for nm, U in (("L500", L500), ("ALL", ok)):
        m = buy & U & bk.in_window(np.arange(len(ok)), lo, hi)
        cnt[f"{w}_{nm}"] = {"fires": int(m.sum()), "days": int(len(np.unique(bk.D[m]))), "tickers": int(len(np.unique(bk.tk[m]))),
                           "per_day": round(float(m.sum() / max(len(np.unique(bk.D[m])), 1)), 1), "bad_print_prior10": int((m & prior).sum())}
C["counts"] = cnt; log("counts", cnt)
C["state_share_L500"] = round(float((ST.trend.to_numpy()[L500] == 1).mean()), 3)

# 4. cross-build parity: the analytics lake's bars_1d (separate build, extends to the app data) vs this frame, 2022-01..2026-10
from analytics import paths
LB = pd.read_parquet(paths.BARS, columns=["ticker", "d", "high", "low", "close"]); LB["d"] = LB.d.astype(str)
LB = LB.sort_values(["ticker", "d"]).reset_index(drop=True); ltk = LB.ticker.to_numpy()
ls = np.r_[0, np.flatnonzero(ltk[1:] != ltk[:-1]) + 1].astype(np.int64); le = np.r_[ls[1:], len(LB)].astype(np.int64)
lu, ld, ltr, lbuy, _, lage, _ = supertrend(LB.high.to_numpy(float), LB.low.to_numpy(float), LB.close.to_numpy(float), ls, le, PERIOD, MULT)
LB["trend"] = ltr; LB["buy"] = lbuy & (lage >= 50)
A = ST.loc[L500, ["ticker", "d", "trend"]].assign(buy=buy[L500], c=bk.c[L500])
A = A[(A.d >= "2022-01-03") & (A.d <= "2026-10-28")]
J = A.merge(LB[["ticker", "d", "trend", "buy", "close"]], on=["ticker", "d"], suffixes=("", "_lake"))
C["cross_build"] = {"L500_rows_2022_26": int(len(A)), "matched": int(len(J)), "close_identical": round(float(np.isclose(J.c, J.close, rtol=1e-6).mean()), 4),
                    "trend_agree": round(float((J.trend == J.trend_lake).mean()), 4),
                    "buy_agree_given_buy": round(float(J.buy_lake[J.buy].mean()), 4) if J.buy.any() else None}
log("cross_build", C["cross_build"])
C["tradingview"] = "NOT RUN: TradingView was in active use (chart symbol changing) — the temporary-study route was abandoned without touching the user's layout; algorithmic parity = self-parity vs the line-by-line transliteration (features.py)"
C["pass"] = bool(C["features"]["dup_ticker_d"] == 0 and C["features"]["self_parity"] == "20/20" and C["causality"]["mismatch"] == 0
                 and cnt["VERIFY_L500"]["days"] >= 200 and cnt["VERIFY_L500"]["tickers"] >= 100 and C["cross_build"]["trend_agree"] >= 0.99)
json.dump(C, open(f"{H}/CONTRACT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("PASS" if C["pass"] else "FAIL")
