"""RHYTHM_V1 · D1 — is a stock's pivot time scale τ stable across eras beyond a shuffle null? (spec: SPEC.md, sealed before outcomes)
usage: backend/.venv/bin/python research_out/rhythm_v1/d1.py 1D | 1H | 1W"""
import sys, json, time
import numpy as np, pandas as pd, duckdb
TF = sys.argv[1]; H = "/Users/sachoki/Desktop/sachoki-desktop/research_out/rhythm_v1"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
HIST1D = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"; PROD1D = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
HIST1H = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb"; PROD1H = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_1h.duckdb"
W1 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/weekly/stitched_1w.duckdb"
MIN_INT, SEEDS, NBOOT = 20, 3, 1000
c = duckdb.connect(); c.execute("SET memory_limit='4GB'")
# same sources / dedup as the atlas builds (pivot_distances.py); only the bars of the two test-retest windows are loaded
if TF == "1D":
    c.execute(f"ATTACH '{HIST1D}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{PROD1D}' AS p (READ_ONLY)"); CHUNK = 1500
    TICKERS = sorted(set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM h.bars WHERE universe <> 'index' AND date BETWEEN '2013-01-01' AND '2021-12-31'").fetchall())
                     & set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01'").fetchall()))
    def load(q):
        SEL = "ticker, CAST(date AS VARCHAR)[:10] d, high hi, low lo, close cl, volume vo"
        return c.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe <> 'index' AND date BETWEEN '2013-01-01' AND '2021-12-31' AND ticker IN ({q})
                               QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1
                             UNION ALL SELECT {SEL} FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01' AND ticker IN ({q})
                               QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1) ORDER BY ticker, d""").fetchdf()
    win = lambda d: np.where(d >= "2022-01-01", 2, 1)
elif TF == "1H":
    c.execute(f"ATTACH '{HIST1H}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{PROD1H}' AS p (READ_ONLY)"); CHUNK = 100
    TICKERS = sorted(set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM h.bars WHERE date BETWEEN '2013-01-01' AND '2022-01-01'").fetchall())
                     & set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM p.bars WHERE date >= '2022-01-01'").fetchall()))
    def load(q):
        A = c.execute(f"SELECT ticker, date ts, high hi, low lo, close cl, volume vo FROM h.bars WHERE ticker IN ({q}) AND date >= '2013-01-01' AND date < '2022-01-01' "
                      f"QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY close) = 1").fetchdf()
        B = c.execute(f"SELECT ticker, date ts, high hi, low lo, close cl, volume vo FROM p.bars WHERE ticker IN ({q}) AND date >= '2022-01-01' "
                      f"QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY close) = 1").fetchdf()
        X = pd.concat([A, B], ignore_index=True).sort_values(["ticker", "ts"], kind="stable").reset_index(drop=True)
        X["d"] = X.ts.dt.strftime("%Y-%m-%d"); return X
    win = lambda d: np.where(d >= "2022-01-01", 2, 1)
else:
    c.execute(f"ATTACH '{W1}' AS w (READ_ONLY)"); CHUNK = 1500
    TICKERS = [r[0] for r in c.execute("SELECT ticker FROM w.bars WHERE date <= '2021-12-31' GROUP BY 1 HAVING min(date) <= '2012-12-31' AND max(date) >= '2013-01-01' ORDER BY 1").fetchall()]
    def load(q):
        return c.execute(f"SELECT ticker, CAST(date AS VARCHAR)[:10] d, high hi, low lo, close cl, volume vo FROM w.bars WHERE ticker IN ({q}) AND date <= '2021-12-31' ORDER BY ticker, d").fetchdf()
    win = lambda d: np.where(d >= "2013-01-01", 2, 1)
log(TF, "tickers with both windows", len(TICKERS))


def seg_stats(seg, lo, hi, cl, vo):
    """per segment: n intervals, mean log interval (lows + highs pooled), ATR%, log $vol, tie share, lag-1 autocorr, VR5"""
    n = len(seg); S = int(seg.max()) + 1
    same = lambda k: (np.r_[seg[k:] == seg[:-k], np.zeros(k, bool)] if k > 0 else np.r_[np.zeros(-k, bool), seg[-k:] == seg[:k]])
    def shift(a, k, fill):
        out = np.full(n, fill, dtype=a.dtype)
        if k > 0: out[:n - k] = a[k:]
        else: out[-k:] = a[:n + k]
        out[~same(k)] = fill; return out
    full7 = np.ones(n, bool); wmin = lo.copy(); wmax = hi.copy()
    for k in (-3, -2, -1, 1, 2, 3):
        full7 &= same(k); wmin = np.fmin(wmin, shift(lo, k, np.nan)); wmax = np.fmax(wmax, shift(hi, k, np.nan))
    nint = np.zeros(S); slog = np.zeros(S)
    for m in (full7 & (lo == wmin), full7 & (hi == wmax)):
        idx = np.flatnonzero(m); sg = seg[idx]; ok = np.r_[False, sg[1:] == sg[:-1]]
        gap = np.diff(idx, prepend=0)[ok]; s_ = sg[ok]
        nint += np.bincount(s_, minlength=S); slog += np.bincount(s_, weights=np.log(gap), minlength=S)
    pc = shift(cl, -1, np.nan); has = same(-1)
    tr = (np.fmax(hi, pc) - np.fmin(lo, pc)) / cl
    r = np.where(has, np.log(cl / pc), np.nan)
    tie = has & ((lo == shift(lo, -1, np.nan)) | (hi == shift(hi, -1, np.nan)))
    cnt = np.bincount(seg, minlength=S).astype(float); cnt1 = np.bincount(seg, weights=has.astype(float), minlength=S)
    atr = np.bincount(seg[has], weights=tr[has], minlength=S) / np.maximum(cnt1, 1)
    dv = np.log(np.maximum(np.bincount(seg, weights=np.nan_to_num(cl * vo), minlength=S) / cnt, 1))
    ts_ = np.bincount(seg, weights=tie.astype(float), minlength=S) / np.maximum(cnt1, 1)
    rr = np.nan_to_num(r); rp = shift(rr, -1, 0.0); b2 = has & same(-2)
    mu = np.bincount(seg, weights=rr, minlength=S) / np.maximum(cnt1, 1); rc = np.where(has, rr - mu[seg], 0.0); rpc = np.where(b2, rp - mu[seg], 0.0)
    v1 = np.bincount(seg, weights=rc * rc, minlength=S) / np.maximum(cnt1, 1)
    ac1 = np.bincount(seg, weights=np.where(b2, rc * rpc, 0.0), minlength=S) / np.maximum(cnt1, 1) / np.maximum(v1, 1e-12)
    cs = np.cumsum(rr); r5 = cs - shift(cs, -5, np.nan); ok5 = same(-5) & has
    first = np.r_[0, np.flatnonzero(seg[1:] != seg[:-1]) + 1]
    v5 = np.bincount(seg[ok5], weights=((r5 - 5 * mu[seg]) ** 2)[ok5], minlength=S) / np.maximum(np.bincount(seg[ok5], minlength=S), 1)
    vr5 = v5 / np.maximum(5 * v1, 1e-12)
    return pd.DataFrame({"n_int": nint, "tau": np.exp(slog / np.maximum(nint, 1)), "atr": atr, "ldv": dv, "tie": ts_, "ac1": ac1, "vr5": vr5, "bars": cnt})


def shuffled(seg, lo, hi, cl, vo, rng):
    """permute bar triples (ln C/C-1, ln H/C-1, ln L/C-1) + volume within each segment; first bar fixed; path rebuilt from the first close"""
    n = len(seg); firstm = np.r_[True, seg[1:] != seg[:-1]]
    pc = np.r_[np.nan, cl[:-1]]
    r = np.where(firstm, 0.0, np.log(cl / pc)); h = np.where(firstm, 0.0, np.log(hi / pc)); l = np.where(firstm, 0.0, np.log(lo / pc))
    key = np.where(firstm, -1.0, rng.random(n)); order = np.lexsort((key, seg))
    r2, h2, l2, v2 = r[order], h[order], l[order], vo[order]
    first = np.flatnonzero(firstm); gid = np.cumsum(firstm) - 1
    cs = np.cumsum(r2); lnC = np.log(cl[first])[gid] + cs - cs[first][gid]
    lnP = np.r_[np.nan, lnC[:-1]]
    hi2 = np.where(firstm, hi, np.exp(lnP + h2)); lo2 = np.where(firstm, lo, np.exp(lnP + l2))
    return lo2, hi2, np.exp(lnC), v2


rows = []; rng = np.random.default_rng(20261029)
for ci0 in range(0, len(TICKERS), CHUNK):
    tl = TICKERS[ci0: ci0 + CHUNK]; q = ",".join("'" + t.replace("'", "''") + "'" for t in tl)
    X = load(q)
    X = X[(X.cl > 0) & (X.lo > 0) & (X.hi > 0)].reset_index(drop=True)
    if len(X) == 0: continue
    w = win(X.d.to_numpy()); key = X.ticker.to_numpy() + "|" + w.astype(str)
    seg, uniq = pd.factorize(key)              # rows are sorted by ticker, time → segments contiguous
    lo, hi, cl, vo = (X[col].to_numpy(float) for col in ("lo", "hi", "cl", "vo")); vo = np.nan_to_num(vo)
    meta = pd.DataFrame({"ticker": [u.split("|")[0] for u in uniq], "w": [int(u.split("|")[1]) for u in uniq]})
    for src in ["real"] + [f"null{s}" for s in range(SEEDS)]:
        a = (lo, hi, cl, vo) if src == "real" else shuffled(seg, lo, hi, cl, vo, rng)
        st = seg_stats(seg, *a); st["src"] = src; rows.append(pd.concat([meta, st], axis=1))
    log(f"chunk {ci0 // CHUNK + 1}/{(len(TICKERS) + CHUNK - 1) // CHUNK} · bars {len(X):,}")
    del X
T = pd.concat(rows, ignore_index=True); T.to_parquet(f"{H}/d1_{TF}_stats.parquet", index=False)


def rho(src, covs):
    t = T[(T.src == src) & (T.n_int >= MIN_INT)]
    a = t[t.w == 1].set_index("ticker"); b = t[t.w == 2].set_index("ticker"); j = a.join(b, lsuffix="1", rsuffix="2", how="inner")
    def resid(sfx):
        y = j[f"tau{sfx}"].rank().to_numpy(); Z = np.column_stack([np.ones(len(j))] + [j[f"{cv}{sfx}"].rank().to_numpy() for cv in covs])
        return y - Z @ np.linalg.lstsq(Z, y, rcond=None)[0]
    return j, resid("1"), resid("2")


R = {"tf": TF, "tickers": len(TICKERS), "min_intervals": MIN_INT}
COV = ["atr", "ldv", "tie"]; PROBE = COV + ["ac1", "vr5"]
for nm, covs in (("partial", COV), ("probe", PROBE)):
    jr, x1, x2 = rho("real", covs); real = float(np.corrcoef(x1, x2)[0, 1])
    nulls = [rho(f"null{s}", covs) for s in range(SEEDS)]; nullv = float(np.mean([np.corrcoef(n1, n2)[0, 1] for _, n1, n2 in nulls]))
    bs_r, bs_d = [], []; brng = np.random.default_rng(7)
    for _ in range(NBOOT):
        i = brng.integers(0, len(x1), len(x1)); rr_ = np.corrcoef(x1[i], x2[i])[0, 1]
        nn = np.mean([np.corrcoef(n1[k], n2[k])[0, 1] for _, n1, n2 in nulls for k in [brng.integers(0, len(n1), len(n1))]])
        bs_r.append(rr_); bs_d.append(rr_ - nn)
    R[nm] = {"stocks": len(jr), "rho_real": round(real, 3), "rho_real_ci": [round(float(np.percentile(bs_r, q_)), 3) for q_ in (2.5, 97.5)],
             "rho_null": round(nullv, 3), "null_stocks": [len(n[0]) for n in nulls], "delta": round(real - nullv, 3),
             "delta_ci": [round(float(np.percentile(bs_d, q_)), 3) for q_ in (2.5, 97.5)]}
jr, _, _ = rho("real", COV)
R["raw_spearman_real"] = round(float(jr.tau1.corr(jr.tau2, method="spearman")), 3)
jn, _, _ = rho("null0", COV); R["raw_spearman_null0"] = round(float(jn.tau1.corr(jn.tau2, method="spearman")), 3)
R["tau_median"] = {s: round(float(T[(T.src == s) & (T.n_int >= MIN_INT)].tau.median()), 3) for s in ("real", "null0")}
R["tau_iqr_real"] = [round(float(x), 3) for x in T[(T.src == "real") & (T.n_int >= MIN_INT)].tau.quantile([0.25, 0.75])]
R["tau_iqr_null0"] = [round(float(x), 3) for x in T[(T.src == "null0") & (T.n_int >= MIN_INT)].tau.quantile([0.25, 0.75])]
p = R["partial"]
R["verdict"] = ("STOP" if p["rho_real"] < 0.20 or p["delta"] <= 0.05 else "STRONG" if p["delta"] >= 0.30 else "CONTINUE")
json.dump(R, open(f"{H}/D1_{TF}.json", "w"), indent=1, ensure_ascii=False); log(json.dumps(R, ensure_ascii=False))
