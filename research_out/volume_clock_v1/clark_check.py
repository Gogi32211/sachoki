"""VOLUME_CLOCK_V1 — Clark (1973) check: is volume the market's clock in our data? (descriptive, user 2026-12-12 "ki, chaatare
Clark-is shemowmeba"). No outcome / no edge claim: a statement about the distribution of returns, not a forecast.

y = r / q^α,  r = log return of the bar, q = V / V̄ (V̄ = mean volume of the previous 50 bars — causal),
z = y / RMS(y over the previous 60 bars) (causal scale). α = 0 → calendar time; α = 0.5 → Clark's volume clock (variance ∝ volume).
If volume is the clock, z at α ≈ 0.5 is closer to normal: excess kurtosis → 0, P(|z| > 3) → 0.27 %, P(|z| > 4) → 0.006 %.
1D: lake 2004-21 (main) and 2022-26, liquid (close ≥ 3, $vol ≥ 1M), split by price band (<21 · 21-89 · ≥89). |r| > 0.4 dropped
(split / basis seams, data contract). Also Spearman of |r| with q (same bar) and with q of the bar before (is the clock forecastable?).
1H: bars_from_1m 2022-26, 800 random symbols, within-day bars only (bin ≥ 1), V̄ = the same bin's mean over the previous 20 days
(removes the intraday U-shape) and, separately, the previous 50 bars.
"""
import os, sys, json, time, warnings
warnings.filterwarnings('ignore')
import numpy as np, pandas as pd, multiprocessing as mp

ALPHAS = (0.0, 0.25, 0.5, 0.75, 1.0)
EDGES = [3, 4, 5]
OUT = os.path.dirname(os.path.abspath(__file__))


def _roll_prev_mean(x, w):
    """mean of x[t-w .. t-1] (NaN until w previous values exist)."""
    cs = np.r_[0.0, np.cumsum(x)]
    out = np.full(len(x), np.nan)
    if len(x) > w:
        out[w:] = (cs[w:-1] - cs[:-w - 1]) / w
    return out


def _stats(z):
    z = z[np.isfinite(z)]
    zc = np.clip(z, -15, 15)
    return np.array([len(z), zc.sum(), (zc ** 2).sum(), (zc ** 3).sum(), (zc ** 4).sum()] + [(np.abs(z) > e).sum() for e in EDGES], float)


def _series(r, V, vbar):
    """→ {alpha: stats} for one series; r, V aligned, vbar = causal reference volume."""
    q = np.clip(V / vbar, 0.05, 50)
    ok = np.isfinite(r) & np.isfinite(q) & (np.abs(r) <= 0.4) & (V > 0)
    res = {}
    for a in ALPHAS:
        y = np.where(ok, r / q ** a, np.nan)
        y2 = np.where(np.isfinite(y), y * y, 0.0)
        cnt = _roll_prev_mean(np.isfinite(y).astype(float), 60)
        ms = _roll_prev_mean(y2, 60)
        s = np.sqrt(ms / np.where(cnt > 0.75, cnt, np.nan))          # ≥ 75 % of the previous 60 bars present (1H: bin 0 is skipped)
        res[a] = y / s
    return res, q, ok


def day_job(args):
    r, V, c, dv, yr = args
    vbar = _roll_prev_mean(V, 50)
    zs, q, ok = _series(r, V, vbar)
    band = np.where(c < 21, 0, np.where(c < 89, 1, 2))
    era = np.where(yr <= 2021, 0, 1)
    live = (c >= 3) & (dv >= 1e6) & (yr >= 2004)
    out = {}
    for e in (0, 1):
        for b in (0, 1, 2, 9):
            m = live & (era == e) & ((band == b) if b != 9 else True)
            out[(e, b)] = {a: _stats(zs[a][m]) for a in ALPHAS}
    # |r| vs q (same bar, bar before) — Spearman on a thinned sample (every 3rd bar)
    m = live & ok & np.isfinite(q) & (era == 0)
    idx = np.flatnonzero(m)[::3]
    idx = idx[idx > 0]
    samp = (np.abs(r[idx]), np.log(q[idx]), np.log(np.clip(q[idx - 1], 0.05, 50)))
    return out, samp


def hour_job(f):
    try:
        x = pd.read_parquet(f, columns=["day", "b", "close", "volume"]).sort_values(["day", "b"])
    except Exception:
        return None
    if len(x) < 600:
        return None
    c = x.close.to_numpy(float); V = x.volume.fillna(0).to_numpy(float); b = x.b.to_numpy(int); day = x.day.astype(str).to_numpy()
    r = np.r_[np.nan, np.diff(np.log(np.maximum(c, 1e-9)))]
    r[np.r_[True, day[1:] != day[:-1]]] = np.nan                          # within-day bars only (no overnight gap)
    vb50 = _roll_prev_mean(V, 50)
    vbin = np.full(len(V), np.nan)                                         # same-bin mean over the previous 20 days
    for k in np.unique(b):
        ix = np.flatnonzero(b == k)
        vbin[ix] = _roll_prev_mean(V[ix], 20)
    out = {}
    for name, vbar in (("bin20d", vbin), ("prev50", vb50)):
        zs, q, ok = _series(r, V, vbar)
        live = (c >= 3)
        out[name] = {a: _stats(zs[a][live]) for a in ALPHAS}
    return out


def summarize(st):
    n, s1, s2, s3, s4 = st[:5]
    m1 = s1 / n; m2 = s2 / n - m1 ** 2
    m4 = s4 / n - 4 * m1 * s3 / n + 6 * m1 ** 2 * s2 / n - 3 * m1 ** 4
    return {"n": int(n), "excess_kurtosis": round(float(m4 / m2 ** 2 - 3), 2), "var": round(float(m2), 3),
            **{f"p_abs_gt_{e}_pct": round(100 * float(st[5 + i] / n), 3) for i, e in enumerate(EDGES)}}


if __name__ == "__main__":
    t0 = time.time()
    import pyarrow.parquet as pq
    T = pq.read_table("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet", columns=["ticker", "d", "close", "volume"],
                      read_dictionary=["ticker"]).to_pandas()
    tk = T.ticker.cat.codes.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], len(T)]
    c = T.close.to_numpy(float); V = T.volume.to_numpy(float); yr = pd.to_datetime(T.d).dt.year.to_numpy()
    lr = np.r_[np.nan, np.diff(np.log(np.maximum(c, 1e-9)))]
    lr[st] = np.nan
    jobs = [(lr[s:e], V[s:e], c[s:e], c[s:e] * V[s:e], yr[s:e]) for s, e in zip(st, en) if e - s >= 120]
    del T
    with mp.get_context("fork").Pool(5) as pool:
        res = pool.map(day_job, jobs, chunksize=40)
    agg = {}
    samp = [[], [], []]
    for o, sm in res:
        for key, d in o.items():
            for a, v in d.items():
                agg.setdefault(key, {}).setdefault(a, np.zeros(5 + len(EDGES)))
                agg[key][a] += v
        for i in range(3):
            samp[i].append(sm[i])
    from scipy.stats import spearmanr
    ar, lq, lq1 = (np.concatenate(s) for s in samp)
    fin = np.isfinite(ar) & np.isfinite(lq) & np.isfinite(lq1)
    ar, lq, lq1 = ar[fin], lq[fin], lq1[fin]
    out = {"what": "VOLUME_CLOCK_V1 (descriptive): z = (r / q^alpha) / causal RMS; normal = kurtosis 0, P(|z|>3) 0.27 %, >4 0.0063 %, >5 0.00006 %",
           "spearman_absr_vs_logq_same_bar_2004_21": round(float(spearmanr(ar, lq)[0]), 3),
           "spearman_absr_vs_logq_prev_bar_2004_21": round(float(spearmanr(ar, lq1)[0]), 3), "day": {}}
    names = {0: "<21", 1: "21-89", 2: ">=89", 9: "all"}
    for (e, b), d in sorted(agg.items()):
        key = f"{'2004-21' if e == 0 else '2022-26'} {names[b]}"
        out["day"][key] = {f"a{a}": summarize(v) for a, v in d.items()}
        print("1D", key, " | ".join(f"α{a}: k {out['day'][key][f'a{a}']['excess_kurtosis']:.2f} >3σ {out['day'][key][f'a{a}']['p_abs_gt_3_pct']:.2f}% >4σ {out['day'][key][f'a{a}']['p_abs_gt_4_pct']:.3f}%" for a in ALPHAS), flush=True)
    print("spearman |r| ~ q same bar", out["spearman_absr_vs_logq_same_bar_2004_21"], "· prev bar", out["spearman_absr_vs_logq_prev_bar_2004_21"], f"({time.time() - t0:.0f}s)", flush=True)
    H1 = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/1h"
    files = sorted(os.path.join(H1, f) for f in os.listdir(H1) if f.endswith(".parquet"))
    rng = np.random.default_rng(20261212)
    files = list(rng.choice(files, min(800, len(files)), replace=False))
    with mp.get_context("fork").Pool(5) as pool:
        hres = [h for h in pool.map(hour_job, files, chunksize=10) if h]
    out["hour"] = {}
    for name in ("bin20d", "prev50"):
        out["hour"][name] = {}
        for a in ALPHAS:
            tot = sum(h[name][a] for h in hres)
            out["hour"][name][f"a{a}"] = summarize(tot)
        print("1H", name, " | ".join(f"α{a}: k {out['hour'][name][f'a{a}']['excess_kurtosis']:.2f} >3σ {out['hour'][name][f'a{a}']['p_abs_gt_3_pct']:.2f}% >4σ {out['hour'][name][f'a{a}']['p_abs_gt_4_pct']:.3f}%" for a in ALPHAS), flush=True)
    out["hour_symbols"] = len(hres)
    out["secs"] = round(time.time() - t0)
    json.dump(out, open(os.path.join(OUT, "clark_check.json"), "w"), indent=1)
