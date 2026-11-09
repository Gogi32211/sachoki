"""Which FURIE end-slope matches EMA34 (and which EMA each N matches) — outcome-free. 150 random tickers, last 1500 bars each.
Match = per-ticker Spearman ρ of the curve's end slope (fu_sl) with the EMA's slope (100·Δln EMA), median over tickers; arrow
agreement uses each series' own ±0.05 threshold for FURIE and the sign for EMA."""
import sys, json, numpy as np, pandas as pd
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import furie
B = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet", columns=["ticker", "d", "close"])
cnt = B.groupby("ticker").size(); pool = cnt[cnt >= 1800].index.to_numpy()
rng = np.random.default_rng(20261109); tks = rng.choice(pool, 150, replace=False)
B = B[B.ticker.isin(tks)].sort_values(["ticker", "d"])
NS = (64, 128, 160, 192, 256); SP = (10, 13, 20, 26, 34, 50, 89)
rho = {N: {s: [] for s in SP} for N in NS}; agree = {N: {s: [] for s in SP} for N in NS}
for k, (tk, g) in enumerate(B.groupby("ticker")):
    c = g.close.to_numpy(float)[-1500:]
    if not (np.isfinite(c).all() and (c > 0).all()):
        continue
    ema = {s: pd.Series(c).ewm(span=s, adjust=False).mean().to_numpy() for s in SP}
    es = {s: np.r_[np.nan, 100 * np.diff(np.log(ema[s]))] for s in SP}
    for N in NS:
        d = furie.describe(c, N)
        sl = np.array([x["fu_sl"] if x else np.nan for x in d])
        m = np.isfinite(sl); m[: N + 100] = False
        for s in SP:
            a, b = sl[m], es[s][m]
            rho[N][s].append(pd.Series(a).rank().corr(pd.Series(b).rank()))
            fa = np.where(a >= 0.05, 1, np.where(a <= -0.05, -1, 0)); fb = np.sign(b)
            agree[N][s].append(float((fa[fa != 0] == fb[fa != 0]).mean()))
    if k % 25 == 0:
        print("ticker", k, flush=True)
R = {N: {s: [round(float(np.nanmedian(rho[N][s])), 3), round(float(np.nanmedian(agree[N][s])) * 100, 1)] for s in SP} for N in NS}
for N in NS:
    best = max(SP, key=lambda s: R[N][s][0])
    print(N, "best EMA", best, " | ", "  ".join(f"EMA{s}: ρ {R[N][s][0]} ag {R[N][s][1]}%" for s in SP), flush=True)
print("EMA34 best N:", max(NS, key=lambda N: R[N][34][0]), {N: R[N][34] for N in NS})
json.dump({str(N): {str(s): v for s, v in R[N].items()} for N in NS}, open("/Users/sachoki/Desktop/sachoki-desktop/research_out/furie_rotation_case/EMA_MAP.json", "w"), indent=1)
