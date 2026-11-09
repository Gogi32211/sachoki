"""128 up-turn as a bottom mark — descriptive (swing lows use the future). Flip = first bar s128 ≥ +0.05 whose last non-flat
state was ↓ (≤ −0.05). Per flip: a ±20 swing low in the prior 0..20 bars? lag, rise from that low, flips back to ↓ within 10 bars."""
import numpy as np, pandas as pd, json
RO = "/Users/sachoki/Desktop/sachoki-desktop/research_out"
Q = pd.read_parquet(f"{RO}/furie_quiet_v1/data/quiet.parquet", columns=["ticker", "d", "s64", "s128"])
B = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet", columns=["ticker", "d", "low", "close", "atr_14"])
X = Q.merge(B, on=["ticker", "d"]).sort_values(["ticker", "d"]).reset_index(drop=True); del Q, B
n = len(X); tk = X.ticker.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], n]
sid = np.repeat(np.arange(len(st)), en - st); s0 = st[sid]; s1 = en[sid]
low = X.low.to_numpy(float); cl = X.close.to_numpy(float); atr = X.atr_14.to_numpy(float)
L = pd.Series(low); g = pd.Series(sid)
w = 20
mn = L.groupby(g).transform(lambda x: x.rolling(2 * w + 1, center=True, min_periods=2 * w + 1).min()).to_numpy()
sw = np.isfinite(mn) & (low == mn)
out = {}
for N in (64, 128):
    s = X[f"s{N}"].to_numpy(float)
    state = np.where(s >= 0.05, 1, np.where(s <= -0.05, -1, 0))
    last = pd.Series(np.where(state != 0, state, np.nan)).groupby(g).ffill().shift(1).to_numpy()
    same = np.r_[False, sid[1:] == sid[:-1]]
    flip = (state == 1) & same & (last == -1)
    fi = np.flatnonzero(flip & (np.arange(n) - s0 >= 25) & (s1 - np.arange(n) > 25))
    cs = np.r_[0, np.cumsum(sw)]
    has = (cs[fi + 1] - cs[fi - 20]) > 0
    rng = np.random.default_rng(1); ri = rng.choice(np.flatnonzero((np.arange(n) - s0 >= 25) & (s1 - np.arange(n) > 25)), len(fi))
    base = ((cs[ri + 1] - cs[ri - 20]) > 0).mean()
    lag = []; rise = []
    for i in fi[has][:400000]:
        seg = low[i - 20:i + 1]; m = int(np.argmin(seg)); lag.append(20 - m); rise.append((cl[i] / seg[m] - 1) * 100)
    back = np.array([(state[i + 1:i + 11] == -1).any() for i in fi])
    out[N] = {"flips": int(len(fi)), "flips_per_ticker_year": round(len(fi) / (n / 252), 2),
              "low±20 in prior 20 bars %": round(has.mean() * 100, 1), "random bar %": round(base * 100, 1),
              "lag_med": float(np.median(lag)), "lag_p25_p75": [float(np.percentile(lag, 25)), float(np.percentile(lag, 75))],
              "rise_from_low_med %": round(float(np.median(rise)), 1), "back_to_down_within_10 %": round(back.mean() * 100, 1)}
    print(N, json.dumps(out[N], ensure_ascii=False))
json.dump(out, open(f"{RO}/furie_rotation_case/FLIP.json", "w"), indent=1)
