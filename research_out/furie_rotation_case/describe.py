"""FURIE ×4 rotation ORDER at bottoms — DESCRIPTIVE, outcome-free (no forward returns). User 2026-11-09: "furies mrudebis am
tanimdevrobaSi Seizleba bazris zirisa da Semobrunebis wakiTxva". Swing lows use ±10 / ±20 bars of the FUTURE → description only.

Episode = first ↑↑↑↑ bar (all four end-slopes ≥ +0.05; arrows 12·32·64·128 as the Superchart row) whose LAST ↓↓↓↓ bar lies ≤ 40 bars back.
Turn time T_N = first bar after that ↓↓↓↓ from which scale N is ↑ at a bar and never ↓ again up to the ↑↑↑↑ bar.
Order = Spearman ρ(scale length, T_N): ρ ≤ −0.6 LONG_FIRST (128 turns first) · ρ ≥ +0.6 SHORT_FIRST (12 first) · else MIXED.
Per class: share whose segment low is a real swing low (±10 / ±20), vs a same-length random window of the same ticker;
lag (bars) from that low to T128 and to ↑↑↑↑; rise from the low by the ↑↑↑↑ bar (ATR, %)."""
import os, time, json
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
Q = pd.read_parquet(f"{RO}/furie_quiet_v1/data/quiet.parquet", columns=["ticker", "d", "s12", "s32", "s64", "s128"])
B = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet", columns=["ticker", "d", "low", "close", "atr_14"])
X = Q.merge(B, on=["ticker", "d"], how="inner").sort_values(["ticker", "d"]).reset_index(drop=True); del Q, B
n = len(X); tk = X.ticker.to_numpy(); log("rows", n)
st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], n]
sid = np.repeat(np.arange(len(st)), en - st); s0 = st[sid]; s1 = en[sid]
S = np.stack([X[f"s{k}"].to_numpy(float) for k in (12, 32, 64, 128)])
UP = S >= 0.05; DN = S <= -0.05
low = X.low.to_numpy(float); cl = X.close.to_numpy(float); atr = X.atr_14.to_numpy(float)


@njit(cache=True)
def swing(low, s0, s1, w):
    n = len(low); out = np.zeros(n, np.bool_)
    for i in range(n):
        a = max(s0[i], i - w); b = min(s1[i], i + w + 1)
        if b - a < 2 * w + 1 or not np.isfinite(low[i]):
            continue
        m = low[i]; ok = True
        for j in range(a, b):
            if low[j] < m:
                ok = False; break
        out[i] = ok
    return out


@njit(cache=True)
def episodes(UP, DN, low, s0, maxback):
    n = UP.shape[1]; res = []
    for i in range(1, n):
        if not (UP[0, i] and UP[1, i] and UP[2, i] and UP[3, i]):
            continue
        if i - 1 >= s0[i] and UP[0, i-1] and UP[1, i-1] and UP[2, i-1] and UP[3, i-1]:
            continue
        j0 = -1
        for j in range(i - 1, max(s0[i], i - maxback) - 1, -1):
            if DN[0, j] and DN[1, j] and DN[2, j] and DN[3, j]:
                j0 = j; break
        if j0 < 0:
            continue
        T = np.empty(4, np.int64)
        for k in range(4):
            t = i
            for u in range(i, j0, -1):                      # walk back while never ↓; T = earliest ↑ bar of that clean run
                if DN[k, u]:
                    break
                if UP[k, u]:
                    t = u
            T[k] = t
        a = max(s0[i], j0 - 5); m = a
        for u in range(a, i + 1):
            if low[u] < low[m]:
                m = u
        res.append((i, j0, T[0], T[1], T[2], T[3], m))
    return res


sw10 = swing(low, s0, s1, 10); sw20 = swing(low, s0, s1, 20); log("swings", int(sw10.sum()), int(sw20.sum()))
E = pd.DataFrame(episodes(UP, DN, low, s0, 40), columns=["i", "j0", "T12", "T32", "T64", "T128", "m"]); log("episodes", len(E))
T = E[["T12", "T32", "T64", "T128"]].to_numpy(float)
rk = pd.DataFrame(T).rank(axis=1).to_numpy(); sc = np.array([1, 2, 3, 4], float)
rc = rk - rk.mean(1, keepdims=True); scc = sc - sc.mean()
den = np.sqrt((rc ** 2).sum(1) * (scc ** 2).sum()); rho = np.where(den > 0, (rc * scc).sum(1) / np.where(den > 0, den, 1), 0)
E["rho"] = rho; E["cls"] = np.where(rho <= -0.6, "LONG_FIRST", np.where(rho >= 0.6, "SHORT_FIRST", "MIXED"))
i, j0, m = E.i.to_numpy(), E.j0.to_numpy(), E.m.to_numpy()
E["len"] = i - j0; E["low10"] = sw10[m]; E["low20"] = sw20[m]
E["lag_up4"] = i - m; E["lag_128"] = E.T128.to_numpy() - m; E["lag_12"] = E.T12.to_numpy() - m
E["rise_atr"] = (cl[i] - low[m]) / atr[i]; E["rise_pct"] = (cl[i] / low[m] - 1) * 100
E["year"] = X.d.to_numpy()[i].astype("U4")
# control: same ticker, same window length (len + 5), random position
rng = np.random.default_rng(20261124); L = (i - np.maximum(s0[i], j0 - 5)) + 1
lo_ok = s0[i] + 20; hi_ok = s1[i] - 21 - L
okc = hi_ok > lo_ok
c0 = np.where(okc, lo_ok + (rng.random(len(E)) * np.maximum(hi_ok - lo_ok, 1)).astype(np.int64), 0)
cs10 = np.r_[0, np.cumsum(sw10)]; cs20 = np.r_[0, np.cumsum(sw20)]
E["ctrl10"] = np.where(okc, (cs10[c0 + L] - cs10[c0]) > 0, np.nan); E["ctrl20"] = np.where(okc, (cs20[c0 + L] - cs20[c0]) > 0, np.nan)
seg10 = (cs10[i + 1] - cs10[np.maximum(s0[i], j0 - 5)]) > 0; E["seg10"] = seg10
E.to_parquet(f"{H}/episodes.parquet", index=False)


def summ(g):
    return {"n": int(len(g)), "share": round(len(g) / len(E) * 100, 1), "len_med": float(g.len.median()),
            "low±10 %": round(g.low10.mean() * 100, 1), "low±20 %": round(g.low20.mean() * 100, 1),
            "ctrl±10 %": round(np.nanmean(g.ctrl10) * 100, 1), "ctrl±20 %": round(np.nanmean(g.ctrl20) * 100, 1),
            "lag_low→128 med": float(g.lag_128.median()), "lag_low→12 med": float(g.lag_12.median()), "lag_low→↑↑↑↑ med": float(g.lag_up4.median()),
            "rise_atr med": round(float(g.rise_atr.median()), 2), "rise_% med": round(float(g.rise_pct.median()), 1)}


out = {"all": summ(E), "by_class": {c: summ(g) for c, g in E.groupby("cls")},
       "by_class_len≥10": {c: summ(g) for c, g in E[E.len >= 10].groupby("cls")},
       "years_low20_by_class": E.groupby(["year", "cls"]).low20.mean().unstack().round(3).to_dict()}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
for k in ("all", "by_class", "by_class_len≥10"):
    print(k, json.dumps(out[k], ensure_ascii=False, indent=0))
yy = pd.DataFrame(out["years_low20_by_class"]); print(yy.to_string())
