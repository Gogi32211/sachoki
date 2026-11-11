"""CLUSTER_RS_V1 — RS against data-driven PEERS instead of the sector ETF. NO outcomes read (bars <= t only).
Every month start T (first trading day of the month, 2004 →): over the 250 daily log returns T−250..T−1, every chain with ≥ 240 valid
returns gets its K most-correlated LIQUID chains as peers (liquid at T−1: close ≥ 5 and close × avg_vol_20d ≥ $3M; itself excluded).
For the days of that month the peer index return = mean of the peers' daily log returns; the chain-linked ratio
stock / peer index (log space) is compared with its EWM(200, min 120) exactly like the lake's C:rs → rs_peer = 1 intact, 0 broken.
Variants: rsp20 (K = 20, the tested one) · rsp10 · rsp40 · rsp20w60 (60-day correlation window) — descriptive.
Output data/rs_peer.parquet: ticker, d, rsp20, rsp10, rsp40, rsp20w60 (int8; −1 = undefined)."""
import os, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
B = pd.read_parquet(STITCHED, columns=["ticker", "d", "close", "avg_vol_20d"]); B["d"] = B.d.astype(str)
tk_codes, tks = pd.factorize(B.ticker); days = np.sort(B.d.unique()); di = np.searchsorted(days, B.d.to_numpy())
ND, NT = len(days), len(tks)
C = np.full((ND, NT), np.nan, np.float32); C[di, tk_codes] = B.close.to_numpy(np.float32)
DV = np.full((ND, NT), np.nan, np.float32); DV[di, tk_codes] = (B.close * B.avg_vol_20d).to_numpy(np.float32)
del B
R = np.full((ND, NT), np.nan, np.float32); R[1:] = np.log(C[1:] / C[:-1])
R[~np.isfinite(R)] = np.nan
LIQ = (C >= 5) & (DV >= 3e6); del DV
log("wide", ND, "days ×", NT, "chains")
ms = np.flatnonzero(np.r_[True, pd.Series(days).str[:7].to_numpy()[1:] != pd.Series(days).str[:7].to_numpy()[:-1]])
ms = ms[ms >= 250]; me = np.r_[ms[1:], ND]


def peer_returns(WIN, KS):
    P = {K: np.full((ND, NT), np.nan, np.float32) for K in KS}; Kmax = max(KS)
    for m0, m1 in zip(ms, me):
        X = R[m0 - WIN:m0]; nvalid = np.isfinite(X).sum(0)
        val = np.flatnonzero(nvalid >= int(WIN * 0.96)); cand = val[LIQ[m0 - 1, val]]
        if len(cand) < Kmax + 5:
            continue
        Z = X[:, val].astype(np.float64); Z = Z - np.nanmean(Z, 0); Z = np.nan_to_num(Z); sd = Z.std(0); sd[sd == 0] = np.nan; Z = Z / sd
        Z = np.nan_to_num(Z)
        pos = {c: i for i, c in enumerate(val)}; ci = np.array([pos[c] for c in cand])
        corr = (Z.T @ Z[:, ci]) / WIN                                         # (n_valid, n_cand)
        self_ = np.searchsorted(cand, val); hit = (self_ < len(cand)) & (cand[np.minimum(self_, len(cand) - 1)] == val)
        corr[np.flatnonzero(hit), self_[hit]] = -9
        top = np.argpartition(-corr, Kmax, axis=1)[:, :Kmax]
        order = np.take_along_axis(corr, top, 1).argsort(1)[:, ::-1]; top = np.take_along_axis(top, order, 1)
        peers = cand[top]                                                     # (n_valid, Kmax) chain ids, most correlated first
        Rm = R[m0:m1]                                                         # (days, NT)
        for K in KS:
            pr = np.nanmean(Rm[:, peers[:, :K]], axis=2)                    # (days, n_valid)
            P[K][m0:m1, val] = pr
    return P


def rs_from(P):
    own = R.copy(); d = own - P; okm = np.isfinite(d)
    lr = np.where(okm, d, 0.0).cumsum(0)                                       # chain-linked log ratio (stock / peer index)
    out = np.full((ND, NT), -1, np.int8)
    for j in range(NT):
        k = okm[:, j]
        if k.sum() < 130:
            continue
        x = pd.Series(np.exp(lr[k, j]))
        ema = x.ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
        v = np.full(k.sum(), -1, np.int8); g = np.isfinite(ema); v[g] = (x.to_numpy()[g] > ema[g]).astype(np.int8)
        out[k, j] = v
    return out


res = {}
P = peer_returns(250, (10, 20, 40)); log("peers 250-day done")
for K in (10, 20, 40):
    res[f"rsp{K}"] = rs_from(P[K]); log("rs K", K)
del P
P = peer_returns(60, (20,)); res["rsp20w60"] = rs_from(P[20]); del P; log("rs 60-day window done")
m = res["rsp20"] >= 0
ii, jj = np.nonzero(m)
OUT = pd.DataFrame({"ticker": tks[jj], "d": days[ii], **{k: v[ii, jj] for k, v in res.items()}})
OUT.to_parquet(f"{H}/data/rs_peer.parquet", index=False)
log("rows", len(OUT), "intact share", {k: round(float((OUT[k] == 1).mean()), 3) for k in res})
