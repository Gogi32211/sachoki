"""REGIME_ANALOG_V1 step 0b — analog days for 'today' (last frame day), no outcomes.
Each variable smoothed by its own trailing 20-day mean; z-scored with 2004-21 mean/sd; Euclidean distance to today's vector;
analog = the closest 20 % of 2004-06-28..2021-12-31 days; episode = run of analog days with gaps ≤ 20 trading days."""
import json, sys
import numpy as np, pandas as pd
V = ["spy_dist", "spy_vol", "atr_med", "mom_fac", "breadth"]


def analogs(R, today, share=0.20):
    S = R.set_index("d")[V].rolling(20).mean().dropna()
    hist = S[S.index <= "2021-12-31"]
    mu, sd = hist.mean(), hist.std()
    Z = (S - mu) / sd
    dist = np.sqrt(((Z - Z.loc[today]) ** 2).sum(1))
    dh = dist[dist.index <= "2021-12-31"]
    cut = dh.quantile(share)
    A = dh[dh <= cut].index
    return S, Z, dist, A, cut


def episodes(days, all_days):
    pos = pd.Index(all_days).get_indexer(days); eps = []; st = pv = pos[0]
    for p in pos[1:]:
        if p - pv > 20:
            eps.append((all_days[st], all_days[pv], pv - st + 1)); st = p
        pv = p
    eps.append((all_days[st], all_days[pv], pv - st + 1))
    return eps


if __name__ == "__main__":
    R = pd.read_parquet("data/regime.parquet")
    today = sys.argv[1] if len(sys.argv) > 1 else R.d.max()
    S, Z, dist, A, cut = analogs(R, today)
    print("today", today, S.loc[today].round(2).to_dict(), "z", Z.loc[today].round(2).to_dict(), "cut", round(cut, 2))
    print("analog days", len(A), "by year:", pd.Series(A.str[:4]).value_counts().sort_index().to_dict())
    eps = episodes(A, S.index[S.index <= "2021-12-31"])
    print("episodes", len(eps))
    for e in eps:
        if e[2] >= 5:
            print("  ", e)
    d2 = dist[dist.index >= "2022-01-01"]
    print("2022-26 days within cut:", int((d2 <= cut).sum()), pd.Series(d2[d2 <= cut].index.str[:4]).value_counts().sort_index().to_dict())
