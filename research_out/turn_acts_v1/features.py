"""TURN_ACTS_V1 — causal turn-act events on the stitched 20-year 1D frame (definitions in spec.json). NO outcomes read.
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/turn_acts_v1/features.py > research_out/turn_acts_v1/features.out 2>&1"""
import os, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)

B = pd.read_parquet(STITCHED, columns=["ticker", "d", "high", "low", "close", "volume"])
B["d"] = B.d.astype(str).str[:10]
B = B.sort_values(["ticker", "d"]).drop_duplicates(["ticker", "d"], keep="last").reset_index(drop=True)
n = len(B); log("rows", n, "chains", B.ticker.nunique())
tk = B.ticker.to_numpy(); h = B.high.to_numpy(float); lo = B.low.to_numpy(float); c = B.close.to_numpy(float)
v = B.volume.to_numpy(float); v = np.where(v > 0, v, np.nan)
pos = B.groupby("ticker").cumcount().to_numpy()          # bar index inside its chain


def roll(x, w, f, shift):
    """rolling f over w bars of the same chain ending at t−shift; NaN when the window leaves the chain."""
    s = getattr(pd.Series(x).rolling(w, min_periods=w), f)().to_numpy()
    if shift:
        s = np.concatenate([np.full(shift, np.nan), s[:-shift]])
    return np.where(pos >= w - 1 + shift, s, np.nan)


rv = v / roll(v, 20, "mean", 1)
hh40 = roll(h, 41, "max", 0)
m20 = roll(lo, 20, "min", 1)
m10 = roll(lo, 10, "min", 1)
rng = h - lo
with np.errstate(invalid="ignore", divide="ignore"):
    slide = hh40 / lo - 1 >= 0.10
    exh = slide & (lo <= m20 * 1.03) & (rv >= 1.8)
    spring = slide & (lo < m10) & (c > m10) & (rng > 0) & ((c - lo) / rng >= 0.5)
    big = rv >= 1.8
log("exhaustion", int(exh.sum()), "springs", int(spring.sum()))

star = np.zeros(n, bool)
for k in range(1, 6):                                     # exhaustion in t-5..t-1, same chain
    sh = np.concatenate([np.zeros(k, bool), exh[:-k]])
    star |= sh & (pos >= k)

S = np.flatnonzero(spring)
ans = np.full(len(S), -1); rep = np.full(len(S), -1); alive = np.ones(len(S), bool)
for k in range(1, 6):
    j = S + k; ok = (j < n)
    jj = np.where(ok, j, 0); same = ok & (tk[jj] == tk[S]) & (pos[jj] == pos[S] + k)
    poke = alive & same & (lo[jj] < lo[S])
    rep[poke] = jj[poke]; alive &= ~poke
    hit = alive & same & big[jj] & (ans < 0)
    ans[hit] = jj[hit]
    alive &= ~hit                                         # answer found → window settled
    alive &= same                                         # chain ended → no full window
held = (ans < 0) & (rep < 0) & alive                      # 5 bars, low held, no answer
S5 = S + 5

ev = [pd.DataFrame({"ticker": tk[S], "d": B.d.to_numpy()[S], "kind": "spring", "star": star[S].astype(np.int8),
                    "vol": big[S].astype(np.int8), "rv": rv[S]})]
for kind, idx, src in (("answer", ans[ans >= 0], S[ans >= 0]), ("repoke", rep[rep >= 0], S[rep >= 0]), ("held_noans", S5[held], S[held])):
    ev.append(pd.DataFrame({"ticker": tk[idx], "d": B.d.to_numpy()[idx], "kind": kind, "star": star[src].astype(np.int8),
                            "vol": big[src].astype(np.int8), "rv": rv[idx]}))
E = pd.concat(ev, ignore_index=True).drop_duplicates(["ticker", "d", "kind"])
E.to_parquet(f"{H}/data/events.parquet", index=False)
log("events", E.kind.value_counts().to_dict(), "star share of springs", round(float(E[E.kind == "spring"].star.mean()), 3),
    "vol share", round(float(E[E.kind == "spring"].vol.mean()), 3))
log("done")
