"""STRUCTURE_CONFLUENCE_DESC — DESCRIPTIVE ONLY, no hypothesis, no verdict (user 2026-12-06: "zonidan gascvla xshirad
triangles an daxrili trendlainis gatexvas nishnavs"; chose "count first, test later").

v2 (2026-12-06, re-run): the causal STRUCT v2 detectors (ai_journal.structure: box_causal / tri_causal with TRI_TOUCH,
tl_lines) — the same marks the app's 🧩 layer and the TradingView twin draw. v1 (events_v1_hindsight.parquet,
RESULT_v1_hindsight.md) used the Bases / Triangles tabs' hindsight-selected exits and its returns are void.

Question: how often does a ▭ base exit come with a same-direction △ triangle break and/or a ╲ sloped pivot-line break
(LuxAlgo-style) in the bars before it, how far apart are they, and what did price do in the next 20 bars?

Data: the app's Studio 1D bars 2021-05 → 2026-12 (ai_journal.spike_zones._load). Universe: tickers whose median $vol over the
window is ≥ $5M (same as v1); events flagged `liq` when close ≥ $5 and 20-day $vol ≥ $5M on the break bar, and `top500`
when the ticker was in that day's top-500 by $vol (point-in-time). Each event also carries its same-day ATR% quintile
among liquid bars (`atrq`) and price band (`band`: <21 / 21-89 / ≥89) so contrasts can be ATR-matched and banded.
Outcome: next open → close 20 bars later (%); excess = minus the same-day mean of every liquid ticker's same measure.
Era: 2021-26 only, the detectors' own design years → in-sample, descriptive.
"""
import os, sys, time, logging
import multiprocessing as mp
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(H, "..", "..", "backend"))
logging.disable(logging.WARNING)
from ai_journal.spike_zones import _load
from ai_journal.structure import box_causal, tri_causal, tl_lines, TRI_TOUCH

LOOK, HZN, NW = 1400, 20, int(os.environ.get("WORKERS", 4))
t0 = time.time()
G = _load("1d", None, LOOK)
G["date"] = G["date"].astype(str).str[:10]
G["dv"] = G["close"] * G["avg_vol_20d"]
G = G.sort_values(["ticker", "date"]).reset_index(drop=True)
g1 = G.groupby("ticker", sort=False)
G["o1"] = g1["open"].shift(-1); G["cH"] = g1["close"].shift(-HZN)
G["fwd"] = (G["cH"] / G["o1"] - 1) * 100
G["liq"] = (G["close"] >= 5) & (G["dv"] >= 5e6)
mkt = G[G.liq & G.fwd.notna()].groupby("date")["fwd"].mean()
G["xs"] = G["fwd"] - G["date"].map(mkt)
G["top500"] = G["dv"].where(G["close"] >= 5).groupby(G["date"]).rank(ascending=False) <= 500
G["atrp"] = G["atr_14"] / G["close"]
rp = G["atrp"].where(G.liq).groupby(G["date"]).rank(pct=True)
G["atrq"] = np.floor(rp * 5).clip(0, 4)                       # NaN outside the liquid set
G["band"] = np.select([G.close < 21, G.close < 89], ["<21", "21-89"], "≥89")
med_dv = G.groupby("ticker")["dv"].median()
tickers = sorted(med_dv[med_dv >= 5e6].index)
if os.environ.get("LIMIT"):
    tickers = tickers[:int(os.environ["LIMIT"])]
IDX = G.groupby("ticker", sort=False).indices
COLS = ["date", "close", "liq", "top500", "atrq", "band", "fwd", "xs"]
print(f"bars {len(G):,}  tickers {G.ticker.nunique():,}  liquid-median tickers {len(tickers):,}  load {time.time()-t0:.0f}s  "
      f"workers {NW}", flush=True)


def one(tk):
    gi = G.iloc[IDX[tk]].reset_index(drop=True)
    if len(gi) < 60:
        return []
    d = gi["date"].tolist()
    h, l, c, a = (gi[k].to_numpy(float) for k in ("high", "low", "close", "atr_14"))
    _, bx = box_causal(h, l, c, a)
    _, tb = tri_causal(h, l, c, a, min_touch=TRI_TOUCH)
    _, tl = tl_lines(d, h, l, c)
    E = sorted([(e["i"], e["dir"], "box") for e in bx] + [(e["i"], e["dir"], "tri") for e in tb]
               + [(e["i"], e["dir"], "tl") for e in tl])
    rows = []
    for i, dr, kd in E:
        base = {"ticker": tk, "kind": kd, "dir": dr, **{k: gi.at[i, k] for k in COLS}}
        if kd == "tl":                  # base rate: did a same-direction box exit follow within 10 bars?
            nb = [j - i for j, d2, k2 in E if k2 == "box" and d2 == dr and 0 <= j - i <= 10]
            rows.append({**base, "box_after": min(nb) if nb else None})
            continue

        def last_before(kind):          # bars since the most recent same-direction `kind` break at or before i (≤ 20)
            lags = [i - j for j, d2, k2 in E if k2 == kind and d2 == dr and 0 <= i - j <= 20]
            return min(lags) if lags else None
        rows.append({**base, "lag_tl": last_before("tl"), "lag_tri": last_before("tri") if kd == "box" else None,
                     "lag_box": last_before("box") if kd == "tri" else None})
    return rows


if __name__ == "__main__":
    rows, done = [], 0
    with mp.get_context("fork").Pool(NW) as pool:
        for r in pool.imap_unordered(one, tickers, chunksize=4):
            rows += r; done += 1
            if done % 100 == 0:
                print(f"{done}/{len(tickers)} {time.time()-t0:.0f}s events {len(rows)}", flush=True)
    D = pd.DataFrame(rows).sort_values(["ticker", "date", "kind"]).reset_index(drop=True)
    D.to_parquet(os.path.join(H, "events.parquet"))
    print(f"done {len(D):,} events ({(D.kind != 'tl').sum():,} box/tri breaks) in {time.time()-t0:.0f}s", flush=True)
