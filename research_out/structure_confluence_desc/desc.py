"""STRUCTURE_CONFLUENCE_DESC — DESCRIPTIVE ONLY, no hypothesis, no verdict (user 2026-12-06: "zonidan gascvla xshirad
triangles an daxrili trendlainis gatexvas nishnavs"; chose "count first, test later").

Question: how often does a 📦 base exit (▭) come with a same-direction △ triangle break and/or a ╲ sloped pivot-line break
(LuxAlgo-style) in the bars before it, how far apart are they, and what did price do in the next 20 bars?

Data: the app's Studio 1D bars 2021-05 → 2026-12 (ai_journal.spike_zones._load), the exact detectors the 🧩 chart layer uses
(ai_journal.structure: bases.for_ticker, triangles.for_ticker, tl_lines). Universe: tickers whose median $vol over the window
is ≥ $5M; events kept only when close ≥ $5 and 20-day $vol ≥ $5M on the break bar (liquid at the time).
Outcome: next open → close 20 bars later (%); excess = minus the same-day mean of every liquid ticker's same measure.
Era: 2021-26 only, the same years the detectors were designed on → in-sample, descriptive.
"""
import os, sys, json, time, logging
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(H, "..", "..", "backend"))
logging.disable(logging.WARNING)
from ai_journal.spike_zones import _load
from ai_journal.structure import for_ticker

LOOK, HZN = 1400, 20
t0 = time.time()
G = _load("1d", None, LOOK)
G["date"] = G["date"].astype(str).str[:10]
G["dv"] = G["close"] * G["avg_vol_20d"]
G = G.sort_values(["ticker", "date"]).reset_index(drop=True)
# forward 20-bar outcome from the next open
g1 = G.groupby("ticker", sort=False)
G["o1"] = g1["open"].shift(-1); G["cH"] = g1["close"].shift(-HZN)
G["fwd"] = (G["cH"] / G["o1"] - 1) * 100
G["liq"] = (G["close"] >= 5) & (G["dv"] >= 5e6)
mkt = G[G.liq & G.fwd.notna()].groupby("date")["fwd"].mean()
G["xs"] = G["fwd"] - G["date"].map(mkt)
med_dv = G.groupby("ticker")["dv"].median()
tickers = sorted(med_dv[med_dv >= 5e6].index)
if os.environ.get("LIMIT"): tickers = tickers[:int(os.environ["LIMIT"])]
print(f"bars {len(G):,}  tickers {G.ticker.nunique():,}  liquid-median tickers {len(tickers):,}  load {time.time()-t0:.0f}s", flush=True)

rows = []
key = G.set_index(["ticker", "date"])
for n, tk in enumerate(tickers):
    try:
        r = for_ticker(tk, "1d", LOOK, window=10)
    except Exception as e:
        print("fail", tk, e, flush=True); continue
    ev = r.get("events", [])
    if not ev: continue
    dates = r.get("first_bar")
    gi = G[G.ticker == tk].reset_index(drop=True)
    pos = {d: i for i, d in enumerate(gi["date"])}
    E = [(pos[e["date"]], e["dir"], e["kind"]) for e in ev if e["date"] in pos]
    for i, dr, kd in E:
        if kd == "tl":                  # base rate: did a same-direction box exit follow within 10 bars?
            nb = [j - i for j, d2, k2 in E if k2 == "box" and d2 == dr and 0 <= j - i <= 10]
            rw = gi.iloc[i]
            rows.append({"ticker": tk, "date": rw["date"], "kind": "tl", "dir": dr, "close": rw["close"], "liq": bool(rw["liq"]),
                         "fwd": rw["fwd"], "xs": rw["xs"], "box_after": min(nb) if nb else None})
            continue
        def last_before(kind):          # bars since the most recent same-direction `kind` break at or before i (≤ 20)
            lags = [i - j for j, d2, k2 in E if k2 == kind and d2 == dr and 0 <= i - j <= 20]
            return min(lags) if lags else None
        rw = gi.iloc[i]
        rows.append({"ticker": tk, "date": rw["date"], "kind": kd, "dir": dr, "close": rw["close"], "liq": bool(rw["liq"]),
                     "fwd": rw["fwd"], "xs": rw["xs"], "lag_tl": last_before("tl"),
                     "lag_tri": last_before("tri") if kd == "box" else None, "lag_box": last_before("box") if kd == "tri" else None})
    if n % 100 == 0:
        print(f"{n}/{len(tickers)} {time.time()-t0:.0f}s events {len(rows)}", flush=True)

D = pd.DataFrame(rows)
D.to_parquet(os.path.join(H, "events.parquet"))
print(f"done {len(D):,} box/tri breaks in {time.time()-t0:.0f}s", flush=True)
