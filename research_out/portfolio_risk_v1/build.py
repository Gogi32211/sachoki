"""PORTFOLIO_RISK_V1 — step 0: build the candidate stream ONCE and freeze it to disk.

The candidate stream is a verbatim replica of backend/portfolio_sim2.py lines 21-53 (frame, live long signal
edges from the registry, _pathsim trail mode atr_k=12, dedup by (d_in, ticker) keeping the highest edge median),
plus three fields the original does not keep and this study needs:
  ep    entry price = open on date_in x (1 + SLIP)  (the same price _pathsim fills at) -> daily mark-to-market
  tier  registry tier of the edge (core|watch)       -> descriptive only, never used for ordering
Daily closes for every ticker in the stream + SPY come from the analytics DB (dedup by universe priority), NOT from
the dv-floor-filtered frame, so the mark-to-market and the 60-day correlations see every session.
Research only. Reads the app's modules, writes only inside this folder.
usage: nice -n 15 backend/.venv/bin/python research_out/portfolio_risk_v1/build.py
"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(R, "backend"))
import numpy as np, pandas as pd, duckdb
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

import edge_replay as er
from brain import registry
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U

grp, as_of = er._frame(60, 3_000_000)
live = [e for e in registry.live_edges(direction="long") if e.get("col") and e.get("action") == "signal"]
g0 = next(iter(grp.values()))
EDGES = [(e["id"], e["col"], e.get("stats", {}).get("median", 0), e.get("tier")) for e in live if e["col"] in g0]
log(f"frame as_of {as_of} · live signal edges {len(EDGES)} · tickers {len(grp)}")

frames = []
for eid, col, med, tier in EDGES:
    tr = er._pathsim(grp, col, "trail", 0.10, 0.25, 0.25, 60, atr_k=12.0)
    if len(tr):
        tr["edge"] = eid; tr["edge_med"] = med; tr["tier"] = tier
        frames.append(tr)
T = pd.concat(frames, ignore_index=True)
log("raw trades", len(T))
T["d_in"] = pd.to_datetime(T["date_in"]); T["d_out"] = pd.to_datetime(T["date_out"])
T = (T.sort_values(["d_in", "ticker", "edge_med"], ascending=[True, True, False])
       .drop_duplicates(subset=["d_in", "ticker"], keep="first")
       .sort_values("d_in").reset_index(drop=True))
# NOTE: the original's final sort_values("d_in") is the default (non-stable) quicksort; the resulting row order is
# what breaks ties inside (d_in, edge_med) in simulate(). We keep this exact order as column `orig_ord`.
T["orig_ord"] = np.arange(len(T))

# entry open from the same frame _pathsim used
op = {}
for tk, g in grp.items():
    op[tk] = pd.Series(g["open"].to_numpy(float), index=g["date"].astype(str).to_numpy())
T["ep"] = [op[t].get(d, np.nan) for t, d in zip(T["ticker"], T["date_in"].astype(str))]
T["ep"] = T["ep"] * (1 + er.SLIP)
log(f"deduped {len(T):,} · ep missing {int(T['ep'].isna().sum())} · SLIP {er.SLIP}")
meta = dict(as_of=as_of, n_edges=len(EDGES), edges=[[a, b, c, d] for a, b, c, d in EDGES], slip=er.SLIP,
            n_raw=int(sum(len(f) for f in frames)), n_dedup=int(len(T)),
            first_d_in=str(T["d_in"].min())[:10], last_d_in=str(T["d_in"].max())[:10])
er._CACHE.clear(); del grp, op, frames

keep = ["ticker", "date_in", "date_out", "d_in", "d_out", "ret", "hold", "edge", "edge_med", "tier", "ep", "atrp", "orig_ord"]
T[keep].to_parquet(f"{H}/candidates.parquet")

tks = sorted(set(T["ticker"])) + ["SPY"]
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
a.register("tk", pd.DataFrame({"ticker": tks}))
C = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, close c FROM bars
    WHERE ticker IN (SELECT ticker FROM tk) AND date >= DATE '2020-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1""").fetchdf()
a.close()
P = C.pivot(index="d", columns="ticker", values="c").sort_index()
P.index = pd.to_datetime(P.index)
P.to_parquet(f"{H}/closes.parquet")
meta["closes_shape"] = list(P.shape); meta["spy_rows"] = int(P["SPY"].notna().sum()) if "SPY" in P else 0
json.dump(meta, open(f"{H}/build_meta.json", "w"), indent=1)
log("closes", P.shape, "SPY rows", meta["spy_rows"], "DONE")
