"""DIP_FLOOR20_V1 — causal flags on the Book21 frame. Reads NO outcome.
Universe = Book21 ok rows, dollar-volume rank > 1500 of the liquid stocks of that day, and not among the (symbol, date) pairs on which the
rule was already looked at (data/seen.parquet: the liquid top-1500 set of 2026-12-25/26)."""
import os, sys, glob, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); base = lambda s: pd.Series(s).astype(str).str.split("~").str[0]
if not os.path.exists(f"{H}/data/seen.parquet"):
    S = pd.concat([pd.read_parquet(f, columns=["t", "d"]) for f in sorted(glob.glob(sys.argv[1] + "/bmB_*.parquet"))])
    S = pd.DataFrame({"b": base(S.t.to_numpy()), "d": S.d.astype(str).str[:10].to_numpy()}).drop_duplicates(); S.to_parquet(f"{H}/data/seen.parquet", index=False)
S = pd.read_parquet(f"{H}/data/seen.parquet")
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D.astype(str); tk = bk.tk; print("book", round(time.time() - t0), flush=True)
c = pd.Series(bk.c); g = c.groupby(tk, sort=False)
ema = g.ewm(span=200, adjust=False, min_periods=201).mean().to_numpy()
low20 = g.rolling(20).min().to_numpy(); lag = lambda x, k: pd.Series(x).groupby(tk, sort=False).shift(k).to_numpy()
floor = lag(low20, 2); y = lag(bk.c, 1)                      # lowest of the 20 closes that ended the day before yesterday
above = bk.c > ema; broke = above & (y < floor); state = broke & (bk.c < floor); back = broke & (bk.c >= floor)
first = state & ~np.nan_to_num(lag(state.astype(float), 1), nan=0.0).astype(bool)
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float); rk = pd.Series(np.where(bk.liq, dv, np.nan)).groupby(D).rank(ascending=False).to_numpy()
code = {d: i for i, d in enumerate(np.unique(D))}; b = base(bk.B.sym.to_numpy()).to_numpy(); u = pd.Index(np.unique(np.r_[b, S.b.to_numpy()]))
dc = pd.Series(D).map(code).to_numpy(); sd = S.d.map(code); S = S[sd.notna()]; sd = sd.dropna().astype(np.int64).to_numpy()
seen = np.isin(u.get_indexer(b).astype(np.int64) * 10000 + dc, u.get_indexer(S.b) .astype(np.int64) * 10000 + sd)
# distance (bars) to the nearest seen bar of the same chain, for the stricter descriptive subset
i = np.arange(n, dtype=float); s_ = pd.Series(np.where(seen, i, np.nan)).groupby(tk, sort=False)
near = np.fmin(i - s_.ffill().to_numpy(), s_.bfill().to_numpy() - i); near = np.where(np.isfinite(near), np.minimum(near, 9999), 9999).astype(np.int32)
uni = bk.ok & (rk > 1500) & ~seen; r = np.flatnonzero(uni)
q = np.minimum((pd.Series(bk.atrp[r]).groupby(D[r]).rank(pct=True).to_numpy() * 5).astype(int), 4)
F = pd.DataFrame({"row": r, "sym": bk.B.sym.astype(str).to_numpy()[r], "d": D[r], "above": above[r], "state": state[r], "first": first[r], "back": back[r], "q": q.astype(np.int8), "near_seen": near[r]})
F.to_parquet(f"{H}/data/flags.parquet", index=False)
f = F[F["first"]]; ctl = F[F.above & ~F.state]; cn = ctl.groupby(["d", "q"]).size(); cov = (cn.reindex(pd.MultiIndex.from_frame(f[["d", "q"]])).fillna(0).to_numpy() >= 5).mean()
print(json.dumps({"universe": len(F), "above200": int(F.above.sum()), "state": int(F.state.sum()), "first": len(f), "days": f.d.nunique(), "tickers": int(pd.Series(tk[f.row]).nunique()), "median_per_day": float(F.groupby("d").size().median()),
      "H2_control_coverage": round(float(cov), 4), "first_strict_no_seen_bar_within_20": int((f.near_seen > 20).sum()), "seen_share_of_top1500_ok": round(float(seen[bk.ok & (rk <= 1500)].mean()), 3), "seen_rows_in_universe": int(seen[r].sum()),
      "per_year": f.groupby(f.d.str[:4]).size().to_dict()}, indent=1)); print("done", round(time.time() - t0))
