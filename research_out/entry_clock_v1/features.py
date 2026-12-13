"""ENTRY_CLOCK_V1 — features only, NO outcome is read (no R2 / M2 / A2 / trade return is touched).
Signals = Edge fires of the Brain's live families after the live vol-extreme gate (research_out/loud_window_veto_v1/data/events.parquet,
lake EDGE:/EDGEP: atoms, one row per family × ticker × day). Decision bar b = the fire bar (Book21 row); entry day = b+1 (same chain), which
must be a liquid-500 day with a clean 1m day (research_out/day_stats_map_v1/data/days_*.parquet: RTH open / low / 10:30 close / high and
low after 10:30). 1m prices are converted to the Book21 basis by f = Book21 close(b+1) / 1m close(b+1); rows whose converted open differs
from Book21 open(b+1) by > 0.5 % are dropped (basis guard). Placebo = every liquid-500 decision row b with the same entry-day data.
Policy inputs (prices on day b+1, Book21 basis): open o1 · day low lo1 · 10:30 close c1030 · post-10:30 high / low p_hi / p_lo · close c1;
atr = Book21 ATR14 at b (known at the decision).
→ data/signals.parquet, data/placebo.parquet
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/entry_clock_v1/features.py"""
import os, sys, glob, time, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
os.makedirs(f"{H}/data", exist_ok=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
D = bk.D.astype(str); tk = bk.tk; ends = bk.ends_of; atr = B.atr_14.to_numpy(float)
ser = B.series.astype(str).to_numpy(); sym = B.sym.astype(str).to_numpy()
dv = bk.c * B.avg_vol_20d.to_numpy(float)
rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
L5 = bk.ok & (rk <= 500)

# 1m day data, keyed (key, d); attach to Book21 rows by series then symbol
X = pd.concat([pd.read_parquet(p, columns=["key", "d", "op", "lo", "cl", "c1030", "p_hi", "p_lo", "n_rth"]) for p in sorted(glob.glob(f"{RO}/day_stats_map_v1/data/days_*.parquet"))], ignore_index=True)
X["d"] = X.d.astype(str); X = X[X.n_rth >= 300]
log("1m days", len(X))
need = np.flatnonzero(L5)                                     # candidate ENTRY rows are liquid-500 rows
E = pd.DataFrame({"row1": need, "series": ser[need], "sym": sym[need], "d": D[need]})
a = E.merge(X, left_on=["series", "d"], right_on=["key", "d"], how="inner")
rest = E[~E.row1.isin(a.row1)]
b_ = rest.merge(X, left_on=["sym", "d"], right_on=["key", "d"], how="inner")
Y = pd.concat([a, b_], ignore_index=True).drop_duplicates("row1")
r1 = Y.row1.to_numpy()
f = bk.c[r1] / Y.cl.to_numpy()
Y["o1"] = bk.o[r1]; Y["c1"] = bk.c[r1]
for k in ("lo", "c1030", "p_hi", "p_lo"):
    Y[k + "_B"] = Y[k].to_numpy() * f
Y = Y[np.abs(Y.op.to_numpy() * f / Y.o1.to_numpy() - 1) <= 0.005]
Y = Y.set_index("row1")[["o1", "c1", "lo_B", "c1030_B", "p_hi_B", "p_lo_B"]]
log("entry days with clean 1m data (liquid-500)", len(Y))

# placebo: every liquid-500 decision row b whose b+1 is an entry day above (same chain)
bb = np.flatnonzero(bk.ok)
bb = bb[(bb + 1 < ends[bb]) & np.isin(bb + 1, Y.index.to_numpy()) & L5[bb]]
P = Y.loc[bb + 1].reset_index().rename(columns={"row1": "row1"}); P.insert(0, "row_b", bb); P["atr_b"] = atr[bb]; P["d_b"] = D[bb]; P["ticker"] = tk[bb]
P.astype({c: "float32" for c in ("o1", "c1", "lo_B", "c1030_B", "p_hi_B", "p_lo_B", "atr_b")}).to_parquet(f"{H}/data/placebo.parquet", index=False)
log("placebo rows", len(P))

# signals: live-family Edge fires (after the live gate) → decision row b; entry b+1 must be in Y
S = pd.read_parquet(f"{RO}/loud_window_veto_v1/data/events.parquet", columns=["family", "group", "src", "ticker", "d"])
rng_ = {tk[s]: (s, e) for s, e in zip(bk.starts, np.r_[bk.starts[1:], n])}
rb = np.full(len(S), -1, np.int64)
for t, g in S.groupby("ticker").groups.items():
    if t not in rng_: continue
    s, e = rng_[t]; dd = S.d.to_numpy()[g]; pos = s + np.searchsorted(D[s:e], dd)
    okp = pos < e; okp[okp] = D[np.minimum(pos[okp], n - 1)] == dd[okp]; rb[g] = np.where(okp, pos, -1)
S["row_b"] = rb
S = S[(S.row_b >= 0)].reset_index(drop=True)
S = S[bk.ok[S.row_b.to_numpy()] & (S.row_b.to_numpy() + 1 < ends[S.row_b.to_numpy()])]
S = S[np.isin(S.row_b.to_numpy() + 1, Y.index.to_numpy())].reset_index(drop=True)
S["row1"] = S.row_b + 1
S = S.join(Y, on="row1")
S["atr_b"] = atr[S.row_b.to_numpy()]
S = S.drop_duplicates(["family", "row_b"]).reset_index(drop=True)
S.to_parquet(f"{H}/data/signals.parquet", index=False)
meta = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "signals": int(len(S)), "by_src": S.src.value_counts().to_dict(),
        "families": int(S.family.nunique()), "placebo": int(len(P)), "entry_days": int(len(Y))}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1)
print(json.dumps(meta, indent=1)); log("done")
