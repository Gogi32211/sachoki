"""DR_LOOKAHEAD_V1 — measurement of a found defect: edge_replay._load_h1_dr accepts a 1H CCI(-100) reclaim within ±14
1H bars of the RSI(35) cross, incl. 14 FOLLOWING bars, and stamps the day of the RSI cross → the day can be confirmed by
bars of the next 1-2 sessions. Causal version: the CCI reclaim must be in the 14 PRECEDING bars .. the last 1H bar of
the same NY day (known before the next open). Compare the six 🕐DR setups (production frame, Book.adj MINE/VERIFY)."""
import os, sys, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1")); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from common import Book, window, MINE, VERIFY, ci_mean
import edge_replay as er
from studio.db import tf_db_path
c = duckdb.connect(tf_db_path("1h"), read_only=True)
b = c.execute("""SELECT ticker, date, rsi_14 r, cci_20 cc FROM bars WHERE rsi_14 IS NOT NULL AND cci_20 IS NOT NULL ORDER BY ticker, date""").fetchdf(); c.close()
tk = b.ticker.to_numpy(); same = np.r_[False, tk[1:] == tk[:-1]]
r = b.r.to_numpy(); cc = b.cc.to_numpy(); pr = np.r_[np.nan, r[:-1]]; pc = np.r_[np.nan, cc[:-1]]
rx = same & (pr < 35) & (r >= 35); cx = (same & (pc < -100) & (cc >= -100)).astype(int)
day = b.date.astype(str).str[:10].to_numpy(); n = len(b)
idx = np.arange(n); cs = np.r_[0, np.cumsum(cx)]
starts = np.r_[0, np.flatnonzero(~same[1:]) + 1]; st_of = np.repeat(starts, np.diff(np.r_[starts, n]))
ends = np.r_[starts[1:], n]; en_of = np.repeat(ends, np.diff(np.r_[starts, n]))
lo = np.maximum(idx - 14, st_of)
hi_old = np.minimum(idx + 15, en_of)                               # ±14 incl. following (production)
# causal: up to the last bar of the same NY day (bars of the same 'day' string after idx are known by the close)
last_same_day = pd.Series(idx).groupby([tk, day]).transform("max").to_numpy()
hi_new = np.minimum(np.minimum(idx + 15, last_same_day + 1), en_of)
old = rx & ((cs[hi_old] - cs[lo]) > 0); new = rx & ((cs[hi_new] - cs[lo]) > 0)
key = pd.Series(tk) + "|" + pd.Series(day)
OLD = frozenset(key[old]); NEW = frozenset(key[new])
print("DR days production", len(OLD), "causal", len(NEW), "only-by-future", len(OLD - NEW))
raw = er._pull(60, 3_000_000); raw = raw[0] if isinstance(raw, tuple) else raw
SETS = ["E_washout_h1dr", "E_zrt_h1dr", "E_l43triple_h1dr", "E_rtb_base_h1dr", "E_g3g3_h1dr", "E_qzcapit_h1dr"]
names = dict((c_, n_) for n_, c_ in er.SETUPS); Bk = Book(seed=20261026); R = {"dr_days_prod": len(OLD), "dr_days_causal": len(NEW), "setups": {}}
for tag, S in (("production", OLD), ("causal", NEW)):
    er._load_h1_dr = (lambda s: (lambda *a, **k: s))(S)
    F = er._prep(raw.copy())
    for col in SETS:
        m = F[col].fillna(False).astype(bool).to_numpy()
        i = Bk.index_of(F.ticker.to_numpy()[m], F.date.astype(str).str[:10].to_numpy()[m]); i = i[~np.isnan(i)].astype(np.int64); i = i[Bk.ok[i]]
        a = Bk.adj(i); d = Bk.D[i]; rec = R["setups"].setdefault(names[col], {})
        for wn, w in (("MINE", MINE), ("VERIFY", VERIFY)):
            mw = window(d, w); rec[f"{tag}_{wn}"] = ci_mean(Bk.rng, a[mw], d[mw]) + [int(mw.sum())]
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k, v in R["setups"].items(): print(k, v)
