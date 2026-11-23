"""EARN_E1_DEEP_V1 — features WITHOUT outcomes (never reads R2 / A2 / M2). Book21 stitched frame 2004-01-02..2026-10-28.
Event table: every HIGH-timing earnings event (earn_stage0_v1/earn_timing.parquet) mapped to its frame row r = reaction session
by (raw symbol as of the event, date). Variables, all known at the close of r:
  ar    = (c_r / c_{r-1} − 1 − SPY same two sessions) / ATR%_{r-1}           (E1 if ar ≥ 2.95, the cut frozen in EARN_E123_V1)
  sess  = AMC / BMO / OTHER (accept-time rule, or the call-time / text cue)
  dvr   = percentile rank of close × avg_vol_20d among all eligible bars of day r (0 = least liquid, 1 = most)
  prev_ar = ar of the same series' previous earnings event (any timing class with a mappable reaction row) if its release
            date is ≤ 150 calendar days before this one, else NaN
Also writes the shock-control rows (non-earnings bars with ar ≥ 2.95, ≥ 20 sessions from any mapped event row of that chain)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
AR_CUT = 2.95
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; tk = bk.tk; D = bk.D; c = bk.c
sym = bk.B["sym"].to_numpy(); av = bk.B["avg_vol_20d"].to_numpy(float)
same_prev = np.r_[False, tk[1:] == tk[:-1]]
spc = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").set_index("d").close          # SPY 2003-09..2026-10-28
Dprev = np.r_[np.array([""], dtype=object), D[:-1]]
spy_r = spc.reindex(D).to_numpy() / spc.reindex(Dprev).to_numpy() - 1
cp = np.r_[np.nan, c[:-1]]; atr_prev = np.r_[np.nan, bk.atrp[:-1]]
AR = np.where(same_prev, (c / cp - 1 - spy_r) / atr_prev, np.nan)
dv = c * av; DVR = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(pct=True).to_numpy()
log("frame", n, "eligible", int(bk.ok.sum()), "AR finite", int(np.isfinite(AR).sum()))

E = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet")
E["R"] = np.where(E.timing_class == "HIGH", E.reaction_session, np.where(E.timing_class == "MEDIUM", E.reaction_window_end, None))
E["r"] = -1
k = E.R.notna().to_numpy()
E.loc[k, "r"] = bk.rows_of("sym", E.ticker_asof_event[k].to_numpy(), E.R[k].astype(str).to_numpy())
E["rel_dt"] = pd.to_datetime(E.rel_date, errors="coerce")
E = E.sort_values(["series", "rel_dt"]).reset_index(drop=True)
E["ar"] = np.where(E.r >= 0, AR[np.maximum(E.r, 0)], np.nan)
prev_ok = (E.series == E.series.shift(1)) & ((E.rel_dt - E.rel_dt.shift(1)).dt.days.between(1, 150))
E["prev_ar"] = np.where(prev_ok, E.ar.shift(1), np.nan)
tr = E.timing_rule.fillna("")
E["sess"] = np.where(tr.str.startswith("cue"), E.time_cue.fillna("OTHER"),
                     np.where(tr.str.contains("AMC"), "AMC", np.where(tr.str.contains("BMO"), "BMO", "OTHER")))
mp = E[E.timing_class == "HIGH"].groupby(E.R.str[:4]).r.apply(lambda s: round(float((s >= 0).mean()), 3))
log("HIGH mapped share by year", mp.to_dict())
X = E[(E.timing_class == "HIGH") & (E.r >= 0)].copy(); X["r"] = X.r.astype(np.int64)
X = X[np.isfinite(X.ar) & bk.ok[X.r]].drop_duplicates("r")
X["dvr"] = DVR[X.r]; X["d"] = D[X.r]; X["tk"] = tk[X.r]; X["band"] = np.asarray(bk.band)[X.r]
X = X[["r", "d", "tk", "series", "ticker_asof_event", "ar", "prev_ar", "sess", "dvr", "band"]]
X.to_parquet(f"{H}/data/events.parquet", index=False)
e1 = X[X.ar >= AR_CUT]
log("HIGH eligible events", len(X), "E1", len(e1), "E1 by year", e1.d.str[:4].value_counts().sort_index().to_dict())
log("E1 sess", e1.sess.value_counts().to_dict(), "prev_ar known", int(e1.prev_ar.notna().sum()), "repeat", int((e1.prev_ar >= AR_CUT).sum()))
# shock control: ar ≥ cut, ≥ 20 sessions from any mapped event row (any class) of the same chain; chain must carry events
tkc = pd.factorize(tk)[0]
er = np.sort(E.r[E.r >= 0].astype(np.int64).unique()); near = np.zeros(n, bool)
for off in range(-20, 21):
    q = er + off; ok_ = (q >= 0) & (q < n); q, src = q[ok_], er[ok_]; near[q[tkc[q] == tkc[src]]] = True
has_ev = np.zeros(tkc.max() + 1, bool); has_ev[tkc[er]] = True; has_ev = has_ev[tkc]
sh = np.flatnonzero(bk.ok & (AR >= AR_CUT) & ~near & has_ev)
pd.DataFrame({"r": sh, "d": D[sh], "tk": tk[sh], "ar": AR[sh]}).to_parquet(f"{H}/data/shocks.parquet", index=False)
dup = X.duplicated(["tk", "d"]).sum()
log("shocks", len(sh), "dup (tk,d) in events", int(dup), "done")
