"""COIL_UP_V1 — FORWARD read (sealed with the spec). usage: fwd_read.py <seal16> interim|final   (RA_DRY=1 → noise outcomes, any dates)
Before reading: rebuild the Book21 stitched frame (delist_v1/stitch.py → bars_hist_2026_stitched.parquet) so it reaches the gate date,
then re-run the FROZEN features.py (sha checked) so data/events.parquet covers the new days. Gates: interim read ≥ 2027-12-20, events
2026-12-17..2027-09-15, frame ≥ 2027-12-17; final read ≥ 2028-12-18, events 2026-12-17..2028-09-15, frame ≥ 2028-12-15.
Universe = liquid-500 point-in-time: each day the top 500 Book21-eligible bars by close × avg_vol_20d (Book21.B.avg_vol_20d).
Window: events with d ≥ 2026-12-17 and their full 60-bar horizon inside the data (Book21 ok).
  interim: read on/after 2027-12-20 — descriptive only, no verdict.
  final  : read on/after 2028-12-18 — FWD_CONFIRMED if mean M(arm) ≥ +0.19 AND day-bootstrap bound (α 0.05 one-sided) > 0
           AND ≥ 60 arm events; else FWD_NOT_CONFIRMED. H2 (arm − ctl, month × ATR half cell) reported beside, no verdict."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
MODE = sys.argv[2]; assert MODE in ("interim", "final")
SPEC = json.load(open(f"{H}/spec.json"))
for f_ in ("coil_up_v1/features.py", "coil_up_v1/fwd_read.py"):
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == SPEC["inputs_sha256"][f_], f"frozen file changed: {f_}"
GATE = {"interim": ("2027-12-20", "2027-09-15", "2027-12-17"), "final": ("2028-12-18", "2028-09-15", "2028-12-15")}[MODE]   # read on/after, last event day, frame must reach
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
import datetime
DRY = os.environ.get("RA_DRY") == "1"
if not DRY: assert str(datetime.date.today()) >= GATE[0], f"{MODE} read not before {GATE[0]}"
FWD0 = "2026-12-17" if not DRY else os.environ.get("FWD0", "2026-01-02")
bk = Book21(first="2004-01-02", last="2030-12-31"); M2 = bk.market_excess(); Dd = bk.D.astype(str)
if not DRY: assert str(pd.Series(Dd).max()) >= GATE[2], "stitched frame too old — rebuild delist_v1/stitch.py before the read"
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
el = np.flatnonzero(bk.liq & np.isfinite(dv))
rk = pd.Series(dv[el]).groupby(Dd[el]).rank(ascending=False, method="first").to_numpy()
L500 = np.zeros(bk.n, bool); L500[el[rk <= 500]] = True
E = pd.read_parquet(f"{H}/data/events.parquet"); row = E.row.to_numpy(np.int64)
assert (Dd[row] == E.d.to_numpy()).all(), "events not aligned with the frame — re-run features.py"
m = (E.d.to_numpy() >= FWD0) & ((E.d.to_numpy() <= GATE[1]) | DRY) & L500[row] & bk.ok[row] & np.isfinite(M2[row])
M = M2[row].copy()
if DRY: M = np.random.default_rng(5).normal(0.3, 12.0, len(M))
arm = E.arm.to_numpy() & m; ctl = E.ctl.to_numpy() & m
out = {"seal": SEAL, "mode": MODE, "dry": DRY, "fwd_from": FWD0, "data_max": str(pd.Series(Dd).max()), "n_arm": int(arm.sum()), "n_ctl": int(ctl.sum())}
if arm.any():
    x = M[arm]; d = E.d.to_numpy()[arm]; days, di = np.unique(d, return_inverse=True)
    S = np.bincount(di, x); N = np.bincount(di).astype(float); rng = np.random.default_rng(20261124); K = rng.integers(0, len(days), (5000, len(days)))
    out.update(H1_mean=round(float(x.mean()), 4), H1_median=round(float(np.median(x)), 4), days=int(len(days)), tickers=int(E.sym.to_numpy()[arm].size and len(np.unique(E.sym.to_numpy()[arm]))),
               day_bound_05=round(float(np.percentile(S[K].sum(1) / N[K].sum(1), 5)), 4))
    ah = (np.searchsorted(bk.qs, bk.atrp[row]) >= 3).astype(int); cell = pd.factorize(pd.Series(E.d.str[:7]) + "_" + pd.Series(ah).astype(str))[0]
    s_ = np.bincount(cell[ctl], M[ctl], cell.max() + 1); k_ = np.bincount(cell[ctl], minlength=cell.max() + 1)
    mu = np.where(k_ >= 2, s_ / np.maximum(k_, 1), np.nan)[cell]; x2 = (M - mu)[arm]
    out["H2_mean_descriptive"] = round(float(np.nanmean(x2)), 4) if np.isfinite(x2).any() else None
    if MODE == "final":
        out["verdict"] = "FWD_CONFIRMED" if (out["H1_mean"] >= 0.19 and out["day_bound_05"] > 0 and out["n_arm"] >= 60) else "FWD_NOT_CONFIRMED"
json.dump(out, open(f"{H}/FWD_{MODE.upper()}{'_DRY' if DRY else ''}.json", "w"), indent=1); print(json.dumps(out, indent=1))
