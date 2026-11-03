"""VOL7_SPIKE_VETO_V1 — the sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/vol7_spike_veto_v1/test.py <seal16>"""
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["window"]; ALPHA = SPEC["tests"]["alpha"]


@njit(cache=False)
def hit15(o, h, l, idx, ends_of):                      # identical to PHYS_SEQ15_V1
    out = np.zeros(len(idx), np.int8)
    for k in range(len(idx)):
        i = idx[k]; end = min(i + 61, ends_of[i])
        if i + 1 >= end:
            continue
        e = o[i + 1]; dn = 0.85 * e; up = 1.15 * e
        for q in range(i + 1, end):
            if (q > i + 1 and o[q] <= dn) or l[q] <= dn:
                break
            if (q > i + 1 and o[q] >= up) or h[q] >= up:
                out[k] = 1; break
    return out


def frame(first, last, vol_rows):
    bk = Book21(first=first, last=last)
    mr = np.full(bk.n, -1, np.int16); sg = np.full(bk.n, -1, np.int16)
    r_, mrv, sgv = vol_rows(bk)
    mr[r_] = mrv; sg[r_] = sgv
    U = bk.ok & np.isfinite(bk.A2) & (bk.atrp <= 0.10) & (mr >= 0) & (sg >= 0)
    el = np.flatnonzero(U)
    HIT = np.full(bk.n, np.nan); HIT[el] = hit15(bk.o, bk.h, bk.l, el.astype(np.int64), bk.ends_of)
    cm = pd.Series(HIT[el]).groupby(pd.MultiIndex.from_arrays([bk.D[el], bk.band[el], bk.aq(el)])).transform("mean").to_numpy()
    LIFT = np.full(bk.n, np.nan); LIFT[el] = (HIT[el] - cm) * 100
    return bk, mr, sg, U, LIFT


def prod_rows(bk):
    V = pd.read_parquet(f"{ROOT}/data/vol7_signals.parquet", columns=["ticker", "date", "mr", "sg"])
    r = bk.rows_of("sym", V.ticker.to_numpy(), V.date.to_numpy()); k = r >= 0
    return r[k], V.mr.to_numpy()[k], V.sg.to_numpy()[k]


def hist_rows(bk):
    V = pd.read_parquet(f"{RO}/phys_vol7_ladders_v1/features.parquet", columns=["ticker", "d", "mr", "sg"])
    r = bk.rows_of("series", V.ticker.to_numpy(), V.d.to_numpy()); k = r >= 0
    return r[k], V.mr.to_numpy()[k], V.sg.to_numpy()[k]


def desc(bk, m, LIFT, ended):
    ix = np.flatnonzero(m)
    if len(ix) == 0:
        return {"n": 0}
    a, x = bk.A2[ix], LIFT[ix]; green = bk.c[ix] > bk.o[ix]
    return {"n": int(len(ix)), "days": int(len(np.unique(bk.D[ix]))), "tickers": int(len(np.unique(bk.tk[ix]))),
            "lift_mean": round(float(x.mean()), 2), "A2_mean": round(float(a.mean()), 3), "A2_median": round(float(np.median(a)), 3),
            "ended_share": round(float(ended[ix].mean()), 3),
            "green_spike": {"n": int(green.sum()), "lift": round(float(x[green].mean()), 2) if green.any() else None, "A2": round(float(a[green].mean()), 3) if green.any() else None},
            "red_spike": {"n": int((~green).sum()), "lift": round(float(x[~green].mean()), 2) if (~green).any() else None, "A2": round(float(a[~green].mean()), 3) if (~green).any() else None},
            "bands": {b_: {"lift": round(float(x[bk.band[ix] == i].mean()), 2), "A2": round(float(a[bk.band[ix] == i].mean()), 3)}
                      for i, b_ in enumerate(("$8-21", "$21-89", "$89+")) if (bk.band[ix] == i).any()}}


bk, mr, sg, U, LIFT = frame("2022-01-03", "2026-10-28", prod_rows)
W = {}
for w, (lo, hi) in (("CONFIRM", WIN["CONFIRM"]), ("A", WIN["halves"]["A"]), ("B", WIN["halves"]["B"])):
    W[w] = np.zeros(bk.n, bool); el = np.flatnonzero(U); W[w][el] = bk.in_window(el, lo, hi)
ended = np.zeros(bk.n, bool); ix = np.flatnonzero(U); ended[ix] = (ix + 61) >= bk.ends_of[ix]
log("universe", int(W["CONFIRM"].sum()), "base HIT", round(float(np.nanmean(LIFT[W['CONFIRM']] * 0 + 1)), 0))
res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
ARMS = {"H1": mr == 6, "H2": (mr - sg) >= 2}
for name, arm in ARMS.items():
    m = W["CONFIRM"] & arm; ix = np.flatnonzero(m); d = bk.D[ix]; x = LIFT[ix]; a = bk.A2[ix]
    hA = float(np.mean(LIFT[W["A"] & arm])); hB = float(np.mean(LIFT[W["B"] & arm]))
    aA = float(np.mean(bk.A2[W["A"] & arm])); aB = float(np.mean(bk.A2[W["B"] & arm]))
    yrs = pd.Series(a).groupby(pd.Series(d).str[:4].values).mean()
    rec = {"n": int(len(ix)), "days": int(len(np.unique(d))), "tickers": int(len(np.unique(bk.tk[ix]))),
           "HIT_lift": round(float(x.mean()), 2), "HIT_median_lift": round(float(np.median(x)), 2), "HIT_block_bound": round(block_bound(x, d, ALPHA, -1), 2),
           "HIT_halves": [round(hA, 2), round(hB, 2)],
           "A2": round(float(a.mean()), 3), "A2_median": round(float(np.median(a)), 3), "A2_block_bound": round(block_bound(a, d, ALPHA, -1), 3),
           "A2_day_bound": round(day_bound(a, d, ALPHA, -1), 3), "A2_halves": [round(aA, 3), round(aB, 3)],
           "A2_by_year": yrs.round(3).to_dict(), "A2_years_neg": int((yrs < 0).sum())}
    stop = not (hA <= -1.0)
    hit_ok = rec["HIT_lift"] <= -2 and rec["HIT_block_bound"] < 0 and hA < 0 and hB < 0
    money_ok = rec["A2"] <= -0.5 and rec["A2_block_bound"] < 0 and aA < 0 and aB < 0 and rec["A2_years_neg"] >= 3
    size_ok = rec["days"] >= 200 and rec["tickers"] >= 100
    rec["STOP"] = bool(stop)
    rec["verdict"] = ("STOP" if stop else "VETO_SUPPORTED" if (hit_ok and money_ok and size_ok) else "HIT_ONLY" if (hit_ok and size_ok)
                      else "WEAK" if (rec["A2"] <= -0.3 and rec["A2_day_bound"] < 0) else "NULL")
    res["tests"][name] = rec
    log(name, json.dumps(rec, ensure_ascii=False))
    res["descriptive"][name] = desc(bk, m, LIFT, ended)
res["descriptive"]["M5"] = desc(bk, W["CONFIRM"] & (mr == 5), LIFT, ended)
res["descriptive"]["M1_M2"] = desc(bk, W["CONFIRM"] & ((mr == 1) | (mr == 2)), LIFT, ended)
log("descriptive", json.dumps({k: {kk: v.get(kk) for kk in ("n", "lift_mean", "A2_mean", "A2_median", "green_spike", "red_spike")} for k, v in res["descriptive"].items()}, ensure_ascii=False))
del bk
# context: 2004-21 (seen) from the 20-year store
bk, mr, sg, U, LIFT = frame("2004-01-02", "2021-09-30", hist_rows)
ended = np.zeros(bk.n, bool); ix = np.flatnonzero(U); ended[ix] = (ix + 61) >= bk.ends_of[ix]
res["descriptive"]["hist_2004_21_seen"] = {n_: desc(bk, U & arm, LIFT, ended) for n_, arm in (("H1", mr == 6), ("H2", (mr - sg) >= 2), ("M5", mr == 5))}
log("hist", json.dumps({k: {kk: v.get(kk) for kk in ("n", "lift_mean", "A2_mean", "A2_median")} for k, v in res["descriptive"]["hist_2004_21_seen"].items()}))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
