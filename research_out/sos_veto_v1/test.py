"""SOS_VETO_V1 — the sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/sos_veto_v1/test.py <seal16>"""
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v2, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]
F0 = pd.read_parquet(f"{H}/data/sos.parquet")


@njit(cache=False)
def hit2(o, h, l, idx, ends_of):
    """+1 = +15 % before -15 % within 60 bars (entry next open, stop first), -1 = -15 % first, 0 = neither."""
    out = np.zeros(len(idx), np.int8)
    for k in range(len(idx)):
        i = idx[k]; end = min(i + 61, ends_of[i])
        if i + 1 >= end:
            continue
        e = o[i + 1]; dn = 0.85 * e; up = 1.15 * e
        for q in range(i + 1, end):
            if (q > i + 1 and o[q] <= dn) or l[q] <= dn:
                out[k] = -1; break
            if (q > i + 1 and o[q] >= up) or h[q] >= up:
                out[k] = 1; break
    return out


def frame(first, last, src, by):
    bk = Book21(first=first, last=last)
    F = F0[(F0.src == src) & (F0.bi >= 200)]
    r = bk.rows_of(by, F.ticker.to_numpy(), F.d.to_numpy()); F = F[r >= 0]; r = r[r >= 0]
    cols = {}
    for c in ("sos_ph", "sos_wy", "ad", "dn", "vx"):
        a = np.zeros(bk.n, bool); a[r] = F[c].to_numpy(); cols[c] = a
    has = np.zeros(bk.n, bool); has[r] = True
    okA = bk.ok & np.isfinite(bk.A2) & has
    U = okA & (bk.atrp <= 0.10)
    ended = (np.arange(bk.n) + 61) >= bk.ends_of
    log(src, "joined", round(len(r) / max(1, ((F0.src == src) & (F0.bi >= 200)).sum()), 4), "U", int(U.sum()), "U no ATR cut", int(okA.sum()))
    return bk, cols, U, okA, ended


def excess(bk, arm, U):
    """x = A2 - mean A2 of U without the arm on the same date."""
    base = U & ~arm; Dd = bk.D
    s = pd.Series(bk.A2[base]).groupby(Dd[base]).mean()
    i = np.flatnonzero(U & arm); bm = s.reindex(Dd[i]).to_numpy()
    k = np.isfinite(bm)
    return i[k], bk.A2[i[k]] - bm[k]


def hitprof(bk, i, U):
    el = np.flatnonzero(U); hv = hit2(bk.o, bk.h, bk.l, el.astype(np.int64), bk.ends_of)
    cell = pd.MultiIndex.from_arrays([bk.D[el], bk.band[el], bk.aq(el)])
    out = {}
    pos = pd.Series(np.arange(len(el)), index=el).reindex(i).to_numpy()
    for nm, v in (("UP", hv == 1), ("DOWN", hv == -1), ("FLAT", hv == 0)):
        v = v.astype(float); cm = pd.Series(v).groupby(cell).transform("mean").to_numpy()
        out[nm] = round(float(((v - cm) * 100)[pos].mean()), 2)
    out["UP_raw"] = round(float((hv[pos] == 1).mean() * 100), 1); out["DOWN_raw"] = round(float((hv[pos] == -1).mean() * 100), 1)
    return out


def desc(bk, i, x, ended):
    tk = bk.B.series.to_numpy()[i] if "series" in bk.B else bk.tk[i]
    bands = {bn: [int((bk.band[i] == b).sum()), round(float(x[bk.band[i] == b].mean()), 3) if (bk.band[i] == b).any() else None]
             for b, bn in enumerate(("$5-21", "$21-89", "$89+"))}
    ne = ~ended[i]
    return {"n": int(len(x)), "days": int(len(np.unique(bk.D[i]))), "tickers": int(len(np.unique(tk))), "mean": round(float(x.mean()), 3),
            "median": round(float(np.median(x)), 3), "atr_pct_median": round(float(np.median(bk.atrp[i]) * 100), 2),
            "ended_share": round(float(ended[i].mean()), 3), "mean_not_ended": round(float(x[ne].mean()), 3) if ne.any() else None,
            "bands": bands, "by_year": pd.Series(x).groupby(bk.D[i].astype("U4")).mean().round(2).to_dict()}


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
bk, C, U, okA, ended = frame("2004-01-02", "2021-09-30", "H", "series")
W = {w: bk.in_window(np.arange(bk.n), *WIN[w]) for w in ("MINE", "VERIFY")}
Uw = U & (W["MINE"] | W["VERIFY"])
for hn, col in (("H1", "sos_ph"), ("H2", "sos_wy")):
    i, x = excess(bk, C[col], Uw)
    wm = W["MINE"][i]; mine = float(x[wm].mean()); ver = float(x[~wm].mean())
    stop = mine > -0.25
    tk = bk.B.series.to_numpy()[i]
    v = verdict_v2(x, bk.D[i], tk, ALPHA, mine_sign=mine, side=-1)
    if not stop and v.get("verdict") == "SUPPORTED" and ver < 0:
        verdict = "SUPPORTED"
    elif not stop and v["mean"] <= -0.3 and v["day_bound"] < 0:
        verdict = "WEAK"
    else:
        verdict = "STOP" if stop else "NULL"
    res["tests"][hn] = {"arm": col, "first_test_MINE": round(mine, 3), "STOP": bool(stop), "MINE": round(mine, 3), "VERIFY": round(ver, 3),
                        "n_MINE": int(wm.sum()), "n_VERIFY": int((~wm).sum()), **v, "verdict_final": verdict,
                        "hit_profile": hitprof(bk, i, Uw), "desc": desc(bk, i, x, ended)}
    i2, x2 = excess(bk, C[col], okA & (W["MINE"] | W["VERIFY"]))
    res["tests"][hn]["no_ATR_cut"] = {"n": int(len(x2)), "mean": round(float(x2.mean()), 3), "median": round(float(np.median(x2)), 3)}
    log(hn, json.dumps({k: res["tests"][hn][k] for k in ("MINE", "VERIFY", "mean", "block_bound", "day_bound", "years_sign", "verdict_final")}))
parts = {"C1 ad&dn&~vx": C["ad"] & C["dn"] & ~C["vx"], "C2 dn&vx&~ad": C["dn"] & C["vx"] & ~C["ad"], "C3 ad&dn&vx": C["ad"] & C["dn"] & C["vx"],
         "C3 minus SOS★": C["ad"] & C["dn"] & C["vx"] & ~C["sos_ph"], "dn (EMA50<EMA200) any": C["dn"]}
for nm, m in parts.items():
    i, x = excess(bk, m, Uw); wm = W["MINE"][i]
    res["descriptive"][nm] = {"n": int(len(x)), "mean": round(float(x.mean()), 3), "MINE": round(float(x[wm].mean()), 3), "VERIFY": round(float(x[~wm].mean()), 3),
                              "day_bound_lo": round(day_bound(x, bk.D[i], ALPHA, -1), 3)}
    log(nm, res["descriptive"][nm])
# Edge fire-days with vs without SOS★ / wyc SOS on the same bar
E = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet", columns=["ticker", "d"]).drop_duplicates()
re = bk.rows_of("series", E.ticker.to_numpy(), E.d.to_numpy()); fire = np.zeros(bk.n, bool); fire[re[re >= 0]] = True
for col in ("sos_ph", "sos_wy"):
    i, x = excess(bk, C[col], Uw & fire)
    res["descriptive"][f"Edge fire-day with {col} vs Edge without, same date"] = {"n": int(len(x)), "days": int(len(np.unique(bk.D[i]))), "mean": round(float(x.mean()), 3) if len(x) else None,
                                                                                 "median": round(float(np.median(x)), 3) if len(x) else None,
                                                                                 "day_bound_lo": round(day_bound(x, bk.D[i], ALPHA, -1), 3) if len(x) > 30 else None}
log("edge", {k: v for k, v in res["descriptive"].items() if k.startswith("Edge")})
del bk
# HOLDOUT (descriptive, the window the idea came from)
bk, C, U, okA, ended = frame("2021-07-01", "2026-10-28", "P", "sym")
Wh = U & bk.in_window(np.arange(bk.n), *WIN["HOLDOUT"])
for col in ("sos_ph", "sos_wy"):
    i, x = excess(bk, C[col], Wh)
    res["descriptive"][f"HOLDOUT {col}"] = {"n": int(len(x)), "days": int(len(np.unique(bk.D[i]))), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3),
                                            "by_year": pd.Series(x).groupby(bk.D[i].astype("U4")).mean().round(2).to_dict(), "hit_profile": hitprof(bk, i, Wh)}
    log("HOLDOUT", col, res["descriptive"][f"HOLDOUT {col}"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
