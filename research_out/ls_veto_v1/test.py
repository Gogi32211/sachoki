"""LS_VETO_V1 — the sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/ls_veto_v1/test.py <seal16>            # H1 / H2 on MINE + VERIFY
    nice -n 15 backend/.venv/bin/python research_out/ls_veto_v1/test.py <seal16> --forward  # H1F / H2F, not before 2027-04-01"""
import datetime
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
FWD = "--forward" in sys.argv
assert not FWD or datetime.date.today().isoformat() >= "2027-04-01", "forward read refused before 2027-04-01"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]


@njit(cache=False)
def hit2(o, h, l, idx, ends_of):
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


bk = Book21(first="2021-10-01", last="2026-10-28" if not FWD else datetime.date.today().isoformat())
L = pd.read_parquet(f"{ROOT}/data/layer_score_hist.parquet", columns=["ticker", "date", "ls_pct", "ls_base", "lsg_pct", "ins"])
L["base_pct"] = (L.groupby("date").ls_base.rank(pct=True) * 100).round(0).astype(int)
r = bk.rows_of("sym", L.ticker.to_numpy(), L.date.to_numpy())
log("LS rows", len(L), "joined", round(float((r >= 0).mean()), 4))
L = L[r >= 0]; r = r[r >= 0]
LS = np.full(bk.n, -1, np.int16); LS[r] = L.ls_pct.to_numpy()
BD = np.full(bk.n, -1, np.int16); BD[r] = np.minimum(9, L.base_pct.to_numpy() // 10)
LG = np.full(bk.n, -1, np.int16); LG[r] = L.lsg_pct.to_numpy()
INS = np.zeros(bk.n, bool); INS[r] = L.ins.to_numpy()
scored = LS >= 0
okA = scored & bk.ok & np.isfinite(bk.A2)
U = okA & (bk.atrp <= 0.10)
ended = (np.arange(bk.n) + 61) >= bk.ends_of
SER = bk.B.series.to_numpy()
IDX = np.arange(bk.n)


def excess(arm, univ, by_base=False):
    base = univ & ~arm; key = (bk.D if not by_base else pd.Series(bk.D).str.cat(BD.astype(str), sep="|").to_numpy())
    s = pd.Series(bk.A2[base]).groupby(key[base]).mean()
    i = np.flatnonzero(univ & arm); bm = s.reindex(key[i]).to_numpy(); k = np.isfinite(bm)
    return i[k], bk.A2[i[k]] - bm[k]


def hitprof(i, univ):
    el = np.flatnonzero(univ); hv = hit2(bk.o, bk.h, bk.l, el.astype(np.int64), bk.ends_of)
    cell = pd.MultiIndex.from_arrays([bk.D[el], bk.band[el], bk.aq(el)])
    pos = pd.Series(np.arange(len(el)), index=el).reindex(i).to_numpy(); out = {}
    for nm, v in (("UP", hv == 1), ("DOWN", hv == -1), ("FLAT", hv == 0)):
        v = v.astype(float); cm = pd.Series(v).groupby(cell).transform("mean").to_numpy()
        out[nm] = round(float(((v - cm) * 100)[pos].mean()), 2)
    return out


def stats(i, x, wm=None):
    d = bk.D[i]; mo = d.astype("U7"); ms = pd.Series(x).groupby(mo).sum(); mm = pd.Series(x).groupby(mo).mean()
    neg = (-ms).clip(lower=0)
    rec = {"n": int(len(x)), "days": int(len(np.unique(d))), "tickers": int(len(np.unique(SER[i]))), "mean": round(float(x.mean()), 3),
           "median": round(float(np.median(x)), 3), "block_bound": round(block_bound(x, d, ALPHA, -1), 3), "day_bound": round(day_bound(x, d, ALPHA, -1), 3),
           "months_neg": f"{int((mm < 0).sum())}/{len(mm)}", "max_month_share": round(float(neg.max() / max(neg.sum(), 1e-9)), 3),
           "by_month": mm.round(2).to_dict()}
    if wm is not None:
        rec["MINE"] = round(float(x[wm].mean()), 3); rec["VERIFY"] = round(float(x[~wm].mean()), 3)
        rec["n_MINE"] = int(wm.sum()); rec["n_VERIFY"] = int((~wm).sum())
    return rec


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
arm = LS <= 10
if not FWD:
    W = {w: bk.in_window(IDX, *WIN[w]) for w in ("MINE", "VERIFY")}
    Uw = U & ~INS & (W["MINE"] | W["VERIFY"])
    for hn, bb in (("H1", False), ("H2", True)):
        i, x = excess(arm & scored, Uw, bb); wm = W["MINE"][i]
        s = stats(i, x, wm); stop = s["MINE"] > -0.25
        nneg, nm = map(int, s["months_neg"].split("/"))
        if (not stop and s["mean"] <= -0.5 and s["block_bound"] < 0 and s["MINE"] < 0 and s["VERIFY"] < 0 and nneg >= 2 / 3 * nm
                and s["max_month_share"] <= 0.15 and s["days"] >= 200 and s["tickers"] >= 100):
            v = "FORWARD_CANDIDATE"
        elif not stop and s["mean"] <= -0.3 and s["day_bound"] < 0:
            v = "WEAK"
        else:
            v = "STOP" if stop else "NULL"
        s.update({"first_test_MINE": s["MINE"], "STOP": bool(stop), "verdict": v, "hit_profile": hitprof(i, Uw),
                  "atr_pct_median": round(float(np.median(bk.atrp[i]) * 100), 2), "ended_share": round(float(ended[i].mean()), 3),
                  "bands": {bn: [int((bk.band[i] == b).sum()), round(float(x[bk.band[i] == b].mean()), 3) if (bk.band[i] == b).any() else None]
                            for b, bn in enumerate(("$5-21", "$21-89", "$89+"))}})
        i2, x2 = excess(arm & scored, okA & ~INS & (W["MINE"] | W["VERIFY"]), bb)
        s["no_ATR_cut"] = {"n": int(len(x2)), "mean": round(float(x2.mean()), 3)}
        res["tests"][hn] = s
        log(hn, json.dumps({k: s[k] for k in ("n", "MINE", "VERIFY", "mean", "median", "block_bound", "day_bound", "months_neg", "max_month_share", "verdict")}))
    # descriptive
    lad = {}
    for dec in range(10):
        m = scored & (np.minimum(9, LS // 10) == dec) & Uw
        lad[f"D{dec}"] = round(float(bk.A2[m].mean() - bk.A2[Uw].mean()), 3)
    res["descriptive"]["ls_decile_ladder (A2 - universe mean)"] = lad
    for nm, a, bb in (("baseline decile 0 alone", BD == 0, False), ("LSG <= 10", (LG >= 0) & (LG <= 10), False),
                      ("LSG <= 10 vs same baseline decile", (LG >= 0) & (LG <= 10), True), ("LS <= 10 AND baseline decile 0", arm & (BD == 0), False),
                      ("LS <= 10 AND baseline decile >= 3", arm & (BD >= 3), False)):
        i, x = excess(a & scored, Uw, bb); wm = W["MINE"][i]
        s = stats(i, x, wm); s.pop("by_month"); res["descriptive"][nm] = s; log(nm, s)
    INSw = U & INS & bk.in_window(IDX, "2021-10-01", "2023-12-31")
    for hn, bb in (("in-sample H1", False), ("in-sample H2", True)):
        i, x = excess(arm & scored, INSw, bb); s = stats(i, x); s.pop("by_month"); res["descriptive"][hn] = s; log(hn, s)
    json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
else:
    Uf = U & ~INS & bk.in_window(IDX, *WIN["FORWARD"])
    for hn, bb in (("H1F", False), ("H2F", True)):
        i, x = excess(arm & scored, Uf, bb); s = stats(i, x)
        s["verdict"] = "PASS" if (s["mean"] <= -0.5 and s["day_bound"] < 0) else "FAIL"; res["tests"][hn] = s; log(hn, s)
    json.dump(res, open(f"{H}/RESULT_FORWARD.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
