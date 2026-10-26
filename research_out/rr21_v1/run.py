"""RR21_V1 — fixed 2:1 reward:risk exit, Protocol v2 (spec.json).
usage: backend/.venv/bin/python research_out/rr21_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC, AG = 0.05 / 10, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 10), 0.05 / (FZ["GLOBAL_LEDGER_K"] + 10); NB, MB = 5000, 20
# PB_EXHAUST_RECLAIM_V1's own feature + episode code (definitions only)
src = open(f"{RO}/pb_exhaust_v1/run.py").read(); g = {"__name__": "pbx", "np": np, "njit": njit, "pd": pd}
a, b = src.index("@njit(cache=False)\ndef features"), src.index("def block_W")
exec(compile(src[a:b], f"{RO}/pb_exhaust_v1/run.py", "exec"), g); features, dedup = g["features"], g["dedup"]


@njit(cache=False)
def rr(o, h, l, c, atrp, idx, ends_of, k):
    out = np.full(len(idx), np.nan); kind = np.zeros(len(idx), np.int8)       # 1 target, -1 stop, 0 time
    for j in range(len(idx)):
        t = idx[j]; jend = ends_of[t]
        if t + 1 >= jend: continue
        e0 = o[t + 1]; R = k * atrp[t]
        if not (e0 > 0) or not (R == R) or R <= 0: continue
        st = e0 * (1 - R); tg = e0 * (1 + 2 * R); end = min(t + 21, jend); x = np.nan; kd = 0
        for q in range(t + 1, end):
            if q > t + 1 and o[q] <= st: x = o[q]; kd = -1; break
            if q > t + 1 and o[q] >= tg: x = o[q]; kd = 1; break
            if l[q] <= st: x = st; kd = -1; break
            if h[q] >= tg: x = tg; kd = 1; break
        if x != x: x = c[end - 1]
        out[j] = (x / e0 - 1 - 0.0030) / R; kind[j] = kd
    return out, kind


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for bb in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); L = rng.geometric(1 / MB); kk = min(L, nd - i); np.add.at(out[bb], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


Bk = Book2(seed=20261127, first="2004-01-02", last="2020-12-31"); el = np.flatnonzero(Bk.ok).astype(np.int64)
cellkey = pd.MultiIndex.from_arrays([Bk.D[el], Bk.band[el], Bk.aq(el)])
RRv, KIND, EXC = {}, {}, {}
for k in (1, 2):
    r, kd = rr(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, el, Bk.ends_of, float(k))
    full = np.full(Bk.n, np.nan); full[el] = r; RRv[k] = full; kk = np.zeros(Bk.n, np.int8); kk[el] = kd; KIND[k] = kk
    cm = pd.Series(r).groupby(cellkey).transform("mean").to_numpy(); ex = np.full(Bk.n, np.nan); ex[el] = r - cm; EXC[k] = ex
# Book exit in R (descriptive) — trail_v2 return already in Book2.R2 (pp); its excess in R
BX = {k: (Bk.A2 / (100 * k * Bk.atrp)) for k in (1, 2)}
log("RR computed")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d"])
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64); GF = GF[Bk.ok[GF.i.to_numpy()]]
st = np.r_[0, np.flatnonzero(Bk.tk[1:] != Bk.tk[:-1]) + 1].astype(np.int64); en = np.r_[st[1:], Bk.n].astype(np.int64)
FX = features(Bk.o, Bk.h, Bk.l, Bk.c, Bk.B.volume.to_numpy(float), st, en); h1 = np.flatnonzero(dedup(FX[:, 2] & Bk.ok, Bk.tk))
SIG = {"COIL": GF[GF.setup == "🧊Coil-Floor"].i, "DR": GF[GF.setup.str.contains("🕐DR", regex=False)].i,
       "RS": GF[GF.setup.str.contains("🏆RS", regex=False)].i, "PBX_H1": pd.Series(h1), "ALL": GF.i}
inM = (Bk.D >= W["MINE"][0]) & (Bk.horizon_end <= W["MINE"][1]); inV = (Bk.D >= W["VERIFY"][0]) & (Bk.horizon_end <= W["VERIFY"][1])
y = Bk.D.astype("U4"); R = {"seal": SEAL, "alphas": {"family": AF, "confirmatory_ledger": AC, "global_ledger": AG}, "cells": {},
                            "all_bars": {k: {"raw_R": round(float(np.nanmean(RRv[k][el])), 4),
                                             "target_share": round(float((KIND[k][el] == 1).mean()), 3), "stop_share": round(float((KIND[k][el] == -1).mean()), 3)} for k in (1, 2)}}
log("all bars", R["all_bars"])
for j, (nm, ix) in enumerate(SIG.items()):
    ix = np.unique(np.asarray(ix, np.int64))
    for k in (1, 2):
        x = EXC[k]; m = ix[np.isfinite(x[ix])]; mv = m[inV[m]]; mm = m[inM[m]]
        days, di = np.unique(Bk.D[mv], return_inverse=True); s = np.bincount(di, x[mv]); n = np.bincount(di).astype(float)
        BW = block_W(len(days), 20261127 + 10 * j + k); bb = (BW @ s) / (BW @ n)
        yy = pd.Series(x[np.r_[mm, mv]]).groupby(y[np.r_[mm, mv]]).mean(); vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]
        pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
        kd = KIND[k][mv]; raw = RRv[k][mv]; R_ = k * Bk.atrp[mv]
        rec = {"n_verify": int(len(mv)), "verify_excess_R": round(float(x[mv].mean()), 4), "mine_excess_R": round(float(x[mm].mean()), 4),
               "block_bound_family": round(float(np.percentile(bb, 100 * AF)), 4), "block_bound_95": round(float(np.percentile(bb, 5)), 4),
               "clears_confirmatory": bool(np.percentile(bb, 100 * AC) > 0), "clears_global": bool(np.percentile(bb, 100 * AG) > 0),
               "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}", "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3),
               "verify_days": int(len(days)), "verify_tickers": int(len(np.unique(Bk.tk[mv]))),
               "raw_R": round(float(np.nanmean(raw)), 4), "target_share": round(float((kd == 1).mean()), 3), "stop_share": round(float((kd == -1).mean()), 3),
               "time_share": round(float((kd == 0).mean()), 3), "breakeven_win": round(float(np.nanmean((1 + 0.003 / R_) / 3)), 3),
               "median_R_pct": round(float(np.median(R_) * 100), 2), "book_exit_excess_R": round(float(np.nanmean(BX[k][mv])), 4),
               "years": yy.round(3).to_dict()}
        ok = (rec["verify_excess_R"] >= 0.10 and rec["block_bound_family"] > 0 and rec["mine_excess_R"] > 0 and int((yy > 0).sum()) >= 12
              and rec["verify_days"] >= 200 and rec["verify_tickers"] >= 100 and share <= 0.25)
        rec["verdict"] = "PASS" if ok else ("WEAK" if (rec["verify_excess_R"] >= 0.05 and rec["block_bound_95"] > 0) else "FAIL")
        R["cells"][f"{nm}_k{k}"] = rec; log(f"{nm}_k{k}", {kk_: v for kk_, v in rec.items() if kk_ != "years"})
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("done", {k: v["verdict"] for k, v in R["cells"].items()})
