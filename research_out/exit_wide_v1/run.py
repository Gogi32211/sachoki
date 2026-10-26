"""EXIT_WIDE_V1 — wider Book exits vs the canonical one, paired, Protocol v2 (spec.json).
usage: backend/.venv/bin/python research_out/exit_wide_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book2, S_

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC, AG = 0.05 / 25, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 25), 0.05 / (FZ["GLOBAL_LEDGER_K"] + 25); NB, MB = 5000, 20
src = open(f"{RO}/pb_exhaust_v1/run.py").read(); g = {"__name__": "pbx", "np": np, "njit": njit, "pd": pd}
a, b = src.index("@njit(cache=False)\ndef features"), src.index("def block_W")
exec(compile(src[a:b], f"{RO}/pb_exhaust_v1/run.py", "exec"), g); features, dedup = g["features"], g["dedup"]
CFG = {"BASE": (12.0, 60), "V1_trail15": (15.0, 60), "V2_trail18": (18.0, 60), "V3_h90": (12.0, 90), "V4_h120": (12.0, 120), "V5_trail15_h90": (15.0, 90)}


@njit(cache=False)
def trail_cfg(o, h, l, c, atrp, idx, ends_of, S, mult, hz):
    out = np.full(len(idx), np.nan); hold = np.zeros(len(idx))
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        tr = atrp[b] * mult
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + hz + 1, jend); r = np.nan; qx = end - 1
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S; qx = q; break
            if l[q] <= hd: r = -0.15 - S; qx = q; break
            ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S; qx = q; break
            if l[q] <= ts: r = ts / e - 1 - S; qx = q; break
            pk = max(pk, h[q])
        if r != r: r = c[end - 1] / e - 1 - S
        out[k] = r * 100; hold[k] = qx - b
    return out, hold


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for bb in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); L = rng.geometric(1 / MB); kk = min(L, nd - i); np.add.at(out[bb], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


Bk = Book2(seed=20261129, first="2004-01-02", last="2020-12-31")
ok121 = Bk.ok & (np.arange(Bk.n) + 121 < Bk.ends_of); el = np.flatnonzero(ok121).astype(np.int64)
he121 = Bk.D[np.minimum(np.arange(Bk.n) + 122, Bk.ends_of) - 1]
cellkey = pd.MultiIndex.from_arrays([Bk.D[el], Bk.band[el], Bk.aq(el)]); A, HOLD = {}, {}
for nm, (mu, hz) in CFG.items():
    r, hd = trail_cfg(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, el, Bk.ends_of, S_, mu, hz)
    cm = pd.Series(r).groupby(cellkey).transform("mean").to_numpy(); x = np.full(Bk.n, np.nan); x[el] = r - cm; A[nm] = x
    hh = np.full(Bk.n, np.nan); hh[el] = hd; HOLD[nm] = hh; log(nm, "done")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d"])
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64)
st = np.r_[0, np.flatnonzero(Bk.tk[1:] != Bk.tk[:-1]) + 1].astype(np.int64); en = np.r_[st[1:], Bk.n].astype(np.int64)
FX = features(Bk.o, Bk.h, Bk.l, Bk.c, Bk.B.volume.to_numpy(float), st, en); h1 = np.flatnonzero(dedup(FX[:, 2] & Bk.ok, Bk.tk))
SIG = {"COIL": GF[GF.setup == "🧊Coil-Floor"].i, "DR": GF[GF.setup.str.contains("🕐DR", regex=False)].i,
       "RS": GF[GF.setup.str.contains("🏆RS", regex=False)].i, "PBX_H1": pd.Series(h1), "ALL": GF.i}
inM = (Bk.D >= W["MINE"][0]) & (he121 <= W["MINE"][1]) & ok121; inV = (Bk.D >= W["VERIFY"][0]) & (he121 <= W["VERIFY"][1]) & ok121
y = Bk.D.astype("U4"); R = {"seal": SEAL, "alphas": {"family": AF, "confirmatory_ledger": AC, "global_ledger": AG}, "cells": {}, "levels": {}}
for j, (sn, ix) in enumerate(SIG.items()):
    ix = np.unique(np.asarray(ix, np.int64)); ix = ix[ok121[ix]]; mv = ix[inV[ix]]; mm = ix[inM[ix]]
    R["levels"][sn] = {nm: {"verify_A": round(float(np.nanmean(A[nm][mv])), 3), "mean_hold": round(float(np.nanmean(HOLD[nm][mv])), 1)} for nm in CFG}
    days, di = np.unique(Bk.D[mv], return_inverse=True); BW = block_W(len(days), 20261129 + j)
    for nm in list(CFG)[1:]:
        dl = A[nm] - A["BASE"]; x = dl[mv]; okx = np.isfinite(x)
        s = np.bincount(di[okx], x[okx], len(days)); n = np.bincount(di[okx], None, len(days)).astype(float); bb = (BW @ s) / (BW @ n)
        both = np.r_[mm, mv]; yy = pd.Series(dl[both]).groupby(y[both]).mean(); vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]
        pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
        hb, hv = np.nanmean(HOLD["BASE"][mv]), np.nanmean(HOLD[nm][mv])
        rec = {"n_verify": int(okx.sum()), "verify_diff": round(float(np.nanmean(x)), 3), "mine_diff": round(float(np.nanmean(dl[mm])), 3),
               "block_bound_family": round(float(np.percentile(bb, 100 * AF)), 3), "block_bound_95": round(float(np.percentile(bb, 5)), 3),
               "clears_confirmatory": bool(np.percentile(bb, 100 * AC) > 0), "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}",
               "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3), "verify_days": int(len(days)),
               "verify_tickers": int(len(np.unique(Bk.tk[mv]))), "hold_base": round(float(hb), 1), "hold_variant": round(float(hv), 1),
               "base_A_per_hold_day": round(float(np.nanmean(A["BASE"][mv]) / hb), 4), "variant_A_per_hold_day": round(float(np.nanmean(A[nm][mv]) / hv), 4),
               "years": yy.round(2).to_dict()}
        ok = (rec["verify_diff"] >= 0.3 and rec["block_bound_family"] > 0 and rec["mine_diff"] > 0 and int((yy > 0).sum()) >= 12
              and rec["verify_days"] >= 200 and rec["verify_tickers"] >= 100 and share <= 0.25)
        rec["verdict"] = "PASS" if ok else ("WEAK" if (rec["verify_diff"] >= 0.15 and rec["block_bound_95"] > 0) else "FAIL")
        R["cells"][f"{sn}|{nm}"] = rec; log(f"{sn}|{nm}", {k: v for k, v in rec.items() if k != "years"})
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("levels", R["levels"]); log("done", {k: v["verdict"] for k, v in R["cells"].items()})
