"""MTF_PIVOT_V1 audit — are the big 1H-arrow / Edge effects on 1D high pivots just a 1D shock (a big down day between the pivot
and the confirmation)? Adds two 1D strata to the geometry cells: max one-day drop (ATR) in piv+1..conf (tercile) and bars piv→conf
(tercile), and re-measures the matched Δ. usage (repo root): backend/.venv/bin/python research_out/mtf_pivot_v1/audit_shock.py"""
import json, os, sys
import numpy as np, pandas as pd
H_ = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H_)
import analyze as AN
AN.r2 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 2)
from events import wilder

D = pd.read_parquet(f"{H_}/data/daily_ref.parquet", columns=["tk", "c", "h", "l"])
tk = D.tk.to_numpy(); c = D.c.to_numpy(float); h = D.h.to_numpy(float); l = D.l.to_numpy(float)
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], len(tk)].astype(np.int64)
atr = wilder(h, l, c, starts, ends); del D
X = pd.read_parquet(f"{H_}/data/ev_1d_real.parquet"); S = pd.read_parquet(f"{H_}/data/sig_1d.parquet")
keep = X.hold.to_numpy() >= 0; X = X[keep].reset_index(drop=True); S = S[keep].reset_index(drop=True)
piv = X.piv.to_numpy(np.int64); conf = X.conf.to_numpy(np.int64)
shock = np.full(len(X), np.nan); up_shock = np.full(len(X), np.nan)
for i in range(len(X)):
    a, b = piv[i] + 1, conf[i]
    if b >= a and a >= 1:
        dc = (c[a - 1:b] - c[a:b + 1]) / np.maximum(atr[a - 1:b], 1e-9)       # one-day drop in ATR (positive = down)
        shock[i] = np.nanmax(dc); up_shock[i] = np.nanmax(-dc)
X["shock_dn"] = shock; X["shock_up"] = up_shock; X["speed"] = (conf - piv).astype(float)
SIGS = ["A1H:Z3↑@P", "A1H:Z3↑@C", "A1H:T9↑@C", "A1H:T3↑@C", "A1H:Z2↑@C", "A1H↑@C", "A1H:Z2G↑@C", "EDGE:WSH🔎@P", "EDGE:WSH🔎@C",
        "EDGE:H1B@C", "EDGE:RTB🟡@C", "EDGE:QZC@C", "P/D:DUU@C", "U/DN:DN3@C", "EDGE:ZRT@C", "EDGE:🧊CF@C", "U/DN:U2@C"]
out = {}
for ev in ("HH", "LH1", "LH2", "HL2"):
    m = (X.ev == ev).to_numpy(); x = X[m].reset_index(drop=True); s_ = S[m].reset_index(drop=True)
    W = AN.window(x.d_conf.to_numpy()); cl = AN.Cells(x, W["MINE"]); base = cl.of(x); y = x.hold.to_numpy() == 1
    sh = x.shock_dn.to_numpy() if ev != "HL2" else x.shock_up.to_numpy()
    shc = np.nanpercentile(sh[W["MINE"]], [33.33, 66.67]); spc = np.nanpercentile(x.speed.to_numpy()[W["MINE"]], [33.33, 66.67])
    strat2 = (base * 3 + np.digitize(np.nan_to_num(sh, nan=0), shc)) * 3 + np.digitize(x.speed.to_numpy(), spc); ns2 = cl.ns * 9
    big = sh >= shc[1]
    log_ev = {"shock_cuts_atr": [round(float(z), 2) for z in shc], "hold_by_shock_tercile_%": {w: [AN.r1(y[W[w] & (np.digitize(np.nan_to_num(sh, nan=0), shc) == g)].mean() * 100) for g in range(3)] for w in AN.WIN}}
    rows = {}
    for sname in SIGS:
        if sname not in s_.columns:
            continue
        p = s_[sname].to_numpy(bool)
        if (p & W["MINE"]).sum() < 100:
            continue
        r = {"share_%": AN.r1(p.mean() * 100), "shock_median_with": AN.r2(np.nanmedian(sh[p])), "shock_median_without": AN.r2(np.nanmedian(sh[~p])),
             "top_tercile_shock_with_%": AN.r1(big[p].mean() * 100), "top_tercile_shock_without_%": AN.r1(big[~p].mean() * 100)}
        for w in AN.WIN:
            d0, _, n0, _ = AN.mtest(base, cl.ns, y, p, W[w]); d1, _, n1, _ = AN.mtest(strat2, ns2, y, p, W[w])
            r[w] = {"geometry_cells": AN.r1(d0), "+shock+speed": AN.r1(d1), "n": n1}
        rows[sname] = r
        print(ev, f"{sname:14s} share {r['share_%']:5} shock med {r['shock_median_with']} vs {r['shock_median_without']} | Δ geo→+shock",
              {w: (r[w]['geometry_cells'], r[w]['+shock+speed']) for w in AN.WIN}, flush=True)
    log_ev["signals"] = rows; out[ev] = log_ev
    print(ev, "hold by shock tercile", log_ev["hold_by_shock_tercile_%"], flush=True)
json.dump(out, open(f"{H_}/AUDIT_SHOCK.json", "w"), indent=1, ensure_ascii=False)
