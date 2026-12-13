"""ENTRY_CLOCK_V1 — the sealed test (spec.json / SPEC.md). Needs data/signals.parquet + data/placebo.parquet (features.py, no outcomes).
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/entry_clock_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1")
import numpy as np, pandas as pd  # noqa: E401
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3  # noqa: E402
from hbook import S_  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n
o, h, l, c, atrp, ends = bk.o, bk.h, bk.l, bk.c, bk.atrp, bk.ends_of; D = bk.D.astype(str)


@njit(cache=False)
def run(o, h, l, c, atrp, ends, b_arr, e_arr, mode, hq, lq, S):
    """mode 0 = next-open entry (trail_v2 exactly) · 1 = intraday fill on b+1 (entry-day post-fill high hq / low lq) · 2 = close of b+1."""
    out = np.full(len(b_arr), np.nan)
    for k in range(len(b_arr)):
        b = b_arr[k]; e = e_arr[k] * (1 + S); jend = ends[b]                     # cost on entry, exactly as trail_v2
        if b + 1 >= jend or not (e > 0):
            continue
        tr = atrp[b] * 12.0
        if not (tr == tr):
            continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend); r = np.nan
        q0 = b + 1
        if mode[k] == 1:
            if lq[k] <= hd:
                r = -0.15 - S
            elif lq[k] <= pk * (1 - tr):
                r = pk * (1 - tr) / e - 1 - S
            else:
                pk = max(pk, hq[k])
            q0 = b + 2
        elif mode[k] == 2:
            q0 = b + 2
        if r != r:
            for q in range(q0, end):
                if q > b + 1 and o[q] <= hd:
                    r = o[q] / e - 1 - S; break
                if l[q] <= hd:
                    r = -0.15 - S; break
                ts = pk * (1 - tr)
                if q > b + 1 and o[q] <= ts:
                    r = o[q] / e - 1 - S; break
                if l[q] <= ts:
                    r = ts / e - 1 - S; break
                pk = max(pk, h[q])
        if r != r:
            r = c[end - 1] / e - 1 - S
        out[k] = r
    return out


def policies(F):
    b = F.row_b.to_numpy(np.int64); a = F.atr_b.to_numpy(float); o1 = F.o1.to_numpy(float); c1 = F.c1.to_numpy(float)
    lo = F.lo_B.to_numpy(float); z = np.zeros(len(F)); R = {}
    R["P0"] = run(o, h, l, c, atrp, ends, b, o1, np.zeros(len(F), np.int64), z, z, S_) * 100
    fills = {}
    for nm, kk in (("P1", 0.25), ("P2", 0.5)):
        L = o1 - kk * a
        thru = lo <= L - 0.02 * a; touch = (lo <= L) & ~thru
        e = np.where(thru, L, c1); md = np.where(thru, 1, 2).astype(np.int64)
        R[nm] = run(o, h, l, c, atrp, ends, b, e, md, np.maximum(L, c1), lo, S_) * 100
        et = np.where(thru | touch, L, c1); mt = np.where(thru | touch, 1, 2).astype(np.int64)
        R[nm + "_touch_as_fill"] = run(o, h, l, c, atrp, ends, b, et, mt, np.maximum(L, c1), lo, S_) * 100
        R[nm + "_no_fallback"] = np.where(thru, R[nm], 0.0)
        fills[nm] = (thru, touch)
    R["P3"] = run(o, h, l, c, atrp, ends, b, F.c1030_B.to_numpy(float), np.ones(len(F), np.int64), F.p_hi_B.to_numpy(float), F.p_lo_B.to_numpy(float), S_) * 100
    return R, fills


S = pd.read_parquet(f"{H}/data/signals.parquet"); P = pd.read_parquet(f"{H}/data/placebo.parquet")
RS, FS = policies(S); log("signals policies done", len(S))
par = np.isclose(RS["P0"], bk.R2[S.row_b.to_numpy()], atol=1e-6, equal_nan=True)
log("P0 parity with Book21 R2", round(float(par.mean()), 5))
RP, FP = policies(P); log("placebo policies done", len(P))
b = S.row_b.to_numpy()
win = {k: bk.in_window(b, *v) for k, v in W.items()}
S["win"] = np.select([win["MINE"], win["VERIFY"], win["PROD"]], ["MINE", "VERIFY", "PROD"], "")
S["d_b"] = D[b]
okS = np.isfinite(RS["P0"]) & (S.win != "").to_numpy()
pb = P.row_b.to_numpy(); P["d_b"] = D[pb]; okP = np.isfinite(RP["P0"])


def fam_w(mask):
    fam = S.family.to_numpy()[mask]; cnt = pd.Series(fam).map(pd.Series(fam).value_counts()).to_numpy(float); w = 1.0 / cnt; return w / w.mean()


OUT = {"seal": SEAL, "P0_parity": round(float(par.mean()), 5), "n_signals": int(okS.sum()), "by_window": {k: int(((S.win == k).to_numpy() & okS).sum()) for k in ("MINE", "VERIFY", "PROD")}}
for hname, pol in (("H1", "P1"), ("H2", "P2"), ("H3", "P3")):
    dlt = RS[pol] - RS["P0"]
    res = {}
    for wnm in ("MINE", "VERIFY", "PROD"):
        m = okS & (S.win == wnm).to_numpy() & np.isfinite(dlt)
        res[wnm] = round(float((dlt[m] * fam_w(m)).mean()), 3) if m.any() else None
        res[wnm + "_unweighted"] = round(float(dlt[m].mean()), 3) if m.any() else None
    res["first_test_MINE"] = res["MINE"]; res["STOP"] = bool(not (res["MINE"] >= 0.10))
    dec = okS & S.win.isin(["MINE", "VERIFY"]).to_numpy() & np.isfinite(dlt)
    if not res["STOP"]:
        w = fam_w(dec); res["verdict"] = verdict_v3(dlt[dec] * w, dlt[dec] * w, S.d_b.to_numpy()[dec], S.ticker.to_numpy()[dec], ALPHA, side=1)
    else:
        res["verdict"] = {"verdict": "NULL (first-test STOP)"}
    # placebo: same mechanics on ordinary stock-days, same entry days
    dP = RP[pol] - RP["P0"]; mP = okP & np.isfinite(dP)
    pday = pd.Series(dP[mP]).groupby(P.d_b.to_numpy()[mP]).mean()
    res["placebo_mean_all_days"] = round(float(dP[mP].mean()), 3)
    sd = pd.Series(S.d_b.to_numpy()[dec]).map(pday).to_numpy()
    res["edge_specific_2004_21 (signal diff - same-day placebo diff, unweighted)"] = round(float(np.nanmean(dlt[dec] - sd)), 3)
    res["placebo_by_window"] = {wnm: round(float(dP[mP & bk.in_window(pb, *W[wnm])].mean()), 3) for wnm in ("MINE", "VERIFY", "PROD")}
    if pol in ("P1", "P2"):
        thru, touch = FS[pol]
        res["fill_rate_trade_through_%"] = round(100 * float(thru[dec].mean()), 1); res["touch_only_%"] = round(100 * float(touch[dec].mean()), 1)
        dt = RS[pol + "_touch_as_fill"] - RS["P0"]; res["touch_as_fill_2004_21 (trap, descriptive)"] = round(float((dt[dec] * fam_w(dec)).mean()), 3)
        dn = RS[pol + "_no_fallback"] - RS["P0"]; res["no_fallback_2004_21 (not filled = no trade)"] = round(float((dn[dec] * fam_w(dec)).mean()), 3)
        res["filled_trades_only_2004_21"] = round(float((dlt[dec & thru]).mean()), 3)
        res["fallback_close_only_2004_21"] = round(float((dlt[dec & ~thru]).mean()), 3)
    yr = pd.Series(dlt[dec]).groupby(S.d_b.str[:4].to_numpy()[dec]).mean()
    res["years_positive"] = f"{int((yr > 0).sum())}/{len(yr)}"
    res["by_band_2004_21"] = {bn: round(float(dlt[dec & (bk.band[b] == i)].mean()), 3) for i, bn in enumerate(["<$21", "$21-89", ">=$89"])}
    res["per_family_2004_21"] = {f_: round(float(g.mean()), 3) for f_, g in pd.Series(dlt[dec]).groupby(S.family.to_numpy()[dec]) if len(g) >= 300}
    OUT[hname] = res
    log(hname, pol, {k: res[k] for k in ("MINE", "VERIFY", "PROD", "STOP")}, res["verdict"].get("verdict"))
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)[:7000]); log("done")
