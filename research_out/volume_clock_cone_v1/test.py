"""VOLUME_CLOCK_CONE_V1 — sealed test. usage: test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3, day_demean, block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]
ALPHA = 0.025
t0 = time.time()
log = lambda *a: print(*a, f"({time.time() - t0:.0f}s)", flush=True)

bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess()
log("Book21", bk.n, "rows; eligible", int(bk.ok.sum()))

# point-in-time liquid-500 among eligible bars
el = np.flatnonzero(bk.ok)
dv = bk.c[el] * bk.B.avg_vol_20d.to_numpy(float)[el]
rk = pd.Series(dv).groupby(bk.D[el]).rank(ascending=False, method="first").to_numpy()
liq500 = np.zeros(bk.n, bool); liq500[el[rk <= 500]] = True

# h20 market-excess (descriptive): raw = close[t+20] / open[t+1] − 1, inside the series
i20 = np.arange(bk.n) + 20
ok20 = bk.ok & (i20 < bk.ends_of)
raw20 = np.full(bk.n, np.nan); j = np.flatnonzero(ok20)
raw20[j] = (bk.c[j + 20] / bk.o[j + 1] - 1) * 100
M20 = day_demean(raw20, bk.D, ok20 & np.isfinite(raw20))

F = pd.read_parquet(f"{H}/data/features.parquet")
F["ix"] = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
log("events", len(F), "matched to frame", int((F.ix >= 0).mean() * 1000) / 10, "%")
F = F[F.ix >= 0].copy()
ix = F.ix.to_numpy()
F["ok"] = bk.ok[ix] & np.isfinite(bk.R2[ix]) & np.isfinite(M[ix])
F["liq500"] = liq500[ix]
F["M"] = M[ix]; F["R2"] = bk.R2[ix]; F["A2"] = bk.A2[ix]; F["M20"] = M20[ix]
F["band"] = bk.band[ix]; F["aq"] = bk.aq(ix); F["yr"] = F.d.str[:4]
for w in ("MINE", "VERIFY", "HOLDOUT"):
    F[w] = bk.in_window(ix, *WIN[w])
F = F[F.ok].copy()
log("eligible events", len(F), "liq500", int(F.liq500.sum()))

out = {"seal": SEAL, "name": SPEC["name"], "tests": {}, "descriptive": {}}
names = {1: "H1_UP_QUIET", -1: "H2_DN_QUIET"}
claim = {1: +1, -1: -1}
final = {}


def arms(S, cuts):
    lo, hi = cuts
    return S[S.rho >= hi], S[S.rho <= lo]


def contrast(Q, L):
    key = lambda X: X.yr + "|" + X.band.astype(str) + "|" + X.aq.astype(str) + "|" + X.zq.astype(str)
    cm = L.groupby(key(L)).M.mean()
    x = Q.M.to_numpy() - key(Q).map(cm).to_numpy(float)
    m = np.isfinite(x)
    return Q[m], x[m]


for sd in (1, -1):
    nm = names[sd]; side = claim[sd]
    S = F[F.side == sd].copy()
    mine_l = S[S.MINE & S.liq500]
    cuts = tuple(np.percentile(mine_l.rho, [100 / 3, 200 / 3]))
    zcuts = np.percentile(mine_l.z_cal, [20, 40, 60, 80])
    S["zq"] = np.searchsorted(zcuts, S.z_cal.to_numpy())
    res = {"rho_cuts_MINE": [round(float(c), 4) for c in cuts], "zcal_quintile_cuts_MINE": [round(float(c), 3) for c in zcuts]}
    for uni, U in (("liq500", S[S.liq500]), ("full", S)):
        Q, L = arms(U, cuts)
        r = {}
        for w in ("MINE", "VERIFY", "HOLDOUT"):
            q_, x = contrast(Q[Q[w]], L[L[w]])
            r[w] = {"n_quiet": int(len(q_)), "mean_x": round(float(x.mean()), 3) if len(x) else None,
                    "quiet_M": round(float(Q[Q[w]].M.mean()), 3), "loud_M": round(float(L[L[w]].M.mean()), 3),
                    "quiet_M20": round(float(np.nanmean(Q[Q[w]].M20)), 3), "loud_M20": round(float(np.nanmean(L[L[w]].M20)), 3)}
        pw = Q.MINE | Q.VERIFY
        q_, x = contrast(Q[pw], L[L.MINE | L.VERIFY])
        v = verdict_v3(q_.R2.to_numpy(), x, q_.d.to_numpy(), q_.ticker.to_numpy(), ALPHA, side=side, a2=q_.A2.to_numpy())
        bands = {int(b): round(float(x[(q_.band == b).to_numpy()].mean()), 3) for b in (0, 1, 2) if ((q_.band == b).sum() >= 50)}
        r["POOLED_2004_21"] = v; r["bands_x"] = bands
        # h20 contrast (descriptive)
        cmh = L[L.MINE | L.VERIFY].assign(k=lambda X: X.yr + "|" + X.band.astype(str) + "|" + X.aq.astype(str) + "|" + X.zq.astype(str)).groupby("k").M20.mean()
        kq = q_.yr + "|" + q_.band.astype(str) + "|" + q_.aq.astype(str) + "|" + q_.zq.astype(str)
        xh = q_.M20.to_numpy() - kq.map(cmh).to_numpy(float)
        r["h20_mean_x"] = round(float(np.nanmean(xh)), 3)
        res[uni] = r
        log(nm, uni, "MINE x", r["MINE"]["mean_x"], "VERIFY x", r["VERIFY"]["mean_x"], "HOLDOUT x", r["HOLDOUT"]["mean_x"],
            "| pooled", v.get("mkt_mean"), "bb", v.get("block_bound"), "→", v.get("verdict"))
    L5 = res["liq500"]
    mine_x = L5["MINE"]["mean_x"]
    stop = mine_x is None or side * mine_x < 0.19
    pv = L5["POOLED_2004_21"]
    ver_ok = L5["VERIFY"]["mean_x"] is not None and side * L5["VERIFY"]["mean_x"] > 0
    if stop:
        verdict = "NULL"; why = f"first-test STOP (MINE x {mine_x:+.3f} vs claimed side {'+' if side > 0 else '−'}0.19)"
    elif pv["verdict"].startswith("SUPPORTED") and ver_ok:
        verdict = "SUPPORTED"; why = "pooled v3 SUPPORTED and VERIFY on the claimed side"
    elif pv["verdict"].startswith(("SUPPORTED", "WEAK")):
        verdict = "WEAK"; why = "pooled ≥ WEAK" + ("" if ver_ok else " but VERIFY against")
    else:
        verdict = "NULL"; why = "pooled below the bar"
    res["first_test_MINE"] = mine_x; res["STOP"] = bool(stop); res["verdict"] = verdict; res["why"] = why
    out["tests"][nm] = res
    final[nm.split("_")[0]] = {"verdict": verdict}
    log(nm, "→", verdict, "|", why)

# descriptive: rho vs relative volume, arms vs all eligible bars, overlap with Washout / QZ-Capit fires
L5 = F[F.liq500 & (F.MINE | F.VERIFY)]
out["descriptive"]["corr_rho_vs_inv_sqrt_relvol60"] = round(float(np.corrcoef(L5.rho, 1 / np.sqrt(L5.relvol60))[0, 1]), 3)
out["descriptive"]["all_events_M_by_side_2004_21_liq500"] = {names[s]: round(float(L5[L5.side == s].M.mean()), 3) for s in (1, -1)}
try:
    A = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
    meta = json.load(open(f"{A}/atoms.json")); nm_ = meta["names"]; nrows = np.array(meta["nrows"], np.int64)
    indptr = np.load(f"{A}/indptr.npy"); rows = np.load(f"{A}/rows.npy", mmap_mode="r")
    LB = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet", columns=["sym", "d"])
    days = np.sort(LB.d.astype(str).unique()); dix = {d: i for i, d in enumerate(days)}
    fire = set()
    sel = [n for n in nm_ if n.startswith(("EDGE:Washout", "EDGE:QZ-Capit"))]
    for n in sel:
        jj = nm_.index(n); rr = np.asarray(rows[indptr[jj]:indptr[jj] + nrows[jj]], np.int64)
        for s_, d_ in zip(LB.sym.to_numpy()[rr], LB.d.astype(str).to_numpy()[rr]):
            fire.add((s_, dix[d_]))
    ov = {}
    for s in (-1, 1):
        S = F[(F.side == s) & F.liq500 & (F.MINE | F.VERIFY)]
        cuts = tuple(out["tests"][names[s]]["rho_cuts_MINE"])
        for arm, X in (("QUIET", S[S.rho >= cuts[1]]), ("LOUD", S[S.rho <= cuts[0]])):
            hit = [any((sy, dix.get(dd, -99) - k) in fire for k in range(6)) for sy, dd in zip(X.sym, X.d)]
            ov[f"{names[s]}_{arm}"] = round(100 * float(np.mean(hit)), 1) if len(hit) else None
    out["descriptive"]["overlap_pct_with_Washout_QZCapit_fires_0_5_bars"] = ov; out["descriptive"]["overlap_atoms"] = sel
except Exception as e:
    out["descriptive"]["overlap_error"] = str(e)
log("descriptive", json.dumps(out["descriptive"], ensure_ascii=False)[:600])
out["final"] = {**final, "note": "; ".join(f"{k}: {out['tests'][k]['why']}" for k in out["tests"])}
out["secs"] = round(time.time() - t0)
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("done")
