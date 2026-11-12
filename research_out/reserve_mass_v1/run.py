"""RESERVE_MASS_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/reserve_mass_v1/run.py <seal16>
Engine = research_out/regime_expo_v1/run.py (REGIME_EXPO_V1, 5f23e076021c7a71): exit sim, candidate stream, account loop and metrics copied;
changes: a per-day slot cap (7, or 10 on the entry day after a MASS signal day) and an SPY sleeve holding the cash not in positions."""
import os, sys, json, hashlib, time, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store
from analytics.n44_why import default_signals
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); S = 0.0015; MAX_SEC = 0.40
SEEDS = [SPEC["seed"] + k for k in range(10)]; OFFS = [0, 5, 10, 15, 20]


# exit engine copied verbatim from research_out/stop_map_v1/test.py (STOP_MAP_V1, seal 95401c9abf3b09af); BOOK parameters only
@njit(cache=False)
def sim(o, h, l, c, atrp, idx, ends_of, S, mode, val, trail, be, ch):
    """same ordering as book2.trail_v2: per bar hard stop (open, low) → trail (open, low) → break-even (open, low) → chandelier (close);
    the running high / break-even arm / highest close are updated after the tests. reason 0 time, 1 hard, 2 trail, 3 BE, 4 chandelier."""
    n = len(idx); out = np.full(n, np.nan); xb = np.full(n, -1); why = np.full(n, -1)
    for k in range(n):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend:
            continue
        e = o[b + 1] * (1 + S); a = atrp[b]
        if not (e > 0) or not (a == a):
            continue
        X = val if mode == 1 else (min(max(val * a, 0.03), 0.60) if mode == 2 else 1.0)
        hd = e * (1 - X) if mode > 0 else -1.0
        tr = min(max(a * 12.0, max(X, 0.15)), 0.60)
        pk = e; mc = e; arm = False; chd = 3.0 * a * e
        end = min(b + 61, jend); r = np.nan; q = b + 1; rs = 0
        for q in range(b + 1, end):
            if mode > 0:
                if q > b + 1 and o[q] <= hd:
                    r = o[q] / e - 1 - S; rs = 1; break
                if l[q] <= hd:
                    r = hd / e - 1 - S; rs = 1; break
            if trail == 1:
                ts = pk * (1 - tr)
                if q > b + 1 and o[q] <= ts:
                    r = o[q] / e - 1 - S; rs = 2; break
                if l[q] <= ts:
                    r = ts / e - 1 - S; rs = 2; break
            if be == 1 and arm:
                if o[q] <= e:
                    r = o[q] / e - 1 - S; rs = 3; break
                if l[q] <= e:
                    r = -S; rs = 3; break
            if ch == 1:
                if c[q] > mc:
                    mc = c[q]
                if c[q] < mc - chd:
                    r = c[q] / e - 1 - S; rs = 4; break
            if h[q] > pk:
                pk = h[q]
            if be == 1 and h[q] >= e * (1 + a):
                arm = True
        if r != r:
            r = c[end - 1] / e - 1 - S; q = end - 1; rs = 0
        out[k] = r * 100; xb[k] = q - b; why[k] = rs
    return out, xb, why


st = Store.get(); days = np.asarray(st.days); N = st.N; day = np.asarray(st.day).astype(np.int64); D = len(days); tid_all = np.asarray(st.tid)
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); assert bk.n == N
Dd = bk.D; he = bk.horizon_end; c = bk.c; o_ = bk.o
smap = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))
sym = bk.B.sym.astype(str).str.split("~").str[0].to_numpy()


# ── SPY open / close (Massive grouped daily) ──
po, pc = {}, {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            d_ = os.path.basename(p)[:10]; po[d_] = r["o"]; pc[d_] = r["c"]; break
spyC = pd.Series(pc).sort_index().reindex(days).ffill().to_numpy(float)
spyO = pd.Series(po).sort_index().reindex(days).to_numpy(float); spyO = np.where(np.isfinite(spyO), spyO, np.r_[np.nan, spyC[:-1]])
log("SPY", len(pc), min(pc), max(pc), "missing lake days", int(np.isnan(spyC).sum()))
SPY_COST = 0.0005


def mass_days(rows):
    """MASS signal day t: candidate count ≥ p90 of the previous 250 days (≥ 120 days) — known at the close of t."""
    cnt = pd.Series(np.bincount(day[rows], minlength=D).astype(float))
    thr = cnt.shift(1).rolling(250, min_periods=120).quantile(0.9)
    m = (cnt >= thr) & thr.notna() & (cnt > 0)
    return m.to_numpy(), cnt.to_numpy(), thr.to_numpy()


def cap_from(mass):
    cap = np.full(D, 7, dtype=np.int64); cap[1:][mass[:-1]] = 10       # entry day t+1 after a mass signal day t
    return cap


def cands(names, lo, hi, he_max):
    r0 = np.unique(np.concatenate([st.atom_rows(n) for n in names]))
    r0 = r0[bk.ok[r0] & np.isfinite(bk.atrp[r0])]
    r = r0[(Dd[r0] >= lo) & (Dd[r0] <= hi) & (he[r0] <= he_max) & (r0 + 1 < bk.ends_of[r0])]
    R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
    k = np.isfinite(R); r, R, XB = r[k], R[k], XB[k]
    sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[r]]); _, sec_id = np.unique(sec, return_inverse=True)
    return r, R, r + XB, sec_id, r0


def account(rows, R, xbar, sec_id, cap, frac, spy_on, cal_lo, cal_hi, seed, offset):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]
    rng = np.random.default_rng(seed); tb = rng.random(len(rows)); o = np.lexsort((tb, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    booked = 1.0; open_ = {}; by_exit = {}; held = set(); secv = {}; curve = np.full(cal_hi - cal_lo + 1, np.nan); used = []; spyw = []
    bsum = [0.0]; spy_sh = 0.0; ref = np.nan; rel_days = 0; rel_fills = 0
    def close_pos(k, ret):
        nonlocal booked
        p = open_.pop(k); booked += p[1] * ret / 100.0; secv[p[3]] -= p[2]; held.discard(p[4]); bsum[0] -= p[1]
    for t in range(cal_lo + offset, cal_hi + 1):
        if spy_on and spy_sh and np.isfinite(spyO[t]) and np.isfinite(ref):
            booked += spy_sh * (spyO[t] - ref); ref = spyO[t]
        for k in by_exit.pop(t, ()):
            if k in open_:
                close_pos(k, R[k])
        L = int(cap[t]); n0 = len(open_)
        same_day = []
        for k in o[starts[t - cal_lo]:starts[t - cal_lo + 1]]:
            if len(open_) >= L:
                break
            if tkr[k] in held:
                continue
            val = booked * frac / 10; s_ = sec_id[k]
            if secv.get(s_, 0.0) + val > MAX_SEC * booked + 1e-12:
                continue
            e0 = o_[rows[k] + 1]; sh = val / e0
            open_[k] = [sh, sh * e0 * (1 + S), val, s_, tkr[k], rows[k] + 1]; held.add(tkr[k]); secv[s_] = secv.get(s_, 0.0) + val; bsum[0] += sh * e0 * (1 + S)
            if int(xd[k]) <= t:
                same_day.append(k)
            else:
                by_exit.setdefault(int(xd[k]), []).append(k)
        if L > 7 and cap is not None:
            rel_days += 1; rel_fills += max(len(open_) - max(n0, 7), 0)
        for k in same_day:
            close_pos(k, R[k])
        if spy_on and np.isfinite(spyO[t]):
            tgt = max(booked - bsum[0], 0.0); cur = spy_sh * spyO[t]
            if abs(tgt - cur) > 0.01 * booked:
                booked -= abs(tgt - cur) * SPY_COST; spy_sh = tgt / spyO[t]
            ref = spyO[t]
        if spy_on and spy_sh and np.isfinite(spyC[t]):
            booked += spy_sh * (spyC[t] - ref); ref = spyC[t]
        mv = 0.0; bs = 0.0
        for k, p in open_.items():
            j = p[5]
            while j < xbar[k] and day[j + 1] <= t:
                j += 1
            p[5] = j; mv += p[0] * c[j]; bs += p[1]
        eq = booked - bs + mv; curve[t - cal_lo] = eq; used.append(len(open_))
        spyw.append((spy_sh * spyC[t] / eq) if (spy_on and eq > 0 and np.isfinite(spyC[t])) else 0.0)
    return curve, float(np.mean(used)), float(np.mean(spyw)), (rel_fills / rel_days if rel_days else np.nan)


def seg(curve, cal_lo, lo, hi):
    i0 = max(np.searchsorted(days, lo) - cal_lo, 0); i1 = np.searchsorted(days, hi, side="right") - cal_lo
    C = curve[i0:i1]; C = C[np.isfinite(C)]
    if len(C) < 30:
        return None
    r = C[1:] / C[:-1] - 1; yrs = len(C) / 252
    return {"sharpe": float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan, "maxdd": float((C / np.maximum.accumulate(C) - 1).min() * 100),
            "cagr": float(((C[-1] / C[0]) ** (1 / yrs) - 1) * 100), "ret": float((C[-1] / C[0] - 1) * 100)}


WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31")}
CRI = {"GFC": ("2007-10-01", "2009-06-30"), "Y2008": ("2008-01-01", "2008-12-31"), "Y2009": ("2009-01-01", "2009-12-31"), "COVID": ("2020-02-19", "2020-04-30"), "Y2020": ("2020-01-01", "2020-12-31")}



WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31")}
CRI = {"GFC": ("2007-10-01", "2009-06-30"), "Y2008": ("2008-01-01", "2008-12-31"), "Y2009": ("2009-01-01", "2009-12-31"), "COVID": ("2020-02-19", "2020-04-30"), "Y2020": ("2020-01-01", "2020-12-31")}


def one(rows, R, xb, sec, cap, frac, spy_on, lo, hi, sd, off, wins, cri, arm):
    cal_lo, cal_hi = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right") - 1)
    cv, mu, sw, rf = account(rows, R, xb, sec, cap, frac, spy_on, cal_lo, cal_hi, sd, off)
    rec = {"arm": arm, "seed": sd, "off": off, "slots_used": round(mu, 2), "spy_w": round(sw, 4), "reserve_fills_per_release_day": None if rf != rf else round(rf, 3)}
    for w, (a, b) in {**wins, **cri}.items():
        m = seg(cv, cal_lo, a, b)
        if m:
            rec.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
    rec["yearly"] = {y: round(m["ret"], 2) for y in range(int(lo[:4]), int(hi[:4]) + 1) if (m := seg(cv, cal_lo, f"{y}-01-01", f"{y}-12-31"))}
    return rec


res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T")}
rh, Rh, xh, sh, r0h = cands(default_signals(), "2004-01-02", "2021-09-30", "2021-12-31"); log("hist candidates", len(rh))
MASS_H, CNT_H, THR_H = mass_days(r0h); CAP_H = cap_from(MASS_H); CAP10 = np.full(D, 10, dtype=np.int64)
hi_i = int(np.searchsorted(days, "2021-12-31", side="right")); lo_i = int(np.searchsorted(days, "2004-01-02"))
res["mass_days_hist"] = {"n": int(MASS_H[lo_i:hi_i].sum()), "per_year": round(float(MASS_H[lo_i:hi_i].sum() / 18), 1),
                         "median_count_mass": float(np.median(CNT_H[lo_i:hi_i][MASS_H[lo_i:hi_i]])), "median_count_all": float(np.median(CNT_H[lo_i:hi_i]))}
log("mass days", res["mass_days_hist"])
H0, H1_ = "2004-01-02", "2021-12-31"; recs = []
for sd in SEEDS:
    for off in OFFS:
        recs.append(one(rh, Rh, xh, sh, CAP10, 1.0, False, H0, H1_, sd, off, WINS, CRI, "BASE"))
        recs.append(one(rh, Rh, xh, sh, CAP_H, 1.0, True, H0, H1_, sd, off, WINS, CRI, "RM"))
log("BASE + RM done")
DH = pd.DataFrame(recs); WBAR = float(DH[DH.arm == "RM"].spy_w.median()); res["w_bar"] = round(WBAR, 4); log("w̄ (RM median SPY weight)", WBAR)
recs = []
for sd in SEEDS:
    for off in OFFS:
        recs.append(one(rh, Rh, xh, sh, CAP10, 1.0 - WBAR, True, H0, H1_, sd, off, WINS, CRI, "BLEND"))
log("BLEND done")
DH = pd.concat([DH, pd.DataFrame(recs)], ignore_index=True); DH.to_csv(f"{H}/runs_hist.csv", index=False)
# placebo: release days moved to random trading days, the same number in each calendar year
prng = np.random.default_rng(SPEC["seed"] + 999); yr = np.array([d[:4] for d in days]); rel = np.r_[False, MASS_H[:-1]]; plc = []
for pi in range(10):
    relp = np.zeros(D, bool)
    for y in np.unique(yr[lo_i:hi_i]):
        idx_y = np.flatnonzero(yr == y); n_y = int(rel[idx_y].sum())
        if n_y:
            relp[prng.choice(idx_y, n_y, replace=False)] = True
    capp = np.where(relp, 10, 7).astype(np.int64)
    for sd in SEEDS:
        r_ = one(rh, Rh, xh, sh, capp, 1.0, True, H0, H1_, sd, 0, WINS, {}, "RM_RAND"); r_["perm"] = pi; plc.append(r_)
log("placebo done")
DP = pd.DataFrame(plc); DP.to_csv(f"{H}/runs_placebo.csv", index=False)
# HOLDOUT prod (descriptive)
rp, Rp, xp, sp, r0p = cands([n for n in st.meta["names"] if n.startswith("EDGEP:")], "2022-01-03", str(days[-1]), str(days[-1])); log("prod candidates", len(rp))
MASS_P, _, _ = mass_days(r0p); CAP_P = cap_from(MASS_P); recs = []
HW = {"HOLDOUT": ("2022-01-03", str(days[-1]))}
for sd in SEEDS:
    for off in OFFS:
        recs.append(one(rp, Rp, xp, sp, CAP10, 1.0, False, "2022-01-03", str(days[-1]), sd, off, HW, {"Y2022": ("2022-01-01", "2022-12-31")}, "BASE"))
        recs.append(one(rp, Rp, xp, sp, CAP_P, 1.0, True, "2022-01-03", str(days[-1]), sd, off, HW, {"Y2022": ("2022-01-01", "2022-12-31")}, "RM"))
        recs.append(one(rp, Rp, xp, sp, CAP10, 1.0 - WBAR, True, "2022-01-03", str(days[-1]), sd, off, HW, {"Y2022": ("2022-01-01", "2022-12-31")}, "BLEND"))
DQ = pd.DataFrame(recs); DQ.to_csv(f"{H}/runs_prod.csv", index=False)
res["candidates"] = {"hist": int(len(rh)), "prod": int(len(rp))}; res["mass_days_prod"] = int(MASS_P[np.searchsorted(days, "2022-01-03"):].sum())


def paired(df, w, arm, ref="BASE"):
    a = df[df.arm == arm].sort_values(["seed", "off"]).reset_index(drop=True); b_ = df[df.arm == ref].sort_values(["seed", "off"]).reset_index(drop=True)
    return {"vs": ref, "sharpe_better": int((a[f"{w}_sharpe"] > b_[f"{w}_sharpe"]).sum()), "runs": int(len(a)),
            "sharpe_med": [round(float(a[f"{w}_sharpe"].median()), 3), round(float(b_[f"{w}_sharpe"].median()), 3)],
            "d_sharpe_med": round(float((a[f"{w}_sharpe"] - b_[f"{w}_sharpe"]).median()), 3),
            "d_maxdd_med": round(float((a[f"{w}_maxdd"] - b_[f"{w}_maxdd"]).median()), 2), "maxdd_med": [round(float(a[f"{w}_maxdd"].median()), 2), round(float(b_[f"{w}_maxdd"].median()), 2)],
            "d_cagr_med": round(float((a[f"{w}_cagr"] - b_[f"{w}_cagr"]).median()), 2), "cagr_med": [round(float(a[f"{w}_cagr"].median()), 2), round(float(b_[f"{w}_cagr"].median()), 2)],
            "slots_used_med": round(float(a.slots_used.median()), 2), "spy_w_med": round(float(a.spy_w.median()), 3)}


def spy_bh(lo, hi):
    i0, i1 = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right")); C = spyC[i0:i1]; C = C[np.isfinite(C)]; r = C[1:] / C[:-1] - 1
    return {"sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 3), "maxdd": round(float((C / np.maximum.accumulate(C) - 1).min() * 100), 2), "cagr": round(float(((C[-1] / C[0]) ** (252 / len(C)) - 1) * 100), 2)}


res["SPY_buy_hold"] = {w: spy_bh(*v) for w, v in {**WINS, **HW}.items()}
b0 = DH[(DH.arm == "BASE") & (DH.off == 0)].set_index("seed"); a0 = DH[(DH.arm == "RM") & (DH.off == 0)].set_index("seed"); pl = {}
for w in WINS:
    dist = [float((g.set_index("seed")[f"{w}_sharpe"] - b0[f"{w}_sharpe"]).median()) for _, g in DP.groupby("perm")]
    real = float((a0[f"{w}_sharpe"] - b0[f"{w}_sharpe"]).median())
    pl[w] = {"real_d_sharpe_off0": round(real, 3), "placebo": [round(x, 3) for x in sorted(dist)], "p10": round(float(np.quantile(dist, 0.1)), 3),
             "p50": round(float(np.median(dist)), 3), "p90": round(float(np.quantile(dist, 0.9)), 3), "excess_over_median": round(real - float(np.median(dist)), 3)}
if pl["MINE"]["excess_over_median"] < 0.05:
    v1 = "NULL (first-test STOP: MINE excess over placebo median < +0.05)"
elif all(pl[w]["real_d_sharpe_off0"] > pl[w]["p90"] and pl[w]["excess_over_median"] >= 0.10 for w in WINS):
    v1 = "BETTER"
elif all(pl[w]["real_d_sharpe_off0"] < pl[w]["p10"] for w in WINS):
    v1 = "WORSE"
else:
    v1 = "NO_CLEAR_DIFFERENCE"
pm, pv_ = paired(DH, "MINE", "RM", "BLEND"), paired(DH, "VERIFY", "RM", "BLEND")
if pm["d_sharpe_med"] < 0.05:
    v2 = "NULL (first-test STOP: MINE ΔSharpe vs BLEND < +0.05)"
elif all(p["d_sharpe_med"] >= 0.10 and p["sharpe_better"] >= 40 and p["d_maxdd_med"] >= 0 for p in (pm, pv_)):
    v2 = "BETTER"
elif all(p["sharpe_better"] <= 10 for p in (pm, pv_)):
    v2 = "WORSE"
else:
    v2 = "NO_CLEAR_DIFFERENCE"
crisis = {w: {a: {"ret_med": round(float(DH[DH.arm == a][f"{w}_ret"].median()), 2), "dd_med": round(float(DH[DH.arm == a][f"{w}_maxdd"].median()), 2)} for a in ("BASE", "RM", "BLEND")} for w in CRI}
res["H1"] = {"placebo": pl, "verdict": v1, "rm_rand_spy_w_med": round(float(DP.spy_w.median()), 3)}
res["H2"] = {"MINE": pm, "VERIFY": pv_, "HOLDOUT_prod": paired(DQ, "HOLDOUT", "RM", "BLEND"), "verdict": v2}
res["descriptive_RM_vs_BASE"] = {w: paired(DH, w, "RM") for w in WINS} | {"HOLDOUT_prod": paired(DQ, "HOLDOUT", "RM")}
res["descriptive_BLEND_vs_BASE"] = {w: paired(DH, w, "BLEND") for w in WINS} | {"HOLDOUT_prod": paired(DQ, "HOLDOUT", "BLEND")}
res["reserve_fills_per_release_day_med"] = float(DH[DH.arm == "RM"].reserve_fills_per_release_day.median())
res["crisis"] = crisis
res["arms_abs"] = {a: {w: {"sharpe_med": round(float(DH[DH.arm == a][f"{w}_sharpe"].median()), 3), "maxdd_med": round(float(DH[DH.arm == a][f"{w}_maxdd"].median()), 2),
                         "cagr_med": round(float(DH[DH.arm == a][f"{w}_cagr"].median()), 2)} for w in WINS} for a in ("BASE", "RM", "BLEND")}
res["yearly_median_ret"] = {a: {**pd.DataFrame(list(DH[DH.arm == a].yearly)).median().round(2).to_dict(), **pd.DataFrame(list(DQ[DQ.arm == a].yearly)).median().round(2).to_dict()} for a in ("BASE", "RM", "BLEND")}
res["verdict"] = {"H1": v1, "H2": v2}
log("H1", v1, pl); log("H2", v2, pm, pv_); log("RM vs BASE", res["descriptive_RM_vs_BASE"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done", res["verdict"])
