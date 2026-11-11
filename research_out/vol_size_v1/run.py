"""VOL_SIZE_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/vol_size_v1/run.py <seal16>
Engine = research_out/regime_expo_v1/run.py (REGIME_EXPO_V1, 5f23e076021c7a71): exit sim, candidate stream, account loop and metrics copied;
the only change is the position SIZE: val = booked / 10 × w, w = clip(median σ̂ of the day's eligible bars / σ̂_k, 0.5, 2), gross ≤ 100 %."""
import os, sys, json, hashlib, time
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

# ── volatility forecasts (known at the close of t) ──
idx = np.arange(N); tk = tid_all
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; stt = np.repeat(start, np.diff(np.r_[start, N]))
pv = np.where((bk.h > bk.l) & (bk.l > 0), np.log(bk.h / np.where(bk.l > 0, bk.l, np.nan)) ** 2 / (4 * np.log(2)), np.nan)
def rmean(x, L):                                   # trailing mean over L bars of the same chain (NaN if fewer)
    z = np.nan_to_num(x); cs = np.r_[0.0, np.cumsum(z)]; cn = np.r_[0, np.cumsum(np.isfinite(x))]
    j = idx - L + 1; ok = j >= stt; out = np.full(N, np.nan); a = np.where(ok, j, 0)
    cnt = cn[idx + 1] - cn[a]; out[ok] = (cs[idx + 1] - cs[a])[ok] / np.maximum(cnt[ok], 1); out[ok & (cnt < 0.8 * L)] = np.nan
    return out
s1, s5, s22 = np.sqrt(pv), np.sqrt(rmean(pv, 5)), np.sqrt(rmean(pv, 22))
# forward 60-bar mean variance (TARGET — used only to fit HAR on 2004-08 and score QLIKE on 2009-12)
cs = np.r_[0.0, np.cumsum(np.nan_to_num(pv))]; jend = np.minimum(idx + 61, bk.ends_of)
y60 = np.where(idx + 61 <= bk.ends_of, (cs[np.minimum(idx + 61, N)] - cs[idx + 1]) / 60.0, np.nan)
cal = days[::5]; samp = np.isin(Dd, cal) & bk.ok & np.isfinite(s1) & np.isfinite(s5) & np.isfinite(s22) & np.isfinite(y60) & (y60 > 0) & np.isfinite(bk.atrp)
fit = samp & (Dd >= "2004-01-02") & (he <= "2008-12-31"); ev = samp & (Dd >= "2009-01-02") & (he <= "2012-12-31")
X = np.c_[np.ones(fit.sum()), s1[fit], s5[fit], s22[fit]]; b, *_ = np.linalg.lstsq(X, np.sqrt(y60[fit]), rcond=None)
sig_har = b[0] + b[1] * s1 + b[2] * s5 + b[3] * s22
k_atr = float(np.sum(np.sqrt(y60[fit]) * bk.atrp[fit]) / np.sum(bk.atrp[fit] ** 2)); sig_atr = k_atr * bk.atrp
def qlike(sig, m):
    h = np.maximum(sig[m], 1e-6) ** 2; y = y60[m]; q = y / h - np.log(y / h) - 1; return float(np.mean(q))
Q = {"HAR": qlike(sig_har, ev), "ATR": qlike(sig_atr, ev)}
log("HAR coef", np.round(b, 4).tolist(), "ATR k", round(k_atr, 4), "QLIKE 2009-12", Q, "fit rows", int(fit.sum()), "eval rows", int(ev.sum()))
SIG = {"HAR": sig_har, "ATR": sig_atr}
MED = {}
for k_, s_ in SIG.items():
    m = bk.ok & np.isfinite(s_) & (s_ > 0); MED[k_] = pd.Series(s_[m]).groupby(day[m]).median().reindex(range(D)).to_numpy()


def cands(names, lo, hi, he_max):
    r = np.unique(np.concatenate([st.atom_rows(n) for n in names]))
    r = r[bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= lo) & (Dd[r] <= hi) & (he[r] <= he_max) & (r + 1 < bk.ends_of[r])]
    R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
    k = np.isfinite(R); r, R, XB = r[k], R[k], XB[k]
    sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[r]]); _, sec_id = np.unique(sec, return_inverse=True)
    return r, R, r + XB, sec_id


def weights(rows, arm):
    if arm == "BASE":
        return np.ones(len(rows))
    s_ = SIG[arm][rows]; m_ = MED[arm][day[rows]]
    w = np.clip(m_ / np.where(s_ > 0, s_, np.nan), 0.5, 2.0); return np.where(np.isfinite(w), w, 1.0)


def account(rows, R, xbar, sec_id, W, cal_lo, cal_hi, seed, offset):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]
    rng = np.random.default_rng(seed); tb = rng.random(len(rows)); o = np.lexsort((tb, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    booked = 1.0; open_ = {}; by_exit = {}; held = set(); secv = {}; curve = np.full(cal_hi - cal_lo + 1, np.nan); used = []; gross = [0.0]
    def close_pos(k, ret):
        nonlocal booked
        p = open_.pop(k); booked += p[1] * ret / 100.0; secv[p[3]] -= p[2]; held.discard(p[4]); gross[0] -= p[2]
    for t in range(cal_lo + offset, cal_hi + 1):
        for k in by_exit.pop(t, ()):
            if k in open_:
                close_pos(k, R[k])
        same_day = []
        for k in o[starts[t - cal_lo]:starts[t - cal_lo + 1]]:
            if len(open_) >= 10:
                break
            if tkr[k] in held:
                continue
            val = min(booked / 10 * W[k], booked - gross[0]); s_ = sec_id[k]
            if val <= booked / 40:
                continue
            if secv.get(s_, 0.0) + val > MAX_SEC * booked + 1e-12:
                continue
            e0 = o_[rows[k] + 1]; sh = val / e0
            open_[k] = [sh, sh * e0 * (1 + S), val, s_, tkr[k], rows[k] + 1]; held.add(tkr[k]); secv[s_] = secv.get(s_, 0.0) + val; gross[0] += val
            if int(xd[k]) <= t:
                same_day.append(k)
            else:
                by_exit.setdefault(int(xd[k]), []).append(k)
        for k in same_day:
            close_pos(k, R[k])
        mv = 0.0; bs = 0.0
        for k, p in open_.items():
            j = p[5]
            while j < xbar[k] and day[j + 1] <= t:
                j += 1
            p[5] = j; mv += p[0] * c[j]; bs += p[1]
        curve[t - cal_lo] = booked - bs + mv; used.append(gross[0] / max(booked, 1e-9))
    return curve, float(np.mean(used)), 0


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


def one(rows, R, xb, sec, limit, lo, hi, sd, off, wins, cri, arm):
    cal_lo, cal_hi = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right") - 1)
    cv, mu, tr = account(rows, R, xb, sec, limit, cal_lo, cal_hi, sd, off)
    rec = {"arm": arm, "seed": sd, "off": off, "slots_used": round(mu, 2), "trims": tr}
    for w, (a, b) in {**wins, **cri}.items():
        m = seg(cv, cal_lo, a, b)
        if m:
            rec.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
    rec["yearly"] = {y: round(m["ret"], 2) for y in range(int(lo[:4]), int(hi[:4]) + 1) if (m := seg(cv, cal_lo, f"{y}-01-01", f"{y}-12-31"))}
    return rec



res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "har_coef": np.round(b, 5).tolist(), "atr_k": round(k_atr, 5), "qlike_2009_12": {k: round(v, 5) for k, v in Q.items()},
       "qlike_har_vs_atr": round(Q["HAR"] / Q["ATR"], 4)}
rh, Rh, xh, sh = cands(default_signals(), "2004-01-02", "2021-09-30", "2021-12-31"); log("hist candidates", len(rh))
WH = {a: weights(rh, a) for a in ("BASE", "HAR", "ATR")}
res["weights_hist"] = {a: {"mean": round(float(w.mean()), 3), "share_at_0.5": round(float((w <= 0.5001).mean()), 3), "share_at_2": round(float((w >= 1.9999).mean()), 3)} for a, w in WH.items()}
log("weights", res["weights_hist"])
recs = []
for arm in ("BASE", "HAR", "ATR"):
    for sd in SEEDS:
        for off in OFFS:
            r_ = one(rh, Rh, xh, sh, WH[arm], "2004-01-02", "2021-12-31", sd, off, WINS, CRI, arm); recs.append(r_)
    log("arm", arm, "done")
DH = pd.DataFrame(recs); DH.to_csv(f"{H}/runs_hist.csv", index=False)
# placebo: the arm's weights permuted among the candidates of the same entry day (10 permutations × 10 seeds, offset 0)
prng = np.random.default_rng(SPEC["seed"] + 999); ent_h = day[rh + 1]; plc = []
for arm in ("HAR", "ATR"):
    for pi in range(10):
        w = WH[arm].copy(); order = np.lexsort((prng.random(len(rh)), ent_h)); ed = ent_h[order]
        bnd = np.r_[0, np.flatnonzero(ed[1:] != ed[:-1]) + 1, len(ed)]
        for a_, b_ in zip(bnd[:-1], bnd[1:]):
            seg_ = order[a_:b_]; w[seg_] = w[prng.permutation(seg_)]
        for sd in SEEDS:
            r_ = one(rh, Rh, xh, sh, w, "2004-01-02", "2021-12-31", sd, 0, WINS, {}, arm); r_["perm"] = pi; plc.append(r_)
    log("placebo", arm, "done")
DP = pd.DataFrame(plc); DP.to_csv(f"{H}/runs_placebo.csv", index=False)
rp, Rp, xp, sp = cands([n for n in st.meta["names"] if n.startswith("EDGEP:")], "2022-01-03", str(days[-1]), str(days[-1])); log("prod candidates", len(rp))
WP = {a: weights(rp, a) for a in ("BASE", "HAR", "ATR")}; recs = []
for arm in ("BASE", "HAR", "ATR"):
    for sd in SEEDS:
        for off in OFFS:
            recs.append(one(rp, Rp, xp, sp, WP[arm], "2022-01-03", str(days[-1]), sd, off, {"HOLDOUT": ("2022-01-03", str(days[-1]))}, {"Y2022": ("2022-01-01", "2022-12-31")}, arm))
DQ = pd.DataFrame(recs); DQ.to_csv(f"{H}/runs_prod.csv", index=False)


def paired(df, w, arm):
    a = df[df.arm == arm].sort_values(["seed", "off"]).reset_index(drop=True); b_ = df[df.arm == "BASE"].sort_values(["seed", "off"]).reset_index(drop=True)
    return {"sharpe_better": int((a[f"{w}_sharpe"] > b_[f"{w}_sharpe"]).sum()), "runs": int(len(a)),
            "sharpe_med": [round(float(a[f"{w}_sharpe"].median()), 3), round(float(b_[f"{w}_sharpe"].median()), 3)],
            "d_sharpe_med": round(float((a[f"{w}_sharpe"] - b_[f"{w}_sharpe"]).median()), 3),
            "d_maxdd_med": round(float((a[f"{w}_maxdd"] - b_[f"{w}_maxdd"]).median()), 2), "maxdd_med": [round(float(a[f"{w}_maxdd"].median()), 2), round(float(b_[f"{w}_maxdd"].median()), 2)],
            "d_cagr_med": round(float((a[f"{w}_cagr"] - b_[f"{w}_cagr"]).median()), 2), "cagr_med": [round(float(a[f"{w}_cagr"].median()), 2), round(float(b_[f"{w}_cagr"].median()), 2)],
            "gross_used_med": round(float(a.slots_used.median()), 3)}


b0 = DH[(DH.arm == "BASE") & (DH.off == 0)].set_index("seed"); verdict = {}
for arm, h in (("HAR", "H1"), ("ATR", "H2")):
    pm, pv_ = paired(DH, "MINE", arm), paired(DH, "VERIFY", arm); ph = paired(DQ, "HOLDOUT", arm)
    pl = {}
    for w in WINS:
        P = DP[DP.arm == arm]; dist = [float((g.set_index("seed")[f"{w}_sharpe"] - b0[f"{w}_sharpe"]).median()) for _, g in P.groupby("perm")]
        a0 = DH[(DH.arm == arm) & (DH.off == 0)].set_index("seed"); real = float((a0[f"{w}_sharpe"] - b0[f"{w}_sharpe"]).median())
        pl[w] = {"real_d_sharpe_off0": round(real, 3), "placebo": [round(x, 3) for x in sorted(dist)], "p90": round(float(np.quantile(dist, 0.9)), 3), "above_p90": bool(real > np.quantile(dist, 0.9))}
    crisis = {w: {"arm_med": round(float(DH[DH.arm == arm][f"{w}_ret"].median()), 2), "BASE_med": round(float(DH[DH.arm == "BASE"][f"{w}_ret"].median()), 2),
                  "arm_dd": round(float(DH[DH.arm == arm][f"{w}_maxdd"].median()), 2), "BASE_dd": round(float(DH[DH.arm == "BASE"][f"{w}_maxdd"].median()), 2)} for w in CRI}
    stop_q = arm == "HAR" and Q["HAR"] > 0.95 * Q["ATR"]
    stop_a = pm["d_sharpe_med"] < 0.05
    if stop_q or stop_a:
        vd = "NULL (first-test STOP" + (": HAR not ≥ 5 % better QLIKE" if stop_q else "") + (": MINE ΔSharpe < +0.05" if stop_a else "") + ")"
    elif all(p["d_sharpe_med"] >= 0.10 and p["sharpe_better"] >= 40 and p["d_maxdd_med"] >= 0 for p in (pm, pv_)) and all(pl[w]["above_p90"] for w in WINS):
        vd = "BETTER"
    elif all(p["sharpe_better"] <= 10 for p in (pm, pv_)):
        vd = "WORSE"
    else:
        vd = "NO_CLEAR_DIFFERENCE"
    res[h] = {"arm": arm, "MINE": pm, "VERIFY": pv_, "HOLDOUT_prod": ph, "placebo": pl, "crisis": crisis, "verdict": vd}; verdict[h] = vd
    log(h, arm, vd, pm, pv_, "HOLDOUT", ph, pl)
res["BASE"] = {w: {"sharpe_med": round(float(DH[DH.arm == "BASE"][f"{w}_sharpe"].median()), 3), "maxdd_med": round(float(DH[DH.arm == "BASE"][f"{w}_maxdd"].median()), 2),
                   "cagr_med": round(float(DH[DH.arm == "BASE"][f"{w}_cagr"].median()), 2)} for w in WINS}
res["yearly_median_ret"] = {arm: {**pd.DataFrame(list(DH[DH.arm == arm].yearly)).median().round(2).to_dict(), **pd.DataFrame(list(DQ[DQ.arm == arm].yearly)).median().round(2).to_dict()} for arm in ("BASE", "HAR", "ATR")}
res["verdict"] = verdict
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done", verdict)
