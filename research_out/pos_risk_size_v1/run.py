"""POS_RISK_SIZE_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/pos_risk_size_v1/run.py <seal16>"""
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
ATR_REF = float(SPEC["arms"]["ATR_REF"]); BAND = np.asarray(bk.band)

px = {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            px[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(px).sort_index(); ema = spy.ewm(span=200, adjust=False).mean()
SPYUP = np.r_[True, (spy.reindex(days).ffill() > ema.reindex(days).ffill()).to_numpy()[:-1]]       # t uses the close of t-1
LIM = np.full(D, 10)


def cands(names, lo, hi, he_max):
    r = np.unique(np.concatenate([st.atom_rows(n) for n in names]))
    r = r[bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= lo) & (Dd[r] <= hi) & (he[r] <= he_max) & (r + 1 < bk.ends_of[r])]
    R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
    k = np.isfinite(R); r, R, XB = r[k], R[k], XB[k]
    sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[r]]); _, sec_id = np.unique(sec, return_inverse=True)
    w = np.minimum(ATR_REF / bk.atrp[r], 2.0)
    return r, R, r + XB, sec_id, w


def account(rows, R, xbar, sec_id, wts, cal_lo, cal_hi, seed, offset):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]; small = BAND[rows] == 0
    rng = np.random.default_rng(seed); tb = rng.random(len(rows)); o = np.lexsort((tb, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    booked = 1.0; open_ = {}; by_exit = {}; held = set(); secv = {}; curve = np.full(cal_hi - cal_lo + 1, np.nan); used = []; gross = []; smv = []
    inv = 0.0
    def close_pos(k, ret):
        nonlocal booked, inv
        p = open_.pop(k); booked += p[1] * ret / 100.0; secv[p[3]] -= p[2]; held.discard(p[4]); inv -= p[2]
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
            val = min(booked / 10 * wts[k], booked - inv)
            if val < 0.01 * booked:
                continue
            s_ = sec_id[k]
            if secv.get(s_, 0.0) + val > MAX_SEC * booked + 1e-12:
                continue
            e0 = o_[rows[k] + 1]; sh = val / e0
            open_[k] = [sh, sh * e0 * (1 + S), val, s_, tkr[k], rows[k] + 1]; held.add(tkr[k]); secv[s_] = secv.get(s_, 0.0) + val; inv += val
            if int(xd[k]) <= t:
                same_day.append(k)
            else:
                by_exit.setdefault(int(xd[k]), []).append(k)
        for k in same_day:
            close_pos(k, R[k])
        mv = 0.0; bs = 0.0; ms = 0.0
        for k, p in open_.items():
            j = p[5]
            while j < xbar[k] and day[j + 1] <= t:
                j += 1
            p[5] = j; v = p[0] * c[j]; mv += v; bs += p[1]
            if small[k]:
                ms += v
        cv = booked - bs + mv; curve[t - cal_lo] = cv; used.append(len(open_)); gross.append(mv / cv if cv > 0 else np.nan)
        if mv > 0:
            smv.append(ms / mv)
    return curve, float(np.mean(used)), float(np.nanmean(gross)), float(np.mean(smv)) if smv else np.nan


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


def one(rows, R, xb, sec, wts, lo, hi, sd, off, wins, cri, arm):
    cal_lo, cal_hi = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right") - 1)
    cv, mu, gr, sm = account(rows, R, xb, sec, wts, cal_lo, cal_hi, sd, off)
    rec = {"arm": arm, "seed": sd, "off": off, "slots_used": round(mu, 2), "gross": round(gr, 3), "small_share": round(sm, 3)}
    for w, (a, b) in {**wins, **cri}.items():
        m = seg(cv, cal_lo, a, b)
        if m:
            rec.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
    rr = cv[1:] / cv[:-1] - 1; up = SPYUP[cal_lo + 1: cal_hi + 1]; f = np.isfinite(rr)
    rec["spy_up_ann"] = round(float(np.nanmean(rr[f & up]) * 252 * 100), 2); rec["spy_dn_ann"] = round(float(np.nanmean(rr[f & ~up]) * 252 * 100), 2)
    rec["yearly"] = {y: round(m["ret"], 2) for y in range(int(lo[:4]), int(hi[:4]) + 1) if (m := seg(cv, cal_lo, f"{y}-01-01", f"{y}-12-31"))}
    return rec


res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "ATR_REF": ATR_REF}
rh, Rh, xh, sh, wh = cands(default_signals(), "2004-01-02", "2021-09-30", "2021-12-31"); log("hist candidates", len(rh), "w mean", round(float(wh.mean()), 3))
ARMS = {"BASE": np.ones(len(rh)), "R1_INV_ATR": wh}
recs = []
for arm, W_ in ARMS.items():
    for sd in SEEDS:
        for off in OFFS:
            recs.append(one(rh, Rh, xh, sh, W_, "2004-01-02", "2021-12-31", sd, off, WINS, CRI, arm))
    log("arm", arm, "done")
DH = pd.DataFrame(recs); DH.to_csv(f"{H}/runs_hist.csv", index=False)
prng = np.random.default_rng(SPEC["seed"] + 999); plc = []
for p_i in range(10):
    wp = wh[prng.permutation(len(wh))]
    for sd in SEEDS:
        r_ = one(rh, Rh, xh, sh, wp, "2004-01-02", "2021-12-31", sd, 0, WINS, {}, "R1_INV_ATR"); r_["perm"] = p_i; plc.append(r_)
log("placebo done")
DP = pd.DataFrame(plc); DP.to_csv(f"{H}/runs_placebo.csv", index=False)
rp, Rp, xp, sp, wpd = cands([n for n in st.meta["names"] if n.startswith("EDGEP:")], "2022-01-03", str(days[-1]), str(days[-1])); log("prod candidates", len(rp))
recs = []
for arm, W_ in {"BASE": np.ones(len(rp)), "R1_INV_ATR": wpd}.items():
    for sd in SEEDS:
        for off in OFFS:
            recs.append(one(rp, Rp, xp, sp, W_, "2022-01-03", str(days[-1]), sd, off, {"HOLDOUT": ("2022-01-03", str(days[-1]))}, {"Y2022": ("2022-01-01", "2022-12-31")}, arm))
DQ = pd.DataFrame(recs); DQ.to_csv(f"{H}/runs_prod.csv", index=False)
res["candidates"] = {"hist": int(len(rh)), "prod": int(len(rp))}


def paired(df, w, arm):
    a = df[df.arm == arm].sort_values(["seed", "off"]).reset_index(drop=True); b = df[df.arm == "BASE"].sort_values(["seed", "off"]).reset_index(drop=True)
    return {"sharpe_better": int((a[f"{w}_sharpe"] > b[f"{w}_sharpe"]).sum()), "runs": int(len(a)),
            "sharpe_med": [round(float(a[f"{w}_sharpe"].median()), 3), round(float(b[f"{w}_sharpe"].median()), 3)],
            "d_sharpe_med": round(float((a[f"{w}_sharpe"] - b[f"{w}_sharpe"]).median()), 3),
            "d_maxdd_med": round(float((a[f"{w}_maxdd"] - b[f"{w}_maxdd"]).median()), 2), "maxdd_med": [round(float(a[f"{w}_maxdd"].median()), 2), round(float(b[f"{w}_maxdd"].median()), 2)],
            "d_cagr_med": round(float((a[f"{w}_cagr"] - b[f"{w}_cagr"]).median()), 2), "cagr_med": [round(float(a[f"{w}_cagr"].median()), 2), round(float(b[f"{w}_cagr"].median()), 2)],
            "gross_med": [round(float(a.gross.median()), 3), round(float(b.gross.median()), 3)], "small_share_med": [round(float(a.small_share.median()), 3), round(float(b.small_share.median()), 3)],
            "spy_up_ann_med": [round(float(a.spy_up_ann.median()), 2), round(float(b.spy_up_ann.median()), 2)], "spy_dn_ann_med": [round(float(a.spy_dn_ann.median()), 2), round(float(b.spy_dn_ann.median()), 2)]}


arm = "R1_INV_ATR"
b0 = DH[(DH.arm == "BASE") & (DH.off == 0)].set_index("seed"); a0 = DH[(DH.arm == arm) & (DH.off == 0)].set_index("seed")
pm, pv = paired(DH, "MINE", arm), paired(DH, "VERIFY", arm); ph = paired(DQ, "HOLDOUT", arm)
pl = {}
for w in WINS:
    dist = [float((g.set_index("seed")[f"{w}_sharpe"] - b0[f"{w}_sharpe"]).median()) for _, g in DP.groupby("perm")]
    real = float((a0[f"{w}_sharpe"] - b0[f"{w}_sharpe"]).median())
    pl[w] = {"real_d_sharpe_off0": round(real, 3), "placebo": [round(x, 3) for x in sorted(dist)], "p90": round(float(np.quantile(dist, 0.9)), 3), "above_p90": bool(real > np.quantile(dist, 0.9)),
             "placebo_d_maxdd_med": round(float(np.median([(g.set_index("seed")[f"{w}_maxdd"] - b0[f"{w}_maxdd"]).median() for _, g in DP.groupby("perm")])), 2)}
crisis = {w: {"arm_med": round(float(DH[DH.arm == arm][f"{w}_ret"].median()), 2), "BASE_med": round(float(DH[DH.arm == "BASE"][f"{w}_ret"].median()), 2),
              "arm_dd": round(float(DH[DH.arm == arm][f"{w}_maxdd"].median()), 2), "BASE_dd": round(float(DH[DH.arm == "BASE"][f"{w}_maxdd"].median()), 2)} for w in CRI}
crisis["Y2022"] = {"arm_med": round(float(DQ[DQ.arm == arm]["Y2022_ret"].median()), 2), "BASE_med": round(float(DQ[DQ.arm == "BASE"]["Y2022_ret"].median()), 2)}
if pm["sharpe_better"] < 25:
    vd = "STOP"
elif all(p["sharpe_better"] >= 40 and p["d_maxdd_med"] >= 3 for p in (pm, pv)) and all(pl[w]["above_p90"] for w in WINS):
    vd = "BETTER"
elif all(p["sharpe_better"] <= 10 for p in (pm, pv)):
    vd = "WORSE"
else:
    vd = "NO_CLEAR_DIFFERENCE"
res[arm] = {"MINE": pm, "VERIFY": pv, "HOLDOUT": ph, "placebo": pl, "crisis": crisis, "verdict": vd}
log(arm, vd, "\nMINE", pm, "\nVERIFY", pv, "\nHOLDOUT", ph, "\nplacebo", pl, "\ncrisis", crisis)
res["yearly_median_ret"] = {a_: {**pd.DataFrame(list(DH[DH.arm == a_].yearly)).median().round(2).to_dict(), **pd.DataFrame(list(DQ[DQ.arm == a_].yearly)).median().round(2).to_dict()} for a_ in ("BASE", arm)}
res["verdict"] = {arm: vd}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done", vd)
