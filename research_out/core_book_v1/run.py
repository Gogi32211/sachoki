"""CORE_BOOK_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/core_book_v1/run.py <seal16>
Engine (sim, account, seg) copied verbatim from research_out/regime_expo_v1/run.py (seal 5f23e076021c7a71)."""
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


def account(rows, R, xbar, sec_id, limit, cal_lo, cal_hi, seed, offset):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]
    rng = np.random.default_rng(seed); tb = rng.random(len(rows)); o = np.lexsort((tb, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    booked = 1.0; open_ = {}; by_exit = {}; held = set(); secv = {}; curve = np.full(cal_hi - cal_lo + 1, np.nan); used = []
    trims = 0
    def close_pos(k, ret):
        nonlocal booked
        p = open_.pop(k); booked += p[1] * ret / 100.0; secv[p[3]] -= p[2]; held.discard(p[4])
    for t in range(cal_lo + offset, cal_hi + 1):
        for k in by_exit.pop(t, ()):
            if k in open_:
                close_pos(k, R[k])
        L = int(limit[t])
        if len(open_) > L:
            ks = list(open_); rng.shuffle(ks)
            for k in ks[: len(open_) - L]:
                j = min(open_[k][5] + 1, xbar[k]); e0 = o_[rows[k] + 1]
                close_pos(k, (o_[j] / (e0 * (1 + S)) - 1 - S) * 100); trims += 1
        same_day = []
        for k in o[starts[t - cal_lo]:starts[t - cal_lo + 1]]:
            if len(open_) >= L:
                break
            if tkr[k] in held:
                continue
            val = booked / 10; s_ = sec_id[k]
            if secv.get(s_, 0.0) + val > MAX_SEC * booked + 1e-12:
                continue
            e0 = o_[rows[k] + 1]; sh = val / e0
            open_[k] = [sh, sh * e0 * (1 + S), val, s_, tkr[k], rows[k] + 1]; held.add(tkr[k]); secv[s_] = secv.get(s_, 0.0) + val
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
        curve[t - cal_lo] = booked - bs + mv; used.append(len(open_))
    return curve, float(np.mean(used)), trims


def seg(curve, cal_lo, lo, hi):
    i0 = max(np.searchsorted(days, lo) - cal_lo, 0); i1 = np.searchsorted(days, hi, side="right") - cal_lo
    C = curve[i0:i1]; C = C[np.isfinite(C)]
    if len(C) < 30:
        return None
    r = C[1:] / C[:-1] - 1; yrs = len(C) / 252
    return {"sharpe": float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan, "maxdd": float((C / np.maximum.accumulate(C) - 1).min() * 100),
            "cagr": float(((C[-1] / C[0]) ** (1 / yrs) - 1) * 100), "ret": float((C[-1] / C[0] - 1) * 100)}


st = Store.get(); days = np.asarray(st.days); N = st.N; day = np.asarray(st.day).astype(np.int64); D = len(days); tid_all = np.asarray(st.tid)
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); assert bk.n == N
Dd = bk.D; he = bk.horizon_end; c = bk.c; o_ = bk.o
smap = json.load(open(os.path.join(ROOT, "data", "sector_map.json"))); sym = bk.B.sym.astype(str).str.split("~").str[0].to_numpy()
rs = np.asarray(st.dense_arr("C:rs"))
A = np.asarray(st.Akind["book60"], np.float64)
TEN = np.full(D, 10)
px = {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            px[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(px).sort_index(); rv = (np.log(spy).diff().rolling(20).std() * np.sqrt(252)).reindex(days).ffill().to_numpy()
VT = np.r_[10, np.where(np.isfinite(rv), np.round(10 * np.clip(0.16 / np.maximum(rv, 1e-9), 0.3, 1.0)), 10).astype(int)[:-1]]


def elig(r, lo, hi, he_max):
    return r[bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= lo) & (Dd[r] <= hi) & (he[r] <= he_max) & (r + 1 < bk.ends_of[r])]


def prep(r):
    R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
    k = np.isfinite(R); r, R, XB = r[k], R[k], XB[k]
    sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[r]]); _, sec_id = np.unique(sec, return_inverse=True)
    return r, R, r + XB, sec_id


SIG = default_signals()
SR = {s: elig(st.atom_rows(s), "2004-01-02", "2021-09-30", "2021-12-31") for s in SIG}
# ── A2 selection on MINE only (purged: horizon inside MINE) ──
sel = {}
for s, r in SR.items():
    m = r[(he[r] <= "2012-12-31") & np.isfinite(A[r])]
    if len(m) == 0:
        sel[s] = {"n_mine": 0, "take": False}; continue
    dm = pd.Series(A[m]).groupby(day[m]).mean(); yrs = dm.groupby(days[dm.index.to_numpy()].astype("U4")).mean()
    take = bool(len(m) >= 300 and dm.mean() > 0 and (yrs > 0).sum() >= 6)
    sel[s] = {"n_mine": int(len(m)), "mine_daymean_A": round(float(dm.mean()), 3), "mine_years_pos": f"{int((yrs > 0).sum())}/{len(yrs)}", "take": take}
CORE = [s for s in SIG if sel[s]["take"]]
log("A2 core", len(CORE), CORE)
json.dump({"A2_setups": CORE, "selection": sel, "at": time.strftime("%FT%T")}, open(f"{H}/SELECTION.json", "w"), indent=1, ensure_ascii=False)
u = lambda names: np.unique(np.concatenate([SR[s] for s in names])) if names else np.array([], np.int64)
ALL = u(SIG); C2 = u(CORE)
STREAMS = {"BASE": ALL, "A1_RS": ALL[rs[ALL] == 1], "A2_MINECORE": C2, "A3_CORE_RS": C2[rs[C2] == 1]}
PREP = {k: prep(v) for k, v in STREAMS.items()}
log("streams", {k: len(v[0]) for k, v in PREP.items()})
WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31")}
CRI = {"GFC": ("2007-10-01", "2009-06-30"), "Y2008": ("2008-01-01", "2008-12-31"), "COVID": ("2020-02-19", "2020-04-30"), "Y2020": ("2020-01-01", "2020-12-31")}


def one(P, limit, lo, hi, sd, off, wins, cri, arm):
    rows, R, xb, sec = P
    cal_lo, cal_hi = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right") - 1)
    cv, mu, _ = account(rows, R, xb, sec, limit, cal_lo, cal_hi, sd, off)
    rec = {"arm": arm, "seed": sd, "off": off, "slots_used": round(mu, 2)}
    for w, (a, b) in {**wins, **cri}.items():
        m = seg(cv, cal_lo, a, b)
        if m:
            rec.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
    rec["yearly"] = {y: round(m["ret"], 2) for y in range(int(lo[:4]), int(hi[:4]) + 1) if (m := seg(cv, cal_lo, f"{y}-01-01", f"{y}-12-31"))}
    return rec


recs = []
for arm, P in PREP.items():
    for sd in SEEDS:
        for off in OFFS:
            recs.append(one(P, TEN, "2004-01-02", "2021-12-31", sd, off, WINS, CRI, arm))
    log("arm", arm)
for sd in SEEDS:
    for off in OFFS:
        recs.append(one(PREP["A3_CORE_RS"], VT, "2004-01-02", "2021-12-31", sd, off, WINS, CRI, "A3_plus_VT"))
DH = pd.DataFrame(recs); DH.to_csv(f"{H}/runs_hist.csv", index=False)
# ── size-matched placebo ──
prng = np.random.default_rng(SPEC["seed"] + 777); target = len(C2); plc = []; draws = []
tries = 0
while len(draws) < 10 and tries < 500:
    tries += 1; order = list(prng.permutation(SIG)); pick = []; n = 0
    for s in order:
        if n >= 0.85 * target:
            break
        pick.append(s); n = len(u(pick))
    if 0.85 * target <= n <= 1.15 * target and set(pick) != set(CORE):
        draws.append(pick)
log("placebo draws", len(draws), "tries", tries)
for i, pick in enumerate(draws):
    U = u(pick); P2, P3 = prep(U), prep(U[rs[U] == 1])
    for sd in SEEDS:
        a = one(P2, TEN, "2004-01-02", "2021-12-31", sd, 0, WINS, {}, "PL2"); a["draw"] = i; plc.append(a)
        b = one(P3, TEN, "2004-01-02", "2021-12-31", sd, 0, WINS, {}, "PL3"); b["draw"] = i; plc.append(b)
DP = pd.DataFrame(plc); DP.to_csv(f"{H}/runs_placebo.csv", index=False); log("placebo done")
# ── 2022-26 prod (A1 rule) ──
ep = [n for n in st.meta["names"] if n.startswith("EDGEP:")]
PA = elig(np.unique(np.concatenate([st.atom_rows(n) for n in ep])), "2022-01-03", str(days[-1]), str(days[-1]))
PRP = {"BASE": prep(PA), "A1_RS": prep(PA[rs[PA] == 1])}
rq = []
for arm, P in PRP.items():
    for sd in SEEDS:
        for off in OFFS:
            rq.append(one(P, TEN, "2022-01-03", str(days[-1]), sd, off, {"HOLDOUT": ("2022-01-03", str(days[-1]))}, {"Y2022": ("2022-01-01", "2022-12-31")}, arm))
DQ = pd.DataFrame(rq); DQ.to_csv(f"{H}/runs_prod.csv", index=False)


def paired(df, w, arm, base="BASE"):
    a = df[df.arm == arm].sort_values(["seed", "off"]).reset_index(drop=True); b = df[df.arm == base].sort_values(["seed", "off"]).reset_index(drop=True)
    return {"sharpe_better": int((a[f"{w}_sharpe"] > b[f"{w}_sharpe"]).sum()), "runs": int(len(a)),
            "sharpe_med": [round(float(a[f"{w}_sharpe"].median()), 3), round(float(b[f"{w}_sharpe"].median()), 3)],
            "d_maxdd_med": round(float((a[f"{w}_maxdd"] - b[f"{w}_maxdd"]).median()), 2), "maxdd_med": [round(float(a[f"{w}_maxdd"].median()), 2), round(float(b[f"{w}_maxdd"].median()), 2)],
            "d_cagr_med": round(float((a[f"{w}_cagr"] - b[f"{w}_cagr"]).median()), 2), "cagr_med": [round(float(a[f"{w}_cagr"].median()), 2), round(float(b[f"{w}_cagr"].median()), 2)],
            "slots_used_med": round(float(a.slots_used.median()), 2)}


res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "A2_setups": CORE, "selection": sel, "streams": {k: int(len(v[0])) for k, v in PREP.items()},
       "placebo_draws": draws}
b0 = DH[(DH.arm == "BASE") & (DH.off == 0)].set_index("seed")
verdict = {}
for arm in ("A1_RS", "A2_MINECORE", "A3_CORE_RS"):
    pm, pv = paired(DH, "MINE", arm), paired(DH, "VERIFY", arm)
    ok_v = pv["sharpe_better"] >= 40 and pv["d_maxdd_med"] >= -3 and pv["d_cagr_med"] > 0
    extra = {}
    if arm == "A1_RS":
        ok = ok_v and pm["sharpe_better"] >= 40 and pm["d_maxdd_med"] >= -3 and pm["d_cagr_med"] > 0
        extra["HOLDOUT"] = paired(DQ, "HOLDOUT", "A1_RS")
        extra["Y2022"] = {"arm": round(float(DQ[DQ.arm == "A1_RS"].Y2022_ret.median()), 2), "BASE": round(float(DQ[DQ.arm == "BASE"].Y2022_ret.median()), 2)}
    else:
        tag = "PL2" if arm == "A2_MINECORE" else "PL3"
        a0 = DH[(DH.arm == arm) & (DH.off == 0)].set_index("seed"); real = float((a0.VERIFY_sharpe - b0.VERIFY_sharpe).median())
        dist = [float((g.set_index("seed").VERIFY_sharpe - b0.VERIFY_sharpe).median()) for _, g in DP[DP.arm == tag].groupby("draw")]
        p90 = float(np.quantile(dist, 0.9)) if dist else np.nan
        extra["placebo"] = {"real_d_sharpe_off0": round(real, 3), "dist": [round(x, 3) for x in sorted(dist)], "p90": round(p90, 3), "above_p90": bool(dist and real > p90)}
        ok = ok_v and extra["placebo"]["above_p90"]
    if pv["sharpe_better"] < 25:
        vd = "STOP"
    elif ok:
        vd = "BETTER"
    elif pv["sharpe_better"] <= 10:
        vd = "WORSE"
    else:
        vd = "NO_CLEAR_DIFFERENCE"
    crisis = {w: {"arm": round(float(DH[DH.arm == arm][f"{w}_ret"].median()), 2), "BASE": round(float(DH[DH.arm == "BASE"][f"{w}_ret"].median()), 2),
                  "arm_dd": round(float(DH[DH.arm == arm][f"{w}_maxdd"].median()), 2), "BASE_dd": round(float(DH[DH.arm == "BASE"][f"{w}_maxdd"].median()), 2)} for w in CRI}
    res[arm] = {"MINE": pm, "VERIFY": pv, **extra, "crisis": crisis, "verdict": vd}; verdict[arm] = vd
    log(arm, vd, pv, extra.get("placebo"))
res["A3_plus_VT"] = {"MINE": paired(DH, "MINE", "A3_plus_VT"), "VERIFY": paired(DH, "VERIFY", "A3_plus_VT")}
res["BASE"] = {w: {"sharpe": round(float(DH[DH.arm == "BASE"][f"{w}_sharpe"].median()), 3), "maxdd": round(float(DH[DH.arm == "BASE"][f"{w}_maxdd"].median()), 2),
                   "cagr": round(float(DH[DH.arm == "BASE"][f"{w}_cagr"].median()), 2)} for w in WINS}
res["yearly_median_ret"] = {arm: pd.DataFrame(list(DH[DH.arm == arm].yearly)).median().round(2).to_dict() for arm in DH.arm.unique()}
res["verdict"] = verdict
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done", verdict)
