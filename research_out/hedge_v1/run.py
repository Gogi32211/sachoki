"""HEDGE_V1 — sealed account-level run (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/hedge_v1/run.py <seal16>"""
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

# ── regime / SPY inputs (known at the close of t−1) ──
po, pc = {}, {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            po[os.path.basename(p)[:10]] = r["o"]; pc[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(pc).sort_index(); spo = pd.Series(po).sort_index(); log("SPY", len(spy), spy.index[0], spy.index[-1])
ema = spy.ewm(span=200, adjust=False).mean(); rv = np.log(spy).diff().rolling(20).std() * np.sqrt(252)
spy_c = spy.reindex(days).to_numpy(float); spy_o = spo.reindex(days).to_numpy(float)
assert np.isfinite(spy_c).mean() > 0.999 and np.isfinite(spy_o).mean() > 0.999, "SPY not aligned to lake days"
spy_c = pd.Series(spy_c).ffill().to_numpy(); spy_o = np.where(np.isfinite(spy_o), spy_o, spy_c)
ema_d = ema.reindex(days).ffill().to_numpy(); rv_d = rv.reindex(days).ffill().to_numpy()
OFF = np.r_[False, (spy_c < ema_d)[:-1]]                                   # risk-off on t = SPY < EMA200 at the close of t−1
vt = np.where(np.isfinite(rv_d), np.round(10 * np.clip(0.16 / np.maximum(rv_d, 1e-9), 0.3, 1.0)), 10).astype(int)
LIMIT = {"BASE": np.full(D, 10), "VT": np.r_[10, vt[:-1]].astype(int)}
s_cc = np.r_[np.nan, spy_c[1:] / spy_c[:-1] - 1]; s_gap = np.r_[np.nan, spy_o[1:] / spy_c[:-1] - 1]; s_in = spy_c / spy_o - 1
log("risk-off share 2004-21", round(float(OFF[np.searchsorted(days, "2004-01-02"):np.searchsorted(days, "2022-01-01")].mean()), 3))


def cands(names, lo, hi, he_max):
    r = np.unique(np.concatenate([st.atom_rows(n) for n in names]))
    r = r[bk.ok[r] & np.isfinite(bk.atrp[r]) & (Dd[r] >= lo) & (Dd[r] <= hi) & (he[r] <= he_max) & (r + 1 < bk.ends_of[r])]
    R, XB, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, r, bk.ends_of, S, 1, 0.15, 1, 0, 0)
    k = np.isfinite(R); r, R, XB = r[k], R[k], XB[k]
    sec = np.array([smap.get(s, "?" + s) or "?" + s for s in sym[r]]); _, sec_id = np.unique(sec, return_inverse=True)
    return r, R, r + XB, sec_id


def account(rows, R, xbar, sec_id, limit, cal_lo, cal_hi, seed, offset):
    ent = day[rows + 1]; xd = day[xbar]; tkr = tid_all[rows]
    rng = np.random.default_rng(seed); tb = rng.random(len(rows)); o = np.lexsort((tb, ent)); starts = np.searchsorted(ent[o], np.arange(cal_lo, cal_hi + 2))
    booked = 1.0; open_ = {}; by_exit = {}; held = set(); secv = {}; curve = np.full(cal_hi - cal_lo + 1, np.nan); used = []; inv = np.full(cal_hi - cal_lo + 1, np.nan)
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
        curve[t - cal_lo] = booked - bs + mv; inv[t - cal_lo] = mv / curve[t - cal_lo]; used.append(len(open_))
    return curve, inv, float(np.mean(used)), trims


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


def overlay(curve, inv, cal_lo, always):
    """SPY hedge overlay on the daily account return (spec.hedge). Returns hedged curve, alpha term a_t, beta, h."""
    T = len(curve); gi = cal_lo + np.arange(T)
    r = np.r_[np.nan, curve[1:] / curve[:-1] - 1]
    s = s_cc[gi]; s2 = np.where(np.isfinite(r), s, np.nan)
    R_, S_ = pd.Series(r), pd.Series(s2)
    b = (R_.rolling(120, min_periods=60).cov(S_) / S_.rolling(120, min_periods=60).var()).shift(1).to_numpy()   # window ends t−1
    fb = np.r_[np.nan, inv[:-1]]
    beta = np.clip(np.where(np.isfinite(b), b, fb), 0.0, 1.5)
    on = np.ones(T, bool) if always else OFF[gi]
    h = np.where(on & np.isfinite(beta) & np.isfinite(curve), beta, 0.0)
    hp = np.r_[0.0, h[:-1]]
    g = -hp * s_gap[gi] - h * s_in[gi] - 0.0002 * np.abs(h - hp) - (0.003 / 252) * h
    E = np.full(T, np.nan); st0 = int(np.argmax(np.isfinite(curve))); E[st0] = curve[st0]
    for t in range(st0 + 1, T):
        E[t] = E[t - 1] * (1 + r[t] + (g[t] if np.isfinite(g[t]) else 0.0))
    a = r - beta * s
    return E, a, beta, h


def metrics(cv, cal_lo, lo, hi, wins, cri):
    out = {}
    for w, (a_, b_) in {**wins, **cri}.items():
        m = seg(cv, cal_lo, a_, b_)
        if m:
            out.update({f"{w}_{k}": round(x, 4) for k, x in m.items()})
    out["yearly"] = {y: round(m["ret"], 2) for y in range(int(lo[:4]), int(hi[:4]) + 1) if (m := seg(cv, cal_lo, f"{y}-01-01", f"{y}-12-31"))}
    return out


def run_block(rows, R, xb, sec, lo, hi, wins, cri, ft_win=None):
    cal_lo, cal_hi = int(np.searchsorted(days, lo)), int(np.searchsorted(days, hi, side="right") - 1)
    gi = cal_lo + np.arange(cal_hi - cal_lo + 1); recs = []
    for sd in SEEDS:
        for off in OFFS:
            cur = {}
            for book in ("BASE", "VT"):
                cv, inv, mu, tr = account(rows, R, xb, sec, LIMIT[book], cal_lo, cal_hi, sd, off)
                cur[book] = (cv, inv, mu)
            arms = {"BASE": (cur["BASE"][0], None), "VT": (cur["VT"][0], None)}
            for name, book, always in (("HEDGE", "BASE", False), ("HEDGE_ALWAYS", "BASE", True), ("VT_HEDGE", "VT", False)):
                E, a, beta, h = overlay(cur[book][0], cur[book][1], cal_lo, always)
                arms[name] = (E, (a, beta, h))
            for name, (cv, extra) in arms.items():
                rec = {"arm": name, "seed": sd, "off": off, "slots_used": round(cur["VT" if name.startswith("VT") else "BASE"][2], 2)}
                rec.update(metrics(cv, cal_lo, lo, hi, wins, cri))
                if extra is not None:
                    a, beta, h = extra; offm = OFF[gi] & np.isfinite(a)
                    rec["beta_med_riskoff"] = round(float(np.nanmedian(beta[offm])), 3) if offm.any() else None
                    rec["hedge_days_share"] = round(float((h > 0).mean()), 3)
                    for w, (a_, b_) in (ft_win or {}).items():
                        m = offm & (days[gi] >= a_) & (days[gi] <= b_)
                        rec[f"{w}_alpha_riskoff_ann"] = round(float(np.mean(a[m]) * 252 * 100), 3) if m.sum() > 20 else None
                        rec[f"{w}_riskoff_days"] = int(m.sum())
                recs.append(rec)
    return pd.DataFrame(recs)


res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T")}
rh, Rh, xh, sh = cands(default_signals(), "2004-01-02", "2021-09-30", "2021-12-31"); log("hist candidates", len(rh))
DH = run_block(rh, Rh, xh, sh, "2004-01-02", "2021-12-31", WINS, CRI, ft_win=WINS); DH.to_csv(f"{H}/runs_hist.csv", index=False); log("hist done")
rp, Rp, xp, sp = cands([n for n in st.meta["names"] if n.startswith("EDGEP:")], "2022-01-03", str(days[-1]), str(days[-1])); log("prod candidates", len(rp))
HO = {"HOLDOUT": ("2022-01-03", str(days[-1]))}
DQ = run_block(rp, Rp, xp, sp, "2022-01-03", str(days[-1]), HO, {"Y2022": ("2022-01-01", "2022-12-31"), "Y2025": ("2025-01-01", "2025-12-31")}, ft_win=HO)
DQ.to_csv(f"{H}/runs_prod.csv", index=False); log("prod done")
res["candidates"] = {"hist": int(len(rh)), "prod": int(len(rp))}


def paired(df, w, arm, ref):
    a = df[df.arm == arm].sort_values(["seed", "off"]).reset_index(drop=True); b = df[df.arm == ref].sort_values(["seed", "off"]).reset_index(drop=True)
    return {"vs": ref, "sharpe_better": int((a[f"{w}_sharpe"] > b[f"{w}_sharpe"]).sum()), "sharpe_worse": int((a[f"{w}_sharpe"] < b[f"{w}_sharpe"]).sum()), "runs": int(len(a)),
            "sharpe_med": [round(float(a[f"{w}_sharpe"].median()), 3), round(float(b[f"{w}_sharpe"].median()), 3)],
            "d_sharpe_med": round(float((a[f"{w}_sharpe"] - b[f"{w}_sharpe"]).median()), 3),
            "maxdd_med": [round(float(a[f"{w}_maxdd"].median()), 2), round(float(b[f"{w}_maxdd"].median()), 2)],
            "d_maxdd_med": round(float((a[f"{w}_maxdd"] - b[f"{w}_maxdd"]).median()), 2),
            "cagr_med": [round(float(a[f"{w}_cagr"].median()), 2), round(float(b[f"{w}_cagr"].median()), 2)],
            "d_cagr_med": round(float((a[f"{w}_cagr"] - b[f"{w}_cagr"]).median()), 2)}


H_ = DH[DH.arm == "HEDGE"]
ft = {w: round(float(H_[f"{w}_alpha_riskoff_ann"].median()), 3) for w in WINS}
res["first_test"] = {"alpha_riskoff_ann_pct_median": ft, "riskoff_days": {w: int(H_[f"{w}_riskoff_days"].median()) for w in WINS},
                     "beta_med_riskoff": round(float(H_.beta_med_riskoff.median()), 3), "hedge_days_share": round(float(H_.hedge_days_share.median()), 3),
                     "STOP": bool(ft["MINE"] <= 0)}
log("first test", res["first_test"])
cmp = {}
for arm, ref in (("HEDGE", "VT"), ("HEDGE", "BASE"), ("VT", "BASE"), ("HEDGE_ALWAYS", "BASE"), ("VT_HEDGE", "VT"), ("VT_HEDGE", "HEDGE")):
    cmp[f"{arm}_vs_{ref}"] = {w: paired(DH, w, arm, ref) for w in WINS}
    cmp[f"{arm}_vs_{ref}"]["HOLDOUT"] = paired(DQ, "HOLDOUT", arm, ref)
res["paired"] = cmp
pm, pv = cmp["HEDGE_vs_VT"]["MINE"], cmp["HEDGE_vs_VT"]["VERIFY"]
if res["first_test"]["STOP"]:
    vd = "STOP"
elif all(p["sharpe_better"] >= 40 and p["d_sharpe_med"] >= 0.10 and p["d_maxdd_med"] >= 0 for p in (pm, pv)):
    vd = "BETTER"
elif all(p["sharpe_worse"] >= 40 for p in (pm, pv)):
    vd = "WORSE"
else:
    vd = "NO_CLEAR_DIFFERENCE"
ARMS = ("BASE", "VT", "HEDGE", "HEDGE_ALWAYS", "VT_HEDGE")
res["arms_median"] = {arm: {w: {k: round(float(DH[DH.arm == arm][f"{w}_{k}"].median()), 3) for k in ("sharpe", "maxdd", "cagr")} for w in WINS} |
                      {"HOLDOUT": {k: round(float(DQ[DQ.arm == arm][f"HOLDOUT_{k}"].median()), 3) for k in ("sharpe", "maxdd", "cagr")}} for arm in ARMS}
res["crisis_median_ret_dd"] = {arm: {w: [round(float(DH[DH.arm == arm][f"{w}_ret"].median()), 2), round(float(DH[DH.arm == arm][f"{w}_maxdd"].median()), 2)] for w in CRI} |
                               {w: [round(float(DQ[DQ.arm == arm][f"{w}_ret"].median()), 2), round(float(DQ[DQ.arm == arm][f"{w}_maxdd"].median()), 2)] for w in ("Y2022", "Y2025")} for arm in ARMS}
res["yearly_median_ret"] = {arm: {**pd.DataFrame(list(DH[DH.arm == arm].yearly)).median().round(2).to_dict(), **pd.DataFrame(list(DQ[DQ.arm == arm].yearly)).median().round(2).to_dict()} for arm in ARMS}
res["verdict"] = vd
log("H1 HEDGE vs VT", vd, pm, pv)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done", vd)
