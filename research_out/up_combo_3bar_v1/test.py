"""UP_COMBO_3BAR_V1 — the sealed test: THREE-BAR combinations of EVENT-like signals (one on t-2 "@p2", one on t-1 "@p", one on t "@t"): mine on 2004-12 only, freeze ten, read ONCE on 2013-21.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/up_combo_mine_v1/test.py <seal16>     (RA_DRY=1 → outcomes replaced by seeded noise)
Outcome (strictly forward of t, the same for every row): y = 1 when in t+1 … t+20 a close >= close[t] + 2 x ATR14[t] comes before any close <= close[t] - 2 x ATR14[t];
0 when the lower barrier comes first; unknown (row left out) when neither is touched or the series ends. Money (descriptive): Book21 market excess M.
Helpers fake / level_label / windows_of / twoway / blocks / contrast are copied without a change from the reviewed research_out/code_level_cluster_v1/test.py."""
import os, sys, json, hashlib, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"


def fake(y_, m_, seed):
    r_ = np.random.default_rng(seed)
    return (np.where(np.isfinite(y_), (r_.random(len(y_)) < 0.15).astype(float), np.nan), np.where(np.isfinite(m_), r_.normal(0.0, 10.0, len(m_)), np.nan),
            r_.normal(0.5, 10.0, len(m_)))


SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); R2 = bk.R2; D = bk.D.astype(str); tk = bk.tk; c = bk.c
atr = bk.B.atr_14.to_numpy(float); ends_of = bk.ends_of.astype(np.int64)


@njit(cache=False)
def level_label(c, atr, rows, m, ends_of):
    out = np.full(len(rows), np.nan)
    for i in range(len(rows)):
        t = rows[i]
        if not (atr[t] > 0) or not (m[i] == m[i]): continue
        end = min(t + 21, ends_of[t]); up = m[i] + 2.0 * atr[t]; dn = m[i] - 2.0 * atr[t]
        for q in range(t + 1, end):
            if c[q] >= up: out[i] = 1.0; break
            if c[q] <= dn: out[i] = 0.0; break
    return out


def windows_of(rows):
    w = np.full(len(rows), "", dtype=object)
    for name in ("MINE", "VERIFY", "HOLDOUT"):
        w[bk.in_window(rows, *W[name])] = name
    return w


TW = []


def twoway(y, a, b):
    """residual of y after additive day (a) and cell (b) effects — alternating projections."""
    r = y - y.mean(); ca = np.maximum(np.bincount(a), 1); cb = np.maximum(np.bincount(b), 1); gap = np.inf; k = 0
    while k < 500 and gap > 1e-9:
        r = r - (np.bincount(a, r) / ca)[a]
        r = r - (np.bincount(b, r) / cb)[b]
        gap = float(np.abs(np.bincount(a, r) / ca).max()); k += 1   # cell means are 0 after the second step; the day means measure convergence
    TW.append({"sweeps": k, "max_abs_day_mean": gap})
    return r


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            st = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (st + np.arange(k)) % nd; i += k
    return I


def contrast(res, dcode, top, bot, pbar=None, nb=5000):
    """top-vs-bottom rung on a residual. pbar given → ratio (pbar + r_top) / (pbar + r_bot); else difference r_top − r_bot.
    Bounds: one-sided lower at ALPHA, stationary block bootstrap over event days (mean block 20) and plain day bootstrap; 95 % CI (block)."""
    m = top | bot
    if top.sum() < 50 or bot.sum() < 50: return {"n_top": int(top.sum()), "n_bot": int(bot.sum())}
    days, di = np.unique(dcode[m], return_inverse=True); nd = len(days)
    St = np.bincount(di, np.where(top[m], res[m], 0.0), nd); nt = np.bincount(di, top[m].astype(float), nd)
    Sb = np.bincount(di, np.where(bot[m], res[m], 0.0), nd); nb_ = np.bincount(di, bot[m].astype(float), nd)
    f = (lambda a_, b_: (pbar + a_) / (pbar + b_)) if pbar is not None else (lambda a_, b_: a_ - b_)
    est = float(f(St.sum() / nt.sum(), Sb.sum() / nb_.sum()))
    rng = np.random.default_rng(SEED); I = blocks(nd, nb, 20, rng); J = rng.integers(0, nd, (nb, nd))
    out = {"n_top": int(top.sum()), "n_bot": int(bot.sum()), "days": int(nd), "est": round(est, 4)}
    for nm, K in (("block", I), ("day", J)):
        with np.errstate(invalid="ignore", divide="ignore"):
            bs = f(St[K].sum(1) / nt[K].sum(1), Sb[K].sum(1) / nb_[K].sum(1))
        bs = bs[np.isfinite(bs)]
        out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * ALPHA)), 4)
        if nm == "block": out["CI95"] = [round(float(np.percentile(bs, 2.5)), 4), round(float(np.percentile(bs, 97.5)), 4)]
    return out



R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet"); row = R.row.to_numpy(np.int64); nR = len(R)
assert (D[row] == R.d.to_numpy()).all() and (bk.B.sym.to_numpy()[row].astype(str) == R.sym.to_numpy()).all(), "rows.parquet does not match the frame"
win = windows_of(row); dA = D[row]; dcode = pd.factorize(pd.Series(dA), sort=True)[0]; yr = pd.Series(dA).str[:4].astype(int).to_numpy(); tkA = tk[row]
aq = np.searchsorted(bk.qs, bk.atrp[row]); bd = bk.band[row]
cell = ((((yr - 2000) * 5 + aq) * 3 + bd) * 5 + R.pbk.to_numpy().astype(int)) * 5 + R.rbk.to_numpy().astype(int)
Y = level_label(c, atr, row, c[row].astype(np.float64), ends_of); MN = np.where(bk.ok[row], M2[row], np.nan)
if DRY: Y, MN, _ = fake(Y, MN, 3)
log("rows", nR, "| label known", int(np.isfinite(Y).sum()), "| P(up) %", round(100 * float(np.nanmean(Y)), 2), "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")})
del bk, M2, R2, c, atr, ends_of, D; gc.collect()
STORES = []; NAMES = []; KIND = []; OFF = [0]
for kd, tag in ((0, "t"), (1, "p"), (2, "p2")):                                     # 0 = t, 1 = t-1, 2 = t-2
    nm_ = json.load(open(f"{H}/data/atoms_{tag}.json")); STORES.append((np.load(f"{H}/data/idx_{tag}.npy", mmap_mode="r"), np.load(f"{H}/data/ip_{tag}.npy")))
    NAMES += [x + f" @{tag}" for x in nm_]; KIND += [kd] * len(nm_); OFF.append(OFF[-1] + len(nm_))
KIND = np.array(KIND, np.int8); NA = len(NAMES)


def rows_of(j):
    kd = int(KIND[j]); ix, ip = STORES[kd]; q = j - OFF[kd]; return np.asarray(ix[ip[q]:ip[q + 1]])


import re
# pre-seal review: the ↑ ↓ arrow marks were themselves selected on 2004-12 outcomes and already read on 2013-21 → not minable here
BANNED = np.array([bool(re.match(r"^T\|TZ (1D|1H|4H|W|M)\|.*[↑↓] @(t|p|p2)$", x)) for x in NAMES]); FITTED = ("shape_arrow", "⟲ROW", "TOP·58", "TURN·58")
P = SPEC["mining"]; MIN_N, MIN_E, TOP1, MAX_S, TOP2, N_PICK = P["min_events"], P["min_effect"], P["singles_pool"], P["singles_kept"], P["pairs_for_triples"], P["n_frozen"]
if DRY and os.environ.get("RA_DRY_LOOSE") == "1": MIN_E = -1.0        # rehearsal only: let ten noise combinations through so that the verify path is exercised too
RES = {"study": "UP_COMBO_3BAR_V1", "seal": SEAL, "alpha": ALPHA, "rows": int(nR), "atoms": NA, "base_P_up_%": {w_: round(100 * float(np.nanmean(Y[win == w_])), 2) for w_ in ("MINE", "VERIFY", "HOLDOUT")}}


def full_mask(combo):
    m = np.zeros(nR, bool); m[rows_of(combo[0])] = True
    for j in combo[1:]:
        b = np.zeros(nR, bool); b[rows_of(j)] = True; m &= b
    return m


def run(y, tag, nb):
    """mine on MINE, freeze, read VERIFY / HOLDOUT. Everything that selects uses MINE rows only."""
    live = (win != "") & np.isfinite(y); ry = np.full(nR, np.nan)
    _, a = np.unique(dcode[live], return_inverse=True); _, b = np.unique(cell[live], return_inverse=True); ry[live] = twoway(y[live], a, b)
    pm = np.flatnonzero(live & (win == "MINE")); N = len(pm); mi = np.full(nR, -1, np.int64); mi[pm] = np.arange(N)
    r = ry[pm]; r = r - r.mean(); _, dm = np.unique(dcode[pm], return_inverse=True); ND = int(dm.max()) + 1; h1 = yr[pm] <= 2008

    def stat(bm):
        n = int(bm.sum())
        if n < MIN_N or n > N - MIN_N: return None
        x = r[bm]; s = float(x.sum()); ds = np.bincount(dm[bm], x, ND); e = s / n + s / (N - n)          # arm minus rest (the residual sums to 0 over MINE)
        a1 = bm & h1; a2 = bm & ~h1; rss = float(np.sqrt((ds ** 2).sum()))
        if a1.sum() < 200 or a2.sum() < 200 or rss < 1e-6: return None                                # rss ~ 0: a day-constant atom (its day sums vanish after day-demeaning)
        return n, e, s / rss, float(r[a1].mean()), float(r[a2].mean())                                 # halves: mean residual of the arm (sign = sign of arm minus rest)

    def mmask(j):
        p_ = mi[rows_of(j)]; bm = np.zeros(N, bool); bm[p_[p_ >= 0]] = True; return bm

    S1 = []
    for j in range(NA):
        if BANNED[j]: continue
        st = stat(mmask(j))
        if st is not None and st[2] > 0: S1.append((st[2], j, st))
    S1.sort(key=lambda x: -x[0]); kept, masks, kk = [], [], []
    for kind in (2, 1, 0):                                                                             # the best event signals of each bar, near-identical marks dropped (Jaccard > 0.8)
        k0 = len(kept)
        for t_, j, st in [x for x in S1 if KIND[x[1]] == kind][:TOP1]:
            bm = mmask(j)
            if any((bm & q).sum() / max((bm | q).sum(), 1) > 0.8 for q in masks[k0:]): continue
            kept.append((j, st)); masks.append(bm); kk.append(kind)
            if len(kept) - k0 >= MAX_S: break
    kk = np.array(kk); I2, I1, I0 = (np.flatnonzero(kk == k) for k in (2, 1, 0))
    log(tag, "singles with a positive t", len(S1), "| kept t-2 / t-1 / t:", len(I2), len(I1), len(I0))
    same = lambda a_, b_: (masks[a_] & masks[b_]).sum() / max((masks[a_] | masks[b_]).sum(), 1) > 0.8
    PA, PB = [], []
    for a_ in I2:
        for b_ in I1:
            if not same(a_, b_):
                st = stat(masks[a_] & masks[b_]); PA.append(((a_, b_), st[2] if st else -9))
    for a_ in I1:
        for b_ in I0:
            if not same(a_, b_):
                st = stat(masks[a_] & masks[b_]); PB.append(((a_, b_), st[2] if st else -9))
    PA.sort(key=lambda x: -x[1]); PB.sort(key=lambda x: -x[1])
    C, seen = [], set()
    for pairs_, third in ((PA[:TOP2], I0), (PB[:TOP2], I2)):                                             # every candidate = one event on each of t-2, t-1, t
        for (a_, b_), _ in pairs_:
            pb = masks[a_] & masks[b_]
            for c_ in third:
                key = tuple(sorted((a_, b_, c_)))
                if key in seen or same(c_, a_) or same(c_, b_): continue
                seen.add(key); st = stat(pb & masks[c_])
                if st is not None: C.append((tuple(kept[x][0] for x in key), st))
    ok = [(cb, st) for cb, st in C if st[1] >= MIN_E and st[3] > 0 and st[4] > 0]
    ok.sort(key=lambda x: -x[1][2])
    log(tag, "candidates evaluated", len(C), "| passing the MINE filters", len(ok))
    chosen, cm = [], []
    for cb, st in ok:
        bm = np.ones(N, bool)
        for j in cb: bm &= mmask(j)
        if any((bm & q).sum() / max((bm | q).sum(), 1) > 0.5 or (bm & q).sum() / max(min(bm.sum(), q.sum()), 1) > 0.8 for q in cm): continue   # no near-copies and no nested refinements
        chosen.append((cb, st)); cm.append(bm)
        if len(chosen) >= N_PICK: break
    out = {"singles_positive": len(S1), "singles_kept": len(kept), "candidates": len(C), "passing_MINE_filters": len(ok), "frozen": []}
    if tag == "REAL":
        out["top_singles_per_bar_MINE"] = {str(k): [{"atom": NAMES[kept[i][0]], "n": kept[i][1][0], "effect_pp": round(100 * kept[i][1][1], 2), "t_day": round(kept[i][1][2], 2)} for i in I_[:8]] for k, I_ in ((2, I2), (1, I1), (0, I0))}
        rm = np.full(nR, np.nan); lm = (win != "") & np.isfinite(MN); _, a2 = np.unique(dcode[lm], return_inverse=True); _, b2 = np.unique(cell[lm], return_inverse=True); rm[lm] = twoway(MN[lm], a2, b2)
    for k_, (cb, st) in enumerate(chosen):
        arm = full_mask(cb); rec = {"id": f"C{k_ + 1:02d}", "combo": [NAMES[j] for j in cb], "fitted_family_member": any(f_ in NAMES[j] for j in cb for f_ in FITTED),
                                    "MINE": {"n": st[0], "effect_pp": round(100 * st[1], 2), "t_day": round(st[2], 2), "arm_mean_resid_2004-08_pp": round(100 * st[3], 2), "arm_mean_resid_2009-12_pp": round(100 * st[4], 2)}}
        for wn in ("VERIFY", "HOLDOUT"):
            mw = live & (win == wn); a3, b3 = mw & arm, mw & ~arm
            if a3.sum() < 50: rec[wn] = {"n": int(a3.sum())}; continue
            aw = arm & (win == wn)
            rec[wn] = {"n": int(a3.sum()), "P_up_arm_%": round(100 * float(y[a3].mean()), 2), "P_up_rest_%": round(100 * float(y[b3].mean()), 2), "diff": contrast(ry, dcode, a3, b3, nb=nb),
                       "resolved_share_arm_%": round(100 * float(np.isfinite(y[aw]).mean()), 1), "resolved_share_rest_%": round(100 * float(np.isfinite(y[(win == wn) & ~arm]).mean()), 1),
                       "days": int(len(np.unique(dcode[a3]))), "tickers": int(len(np.unique(tkA[a3])))}
            if tag == "REAL":
                a4, b4 = a3 & np.isfinite(rm), b3 & np.isfinite(rm); rec[wn]["money_pp"] = contrast(rm, dcode, a4, b4, nb=1000); rec[wn]["M_arm_raw"] = round(float(MN[a4].mean()), 3)
        v_, h_ = rec.get("VERIFY", {}), rec.get("HOLDOUT", {})
        if "diff" not in v_: vd = "FAIL (too few rows)"
        elif (v_["diff"]["est"] >= SPEC["verify_min_diff"] and v_["diff"]["block_bound"] > 0 and h_.get("diff", {}).get("est", -1) > 0 and v_["days"] >= 200 and v_["tickers"] >= 100
              and v_["P_up_arm_%"] > v_["P_up_rest_%"] and v_["P_up_arm_%"] > 50): vd = "SUPPORTED"                 # also in raw terms: more rises than falls, and more than the rest
        elif v_["diff"]["est"] >= SPEC["verify_min_diff"] / 2 and v_["diff"]["block_bound"] > 0: vd = "WEAK"
        else: vd = "NULL"
        if tag == "REAL" and len(cb) > 1 and "diff" in v_:
            mw = live & (win == "VERIFY"); best = None
            for j in cb:
                mj = full_mask((j,)); o2 = mw & mj & ~arm
                if o2.sum() >= 50:
                    d_ = contrast(ry, dcode, mw & arm, o2, nb=500)
                    if best is None or d_["est"] < best[1]["est"]: best = (NAMES[j], d_)
            rec["VERIFY_combo_minus_member_only_rows (smallest over members)"] = None if best is None else {"member": best[0], "diff": best[1]}
        rec["verdict"] = vd; out["frozen"].append(rec); log(tag, rec["id"], vd, " ∧ ".join(rec["combo"])[:110], "| MINE", rec["MINE"]["effect_pp"], "| VERIFY", v_.get("diff", {}).get("est"), "| HOLD", h_.get("diff", {}).get("est"))
    out["n_supported"] = sum(x["verdict"] == "SUPPORTED" for x in out["frozen"]); out["n_weak"] = sum(x["verdict"] == "WEAK" for x in out["frozen"])
    return out


REAL = run(Y, "REAL", 5000); RES["real"] = REAL
# PLACEBO (pre-seal review: a within-day shuffle destroys the serial dependence of the label and makes the control hollow for persistent marks). Each row (ticker i, day d) gets the
# label of (ticker p(i), d): p = a random bijection of the tickers of the same year inside blocks of 20 tickers of similar row count. Day effects and the label's own serial and
# cross-sectional structure stay; the link between a ticker's signals and its label goes.
rng = np.random.default_rng(SEED); tcode = pd.factorize(pd.Series(tkA))[0]; Ys = np.full(nR, np.nan)
lab = pd.Series(Y, index=pd.MultiIndex.from_arrays([tcode, dcode]))
for yy in np.unique(yr):
    m_ = np.flatnonzero(yr == yy); cnt = pd.Series(tcode[m_]).value_counts(); ids = cnt.index.to_numpy(); perm = ids.copy()
    for a_ in range(0, len(ids), 20):
        blk = ids[a_:a_ + 20]; sh = blk.copy()
        if len(blk) > 1:
            while True:
                sh = rng.permutation(blk)
                if (sh != blk).all(): break
        perm[a_:a_ + 20] = sh
    mp = pd.Series(perm, index=ids); Ys[m_] = lab.reindex(pd.MultiIndex.from_arrays([mp.reindex(tcode[m_]).to_numpy(), dcode[m_]])).to_numpy()
RES["placebo_label_coverage_%"] = round(100 * float(np.isfinite(Ys).sum() / max(np.isfinite(Y).sum(), 1)), 1); log("placebo label coverage %", RES["placebo_label_coverage_%"])
SH = run(Ys, "PLACEBO", 1000); RES["placebo_control"] = {k_: SH[k_] for k_ in ("singles_positive", "singles_kept", "candidates", "passing_MINE_filters", "n_supported", "n_weak")}
RES["placebo_control"]["frozen_VERIFY_effects_pp"] = [round(100 * x.get("VERIFY", {}).get("diff", {}).get("est", float("nan")), 2) for x in SH["frozen"]]
RES["placebo_control"]["frozen_MINE_effects_pp"] = [x["MINE"]["effect_pp"] for x in SH["frozen"]]
RES["control_failed"] = bool(SH["n_supported"] > 0)
if RES["control_failed"]:
    for x in REAL["frozen"]: x["verdict"] = "UNRELIABLE (the placebo pipeline also produced a SUPPORTED) — " + x["verdict"]
RES["final"] = {x["id"]: {"verdict": x["verdict"]} for x in REAL["frozen"]}
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}
RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT_DRY.json" if DRY else f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps({"supported": REAL["n_supported"], "weak": REAL["n_weak"], "placebo": RES["placebo_control"]}, indent=1)); log("done")
