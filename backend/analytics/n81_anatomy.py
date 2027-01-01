"""L8.1 — anatomy of big moves: what is true BEFORE, DURING and AFTER a large move (user 2026-11-05, the L8 motion lab).

Events (anchored on a FIXED bar t, never on a turning point — a "bottom" label leaks the recent low):
  UP   close_{t+20} / close_t − 1 ≥ +30 %          DOWN   close_{t+20} / close_t − 1 ≤ −25 %          (same chain, eligible t)
Precursors: binary features known at the close of t — the dense P: quintiles (ret 5/20/60, drawdown, position, volume ratio,
ATR change, EMA distances, RSI), C: context (RS, SPY state, junk tier) and the 150 Superchart marks most frequent among events.
Matched control: the non-event eligible rows of the SAME day, price band and ATR quintile, weighted to the events' cell mix.
  lift(f) = P(f | event) / P(f | matched control)
Replicated precursor = log-lift with the same sign in 2004-08 and in ≥ 5 of the 7 two-year validate folds 2009-22, |lift − 1| ≥ 25 %.
Usefulness: LightGBM on the replicated precursors fitted on 2004-12, scored on 2013-22 → AUC and top-decile hit rate vs base rate.
During / after (UP): days to the 20-bar peak, peak gain, and the share that gives back ≥ 50 % of the move within the next 60 bars.
HOLDOUT 2023-26 is never used. Output lake/motion/anatomy.json."""
import os, sys, json, time
import numpy as np, pandas as pd
from . import paths

OUT = os.path.join(paths.LAKE, "motion")
EVENTS = {"UP": (20, 0.30), "DOWN": (20, -0.25)}
DENSE = ("P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi", "C:rs", "C:junk")   # C:spy is a day state: a same-day control makes it 1 by construction
NB = {"C:rs": 2, "C:junk": 4}


def _lab(f):
    from .bar_atoms import DENSE_LABEL, STATE
    if f[0] == "d":
        v = f[2]; return f"{DENSE_LABEL.get(f[1], f[1])}: {STATE[f[1]][v] if f[1] in STATE else f'q{v + 1}/5'}"
    return f[1]


def build(log=print):
    from .engine import Store
    t0 = time.time(); st = Store.get(); N = st.N; days = st.days; D = len(days)
    day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
    c = pd.read_parquet(paths.BARS, columns=["close"]).close.to_numpy(float)
    hold = int(np.searchsorted(days, "2023-01-01")); elig = np.asarray(st.elig)
    same = np.zeros(N, bool); same[:-20] = tid[20:] == tid[:-20]
    f20 = np.full(N, np.nan); f20[:-20] = c[20:] / c[:-20] - 1; f20[~same] = np.nan
    base = elig & np.isfinite(f20) & (day < hold - 20)
    band = np.asarray(st.dense_arr("C:band")).astype(np.int64); atrq = np.asarray(st.dense_arr("C:atrq")).astype(np.int64)
    cellk = day * 15 + np.clip(band, 0, 2) * 5 + np.clip(atrq, 0, 4); K = D * 15
    dense = {k: np.asarray(st.dense_arr(k)) for k in DENSE}
    v0 = int(np.searchsorted(days, "2009-01-01"))
    wins = [("2004-08", 0, v0 - 20)] + [(f"{2009 + 2 * k}-{2010 + 2 * k}", int(np.searchsorted(days, f"{2009 + 2 * k}-01-01")),
                                         int(np.searchsorted(days, f"{2011 + 2 * k}-01-01")) - 20) for k in range(7)]
    yr = np.array([int(d[:4]) for d in days])
    res = {"built": time.strftime("%FT%T"), "events": {}}
    for ev, (h, thr) in EVENTS.items():
        E = base & ((f20 >= thr) if thr > 0 else (f20 <= thr))
        nE = np.bincount(cellk[E], minlength=K).astype(float); nB = np.bincount(cellk[base & ~E], minlength=K).astype(float)
        rate_y = {int(y): round(float(E[base & (yr[day] == y)].mean() * 100), 3) for y in range(2004, 2023)}
        # candidate features: dense bins + top marks among events (hist marks only, 2004-22)
        feats = [("d", k, b) for k in DENSE for b in range(NB.get(k, 5))]
        ev_rows = np.flatnonzero(E); buf = np.zeros(N, bool); buf[ev_rows] = True; cnt = []
        cov = st.meta.get("coverage") or {}
        for j, nm in enumerate(st.meta["names"]):
            if not (nm.startswith("EDGE:") or (cov.get(nm) or {}).get("hist")) or st.meta["nrows"][j] < 1000:
                continue
            k_ = int(buf[st.atom_rows(nm)].sum())
            if k_ >= 200:
                cnt.append((k_, nm))
        feats += [("a", nm, None) for _, nm in sorted(cnt, reverse=True)[:150]]
        rows = []
        for f in feats:
            if f[0] == "d":
                on = dense[f[1]] == f[2]
            else:
                on = np.zeros(N, bool); on[st.atom_rows(f[1])] = True
            fE = np.bincount(cellk[E & on], minlength=K).astype(float); fB = np.bincount(cellk[base & ~E & on], minlength=K).astype(float)
            lifts = []
            for _, a, b in wins:
                m = np.zeros(K, bool); m[a * 15:b * 15] = True
                ne = nE[m].sum()
                if ne < 50:
                    lifts.append(np.nan); continue
                pe = fE[m].sum() / ne
                ctrl = np.where(nB[m] > 0, fB[m] / np.maximum(nB[m], 1), np.nan)
                pc = np.nansum(nE[m] * ctrl) / max(np.sum(nE[m][np.isfinite(ctrl)]), 1)
                lifts.append(pe / pc if pc > 0 else np.nan)
            m22 = np.zeros(K, bool); m22[: hold * 15] = True
            pe = fE[m22].sum() / max(nE[m22].sum(), 1); ctrl = np.where(nB[m22] > 0, fB[m22] / np.maximum(nB[m22], 1), np.nan)
            pc = np.nansum(nE[m22] * ctrl) / max(np.sum(nE[m22][np.isfinite(ctrl)]), 1); lift = pe / pc if pc > 0 else np.nan
            if not np.isfinite(lift):
                continue
            ll = np.log(np.array(lifts, float)); s0 = np.sign(np.log(lift))
            agree = int(np.nansum(np.sign(ll[1:]) == s0)); stable = bool(np.isfinite(ll[0]) and np.sign(ll[0]) == s0 and agree >= 5)
            rep = stable and abs(lift - 1) >= 0.25; small = stable and 0.10 <= abs(lift - 1) < 0.25
            rows.append({"f": [f[0], f[1], f[2]], "label": _lab(f), "lift": round(float(lift), 3), "p_event": round(float(pe * 100), 2), "p_ctrl": round(float(pc * 100), 2),
                         "lift_2004_08": round(float(lifts[0]), 3) if np.isfinite(lifts[0]) else None, "folds": [None if not np.isfinite(x) else round(float(x), 2) for x in lifts[1:]],
                         "agree": agree, "replicated": rep, "stable_small": small})
        R = sorted(rows, key=lambda r: -abs(np.log(r["lift"])))
        rep = [r for r in R if r["replicated"]]; small = [r for r in R if r["stable_small"]]
        model_f = rep + small
        log(f"L8.1 {ev}: events {int(E.sum()):,} · features {len(R)} · replicated {len(rep)}", f"[{time.time()-t0:.0f}s]")
        # usefulness: LightGBM on replicated precursors, 2004-12 → 2013-22
        auc = top = auc_in = None
        if model_f:
            import lightgbm as lgb
            from sklearn.metrics import roc_auc_score
            rng = np.random.default_rng(7); idx = np.flatnonzero(base); idx = np.sort(rng.choice(idx, min(3_000_000, len(idx)), replace=False))
            X = np.zeros((len(idx), len(model_f)), np.float32)
            for j, r in enumerate(model_f):
                f = r["f"]
                if f[0] == "d":
                    X[:, j] = dense[f[1]][idx] == f[2]
                else:
                    on = np.zeros(N, bool); on[st.atom_rows(f[1])] = True; X[:, j] = on[idx]
            y = E[idx].astype(int); tr = day[idx] < int(np.searchsorted(days, "2013-01-01")) - 20; te = (day[idx] >= int(np.searchsorted(days, "2013-01-01"))) & (day[idx] < hold - 20)
            mdl = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.05, num_leaves=15, min_child_samples=500, verbose=-1, random_state=7).fit(X[tr], y[tr])
            p = mdl.predict_proba(X[te])[:, 1]; auc = round(float(roc_auc_score(y[te], p)), 3)
            aq = atrq[idx][te]; ws = [(roc_auc_score(y[te][aq == k], p[aq == k]), (aq == k).sum()) for k in range(5) if 0 < y[te][aq == k].sum() < (aq == k).sum()]
            auc_in = round(float(sum(a_ * n_ for a_, n_ in ws) / max(sum(n_ for _, n_ in ws), 1)), 3)      # inside one ATR quintile: volatility level removed
            q = np.zeros(len(p), bool); q[np.argsort(-p, kind="stable")[: max(1, len(p) // 10)]] = True; top = {"top_decile_rate_pct": round(float(y[te][q].mean() * 100), 3), "base_rate_pct": round(float(y[te].mean() * 100), 3),
                                                 "lift": round(float(y[te][q].mean() / max(y[te].mean(), 1e-9)), 2)}
        path = None
        if ev == "UP":
            ix = np.flatnonzero(E)
            ix = ix[(ix + 80 < N)]; ix = ix[tid[ix + 80] == tid[ix]]
            seg = np.stack([c[ix + k] for k in range(1, 81)], 1) / c[ix][:, None] - 1
            pk = seg[:, :20].argmax(1) + 1; peak = seg[:, :20].max(1); after = seg[:, 20:]
            give = (after.min(1) <= peak * 0.5) if True else None
            path = {"n": int(len(ix)), "days_to_peak_median": float(np.median(pk)), "peak_gain_median_pct": round(float(np.median(peak) * 100), 1),
                    "gave_back_half_within_60_pct": round(float(give.mean() * 100), 1),
                    "fwd_60_after_event_median_pct": round(float(np.median((c[ix + 80] / c[ix + 20] - 1)) * 100), 1)}
        res["events"][ev] = {"definition": f"close[t+{h}] / close[t] − 1 {'≥' if thr > 0 else '≤'} {thr * 100:+.0f} %", "n_events_2004_22": int(E.sum()),
                             "base_rate_pct_by_year": rate_y, "precursors": R[:60], "replicated": rep, "stable_small": small, "auc_2013_22": auc, "auc_within_atr": auc_in, "top_decile": top, "path": path}
    os.makedirs(OUT, exist_ok=True); json.dump(res, open(os.path.join(OUT, "anatomy.json"), "w"), ensure_ascii=False, default=str)
    log("L8.1 done", f"[{time.time()-t0:.0f}s]")


def read():
    p = os.path.join(OUT, "anatomy.json")
    return json.load(open(p)) if os.path.exists(p) else None


if __name__ == "__main__":
    from analytics.weekly import due
    a = sys.argv[1:]
    if a and a[0] == "--weekly" and not due():
        print("L8.1: weekly — skipped"); sys.exit(0)
    build(); sys.exit(0)
