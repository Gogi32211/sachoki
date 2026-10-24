"""TRIM_V1 — react to ⚡ (+30 % in <= 10 days) during an open book trade? (k=2) See spec.json. Research only."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd
from numba import njit
from common import Book, edge_fires, ci_mean, window, MINE, VERIFY, log, S_
import run_speed

LVL = 97.5
Bk = Book(); rng = Bk.rng; D = Bk.D; n = Bk.n; tk = Bk.tk; c = Bk.c
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[start[1:], n]
days = np.full(n, np.nan)
for s, e in zip(start, ends):
    days[s:e] = run_speed.run30_days(c[s:e])
fast = days <= 10; slow = days >= 17
log("marks", int(fast.sum()), "fast", int(slow.sum()), "slow")


@njit(cache=False)
def sim(o, h, l, c, atrp, idx, ends_of, mark, mode):
    """mode 0 = book, 1 = exit at open[q+1] after the first mark, 2 = tighten the trail from the first mark.
    → (ret, hit_bar or -1)"""
    out = np.full(len(idx), np.nan); hit = np.full(len(idx), -1, np.int64)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S_)
        if not (e > 0): continue
        tr0 = atrp[b] * 12.0
        if not (tr0 == tr0): continue
        tr = min(max(tr0, 0.15), 0.60); tr_t = min(max(atrp[b] * 6.0, 0.08), 0.30)
        pk = e; hd = e * 0.85; end = min(b + 61, jend); r = np.nan; tight = False
        for q in range(b + 1, end):
            trq = tr_t if tight else tr
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S_; break
            if l[q] <= hd: r = -0.15 - S_; break
            pk = max(pk, h[q]); ts = pk * (1 - trq)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S_; break
            if l[q] <= ts: r = ts / e - 1 - S_; break
            if mark[q] and hit[k] < 0:                  # first mark while the trade is open (known at q's close)
                hit[k] = q
                if mode == 1 and q + 1 < end:
                    r = o[q + 1] / e - 1 - S_; break
                if mode == 2:
                    tight = True
        if r != r: r = c[end - 1] / e - 1 - S_
        out[k] = r
    return out, hit


F = edge_fires(); fi = Bk.index_of(F.ticker, F.d); fi = np.unique(fi[np.isfinite(fi)].astype(np.int64)); fi = fi[Bk.ok[fi]]
args = (Bk.o, Bk.h, Bk.l, c, Bk.atrp, fi, Bk.ends_of)
r0, h0 = sim(*args, fast, 0); r1, h1 = sim(*args, fast, 1); r2, h2 = sim(*args, fast, 2)
assert np.allclose(r0 * 100, Bk.ret(fi), equal_nan=True)
aff = h0 >= 0; d = D[fi]
res = {"seal": SEAL, "n_trades": int(len(fi)), "affected": int(aff.sum()), "affected_share": round(float(aff.mean()), 4)}


def paired(diff, mask, name):
    out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w) & mask & np.isfinite(diff)
        out[nm] = ci_mean(rng, diff[m], d[m], LVL if nm == "VERIFY" else 95) + [int(m.sum())]
    mv = window(d, VERIFY) & mask; y4 = d.astype("U4")
    out["VERIFY_years"] = {y: round(float(np.nanmean(diff[mv & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
    v = out["VERIFY"]
    out["verdict"] = dict(PASS=bool(v[1] > 0 and out["MINE"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2), side=">")
    return out


res["A1_exit"] = paired((r1 - r0) * 100, aff, "A1")
res["A2_tighten"] = paired((r2 - r0) * 100, aff, "A2")
mv = window(d, VERIFY)
res["descr_verify"] = dict(
    book_ret_affected=round(float(np.nanmean(r0[aff & mv]) * 100), 2), exit_ret_affected=round(float(np.nanmean(r1[aff & mv]) * 100), 2),
    tighten_ret_affected=round(float(np.nanmean(r2[aff & mv]) * 100), 2),
    win_book_exit_tighten=[round(float(np.nanmean(r0[aff & mv] > 0)), 3), round(float(np.nanmean(r1[aff & mv] > 0)), 3), round(float(np.nanmean(r2[aff & mv] > 0)), 3)],
    all_trades_mean_book_exit_tighten=[round(float(np.nanmean(r0[mv]) * 100), 3), round(float(np.nanmean(r1[mv]) * 100), 3), round(float(np.nanmean(r2[mv]) * 100), 3)])
# placebo: the same reaction on 🌱 marks
p0, ph = sim(*args, slow, 0); p1, _ = sim(*args, slow, 1); p2, _ = sim(*args, slow, 2); paff = ph >= 0
res["placebo_slow_verify"] = dict(n=int((paff & mv).sum()), exit_minus_book=ci_mean(rng, ((p1 - p0) * 100)[paff & mv], d[paff & mv]),
                                  tighten_minus_book=ci_mean(rng, ((p2 - p0) * 100)[paff & mv], d[paff & mv]))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps(res, indent=1, default=str))
