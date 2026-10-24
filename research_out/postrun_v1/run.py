"""POSTRUN_V1 — first impulse / post-peak / ride, on all Edge fires (k=3). See spec.json. Research only."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd
from numba import njit
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, R, log, S_

LVL = 100 - 5 / 3
Bk = Book(); rng = Bk.rng; D = Bk.D; n = Bk.n; tk = Bk.tk; c = Bk.c
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]
pos_in = np.arange(n) - np.repeat(start, np.diff(np.r_[start, n]))
S = pd.DataFrame({"tk": tk, "c": c, "h": Bk.h, "l": Bk.l})
g = S.groupby("tk", sort=False)
pc = g.c.shift(1).to_numpy()
tr = np.nanmax(np.vstack([Bk.h - Bk.l, np.abs(Bk.h - pc), np.abs(Bk.l - pc)]), axis=0)
S["tr"] = tr
atr = S.groupby("tk", sort=False).tr.transform(lambda s: s.ewm(alpha=1 / 14, adjust=False).mean()).to_numpy()
ema50 = g.c.transform(lambda s: s.ewm(span=50, adjust=False).mean()).to_numpy()
ext = (c - ema50) / atr
S["ext"] = ext
mx_ext40 = S.groupby("tk", sort=False).ext.transform(lambda s: s.shift(1).rolling(40, min_periods=40).max()).to_numpy()
mx_hi40 = g.h.transform(lambda s: s.shift(1).rolling(40, min_periods=40).max()).to_numpy()

AN = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "rs"])
ai = Bk.index_of(AN.ticker, AN.date.astype(str).str[:10]); okA = np.isfinite(ai)
rs = np.zeros(n, bool); rs[ai[okA].astype(np.int64)] = AN.rs.fillna(False).astype(bool).to_numpy()[okA]
rs_off10 = np.zeros(n, bool)
for k in range(1, 11):
    prev = np.r_[np.ones(k, bool), rs[:-k]]; prev[pos_in < k] = True                    # unknown history ≠ "off"
    rs_off10 |= ~prev
LS = pd.read_parquet(f"{R}/data/layer_score_hist.parquet", columns=["ticker", "date", "lsg_pct"])
li = Bk.index_of(LS.ticker, LS.date.astype(str).str[:10]); okL = np.isfinite(li)
lsg = np.full(n, np.nan); lsg[li[okL].astype(np.int64)] = LS.lsg_pct.to_numpy(float)[okL]
log("features done")

F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
ix = F.i.to_numpy(); F["adj"] = Bk.adj(ix); F["ret"] = Bk.ret(ix); F["d"] = D[ix]
F["mom"] = F.codes.str.split().apply(lambda z: bool(set(z) & {"PAR", "P55", "G3²"}))
F["h1"] = F.mom & rs[ix] & rs_off10[ix] & (lsg[ix] >= 90)
F["h2"] = (mx_ext40[ix] >= 6) & (c[ix] <= 0.70 * mx_hi40[ix])
log("fires", len(F), "momentum", int(F.mom.sum()), "H1", int(F.h1.sum()), "H2", int(F.h2.sum()))


def contrast(sub, flag, side):
    d, x = sub.d.to_numpy(), sub.adj.to_numpy(); out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w); lvl = LVL if nm == "VERIFY" else 95
        out[nm] = dict(diff_ci=ci_diff(rng, x[m & flag], d[m & flag], x[m & ~flag], d[m & ~flag], lvl),
                       with_=ci_mean(rng, x[m & flag], d[m & flag]), without=ci_mean(rng, x[m & ~flag], d[m & ~flag]),
                       n_with=int((m & flag).sum()), days_with=int(len(np.unique(d[m & flag]))), n_without=int((m & ~flag).sum()))
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["VERIFY_years"] = {y: round(float(np.nanmean(x[mv & flag & (y4 == y)]) - np.nanmean(x[mv & ~flag & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
    v = out["VERIFY"]["diff_ci"]; sg = 1 if side == ">" else -1
    out["verdict"] = dict(PASS=bool((v[1] > 0 if sg > 0 else v[2] < 0) and np.sign(out["MINE"]["diff_ci"][0]) == sg
                                    and sum(np.sign(z) == sg for z in out["VERIFY_years"].values()) >= 2), side=side)
    return out


res = {"seal": SEAL}
M = F[F.mom].reset_index(drop=True)
res["H1"] = contrast(M, M.h1.to_numpy(), ">")
tails = {}
for lab, s in (("H1 flagged", M[M.h1]), ("other momentum", M[~M.h1]), ("all fires", F)):
    v = s[s.d >= VERIFY[0]].ret
    tails[lab] = dict(n=int(len(v)), p50=round(float((v >= 50).mean() * 100), 2), p100=round(float((v >= 100).mean() * 100), 2),
                      median=round(float(v.median()), 2), mean=round(float(v.mean()), 2))
res["H1_tails_verify"] = tails
res["H2"] = contrast(F, F.h2.to_numpy(), "<")
res["H2_raw_verify"] = {lab: dict(n=int(len(s)), median_ret=round(float(s.ret.median()), 2), win=round(float((s.ret > 0).mean()), 3))
                        for lab, s in (("flagged", F[F.h2 & (F.d >= VERIFY[0])]), ("other", F[~F.h2 & (F.d >= VERIFY[0])]))}
log("H1 H2 done")


@njit(cache=False)
def ride(o, h, l, c, atrp, idx, ends_of, ext, rs, cap):
    out = np.full(len(idx), np.nan); hold = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S_)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 1 + cap, jend); r = np.nan; qx = end - 1
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S_; qx = q; break
            if l[q] <= hd: r = -0.15 - S_; qx = q; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S_; qx = q; break
            if l[q] <= ts: r = ts / e - 1 - S_; qx = q; break
            if q >= b + 5 and (ext[q] < 0 or not rs[q]) and q + 1 < end:
                r = o[q + 1] / e - 1 - S_; qx = q + 1; break
        if r != r: r = c[end - 1] / e - 1 - S_
        out[k] = r; hold[k] = qx - b
    return out, hold


R3 = M[rs[M.i.to_numpy()]].reset_index(drop=True); i3 = R3.i.to_numpy()
rr, hh = ride(Bk.o, Bk.h, Bk.l, c, Bk.atrp, i3, Bk.ends_of, np.nan_to_num(ext, nan=-1.0), rs, 250)
diff = rr * 100 - R3.ret.to_numpy(); d = R3.d.to_numpy(); out = {"n": int(len(R3))}
for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    m = window(d, w) & np.isfinite(diff)
    out[nm] = ci_mean(rng, diff[m], d[m], LVL if nm == "VERIFY" else 95) + [int(m.sum())]
mv = window(d, VERIFY); y4 = d.astype("U4")
out["VERIFY_years"] = {y: round(float(np.nanmean(diff[mv & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
out["verify_book_vs_ride"] = dict(mean=[round(float(R3.ret[mv].mean()), 2), round(float(np.nanmean(rr[mv]) * 100), 2)],
                                  median=[round(float(R3.ret[mv].median()), 2), round(float(np.nanmedian(rr[mv]) * 100), 2)],
                                  p100=[round(float((R3.ret[mv] >= 100).mean() * 100), 2), round(float((rr[mv] >= 1).mean() * 100), 2)],
                                  median_hold_ride=float(np.nanmedian(hh[mv])))
v = out["VERIFY"]
out["verdict"] = dict(PASS=bool(v[1] > 0 and out["MINE"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2), side=">")
res["H3"] = out
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for t in ("H1", "H2", "H3"):
    print(f"\n## {t} {res[t]['verdict']}")
    for k_, v_ in res[t].items():
        if k_ != "verdict": print(f"   {k_}: {v_}")
print("\n## H1 tails (VERIFY)"); [print("  ", k, v) for k, v in tails.items()]
print("## H2 raw (VERIFY)", res["H2_raw_verify"])
