"""CURVE_V1 — velocity / acceleration of log price and volume 'areas' (k=5). See spec.json."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd, duckdb
from numba import njit
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, R, log, S_
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

LVL = 99.0
Bk = Book(); rng = Bk.rng; D = Bk.D; n = Bk.n
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
V = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, volume FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(V) == n and (V.ticker.to_numpy() == Bk.tk).all() and (V.d.to_numpy() == D).all()
vol = V.volume.to_numpy(float); del V
tk = Bk.tk; c = Bk.c; atrp = Bk.atrp
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]
pos_in = np.arange(n) - np.repeat(start, np.diff(np.r_[start, n]))      # index within the ticker
y = np.log(np.where(c > 0, c, np.nan))


def quad(N):
    """rolling least-squares quadratic over the last N bars → (c2, v_end, R2), NaN where the window crosses a ticker."""
    i = np.arange(N, dtype=float)
    Q, Rm = np.linalg.qr(np.vstack([np.ones(N), i, i * i]).T)
    yy = np.nan_to_num(y)
    p = [np.convolve(yy, Q[::-1, k], "full")[:n] for k in range(3)]       # p_k[t] = Σ Q[j,k] y[t-N+1+j]
    s2 = np.convolve(yy * yy, np.ones(N), "full")[:n]
    ok = (pos_in >= N - 1)
    bad = np.convolve(np.isnan(y).astype(float), np.ones(N), "full")[:n] > 0
    ok &= ~bad
    b2 = p[2] / Rm[2, 2]; b1 = (p[1] - Rm[1, 2] * b2) / Rm[1, 1]
    vend = b1 + 2 * b2 * (N - 1)
    sse = s2 - (p[0] ** 2 + p[1] ** 2 + p[2] ** 2); sst = s2 - p[0] ** 2
    r2 = np.where(sst > 1e-12, 1 - sse / sst, np.nan)
    nanw = lambda x: np.where(ok, x, np.nan)
    return nanw(b2), nanw(vend), nanw(r2)


feat = {}
for N in (20, 40, 60):
    c2, ve, r2 = quad(N)
    feat[f"bend{N}"] = c2 * (N - 1) ** 2 / atrp; feat[f"vend{N}"] = ve; feat[f"r2_{N}"] = r2
log("quadratic fits done")
# ext, mf20, p20, floor_share — per ticker (pandas groupby on the sorted frame)
S = pd.DataFrame({"tk": tk, "c": c, "h": Bk.h, "l": Bk.l, "v": vol})
g = S.groupby("tk", sort=False)
ema50 = g.c.transform(lambda s: s.ewm(span=50, adjust=False).mean()).to_numpy()
atr = atrp * c
ext = (c - ema50) / atr
dl = np.r_[np.nan, np.diff(y)]; dl[pos_in == 0] = np.nan
S["vr"] = vol * dl; S["va"] = vol * np.abs(dl)
num = S.groupby("tk", sort=False).vr.transform(lambda s: s.rolling(20, min_periods=20).sum()).to_numpy()
den = S.groupby("tk", sort=False).va.transform(lambda s: s.rolling(20, min_periods=20).sum()).to_numpy()
mf20 = np.where(den > 0, num / den, np.nan)
y20 = np.r_[np.full(20, np.nan), y[:-20]]; y20[pos_in < 20] = np.nan
p20 = np.abs(y - y20) / atrp
lo60 = g.l.transform(lambda s: s.rolling(60, min_periods=60).min()).to_numpy()


@njit(cache=False)
def floor_share(l, v, lo60, atr, pos_in):
    out = np.full(len(l), np.nan)
    for t in range(len(l)):
        if pos_in[t] < 59 or not (atr[t] > 0) or lo60[t] != lo60[t]:
            continue
        tot = 0.0; at = 0.0
        for j in range(t - 59, t + 1):
            tot += v[j]
            if l[j] <= lo60[t] + atr[t]:
                at += v[j]
        if tot > 0:
            out[t] = at / tot
    return out


fs = floor_share(Bk.l, np.nan_to_num(vol), lo60, atr, pos_in)
near_floor = c <= lo60 + 2 * atr
log("features done")

# outcomes on all eligible rows
el = np.flatnonzero(Bk.ok)
adj = np.full(n, np.nan); adj[el] = Bk.adj(el)
r20 = np.full(n, np.nan); r20[el] = (c[el + 20] / Bk.o[el + 1] - 1) * 100
G = pd.DataFrame({"d": D[el], "b": Bk.band[el], "q": Bk.aq(el), "r": r20[el]})
r20a = np.full(n, np.nan); r20a[el] = G.r.to_numpy() - G.groupby(["d", "b", "q"]).r.transform("mean").to_numpy()
log("outcomes done", len(el))
mine_el = el[window(D[el], MINE)]
pct = lambda x, q: float(np.nanpercentile(x[mine_el], q))
TH = dict(bend40_p80=pct(feat["bend40"], 80), bend40_p95=pct(feat["bend40"], 95), mf20_p80=pct(mf20, 80), fs_p80=pct(fs, 80))
log("thresholds", TH)

flags = {
    "A": (feat["bend40"] >= TH["bend40_p80"]) & (feat["r2_40"] >= 0.80) & (feat["vend40"] > 0) & (ext <= 2),
    "B": (feat["bend40"] >= TH["bend40_p95"]) & (ext >= 4),
    "D": (mf20 >= TH["mf20_p80"]) & (p20 <= 1),
    "E": (fs >= TH["fs_p80"]) & near_floor,
}


def test_mean(name, flag, val, side):
    ix = el[flag[el] & np.isfinite(val[el])]
    d = D[ix]; x = val[ix]; out = {"n": int(len(ix))}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w)
        out[nm] = ci_mean(rng, x[m], d[m], LVL if nm == "VERIFY" else 95) + [int(m.sum()), int(len(np.unique(d[m])))]
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["VERIFY_years"] = {yy: round(float(np.nanmean(x[mv & (y4 == yy)])), 3) for yy in ("2024", "2025", "2026")}
    b = Bk.band[ix]
    out["VERIFY_bands"] = {lab: ci_mean(rng, x[mv & (b == k)], d[mv & (b == k)]) for k, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
    v = out["VERIFY"]; sgn = 1 if side == ">" else -1
    out["verdict"] = dict(PASS=bool((v[1] > 0 if sgn > 0 else v[2] < 0) and np.sign(out["MINE"][0]) == sgn
                                    and sum(np.sign(z) == sgn for z in out["VERIFY_years"].values()) >= 2),
                          side=side)
    return out


res = {"seal": SEAL, "thresholds": TH}
res["A"] = test_mean("A", flags["A"], adj, ">")
res["B"] = test_mean("B", flags["B"], r20a, "<")
res["B"]["book_long_adj_verify"] = ci_mean(rng, adj[el[flags["B"][el] & window(D[el], VERIFY)]], D[el[flags["B"][el] & window(D[el], VERIFY)]])
res["D"] = test_mean("D", flags["D"], adj, ">")
res["E"] = test_mean("E", flags["E"], adj, ">")
log("A B D E done")


# ── C: deceleration exit on Edge fires ───────────────────────────────────────────────────────────────────
b20 = feat["bend20"]
flip = np.zeros(n, bool); flip[1:] = (b20[1:] <= 0) & (b20[:-1] > 0) & (pos_in[1:] > 0)


@njit(cache=False)
def trail_c(o, h, l, c, atrp, idx, ends_of, flip, use_flip):
    out = np.full(len(idx), np.nan); hold = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S_)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend); r = np.nan; qx = end - 1
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S_; qx = q; break
            if l[q] <= hd: r = -0.15 - S_; qx = q; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S_; qx = q; break
            if l[q] <= ts: r = ts / e - 1 - S_; qx = q; break
            if use_flip and flip[q] and q >= b + 3 and q + 1 < end:
                r = o[q + 1] / e - 1 - S_; qx = q + 1; break
        if r != r: r = c[end - 1] / e - 1 - S_
        out[k] = r; hold[k] = qx - b
    return out, hold


F = edge_fires(); fi = Bk.index_of(F.ticker, F.d); fi = np.unique(fi[np.isfinite(fi)].astype(np.int64)); fi = fi[Bk.ok[fi]]
rb, hb = trail_c(Bk.o, Bk.h, Bk.l, c, atrp, fi, Bk.ends_of, flip, False)
rc, hc = trail_c(Bk.o, Bk.h, Bk.l, c, atrp, fi, Bk.ends_of, flip, True)
assert np.allclose(rb, Bk.ret(fi) / 100, equal_nan=True)              # the no-flip arm IS the book
diff = (rc - rb) * 100; d = D[fi]; out = {"n": int(len(fi))}
for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    m = window(d, w) & np.isfinite(diff)
    out[nm] = ci_mean(rng, diff[m], d[m], LVL if nm == "VERIFY" else 95) + [int(m.sum())]
mv = window(d, VERIFY); y4 = d.astype("U4")
out["VERIFY_years"] = {yy: round(float(np.nanmean(diff[mv & (y4 == yy)])), 3) for yy in ("2024", "2025", "2026")}
out["hold_book_vs_C"] = [float(np.nanmedian(hb[mv])), float(np.nanmedian(hc[mv]))]
out["win_book_vs_C"] = [float(np.nanmean(rb[mv] > 0)), float(np.nanmean(rc[mv] > 0))]
out["mean_book_vs_C"] = [float(np.nanmean(rb[mv]) * 100), float(np.nanmean(rc[mv]) * 100)]
v = out["VERIFY"]
out["verdict"] = dict(PASS=bool(v[1] > 0 and out["MINE"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2), side=">")
res["C"] = out
log("C done")

# ── descriptive ladders (VERIFY) ─────────────────────────────────────────────────────────────────────────
ev = el[window(D[el], VERIFY)]
b40 = feat["bend40"][ev]; okb = np.isfinite(b40)
qs = np.nanpercentile(feat["bend40"][mine_el], np.arange(10, 100, 10))
dec = np.digitize(b40[okb], qs) + 1
res["ladder_bend40_verify"] = {int(k): [round(float(np.nanmean(adj[ev][okb][dec == k])), 3), round(float(np.nanmean(r20a[ev][okb][dec == k])), 3), int((dec == k).sum())]
                               for k in range(1, 11)}
eb = np.digitize(ext[ev], [-2, 0, 2, 4, 6])
res["ladder_ext_verify"] = {lab: [round(float(np.nanmean(adj[ev][eb == k])), 3), round(float(np.nanmean(r20a[ev][eb == k])), 3), int((eb == k).sum())]
                            for k, lab in enumerate(["<-2", "-2..0", "0..2", "2..4", "4..6", ">=6"])}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for t in ("A", "B", "C", "D", "E"):
    print(f"\n## {t} {res[t]['verdict']}")
    for k_, v_ in res[t].items():
        if k_ != "verdict": print(f"   {k_}: {v_}")
print("\n## thresholds", TH)
print("## ladder bend40 (decile: adj book, adj r20, n)"); [print("  ", k, v) for k, v in res["ladder_bend40_verify"].items()]
print("## ladder ext"); [print("  ", k, v) for k, v in res["ladder_ext_verify"].items()]
