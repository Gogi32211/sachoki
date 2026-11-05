"""STOP_MAP_V1 — the sealed test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/stop_map_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store
from analytics.n44_why import default_signals
from book2 import Book21, block_bound, day_bound

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = 0.025; S = 0.0015
# variant: (stop_mode 0 none / 1 pct / 2 atr, value, trail on, break-even, chandelier)
V = {"BOOK": (1, 0.15, 1, 0, 0), "F5": (1, 0.05, 1, 0, 0), "F8": (1, 0.08, 1, 0, 0), "F10": (1, 0.10, 1, 0, 0), "F20": (1, 0.20, 1, 0, 0),
     "F25": (1, 0.25, 1, 0, 0), "NONE": (0, 0.0, 0, 0, 0), "ATR2": (2, 2.0, 1, 0, 0), "ATR3": (2, 3.0, 1, 0, 0), "BE1": (1, 0.15, 1, 1, 0),
     "CH3": (1, 0.15, 0, 0, 1)}
assert list(V) == list(SPEC["variants"])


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


st = Store.get(); days = np.asarray(st.days); N = st.N; day = np.asarray(st.day).astype(np.int64)
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); assert bk.n == N, (bk.n, N)
log("frame", N)
atrq = np.asarray(st.dense_arr("C:atrq")); band = np.asarray(st.dense_arr("C:band")); tid = np.asarray(st.tid)
SIG = default_signals()
pairs = [(i, r) for i, s in enumerate(SIG) for r in st.atom_rows(s)]
P = np.array(pairs, dtype=np.int64); P = P[bk.ok[P[:, 1]] & np.isfinite(bk.atrp[P[:, 1]])]
he = bk.horizon_end; Dd = bk.D


def inwin(rows, w):
    lo, hi = SPEC["windows"][w] if isinstance(SPEC["windows"].get(w), list) else w
    return (Dd[rows] >= lo) & (he[rows] <= hi) & (Dd[rows] <= hi)


ep = [n for n in st.meta["names"] if n.startswith("EDGEP:")]
hold_rows = np.unique(np.concatenate([st.atom_rows(n) for n in ep])); hold_rows = hold_rows[bk.ok[hold_rows] & np.isfinite(bk.atrp[hold_rows]) & (Dd[hold_rows] >= "2022-01-03")]
rng = np.random.default_rng(SPEC["seed"]); el = np.flatnonzero(bk.ok & np.isfinite(bk.atrp) & (Dd <= "2021-12-31"))
mk_rows = np.sort(rng.choice(el, len(el) // 50, replace=False))
U = np.unique(np.concatenate([P[:, 1], hold_rows, mk_rows])); log("trades", len(P), "unique rows", len(U), "holdout", len(hold_rows), "market sample", len(mk_rows))
R, XB, WHY = {}, {}, {}
for v, p in V.items():
    R[v], XB[v], WHY[v] = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, U, bk.ends_of, S, *p)
    log("sim", v)
lake = pd.read_parquet(paths.OUTCOMES, columns=["R_book60"]).R_book60.to_numpy(np.float64)[U]
chk = np.isfinite(lake) & np.isfinite(R["BOOK"])
assert np.allclose(R["BOOK"][chk], lake[chk], atol=2e-3), float(np.nanmax(np.abs(R["BOOK"][chk] - lake[chk])))
log("BOOK reproduces lake R_book60 on", int(chk.sum()), "rows")
pos = lambda rows: np.searchsorted(U, rows)
X = {v: R[v] - R["BOOK"] for v in V if v != "BOOK"}
res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "setups": SIG, "book_check_rows": int(chk.sum())}

# ── selection on MINE ──
mM = inwin(P[:, 1], "MINE"); mV = inwin(P[:, 1], "VERIFY")
grid = {}
choice1 = {}
for i, s in enumerate(SIG):
    rr = P[mM & (P[:, 0] == i), 1]; ix = pos(rr)
    g = {v: round(float(np.nanmean(X[v][ix])), 3) for v in X} if len(rr) else {}
    grid[s] = {"n_mine": int(len(rr)), "mine": g}
    best = max(g, key=g.get) if g else None
    choice1[s] = best if (len(rr) >= 300 and best is not None and g[best] >= 0.25) else "BOOK"
uM = np.unique(P[mM, 1]); uV = np.unique(P[mV, 1])
choice2 = {}
for q in range(5):
    ix = pos(uM[atrq[uM] == q]); g = {v: round(float(np.nanmean(X[v][ix])), 3) for v in X}
    best = max(g, key=g.get); choice2[q] = best if g[best] >= 0.25 else "BOOK"
    grid[f"ATR q{q + 1}"] = {"n_mine": int(len(ix)), "mine": g}
res["choice_H1"] = choice1; res["choice_H2"] = {f"ATR q{q + 1}": v for q, v in choice2.items()}
json.dump({"H1": choice1, "H2": res["choice_H2"], "at": time.strftime("%FT%T")}, open(f"{H}/CHOICE.json", "w"), indent=1, ensure_ascii=False)
log("choices H1", {k: v for k, v in choice1.items() if v != "BOOK"}, "H2", res["choice_H2"])


def policy_x(rows, chosen):
    ix = pos(rows); out = np.zeros(len(rows))
    for j, v in enumerate(chosen):
        if v != "BOOK":
            out[j] = X[v][ix[j]]
    return out


def verdict(x, rows):
    k = np.isfinite(x); x, rows = x[k], rows[k]; d = Dd[rows]; yy = pd.Series(x).groupby(d.astype("U4")).mean(); ys = pd.Series(x).groupby(d.astype("U4")).sum()
    mean = float(x.mean()); bb = block_bound(x, d, ALPHA, +1); db = day_bound(x, d, ALPHA, +1)
    share = float(ys.clip(lower=0).max() / max(ys.clip(lower=0).sum(), 1e-9)); nd = len(np.unique(d)); nt = len(np.unique(tid[rows]))
    first = mean >= 0.15
    ok = first and mean >= 0.5 and bb > 0 and int((yy > 0).sum()) >= 6 and share <= 0.25 and nd >= 200 and nt >= 100
    v = "STOP" if not first else ("SUPPORTED" if ok else ("WEAK" if (mean >= 0.3 and db > 0) else "NULL"))
    return {"n": int(len(x)), "mean": round(mean, 3), "median": round(float(np.median(x)), 3), "block_bound": round(bb, 3), "day_bound": round(db, 3),
            "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "yearly": yy.round(3).to_dict(), "max_year_share": round(share, 3), "days": nd, "tickers": nt, "verdict": v}


# ── H1 / H2 on VERIFY ──
rV1 = P[mV, 1]; ch1 = [choice1[SIG[i]] for i in P[mV, 0]]; x1 = policy_x(rV1, ch1)
rM1 = P[mM, 1]; xm1 = policy_x(rM1, [choice1[SIG[i]] for i in P[mM, 0]])
res["H1"] = {"MINE_in_sample_mean": round(float(np.nanmean(xm1)), 3), **verdict(x1, rV1)}
chg = np.array([c != "BOOK" for c in ch1]); res["H1"]["changed_only"] = {"n": int(chg.sum()), "mean": round(float(np.nanmean(x1[chg])), 3) if chg.any() else None}
x2 = policy_x(uV, [choice2[int(q)] if q >= 0 else "BOOK" for q in atrq[uV]]); xm2 = policy_x(uM, [choice2[int(q)] if q >= 0 else "BOOK" for q in atrq[uM]])
res["H2"] = {"MINE_in_sample_mean": round(float(np.nanmean(xm2)), 3), **verdict(x2, uV)}
log("H1", {k: v for k, v in res["H1"].items() if k != "yearly"}); log("H2", {k: v for k, v in res["H2"].items() if k != "yearly"})

# ── descriptive ──
for i, s in enumerate(SIG):
    rr = P[mV & (P[:, 0] == i), 1]; ix = pos(rr)
    grid[s]["n_verify"] = int(len(rr)); grid[s]["verify"] = {v: round(float(np.nanmean(X[v][ix])), 3) for v in X} if len(rr) else {}
for q in range(5):
    ix = pos(uV[atrq[uV] == q]); grid[f"ATR q{q + 1}"]["n_verify"] = int(len(ix)); grid[f"ATR q{q + 1}"]["verify"] = {v: round(float(np.nanmean(X[v][ix])), 3) for v in X}
res["grid"] = grid


def prof(rows):
    ix = pos(rows); out = {}
    for v in V:
        r = R[v][ix]; hb = XB[v][ix].astype(float); k = np.isfinite(r)
        out[v] = {"mean_R": round(float(r[k].mean()), 3), "median_R": round(float(np.median(r[k])), 3), "win_pct": round(float((r[k] > 0).mean() * 100), 1),
                  "p5": round(float(np.percentile(r[k], 5)), 2), "stopped_pct": round(float((WHY[v][ix][k] > 0).mean() * 100), 1),
                  "hold_mean": round(float(hb[k].mean()), 1), "R_per_hold_day": round(float(r[k].sum() / max(hb[k].sum(), 1)), 4),
                  "x_vs_book": round(float(np.nanmean(r[k] - R["BOOK"][ix][k])), 3) if v != "BOOK" else 0.0}
    return out


res["uniform"] = {"MINE": prof(uM), "VERIFY": prof(uV), "HOLDOUT_2022_26_prod": prof(hold_rows),
                  "market_sample_MINE": prof(mk_rows[Dd[mk_rows] <= "2012-12-31"]), "market_sample_VERIFY": prof(mk_rows[Dd[mk_rows] >= "2013-01-02"])}
res["uniform_by_band_VERIFY"] = {b: {v: round(float(np.nanmean(X[v][pos(uV[band[uV] == i])])), 3) for v in X} for i, b in enumerate(["<$21", "$21-89", ">=$89"])}
res["uniform_yearly_x"] = {v: pd.Series(X[v][pos(np.r_[uM, uV])]).groupby(Dd[np.r_[uM, uV]].astype("U4")).mean().round(3).to_dict() for v in X}
xh = policy_x(hold_rows, [choice2[int(q)] if q >= 0 else "BOOK" for q in atrq[hold_rows]])
res["HOLDOUT_H2_rule"] = {"mean": round(float(np.nanmean(xh)), 3), "yearly": pd.Series(xh).groupby(Dd[hold_rows].astype("U4")).mean().round(3).to_dict()}
res["verdict"] = {"H1": res["H1"]["verdict"], "H2": res["H2"]["verdict"]}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done", res["verdict"])
