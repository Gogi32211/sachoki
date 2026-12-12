"""TL_RETEST_V1 — sealed test. usage (repo root): backend/.venv/bin/python research_out/tl_retest_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import scipy.sparse as sp  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; SEED = SPEC["seed"]; ALPHA = 0.025
bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); R2 = bk.R2
E = pd.read_parquet(f"{H}/data/events.parquet"); MK = np.load(f"{H}/data/marks.npz", allow_pickle=False)
log("events", len(E), E.status.value_counts().to_dict())
CAL = np.unique(bk.D[bk.ok]); DIX = {d: i for i, d in enumerate(CAL)}
WINS = {k: tuple(W[k]) for k in ("MINE", "VERIFY", "HOLDOUT")}; WINS["2004-21"] = (W["MINE"][0], W["VERIFY"][1])


def valid(rows):
    rows = np.asarray(rows, np.int64); v = rows >= 0
    v[v] = bk.ok[rows[v]] & np.isfinite(M2[rows[v]]); return v


def inwin(rows, w):
    rows = np.asarray(rows, np.int64); m = np.zeros(len(rows), bool); v = rows >= 0
    m[v] = bk.in_window(rows[v], *WINS[w]); return m


def _boot_idx(nd, reps, mb, rng):
    """stationary block bootstrap day indices: (reps, nd)."""
    out = np.empty((reps, nd), np.int64)
    for r in range(reps):
        i = 0
        while i < nd:
            s = rng.integers(nd); L = rng.geometric(1 / mb) if mb > 1 else 1
            k = min(L, nd - i); out[r, i:i + k] = (s + np.arange(k)) % nd; i += k
    return out


def boot_diff(dA, xA, dB, xB, mb=20, reps=5000, alpha=ALPHA):
    """D = mean(xA) − mean(xB); joint calendar bootstrap (both sets on the same day draws). → (D, lower bound)."""
    days = np.unique(np.r_[dA, dB]); nd = len(days); ia = np.searchsorted(days, dA); ib = np.searchsorted(days, dB)
    sA = np.bincount(ia, xA, nd); cA = np.bincount(ia, minlength=nd).astype(float)
    sB = np.bincount(ib, xB, nd); cB = np.bincount(ib, minlength=nd).astype(float)
    D = xA.mean() - xB.mean(); rng = np.random.default_rng(SEED)
    res = []
    for chunk in range(0, reps, 500):
        I = _boot_idx(nd, min(500, reps - chunk), mb, rng)
        a = sA[I].sum(1) / np.maximum(cA[I].sum(1), 1); b = sB[I].sum(1) / np.maximum(cB[I].sum(1), 1)
        res.append(a - b)
    res = np.concatenate(res); return float(D), float(np.quantile(res, alpha))


def boot_mean(d, x, mb=20, reps=5000, alpha=ALPHA):
    days = np.unique(d); nd = len(days); i = np.searchsorted(days, d)
    s = np.bincount(i, x, nd); c = np.bincount(i, minlength=nd).astype(float); rng = np.random.default_rng(SEED)
    res = []
    for chunk in range(0, reps, 500):
        I = _boot_idx(nd, min(500, reps - chunk), mb, rng); res.append(s[I].sum(1) / np.maximum(c[I].sum(1), 1))
    return float(x.mean()), float(np.quantile(np.concatenate(res), alpha))


def stats(rows, label=""):
    rows = np.asarray(rows, np.int64)
    if len(rows) == 0:
        return {"n": 0}
    r, m = R2[rows], M2[rows]
    return {"n": int(len(rows)), "days": int(len(np.unique(bk.D[rows]))), "tickers": int(len(np.unique(bk.tk[rows]))),
            "raw_mean": round(float(r.mean()), 3), "raw_median": round(float(np.median(r)), 3), "win": round(float((r > 0).mean() * 100), 1),
            "M2_mean": round(float(m.mean()), 3), "M2_median": round(float(np.median(m)), 3)}


OUT = {"seal": SEAL, "built": time.strftime("%Y-%m-%dT%H:%M:%S")}
# ───────────── status + entries
ent = {"E1": E.row_b.to_numpy(), "E2": E.row_r.to_numpy(), "E3": E.row_e3.to_numpy(), "E4": E.row_e4.to_numpy()}
OUT["status"] = {w: E[inwin(E.row_b, w)].status.value_counts(normalize=True).round(3).to_dict() for w in WINS}
OUT["status_n"] = {w: E[inwin(E.row_b, w)].status.value_counts().to_dict() for w in WINS}
OUT["retest_bars"] = E[E.status == "RETEST"].eval("row_r - row_b").describe().round(2).to_dict()
OUT["entries"] = {w: {k: stats(v[valid(v) & inwin(v, w)]) for k, v in ent.items()} for w in WINS}
log("entries 2004-21", {k: v.get("M2_mean") for k, v in OUT["entries"]["2004-21"].items()})

# E2L limit fills — trail_v2 rules from the fill bar (descriptive)
o, h, l, c, atrp, ends = bk.o, bk.h, bk.l, bk.c, bk.atrp, bk.ends_of
dmean = pd.Series(R2[bk.ok & np.isfinite(R2)]).groupby(bk.D[bk.ok & np.isfinite(R2)]).mean()
lim = []
for j, px in zip(E.row_lim.to_numpy(), E.lim_px.to_numpy()):
    if j < 1 or not np.isfinite(px) or not bk.ok[j - 1]:
        lim.append((np.nan, np.nan, -1)); continue
    S = 0.0015; e = px * (1 + S); tr = min(max(atrp[j - 1] * 12, 0.15), 0.60); pk = max(e, h[j]); hd = e * 0.85
    end = min(j + 61, ends[j]); r = np.nan
    for q in range(j + 1, end):
        if o[q] <= hd: r = o[q] / e - 1 - S; break
        if l[q] <= hd: r = -0.15 - S; break
        ts = pk * (1 - tr)
        if o[q] <= ts: r = o[q] / e - 1 - S; break
        if l[q] <= ts: r = ts / e - 1 - S; break
        pk = max(pk, h[q])
    if r != r: r = c[end - 1] / e - 1 - S
    lim.append((r * 100, r * 100 - dmean.get(bk.D[j - 1], np.nan), j))
LM = pd.DataFrame(lim, columns=["raw", "mkt", "row"])
OUT["E2L"] = {}
for w in WINS:
    m = LM.row.to_numpy() >= 0; m[m] = bk.in_window(LM.row.to_numpy()[m] - 1, *WINS[w]); X = LM[m & np.isfinite(LM.mkt)]
    OUT["E2L"][w] = {"n": int(len(X)), "raw_mean": round(X.raw.mean(), 3), "raw_median": round(X.raw.median(), 3), "win": round((X.raw > 0).mean() * 100, 1), "mkt_mean": round(X.mkt.mean(), 3)}

# ───────────── H1
def h1_window(w):
    a = E.row_r.to_numpy(); b = E.row_b.to_numpy(); va = valid(a) & inwin(a, w); vb = valid(b) & inwin(b, w)
    A, B_ = a[va], b[vb]
    D, lb = boot_diff(bk.D[A], M2[A], bk.D[B_], M2[B_]); _, lbd = boot_diff(bk.D[A], M2[A], bk.D[B_], M2[B_], mb=1)
    return {"D1": round(D, 3), "block_lb": round(lb, 3), "day_lb": round(lbd, 3), "E2": stats(A), "E1": stats(B_)}, A, B_
H1 = {w: h1_window(w)[0] for w in ("MINE", "VERIFY", "HOLDOUT", "2004-21")}
_, A21, B21 = h1_window("2004-21")
yrs = {}
for y in range(2004, 2022):
    a = A21[bk.D[A21].astype("U4") == str(y)]; b = B21[bk.D[B21].astype("U4") == str(y)]
    if len(a) >= 20 and len(b) >= 20: yrs[y] = round(float(M2[a].mean() - M2[b].mean()), 3)
H1["years"] = yrs; H1["years_pos"] = f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}"
H1["bands"] = {nm: round(float(M2[A21[bk.band[A21] == bi]].mean() - M2[B21[bk.band[B21] == bi]].mean()), 3) for bi, nm in enumerate(("$8-21", "$21-89", ">=$89"))}
stop1 = H1["MINE"]["D1"] < 0.25
p = H1["2004-21"]
sup1 = (not stop1) and p["D1"] >= 0.25 and p["block_lb"] > 0 and H1["MINE"]["D1"] > 0 and H1["VERIFY"]["D1"] > 0 and \
       sum(v > 0 for v in yrs.values()) >= 12 and p["E2"]["days"] >= 200 and p["E2"]["tickers"] >= 100
weak1 = (not stop1) and p["D1"] >= 0.125 and p["day_lb"] > 0
H1["first_test_STOP"] = bool(stop1); H1["verdict"] = "SUPPORTED" if sup1 else ("WEAK" if weak1 else "NULL")
# paired + E1 by later status (descriptive)
both = valid(E.row_r) & valid(E.row_b) & inwin(E.row_b, "2004-21")
H1["paired_E2_minus_E1_2004_21"] = round(float((M2[E.row_r[both]] - M2[E.row_b[both]]).mean()), 3)
H1["E1_by_status_2004_21"] = {s: stats(E.row_b[(E.status == s) & valid(E.row_b) & inwin(E.row_b, "2004-21")].to_numpy()) for s in ("RETEST", "FAIL", "NONE")}
H1["v3_E2_2004_21"] = verdict_v3(R2[A21], M2[A21], bk.D[A21], bk.tk[A21], ALPHA)
OUT["H1"] = H1; log("H1", {w: H1[w]["D1"] for w in ("MINE", "VERIFY", "HOLDOUT", "2004-21")}, H1["verdict"])

# ───────────── H2 universe + conditions
EI = MK["event_index"]; names = MK["names"]; PB, PP, PR = MK["B"], MK["P"], MK["R"]
U = E.loc[EI].copy(); U["mi"] = np.arange(len(EI))
rr = U.row_r.to_numpy(); vU = valid(rr); U = U[vU]; rr = rr[vU]; mi = U.mi.to_numpy()
x_all = M2[rr]; d_all = bk.D[rr]; tk_all = bk.tk[rr]
wM, wV, wH = inwin(rr, "MINE"), inwin(rr, "VERIFY"), inwin(rr, "HOLDOUT"); w21 = inwin(rr, "2004-21")
PRIM = ["brk_vol", "brk_clv", "brk_dist", "brk_gap", "line_len", "brk_rsi", "pre_dd", "pb_bars", "run_up", "pb_depth", "pb_vol",
        "r_clv", "r_vol", "r_wick", "r_rsi", "r_pen"]
cond_names, cond_cols = [], []
for f in PRIM:
    v = U[f].to_numpy(float); q1, q2 = np.nanquantile(v[wM], [1 / 3, 2 / 3])
    for lab, m in (("low", v <= q1), ("mid", (v > q1) & (v <= q2)), ("high", v > q2)):
        cond_names.append(f"{f}:{lab}"); cond_cols.append(m & np.isfinite(v))
for nm, vals in (("C:rs", [1, 0]), ("C:spy", [0, 1, 2, 3]), ("P:e200", range(5)), ("P:ret60", range(5)), ("P:dd60", range(5))):
    v = U[nm].to_numpy()
    for k in vals:
        cond_names.append(f"{nm}={k}"); cond_cols.append(v == k)
for pos, M_ in (("B", PB), ("P", PP), ("R", PR)):
    for j, nm in enumerate(names):
        m = M_[j][mi]; fr = m[wM].mean()
        if 0.03 <= fr <= 0.60:
            cond_names.append(f"{pos}|{nm}"); cond_cols.append(m)
C = np.array(cond_cols, bool); log("H2 universe", len(U), "MINE", int(wM.sum()), "conditions", len(C))

dM = d_all[wM]; xM = x_all[wM]; CM = C[:, wM]
mdays, mday_ix = np.unique(dM, return_inverse=True)
Dmat = sp.csr_matrix((np.ones(len(dM)), (np.arange(len(dM)), mday_ix)), shape=(len(dM), len(mdays)))


def score_all(Cm, x):
    """Δ (in − out), support share, n days in, analytic day-cluster SE for every condition row of Cm (bool, conds × events)."""
    Cf = Cm.astype(np.float32); n = Cm.shape[1]; cin = Cf.sum(1); tot = x.sum()
    sin = Cf @ x; mu_in = sin / np.maximum(cin, 1); mu_out = (tot - sin) / np.maximum(n - cin, 1)
    S_in = (Cf * x) @ Dmat; N_in = Cf @ Dmat                          # conds × days
    S_all = x @ Dmat; N_all = np.ones(n) @ Dmat
    S_in = np.asarray(S_in); N_in = np.asarray(N_in); S_all = np.asarray(S_all).ravel(); N_all = np.asarray(N_all).ravel()
    var_in = ((S_in - mu_in[:, None] * N_in) ** 2).sum(1) / np.maximum(cin, 1) ** 2
    var_out = (((S_all - S_in) - mu_out[:, None] * (N_all - N_in)) ** 2).sum(1) / np.maximum(n - cin, 1) ** 2
    ndays = (N_in > 0).sum(1)
    return mu_in - mu_out, cin / n, ndays, np.sqrt(var_in + var_out)


def select(x):
    D, sup, nd, se = score_all(CM, x)
    ok = (sup >= 0.05) & (nd >= 150)
    single_ok = ok & (D - 1.645 * se > 0)
    top = np.argsort(-np.where(single_ok, D, -np.inf))[:12]; top = [t for t in top if single_ok[t]]
    best = (-np.inf, ())
    for t in np.flatnonzero(ok):
        if D[t] > best[0]: best = (float(D[t]), (int(t),))
    pairs = []
    for i in range(len(top)):
        for j in range(i + 1, len(top)):
            m = CM[top[i]] & CM[top[j]]; pairs.append(((top[i], top[j]), m))
    if pairs:
        Pm = np.array([m for _, m in pairs]); Dp, sp_, ndp, _ = score_all(Pm, x); okp = (sp_ >= 0.05) & (ndp >= 150)
        order = np.argsort(-np.where(okp, Dp, -np.inf))[:12]; tpairs = [(pairs[k][0], pairs[k][1]) for k in order if okp[k]]
        for k in np.flatnonzero(okp):
            if Dp[k] > best[0] + 1e-12: best = (float(Dp[k]), tuple(int(z) for z in pairs[k][0]))
        trip = []
        for (a, b), m in tpairs:
            for t in top:
                if t in (a, b): continue
                key = tuple(sorted((int(a), int(b), int(t))))
                trip.append((key, m & CM[t]))
        if trip:
            seen = {}; [seen.setdefault(k, m) for k, m in trip]; keys = list(seen); Tm = np.array([seen[k] for k in keys])
            Dt, st_, ndt, _ = score_all(Tm, x); okt = (st_ >= 0.05) & (ndt >= 150)
            for k in np.flatnonzero(okt):
                if Dt[k] > best[0] + 1e-12: best = (float(Dt[k]), keys[k])
    return best, D, sup, nd, se, top


best, Ds, sup, nd, se, top = select(xM)
combo = [cond_names[i] for i in best[1]]
log("H2 selected", combo, "MINE score", round(best[0], 3))
rng = np.random.default_rng(SEED); yM = dM.astype("U4"); plac = []
for r_ in range(100):
    xs = xM.copy()
    for y in np.unique(yM):
        m = np.flatnonzero(yM == y); xs[m] = xs[rng.permutation(m)]
    plac.append(select(xs)[0][0])
    if r_ % 20 == 0: log("placebo", r_, round(plac[-1], 3))
p95 = float(np.quantile(plac, 0.95)); stop2 = best[0] <= p95
cm_all = np.ones(len(U), bool)
for i in best[1]: cm_all &= C[i]
def h2_read(wmask):
    a = wmask & cm_all; b = wmask & ~cm_all
    if a.sum() < 20 or b.sum() < 20: return {"n_in": int(a.sum())}
    D, lb = boot_diff(d_all[a], x_all[a], d_all[b], x_all[b]); _, lbd = boot_diff(d_all[a], x_all[a], d_all[b], x_all[b], mb=1)
    ra = R2[rr[a]]
    return {"D2": round(D, 3), "block_lb": round(lb, 3), "day_lb": round(lbd, 3), "n_in": int(a.sum()), "days_in": int(len(np.unique(d_all[a]))),
            "tickers_in": int(len(np.unique(tk_all[a]))), "share_in": round(float(a.sum() / wmask.sum()), 3), "M2_in": round(float(x_all[a].mean()), 3),
            "M2_out": round(float(x_all[b].mean()), 3), "raw_in": round(float(ra.mean()), 3), "raw_med_in": round(float(np.median(ra)), 3),
            "win_in": round(float((ra > 0).mean() * 100), 1)}
H2 = {"combo": combo, "MINE_score": round(best[0], 3), "placebo_p95": round(p95, 3), "placebo_median": round(float(np.median(plac)), 3),
      "first_test_STOP": bool(stop2), "top_singles": [{"cond": cond_names[t], "D": round(float(Ds[t]), 3), "share": round(float(sup[t]), 3)} for t in top]}
for w, m in (("MINE", wM), ("VERIFY", wV), ("HOLDOUT", wH), ("2004-21", w21)):
    H2[w] = h2_read(m)
yrs2 = {}
for y in range(2004, 2022):
    m = w21 & (d_all.astype("U4") == str(y)); a = m & cm_all; b = m & ~cm_all
    if a.sum() >= 10 and b.sum() >= 10: yrs2[y] = round(float(x_all[a].mean() - x_all[b].mean()), 3)
H2["years"] = yrs2; H2["years_pos"] = f"{sum(v > 0 for v in yrs2.values())}/{len(yrs2)}"
V = H2["VERIFY"]; P21 = H2["2004-21"]
sup2 = (not stop2) and V.get("D2", -9) >= 0.5 and V.get("block_lb", -9) > 0 and sum(v > 0 for v in yrs2.values()) >= 12 and \
       P21.get("days_in", 0) >= 200 and P21.get("tickers_in", 0) >= 100 and V.get("days_in", 0) >= 100
weak2 = (not stop2) and V.get("D2", -9) >= 0.25 and V.get("day_lb", -9) > 0
H2["verdict"] = "SUPPORTED" if sup2 else ("WEAK" if weak2 else "NULL")
OUT["H2"] = H2; log("H2", H2["verdict"], "VERIFY", V)

# ───────────── good vs bad profile (2004-21, hindsight lens, descriptive)
G = w21.copy(); q1, q2 = np.quantile(x_all[G], [1 / 3, 2 / 3]); good = G & (x_all >= q2); bad = G & (x_all <= q1)
prof = {"cut_bad_le": round(float(q1), 2), "cut_good_ge": round(float(q2), 2), "n_good": int(good.sum()), "n_bad": int(bad.sum()),
        "good_raw_mean": round(float(R2[rr[good]].mean()), 2), "bad_raw_mean": round(float(R2[rr[bad]].mean()), 2), "primitives": {}, "context": {}, "marks": []}
for f in PRIM:
    v = U[f].to_numpy(float); prof["primitives"][f] = {"good_med": round(float(np.nanmedian(v[good])), 3), "bad_med": round(float(np.nanmedian(v[bad])), 3), "all_med": round(float(np.nanmedian(v[G])), 3)}
for nm in ("C:rs", "C:spy", "P:e200", "P:ret60", "P:dd60"):
    v = U[nm].to_numpy(); prof["context"][nm] = {"good": pd.Series(v[good]).value_counts(normalize=True).round(3).sort_index().to_dict(), "bad": pd.Series(v[bad]).value_counts(normalize=True).round(3).sort_index().to_dict()}
mk = []
for i, nm in enumerate(cond_names):
    if "|" not in nm: continue
    fg, fb = C[i][good].mean(), C[i][bad].mean()
    if max(fg, fb) >= 0.05: mk.append((nm, round(float(fg), 3), round(float(fb), 3), round(float((fg + 1e-3) / (fb + 1e-3)), 2)))
mk.sort(key=lambda t: -abs(np.log(t[3]))); prof["marks"] = mk[:25]
OUT["profile_good_vs_bad"] = prof

# ───────────── examples (HOLDOUT retests, 6 good, 6 bad)
qh1, qh2 = np.quantile(x_all[wH], [1 / 3, 2 / 3]) if wH.sum() > 30 else (np.nan, np.nan)
rs = np.random.default_rng(SEED); ex = []
for lab, m in (("good", wH & (x_all >= qh2)), ("bad", wH & (x_all <= qh1))):
    ids = np.flatnonzero(m)
    for i in rs.choice(ids, min(6, len(ids)), replace=False):
        e = U.iloc[i]
        ex.append({"kind": lab, "ticker": e.ticker, "sym": e.sym, "d_b": e.d_b, "d_r": e.d_r, "piv_d": bk.D[int(e.piv_row)], "line_v": e.line_v,
                   "line_s": e.line_s, "row_b": int(e.row_b), "row_r": int(e.row_r), "piv_row": int(e.piv_row), "raw": round(float(R2[rr[i]]), 2), "M2": round(float(x_all[i]), 2),
                   "combo": bool(cm_all[i])})
OUT["examples"] = ex
OUT["final"] = {"H1_RETEST_ENTRY": {"verdict": H1["verdict"]}, "H2_PATH_COMBO": {"verdict": H2["verdict"]},
                "note": f"H1 MINE D1 {H1['MINE']['D1']} (first test {'STOP' if stop1 else 'pass'}); H2 MINE score {H2['MINE_score']} vs placebo p95 {H2['placebo_p95']} ({'STOP' if stop2 else 'pass'})"}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=lambda o: o.item() if hasattr(o, "item") else str(o))
log("done", OUT["final"])
