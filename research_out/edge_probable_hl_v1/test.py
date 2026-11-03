"""EDGE_PROBABLE_HL_V1 — the sealed test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/edge_probable_hl_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert len(sys.argv) > 1 and SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                   # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 3; SHR = 50.0
bk = Book21(first="2004-01-02", last="2021-09-30"); n = bk.n
el = bk.ok & np.isfinite(bk.A2)


@njit(cache=True)
def scan(h, l, starts, ends):
    """typ: pivot-low type at the pivot bar (1 LL, 2 HL; hindsight label, used only as the FIT target and for description);
    nxt_hi: next pivot high type after a pivot low (1 LH, 2 HH); cand: real-time CANDIDATE_HL."""
    N = len(h); typ = np.zeros(N, np.int8); htyp = np.zeros(N, np.int8); cand = np.zeros(N, np.bool_); nxt_hi = np.zeros(N, np.int8)
    for s, e in zip(starts, ends):
        prev_l = -1.0; prev_h = -1.0
        for i in range(s + 3, e - 3):
            lo = True; hi = True
            for j in range(i - 3, i + 4):
                if l[j] < l[i]:
                    lo = False
                if h[j] > h[i]:
                    hi = False
            if hi:
                if prev_h > 0:
                    htyp[i] = 2 if h[i] > prev_h else 1
                prev_h = h[i]
            if lo:
                if prev_l > 0:
                    typ[i] = 2 if l[i] > prev_l else 1
                prev_l = l[i]
        last_hi = 0
        for i in range(e - 1, s - 1, -1):
            if htyp[i] > 0:
                last_hi = htyp[i]
            if typ[i] > 0:
                nxt_hi[i] = last_hi
        conf_low = -1.0
        for t in range(s, e):
            p = t - 3
            if p >= s + 3 and p < e - 3:
                isl = True
                for j in range(p - 3, p + 4):
                    if l[j] < l[p]:
                        isl = False; break
                if isl:
                    conf_low = l[p]
            if t >= s + 3 and conf_low > 0:
                if l[t] <= l[t - 1] and l[t] <= l[t - 2] and l[t] <= l[t - 3] and l[t] > conf_low:
                    cand[t] = True
    return typ, nxt_hi, cand


st_ = np.asarray(bk.starts, np.int64); en_ = np.r_[st_[1:], n].astype(np.int64)
typ, nxt_hi, CAND = scan(bk.h.astype(float), bk.l.astype(float), st_, en_)
KD = f"{RO}/rare_seq_v1b/data"
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(n)}))
K = c.execute(f"SELECT b.row, k.id1 FROM '{KD}/keys.parquet' k JOIN bkx b ON b.sym = k.ticker AND b.d = k.date WHERE k.id1 IS NOT NULL").df()
KEY = np.full(n, -1, np.int64); KEY[K.row.to_numpy(np.int64)] = K.id1.to_numpy(np.int64)
# ---- fit P_HL on 2004-08 only
fitw = bk.D <= WIN["FIT"][1]
fm = el & CAND & fitw & (KEY >= 0)
y = (typ[fm] == 2).astype(float); kk = KEY[fm]
base = float(y.mean())
nk = int(KEY.max()) + 1
cnt = np.bincount(kk, minlength=nk).astype(float); hit = np.bincount(kk, y, minlength=nk)
P = (hit + SHR * base) / (cnt + SHR)
PHL = np.full(n, base); PHL[KEY >= 0] = P[KEY[KEY >= 0]]
q1, q2 = np.quantile(PHL[fm], [1 / 3, 2 / 3])
log("fit: candidate-HL bars", int(fm.sum()), "base P(HL)", round(base, 3), "tercile cuts", round(float(q1), 3), round(float(q2), 3))
# ---- edge fires
F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")], ignore_index=True)
F["row"] = bk.rows_of("sym", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
F = F[F.row >= 0]; F = F[el[F.row.to_numpy()]].copy()
F["A2"] = bk.A2[F.row]; F["y"] = F.d.astype(str).str[:4]
F["x"] = F.A2 - F.groupby(["setup", "y"]).A2.transform("mean")
E = F.groupby("row").agg(x=("x", "mean")).reset_index()
r = E.row.to_numpy(np.int64); X = E.x.to_numpy(); D = bk.D[r]; TK = bk.tk[r]
cand = CAND[r]; p = PHL[r]
W = {w: bk.in_window(r, *WIN[w]) for w in ("FIT", "MINE", "VERIFY")}
log("edge ticker-days", len(E), "candidate-HL share", round(float(cand.mean()), 3))


def stats(m):
    x = X[m]
    if len(x) == 0:
        return {"n": 0}
    return {"n": int(len(x)), "days": int(len(np.unique(D[m]))), "tickers": int(len(np.unique(TK[m]))), "mean": round(float(x.mean()), 3),
            "median": round(float(np.median(x)), 3)}


ARMS = {"H1_EDGE_AT_CANDIDATE_HL": (cand, +1), "H2_EDGE_AT_PROBABLE_HL": (cand & (p >= q2), +1), "H3_EDGE_AT_IMPROBABLE_HL": (cand & (p < q1), -1)}
res = {"spec": f"seal {SEAL}", "fit": {"base_P_HL": base, "q1": float(q1), "q2": float(q2)}, "tests": {}, "descriptive": {}}
for arm, (mk, side) in ARMS.items():
    fit = stats(mk & W["FIT"]); mine = stats(mk & W["MINE"]); ver = stats(mk & W["VERIFY"])
    stop = mine.get("n", 0) == 0 or side * mine["mean"] < 0.25
    rec = {"FIT_insample": fit, "MINE_first_test": mine, "VERIFY": ver, "STOP": bool(stop)}
    v = mk & W["VERIFY"]
    if v.sum() >= 30:
        bb = block_bound(X[v], D[v], ALPHA, side); db = day_bound(X[v], D[v], ALPHA, side)
        yy = pd.Series(X[v]).groupby(pd.Series(D[v]).str[:4]).mean()
        ys = int((side * yy > 0).sum())
        rec.update({"verify_block_bound": round(bb, 3), "verify_day_bound": round(db, 3), "verify_years_on_side": f"{ys}/{len(yy)}", "verify_yearly": yy.round(2).to_dict()})
        sup = (not stop) and side * X[v].mean() >= 0.5 and side * bb > 0 and ys >= 6 and len(np.unique(D[v])) >= 200 and len(np.unique(TK[v])) >= 100
        weak = (not stop) and side * X[v].mean() >= 0.3 and side * db > 0
        rec["verdict"] = "SUPPORTED" if sup else "WEAK" if weak else ("NULL (STOP)" if stop else "NULL")
    else:
        rec["verdict"] = "NULL"
    res["tests"][arm] = rec
    log(arm, "FIT", fit, "MINE", mine, "VERIFY", ver, "→", rec["verdict"], {k: rec.get(k) for k in ("verify_block_bound", "verify_years_on_side")})
# calibration (all eligible candidate-HL bars, VERIFY): did P_HL rank HL formation out of the fit window?
vm = el & CAND & bk.in_window(np.arange(n), *WIN["VERIFY"])
for lab, m in (("low", PHL < q1), ("mid", (PHL >= q1) & (PHL < q2)), ("high", PHL >= q2)):
    mm = vm & m
    res["descriptive"][f"calibration_VERIFY_{lab}"] = {"n": int(mm.sum()), "became_HL": round(float((typ[mm] == 2).mean() * 100), 1),
                                                       "HL_then_HH": round(float(((typ[mm] == 2) & (nxt_hi[mm] == 2)).mean() * 100), 1),
                                                       "A2_all_bars": round(float(bk.A2[mm].mean()), 3)}
res["descriptive"]["edge_not_candidate_VERIFY"] = stats(~cand & W["VERIFY"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("descriptive", json.dumps(res["descriptive"], default=str))
log("done")
