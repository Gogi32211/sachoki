"""LL_EARLY_ENTRY_V1 — the sealed test (mirror of HL_EARLY_ENTRY_V1) (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/ll_early_entry_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert len(sys.argv) > 1 and SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                                # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 3
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n
el = bk.ok & np.isfinite(bk.A2)


@njit(cache=True)
def scan(h, l, starts, ends):
    """production pivot lows (7-bar window min); typ 1 = LL, 2 = HL; nxt_hi = type of the NEXT pivot high after a pivot low
    (here: of the NEXT pivot LOW, 1 = LL, 2 = HL); cand[t] = CANDIDATE_LL using only pivots confirmed by t (p + 3 <= t)."""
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
        # type of the NEXT pivot low after each pivot low (1 = LL, 2 = HL)
        last_lo = 0
        for i in range(e - 1, s - 1, -1):
            if typ[i] > 0:
                nxt_hi[i] = last_lo
                last_lo = typ[i]
        # candidate HL in real time
        conf_low = -1.0
        for t in range(s, e):
            p = t - 3                                   # pivot at p becomes known at t = p + 3
            if p >= s + 3 and p < e - 3:
                isl = True
                for j in range(p - 3, p + 4):
                    if l[j] < l[p]:
                        isl = False; break
                if isl:
                    conf_low = l[p]
            if t >= s + 3 and conf_low > 0:
                if l[t] <= l[t - 1] and l[t] <= l[t - 2] and l[t] <= l[t - 3] and l[t] <= conf_low:
                    cand[t] = True
    return typ, nxt_hi, cand


st_ = np.asarray(bk.starts, np.int64); en_ = np.r_[st_[1:], n].astype(np.int64)
typ, nxt_hi, CAND = scan(bk.h.astype(float), bk.l.astype(float), st_, en_)
log("pivot lows", int((typ > 0).sum()), "candidate-LL bars", int(CAND.sum()))
KD = f"{RO}/rare_seq_v1b/data"
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(n)}))
K = c.execute(f"""SELECT b.row FROM '{KD}/keys.parquet' k JOIN '{KD}/dict_F1.parquet' d ON d.id = k.id1 JOIN bkx b ON b.sym = k.ticker AND b.d = k.date
                  WHERE (regexp_matches(string_split(d.key, '>')[1], '^Z[12]GL(46|5)$')::INT + regexp_matches(string_split(d.key, '>')[2], '^Z[12]GL(46|5)$')::INT
                         + regexp_matches(string_split(d.key, '>')[3], '^Z[12]GL(46|5)$')::INT) >= 2 AND NOT regexp_matches(string_split(d.key, '>')[3], '^Z7L')""").df()
PAT = np.zeros(n, bool); PAT[K.row.to_numpy(np.int64)] = True
H1m = PAT & CAND
log("PATTERN bars", int(PAT.sum()), "H1 bars", int(H1m.sum()))
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w if w != "HOLDOUT" else "HOLDOUT_descriptive"]) for w in ("MINE", "VERIFY", "HOLDOUT")}
MV = W["MINE"] | W["VERIFY"]
mon = pd.Series(bk.D).str[:7].to_numpy()
cm_ = el & CAND & ~PAT
cell = pd.DataFrame({"m": mon[cm_], "b": bk.band[cm_], "a": bk.A2[cm_]}).groupby(["m", "b"]).a.agg(["mean", "size"])
cell = cell[cell["size"] >= 20]["mean"]
X3 = np.where(H1m & el, bk.A2 - cell.reindex(pd.MultiIndex.from_arrays([mon, bk.band])).to_numpy(), np.nan)


def stats(m, x):
    m = m & np.isfinite(x); xx = x[m]; r = bk.R2[m]
    if len(xx) == 0:
        return {"n": 0}
    return {"n": int(len(xx)), "days": int(len(np.unique(bk.D[m]))), "tickers": int(len(np.unique(bk.tk[m]))), "mean": round(float(xx.mean()), 3),
            "median_R2": round(float(np.median(r)), 2), "win_R2": round(float((r > 0).mean() * 100), 1)}


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
for arm, mk, x in (("H1_PATTERN_AT_CANDIDATE_LL", H1m, bk.A2), ("H2_PATTERN_ANYWHERE", PAT, bk.A2), ("H3_PATTERN_OVER_CANDIDATE_LL", H1m, X3)):
    ev = mk & el & np.isfinite(x)
    mine = stats(ev & W["MINE"], x); ver = stats(ev & W["VERIFY"], x); hold = stats(ev & W["HOLDOUT"], x)
    stop = mine.get("n", 0) == 0 or mine["mean"] < 0.25
    m = ev & MV
    rec = {"first_test_MINE": mine.get("mean"), "STOP": bool(stop), "MINE": mine, "VERIFY": ver, "HOLDOUT_descriptive": hold}
    if m.sum() >= 30:
        vv = verdict_v2(x[m], bk.D[m], bk.tk[m], ALPHA, mine_sign=mine.get("mean", 0) or 0, side=+1)
        rec.update({"pooled": vv, "verdict": "NULL (STOP)" if stop else vv["verdict"]})
        rec["yearly"] = pd.Series(x[m]).groupby(pd.Series(bk.D[m]).str[:4]).mean().round(2).to_dict()
    else:
        rec["verdict"] = "NULL"
    rec["bands"] = {b: stats(m & (bk.band == i), x) for i, b in enumerate(("$8-21", "$21-89", ">=$89"))}
    res["tests"][arm] = rec
    log(arm, "MINE", mine, "VERIFY", ver, "HOLDOUT", hold, "→", rec["verdict"], rec.get("pooled"))
for w in ("MINE", "VERIFY", "HOLDOUT"):
    e = H1m & el & W[w]
    res["descriptive"][f"H1_realised_{w}"] = {"n": int(e.sum()), "became_pivot_low": round(float((typ[e] > 0).mean() * 100), 1),
                                              "became_LL": round(float((typ[e] == 1).mean() * 100), 1),
                                              "LL_then_HL": round(float(((typ[e] == 1) & (nxt_hi[e] == 2)).mean() * 100), 1)}
    cc = CAND & ~PAT & el & W[w]
    res["descriptive"][f"candidate_LL_without_pattern_{w}"] = {**stats(cc, bk.A2), "became_LL": round(float((typ[cc] == 1).mean() * 100), 1),
                                                               "LL_then_HL": round(float(((typ[cc] == 1) & (nxt_hi[cc] == 2)).mean() * 100), 1)}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("descriptive", json.dumps(res["descriptive"], default=str))
log("done")
