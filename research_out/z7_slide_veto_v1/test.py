"""Z7_SLIDE_VETO_V1 — the sealed test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/z7_slide_veto_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert len(sys.argv) > 1 and SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                                # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n
el = bk.ok & np.isfinite(bk.A2)


@njit(cache=True)
def pivots(h, l, starts, ends):
    """production classify_swings per series: pivot low/high = equals the 7-bar window min/max; LL if low <= previous pivot low.
    out: 1 = LL, 2 = HL (pivot lows only); nxt = type of the NEXT pivot low (0 = none)."""
    typ = np.zeros(len(h), np.int8); nxt = np.zeros(len(h), np.int8)
    for s, e in zip(starts, ends):
        prev = -1.0; lastp = -1
        for i in range(s + 3, e - 3):
            mn = l[i]
            ok = True
            for j in range(i - 3, i + 4):
                if l[j] < mn:
                    ok = False; break
            if not ok:
                continue
            if prev > 0:
                typ[i] = 1 if not (l[i] > prev) else 2
                if lastp >= 0:
                    nxt[lastp] = typ[i]
            prev = l[i]; lastp = i
    return typ, nxt


st_ = np.asarray(bk.starts, np.int64); en_ = np.r_[st_[1:], n].astype(np.int64)
typ, nxt = pivots(bk.h.astype(float), bk.l.astype(float), st_, en_)
log("pivot lows", int((typ > 0).sum()), "LL", int((typ == 1).sum()))
KD = f"{RO}/rare_seq_v1b/data"
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(n)}))
K = c.execute(f"""SELECT b.row FROM '{KD}/keys.parquet' k JOIN '{KD}/dict_F1.parquet' d ON d.id = k.id1 JOIN bkx b ON b.sym = k.ticker AND b.d = k.date
                  WHERE regexp_matches(d.key, '^Z7L[24]>Z7L[24]>Z7L[24]$')""").df()
RUN = np.zeros(n, bool); RUN[K.row.to_numpy(np.int64)] = True
ser = bk.B["series"].to_numpy(); same1 = np.r_[False, ser[1:] == ser[:-1]]
first = RUN & ~(np.r_[False, RUN[:-1]] & same1)
log("RUN bars", int(RUN.sum()), "first completions", int(first.sum()))
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w if w != "HOLDOUT" else "HOLDOUT_descriptive"]) for w in ("MINE", "VERIFY", "HOLDOUT")}
MV = W["MINE"] | W["VERIFY"]

# H1 events: LL & RUN at p → trade row p+3 on the same series
p = np.flatnonzero((typ == 1) & RUN); p = p[p + 3 < bk.ends_of[p]]
pl = np.flatnonzero(typ == 1); pl = pl[pl + 3 < bk.ends_of[pl]]
H1 = np.zeros(n, bool); H1[p + 3] = True
OTH = np.zeros(n, bool); OTH[pl[~RUN[pl]] + 3] = True
EV = {"H1_LL_CONFIRM": H1, "H2_REALTIME": first}


def stats(m):
    x = bk.A2[m]; r = bk.R2[m]
    if len(x) == 0:
        return {"n": 0}
    return {"n": int(len(x)), "days": int(len(np.unique(bk.D[m]))), "tickers": int(len(np.unique(bk.tk[m]))), "mean": round(float(x.mean()), 3),
            "median_R2": round(float(np.median(r)), 2), "win_R2": round(float((r > 0).mean() * 100), 1)}


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
for arm, mk in EV.items():
    ev = mk & el
    mine = stats(ev & W["MINE"]); ver = stats(ev & W["VERIFY"]); hold = stats(ev & W["HOLDOUT"])
    stop = mine.get("n", 0) == 0 or mine["mean"] > -0.25
    m = ev & MV
    rec = {"first_test_MINE": mine.get("mean"), "STOP": bool(stop), "MINE": mine, "VERIFY": ver, "HOLDOUT_descriptive": hold}
    if m.sum() >= 30:
        vv = verdict_v2(bk.A2[m], bk.D[m], bk.tk[m], ALPHA, mine_sign=mine.get("mean", 0) or 0, side=-1)
        rec.update({"pooled": vv, "verdict": "NULL (STOP)" if stop else vv["verdict"]})
        rec["yearly"] = pd.Series(bk.A2[m]).groupby(pd.Series(bk.D[m]).str[:4]).mean().round(2).to_dict()
    else:
        rec["verdict"] = "NULL"
    rec["bands"] = {b: stats(m & (bk.band == i)) for i, b in enumerate(("$8-21", "$21-89", ">=$89"))}
    res["tests"][arm] = rec
    log(arm, "MINE", mine, "VERIFY", ver, "HOLDOUT", hold, "→", rec["verdict"], rec.get("pooled"))
# descriptive: mechanism + contrast
for w in ("MINE", "VERIFY", "HOLDOUT"):
    rl = p[W[w][p]]; ol = pl[~RUN[pl] & W[w][pl]]
    res["descriptive"][f"next_low_HL_share_{w}"] = {"RUN_LL": round(float((nxt[rl] == 2).mean() * 100), 1) if len(rl) else None, "n_RUN_LL": int(len(rl)),
                                                    "other_LL": round(float((nxt[ol] == 2).mean() * 100), 1)}
    res["descriptive"][f"H1_vs_other_LL_{w}"] = {"RUN_LL": stats(H1 & el & W[w]), "other_LL": stats(OTH & el & W[w])}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("descriptive", json.dumps(res["descriptive"], default=str))
log("done")
