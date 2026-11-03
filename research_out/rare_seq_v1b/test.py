"""RARE_SEQ_V1B — the sealed test, identical to RARE_SEQ_V1 on the corrected keys. usage: backend/.venv/bin/python research_out/rare_seq_v1b/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert len(sys.argv) > 1 and SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                   # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 3; NPL = 2000
rng = np.random.default_rng(SPEC["seed"])
bk = Book21(first="2004-01-02", last="2026-10-28")
el = bk.ok & np.isfinite(bk.A2)
log("frame", bk.n, "eligible", int(el.sum()))
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(bk.n)}))
K = c.execute(f"""SELECT b.row, k.id1, k.id2, k.id3, k.keep1, k.keep2, k.keep3 FROM '{H}/data/keys.parquet' k
                  JOIN bkx b ON b.sym = k.ticker AND b.d = k.date""").df()
c.unregister("bkx")
row = K.row.to_numpy(np.int64)
log("keys joined", len(K), "of 23.2M")
ok = el[row]; R2 = bk.R2[row]; A2 = bk.A2[row]; D = bk.D[row]; TK = bk.tk[row]; BAND = bk.band[row]; WINR = (R2 > 0).astype(float)
W = {w: bk.in_window(row, *WIN[w if w != "HOLDOUT" else "HOLDOUT_descriptive"]) for w in ("MINE", "VERIFY", "HOLDOUT")}
NB = [(20, 30), (30, 50), (50, 100), (100, 300)]


def ev_stats(m):
    if m.sum() == 0:
        return {"n": 0}
    return {"n": int(m.sum()), "days": int(len(np.unique(D[m]))), "tickers": int(len(np.unique(TK[m]))), "win": round(float(WINR[m].mean() * 100), 2),
            "A2": round(float(A2[m].mean()), 3), "R2_mean": round(float(R2[m].mean()), 2), "R2_median": round(float(np.median(R2[m])), 2)}


res = {"spec": f"seal {SEAL}", "tests": {}}
for fam in ("1", "2", "3"):
    ids = K[f"id{fam}"].to_numpy(); has = ~pd.isna(ids); ids = np.where(has, ids, 0).astype(np.int64)
    ev = has & K[f"keep{fam}"].fillna(False).to_numpy(bool) & ok
    nk = int(ids.max()) + 1
    m = ev & W["MINE"]; v = ev & W["VERIFY"]
    nM = np.bincount(ids[m], minlength=nk); wM = np.bincount(ids[m], WINR[m], minlength=nk)
    dM = pd.Series(D[m]).groupby(ids[m]).nunique().reindex(range(nk), fill_value=0).to_numpy()
    nV = np.bincount(ids[v], minlength=nk); wV = np.bincount(ids[v], WINR[v], minlength=nk)
    with np.errstate(invalid="ignore", divide="ignore"):
        winM = wM / nM; winV = wV / nV
    pool = (nM >= 20) & (nM <= 299) & (dM >= 15)
    S = pool & (winM >= 0.70)
    inS = S[ids] & ev
    base_v = float(WINR[v].mean() * 100)
    bw = float(wV[S].sum() / max(nV[S].sum(), 1) * 100)
    # placebo: same number of cells per MINE-n bin, drawn from the rare pool
    binsS = [np.flatnonzero(S & (nM >= lo) & (nM < hi)) for lo, hi in NB]
    binsP = [np.flatnonzero(pool & (nM >= lo) & (nM < hi)) for lo, hi in NB]
    pl = np.zeros(NPL)
    for k in range(NPL):
        pick = np.concatenate([rng.choice(p, len(s), replace=False) for s, p in zip(binsS, binsP) if len(s)])
        pl[k] = wV[pick].sum() / max(nV[pick].sum(), 1) * 100
    p95 = float(np.quantile(pl, .95))
    first = bw > p95 and bw - base_v >= 3
    vv = inS & W["VERIFY"]
    rec = {"cells_rare_pool": int(pool.sum()), "basket_cells": int(S.sum()), "basket_cells_with_verify_events": int((S & (nV > 0)).sum()),
           "MINE_basket_insample": ev_stats(inS & W["MINE"]), "VERIFY_basket": ev_stats(vv), "VERIFY_family_base": ev_stats(v),
           "placebo_win": {"p50": round(float(np.median(pl)), 2), "p95": round(p95, 2)}, "basket_verify_win": round(bw, 2),
           "first_test_pass": bool(first), "HOLDOUT_basket": ev_stats(inS & W["HOLDOUT"]), "HOLDOUT_family_base": ev_stats(ev & W["HOLDOUT"])}
    x = A2[vv]; dd = D[vv]
    if len(x) >= 30:
        bb = block_bound(x, dd, ALPHA, +1); db = day_bound(x, dd, ALPHA, +1)
        yy = pd.Series(x).groupby(pd.Series(dd).str[:4]).mean()
        rec.update({"verify_A2_block_bound": round(bb, 3), "verify_A2_day_bound": round(db, 3), "verify_years_pos": f"{int((yy > 0).sum())}/{len(yy)}",
                    "verify_yearly_A2": yy.round(2).to_dict()})
        sup = first and x.mean() >= 0.5 and bb > 0 and (yy > 0).sum() >= 6 and len(np.unique(dd)) >= 100
        weak = first and x.mean() >= 0.3 and db > 0
        rec["verdict"] = "SUPPORTED" if sup else "WEAK" if weak else "NULL"
    else:
        rec["verdict"] = "NULL"
    if not first:
        rec["verdict"] = "NULL (STOP: first test)"
    keep10 = S & (nV >= 10)
    rec["share_basket_cells_verify_win_ge60"] = {"cells_with_10plus": int(keep10.sum()), "share": round(float((winV[keep10] >= 0.6).mean()), 3) if keep10.sum() else None,
                                                 "placebo_like_pool_share": round(float((winV[pool & (nV >= 10)] >= 0.6).mean()), 3)}
    freq = (nM >= 300) & (winM >= 0.60)
    rec["contrast_frequent_win60"] = {"cells": int(freq.sum()), "MINE": ev_stats(freq[ids] & ev & W["MINE"]), "VERIFY": ev_stats(freq[ids] & ev & W["VERIFY"])}
    rec["verify_bands"] = {b: ev_stats(vv & (BAND == i)) for i, b in enumerate(("$8-21", "$21-89", ">=$89"))}
    dic = pd.read_parquet(f"{H}/data/dict_F{fam}.parquet").set_index("id").key
    top = np.flatnonzero(S & (nV >= 10)); top = top[np.argsort(-nM[top])][:15]
    rec["examples_basket_cells"] = [{"key": dic.get(i), "MINE_n": int(nM[i]), "MINE_win": round(float(winM[i] * 100), 1),
                                     "VERIFY_n": int(nV[i]), "VERIFY_win": round(float(winV[i] * 100), 1)} for i in top]
    res["tests"][f"H_F{fam}"] = rec
    log(f"F{fam}", "pool", rec["cells_rare_pool"], "basket", rec["basket_cells"], "| MINE win", rec["MINE_basket_insample"].get("win"),
        "→ VERIFY win", rec["basket_verify_win"], "base", round(base_v, 2), "placebo p95", round(p95, 2), "| VERIFY A2", rec["VERIFY_basket"].get("A2"),
        "median R2", rec["VERIFY_basket"].get("R2_median"), "→", rec["verdict"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
