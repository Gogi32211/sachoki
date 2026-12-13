"""LOUD_WINDOW_VETO_V1 — the sealed test (spec.json / SPEC.md). Needs data/events.parquet (features.py, no outcomes).
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/loud_window_veto_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SIDE = SPEC["tests"]["side"]
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n
M2 = bk.market_excess(); R2 = bk.R2; tk = bk.tk; D = bk.D.astype(str); ends = bk.ends_of
sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); idx = np.arange(n)
atrq = np.searchsorted(bk.qs, bk.atrp); band = bk.band
log("frame", n)

# seam guard (stitched audit)
S = pd.read_csv(f"{RO}/stitched_seam_audit/seams.csv")
bad = np.zeros(n, bool); bad[S.row[S.cls.isin(["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"])].to_numpy()] = True
bad[S.bad_row[(S.cls == "BADPRINT") & (S.bad_row >= 0)].to_numpy()] = True
cb = np.r_[0, np.cumsum(bad)]; badw = (cb[np.minimum(idx + 63, ends)] - cb[np.maximum(idx - 60, sof)]) > 0

# events → Book21 rows
E = pd.read_parquet(f"{H}/data/events.parquet")
rng_ = {tk[s]: (s, e) for s, e in zip(bk.starts, np.r_[bk.starts[1:], n])}
row = np.full(len(E), -1, np.int64)
for t, g in E.groupby("ticker").groups.items():
    if t not in rng_: continue
    s, e = rng_[t]; dd = E.d.to_numpy()[g]; pos = s + np.searchsorted(D[s:e], dd)
    okp = pos < e; okp[okp] = D[np.minimum(pos[okp], n - 1)] == dd[okp]; row[g] = np.where(okp, pos, -1)
E["row"] = row
m = (row >= 0); E = E[m].reset_index(drop=True); r = E.row.to_numpy()
E = E[bk.ok[r] & np.isfinite(M2[r]) & ~badw[r]].reset_index(drop=True); r = E.row.to_numpy()
E["M"] = M2[r]; E["R"] = R2[r]; E["yr"] = pd.Series(E.d).str[:4].astype(int).to_numpy(); E["atrq"] = atrq[r]; E["band"] = band[r]
E["cell"] = E.family + "|" + E.yr.astype(str) + "|" + E.atrq.astype(str) + "|" + E.band.astype(str)
win = {k: bk.in_window(r, *v) for k, v in W.items()}
E["win"] = np.select([win["MINE"], win["VERIFY"], win["PROD"]], ["MINE", "VERIFY", "PROD"], "")
E = E[E.win != ""].reset_index(drop=True)
log("fires with outcome", len(E), E.groupby(["win", "loud10"]).size().to_dict())

# arm value: loud fire minus the same family's quiet fires in the same cell
Q = E[~E.loud10].groupby("cell").agg(cM=("M", "mean"), cR=("R", "mean"), cn=("M", "size"))
A = E[E.loud10].join(Q, on="cell"); A = A[A.cn >= 3].copy()
A["xM"] = A.M - A.cM; A["xR"] = A.R - A.cR
log("loud fires with >= 3 controls", len(A))


def weights(x):
    nf = x.groupby("family").family.transform("size").to_numpy(float); w = 1.0 / nf; return w / w.mean()


def wmean(x, col):
    w = weights(x); return float((x[col].to_numpy() * w).mean())


OUT = {"seal": SEAL, "n_fires_with_outcome": int(len(E)), "n_loud_with_controls": int(len(A)),
       "loud_share_by_window": {k: round(float(E.loud10[E.win == k].mean()), 3) for k in ("MINE", "VERIFY", "PROD")}}
for hname, groups in (("H1", ["bottom", "other"]), ("H2", ["bottom"])):
    X = A[A.group.isin(groups)]
    mine = X[X.win == "MINE"]; dec = X[X.win.isin(["MINE", "VERIFY"])]
    ft = wmean(mine, "xM") if len(mine) else np.nan
    res = {"first_test_MINE_family_balanced": round(ft, 3), "STOP": bool(not (ft <= -0.10)),
           "MINE": round(ft, 3), "VERIFY": round(wmean(X[X.win == "VERIFY"], "xM"), 3), "PROD_descriptive": round(wmean(X[X.win == "PROD"], "xM"), 3),
           "unweighted_pooled": round(float(dec.xM.mean()), 3), "families": int(dec.family.nunique())}
    if not res["STOP"]:
        w = weights(dec)
        res["verdict"] = verdict_v3(dec.xR.to_numpy() * w, dec.xM.to_numpy() * w, dec.d.to_numpy(), dec.ticker.to_numpy(), ALPHA, side=SIDE)
    else:
        res["verdict"] = {"verdict": "NULL (first-test STOP)"}
    # descriptive per family / component / band
    res["per_family"] = {f: {"n_loud": int(len(g)), "MINE": round(float(g.xM[g.win == "MINE"].mean()), 2) if (g.win == "MINE").sum() >= 30 else None,
                             "VERIFY": round(float(g.xM[g.win == "VERIFY"].mean()), 2) if (g.win == "VERIFY").sum() >= 30 else None,
                             "PROD": round(float(g.xM[g.win == "PROD"].mean()), 2) if (g.win == "PROD").sum() >= 30 else None}
                         for f, g in X.groupby("family")}
    comp_cols = [c for c in X.columns if c.startswith("c10:")]
    res["components_pooled_2004_21"] = {c[4:]: {"share_of_loud_%": round(100 * float(dec[c].mean()), 1), "xM_when_present": round(float(dec.xM[dec[c]].mean()), 3) if dec[c].sum() >= 100 else None}
                                        for c in comp_cols}
    res["bands_2004_21"] = {b: round(float(dec.xM[dec.band == i].mean()), 3) for i, b in enumerate(["<$21", "$21-89", ">=$89"])}
    OUT[hname] = res
    log(hname, {k: v for k, v in res.items() if k in ("first_test_MINE_family_balanced", "STOP", "MINE", "VERIFY", "PROD_descriptive")}, res["verdict"].get("verdict"))
LB = A[A.group == "loud"]
OUT["loud_by_design_descriptive"] = {k: round(wmean(LB[LB.win == k], "xM"), 3) for k in ("MINE", "VERIFY", "PROD") if (LB.win == k).sum() >= 50}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)[:6000]); log("done")
