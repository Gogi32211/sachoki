"""ZONE_CV_V1 — sealed ticker-holdout test (spec.json / SPEC.md). Run fetch.py first. usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/zone_cv_v1/test.py <seal16> > research_out/zone_cv_v1/test.out 2>&1"""
import hashlib, json, os, sys, time, glob
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
for f, h16 in (("holdout.json", "aec27903c7390a2e"), ("convergence_frozen.py", "520dd1a796f3de51"), ("convergence_map_frozen.json", "2d93c92105634dc0")):
    assert hashlib.sha256(open(f"{H}/{f}", "rb").read()).hexdigest()[:16] == h16, f"frozen file changed: {f}"
sys.path.insert(0, H); sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
import convergence_frozen as CV  # noqa: E402
from book2 import block_bound, day_bound  # noqa: E402
from analytics.engine import Store  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]; LO, HI = SPEC["windows"]["HOLDOUT_TICKERS"]
HO = {p["ticker"] for p in json.load(open(f"{H}/holdout.json"))["holdout"]}
log("tr_range.py sha now", hashlib.sha256(open(f"{ROOT}/backend/tr_range.py", "rb").read()).hexdigest()[:16], "(seal: 4ef264ed54431ae5)")

EX = []
for fn in sorted(glob.glob(f"{H}/cache/*.json")):
    tk = os.path.basename(fn)[:-5]
    if tk not in HO:
        continue
    B = json.load(open(fn))
    if len(B) < 60:
        continue
    CV.attach_bars(B, tk)
    two = [bool((b.get("cv_up") or {}).get("tier")) and bool((b.get("cv_dn") or {}).get("tier")) for b in B]
    i, n = 0, len(B)
    while i < n:
        rid = B[i].get("tr_id")
        if rid is None:
            i += 1; continue
        j = i
        while j + 1 < n and B[j + 1].get("tr_id") == rid:
            j += 1
        if j - i + 1 >= 5 and j + 1 < n:
            ev = ",".join(B[j + 1].get("tr_ev") or [])
            side = "UP" if "SOS" in ev else "DOWN" if "SOW" in ev else None
            d = B[j + 1]["date"][:10]
            if side and LO <= d <= HI:
                EX.append({"sym": tk, "d": d, "exit": side, "rdir": B[i].get("tr_dir") or "?", "bars": j - i + 1,
                           "n_two": int(sum(two[i:j + 1])), "x_two": two[j + 1]})
        i = j + 1
E = pd.DataFrame(EX)
log("exits in window", len(E), "tickers", E.sym.nunique(), E.groupby(["rdir", "exit"]).size().to_dict())

# outcome join (lake A_book60 on raw symbol + date)
st = Store.get(); days = st.days; ND = len(days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], np.float64); mk = np.asarray(st.Mkind["book60"])
aod = int(np.searchsorted(days, time.strftime("%Y-%m-%d"), side="right") - 1)
okl = np.asarray(st.elig).astype(bool) & np.isfinite(A) & (mk >= 0) & (mk <= aod)
t = pq.read_table(paths.BARS, columns=["sym"], read_dictionary=["sym"]).column("sym").combine_chunks()
dic = np.array([str(s).split("~")[0].upper() for s in t.dictionary.to_pylist()], dtype=object)
nm_code, names = pd.factorize(dic); si = np.asarray(t.indices).astype(np.int64)
key = nm_code[si] * ND + day; order = np.argsort(key, kind="stable"); ks = key[order]
nid = {s: i for i, s in enumerate(names)}
fn_ = E.sym.str.upper().map(nid); fd = np.searchsorted(days, E.d.to_numpy())
okj = fn_.notna().to_numpy() & (fd < ND) & (days[np.minimum(fd, ND - 1)] == E.d.to_numpy())
fk = np.where(okj, fn_.fillna(0).to_numpy(np.int64) * ND + fd, -1)
p_ = np.minimum(np.searchsorted(ks, fk), len(ks) - 1); hit = okj & (ks[p_] == fk)
E["row"] = np.where(hit, order[p_], -1); E = E[E.row >= 0].copy(); E = E[okl[E.row.to_numpy()]].copy()
r = E.row.to_numpy(); E["A"] = A[r]; E["day"] = day[r]; E["yr"] = E.d.str[:4]
E["R"] = pq.read_table(paths.OUTCOMES, columns=["R_book60"]).column(0).to_numpy(zero_copy_only=False).astype(np.float64)[r]
E["band"] = np.digitize(pq.read_table(paths.BARS, columns=["close"]).column(0).to_numpy(zero_copy_only=False)[r], [21, 89])
log("matched + matured exits", len(E), "join", round(float(hit.mean()), 4), "lake", st.built)


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def desc(s):
    if len(s) < 5:
        return {"n": int(len(s))}
    return {"n": int(len(s)), "days": int(s.day.nunique()), "tickers": int(s.sym.nunique()), "A": r3(s.A.mean()), "A_median": r3(s.A.median()),
            "R": r3(s.R.mean()), "R_median": r3(s.R.median()), "up": r3((s.R > 0).mean() * 100)}


def contrast(arm, ctl, cellcols, side):
    cm = ctl.groupby(cellcols).A.mean()
    mu = arm.set_index(cellcols).index.map(cm.to_dict().get).to_numpy(dtype=float)
    k = np.isfinite(mu); a = arm[k]; x = a.A.to_numpy() - mu[k]
    out = {"n": int(len(x)), "dropped_no_control": int((~k).sum()), "days": int(a.day.nunique()), "tickers": int(a.sym.nunique()),
           "delta": r3(x.mean()) if len(x) else None, "median_x": r3(np.median(x)) if len(x) else None}
    if len(x) >= 20:
        d = days[a.day.to_numpy()]
        out.update({"block_bound": r3(block_bound(x, d, ALPHA, side)), "day_bound": r3(day_bound(x, d, ALPHA, side)),
                    "years": pd.Series(x).groupby(a.yr.to_numpy()).agg(["mean", "size"]).round(3).to_dict("index")})
        top = a.sym.value_counts().index[:20]; out["top20_removed"] = r3(x[~a.sym.isin(top).to_numpy()].mean())
        out["bands"] = {bn: r3(x[(a.band == b).to_numpy()].mean()) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    return out


res = {"spec": f"seal {SEAL}", "lake": st.built, "tests": {}, "descriptive": {}}
armA = E[E.x_two]; ctlA = E[~E.x_two]
TA = contrast(armA, ctlA, ["exit", "rdir", "yr"], -1)
TA["verdict"] = ("SUPPORTED" if (TA["delta"] is not None and TA["delta"] <= -0.19 and (TA.get("block_bound") or 9) < 0
                                 and TA["n"] >= 150 and TA["days"] >= 100) else "NULL")
res["tests"]["A"] = TA
U = E[(E.exit == "UP") & (E.rdir == "DOWN")]
armB = U[U.n_two >= 3]; ctlB = U[U.n_two == 0]
TB = contrast(armB, ctlB, ["yr"], +1)
TB["verdict"] = ("INCONCLUSIVE (underpowered)" if TB["n"] < 60 else
                 "SUPPORTED" if (TB["delta"] >= 0.19 and (TB.get("block_bound") or -9) > 0) else "NULL")
res["tests"]["B"] = TB
res["descriptive"] = {"A_arm": desc(armA), "A_control": desc(ctlA),
                      "A_by_exit_range": {f"{e}|{rd}": {"arm": desc(armA[(armA.exit == e) & (armA.rdir == rd)]), "ctl": desc(ctlA[(ctlA.exit == e) & (ctlA.rdir == rd)])}
                                          for e in ("UP", "DOWN") for rd in ("DOWN", "UP", "FLAT")},
                      "B_arm": desc(armB), "B_control": desc(ctlB), "B_1_2_two": desc(U[(U.n_two >= 1) & (U.n_two <= 2)]),
                      "B_contrast_rise_ranges": {"arm": desc(E[(E.exit == "UP") & (E.rdir == "UP") & (E.n_two >= 3)]),
                                                 "ctl": desc(E[(E.exit == "UP") & (E.rdir == "UP") & (E.n_two == 0)])}}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
for h, T in res["tests"].items():
    log(h, T["verdict"], {k: T.get(k) for k in ("n", "days", "tickers", "delta", "median_x", "block_bound", "day_bound", "top20_removed", "bands")})
log("A arm / control", res["descriptive"]["A_arm"], res["descriptive"]["A_control"])
log("B arm / control", res["descriptive"]["B_arm"], res["descriptive"]["B_control"])
