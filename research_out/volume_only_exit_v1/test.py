"""VOLUME_ONLY_EXIT_V1 — sealed test. usage (repo root): backend/.venv/bin/python research_out/volume_only_exit_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; SEED = SPEC["seed"]; ALPHA = 0.05
bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); R2 = bk.R2
WINS = {k: tuple(W[k]) for k in ("MINE", "VERIFY", "HOLDOUT")}; WINS["2004-21"] = (W["MINE"][0], W["VERIFY"][1])


def load(path, rowc, volc, distc, clvc=None, statc=None, tkc="ticker"):
    E = pd.read_parquet(path)
    r = E[rowc].to_numpy(); ok = bk.ok[r] & np.isfinite(M2[r]); E = E[ok].reset_index(drop=True); r = E[rowc].to_numpy()
    X = pd.DataFrame({"row": r, "ticker": E[tkc].to_numpy(), "vol": E[volc].to_numpy(float), "dist": E[distc].to_numpy(float),
                      "M2": M2[r], "R2": R2[r], "day": bk.D[r], "band": bk.band[r]})
    if clvc: X["clv"] = E[clvc].to_numpy(float)
    if statc: X["status"] = E[statc].to_numpy()
    for w, (lo, hi) in WINS.items():
        X[w] = bk.in_window(r, lo, hi)
    X["VOL_ONLY"] = (X.vol >= 1.5) & (X.dist < 1.4); X["NEITHER"] = (X.vol < 1.5) & (X.dist < 1.4)
    return X


def _boot_idx(nd, reps, mb, rng):
    out = np.empty((reps, nd), np.int64)
    for k in range(reps):
        i = 0
        while i < nd:
            s = rng.integers(nd); L = rng.geometric(1 / mb) if mb > 1 else 1
            n = min(L, nd - i); out[k, i:i + n] = (s + np.arange(n)) % nd; i += n
    return out


def boot_diff(dA, xA, dB, xB, mb=20, reps=5000):
    days = np.unique(np.r_[dA, dB]); nd = len(days); ia = np.searchsorted(days, dA); ib = np.searchsorted(days, dB)
    sA = np.bincount(ia, xA, nd); cA = np.bincount(ia, minlength=nd).astype(float)
    sB = np.bincount(ib, xB, nd); cB = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); res = []
    for ch in range(0, reps, 500):
        I = _boot_idx(nd, min(500, reps - ch), mb, rng)
        res.append(sA[I].sum(1) / np.maximum(cA[I].sum(1), 1) - sB[I].sum(1) / np.maximum(cB[I].sum(1), 1))
    return float(xA.mean() - xB.mean()), float(np.quantile(np.concatenate(res), 1 - ALPHA))      # upper bound (side −)


def arm(X):
    return {"n": int(len(X)), "days": int(X.day.nunique()), "tickers": int(X.ticker.nunique()), "M2": round(float(X.M2.mean()), 3),
            "raw": round(float(X.R2.mean()), 3), "raw_median": round(float(X.R2.median()), 3), "win": round(float((X.R2 > 0).mean() * 100), 1)}


def contrast(X, w):
    m = X[w].to_numpy(); A, B_ = X[m & X.VOL_ONLY.to_numpy()], X[m & X.NEITHER.to_numpy()]
    if len(A) < 20 or len(B_) < 20:
        return {"n_arm": int(len(A))}
    D, ub = boot_diff(A.day.to_numpy(), A.M2.to_numpy(), B_.day.to_numpy(), B_.M2.to_numpy())
    _, ubd = boot_diff(A.day.to_numpy(), A.M2.to_numpy(), B_.day.to_numpy(), B_.M2.to_numpy(), mb=1)
    return {"D": round(D, 3), "raw_D": round(float(A.R2.mean() - B_.R2.mean()), 3), "block_ub": round(ub, 3), "day_ub": round(ubd, 3),
            "VOL_ONLY": arm(A), "NEITHER": arm(B_)}


L5 = load(f"{RO}/box_retest_path_v1/data/events.parquet", "row_b", "brk_vol", "brk_dist", "brk_clv", "status")
log("liquid-500 exits", len(L5), "VOL_ONLY", int(L5.VOL_ONLY.sum()), "NEITHER", int(L5.NEITHER.sum()))
OUT = {"seal": SEAL, "built": time.strftime("%Y-%m-%dT%H:%M:%S"), "H1": {}}
H1 = OUT["H1"]
for w in ("MINE", "VERIFY", "HOLDOUT", "2004-21"):
    H1[w] = contrast(L5, w); log("H1", w, {k: H1[w].get(k) for k in ("D", "raw_D", "block_ub", "day_ub")})
m21 = L5["2004-21"].to_numpy(); vo, ne = L5.VOL_ONLY.to_numpy(), L5.NEITHER.to_numpy()
yrs = {}
for y in range(2004, 2022):
    my = m21 & (L5.day.str[:4] == str(y)).to_numpy()
    if (my & vo).sum() >= 10 and (my & ne).sum() >= 10:
        yrs[y] = round(float(L5[my & vo].M2.mean() - L5[my & ne].M2.mean()), 3)
H1["years"] = yrs; H1["years_neg"] = f"{sum(v < 0 for v in yrs.values())}/{len(yrs)}"
H1["eras"] = {nm: round(float(L5[m21 & vo & (L5.day.str[:4] >= lo).to_numpy() & (L5.day.str[:4] <= hi).to_numpy()].M2.mean()
                              - L5[m21 & ne & (L5.day.str[:4] >= lo).to_numpy() & (L5.day.str[:4] <= hi).to_numpy()].M2.mean()), 3)
              for nm, lo, hi in (("2004-07", "2004", "2007"), ("2008-12", "2008", "2012"), ("2013-17", "2013", "2017"), ("2018-21", "2018", "2021"))}
H1["bands"] = {nm: round(float(L5[m21 & vo & (L5.band == bi).to_numpy()].M2.mean() - L5[m21 & ne & (L5.band == bi).to_numpy()].M2.mean()), 3)
               for bi, nm in enumerate(("$8-21", "$21-89", ">=$89"))}
stop = H1["MINE"].get("D", 9) > -0.25
V = H1["VERIFY"]; P = H1["2004-21"]
sup = (not stop) and V.get("D", 9) <= -0.5 and V.get("raw_D", 9) < 0 and V.get("block_ub", 9) < 0 and sum(v < 0 for v in yrs.values()) >= 12 \
      and P.get("VOL_ONLY", {}).get("days", 0) >= 200 and P.get("VOL_ONLY", {}).get("tickers", 0) >= 100
weak = (not stop) and V.get("D", 9) <= -0.25 and V.get("day_ub", 9) < 0
H1["first_test_STOP"] = bool(stop); H1["verdict"] = "SUPPORTED" if sup else ("WEAK" if weak else "NULL")
# descriptive grid
D_ = {}
for per, msk in (("2004-21", m21), ("HOLDOUT", L5.HOLDOUT.to_numpy())):
    G = L5[msk].copy()
    G["vb"] = pd.cut(G.vol, [0, 1.5, 2, 3, np.inf], right=False, labels=["<1.5", "1.5-2", "2-3", ">=3"])
    G["db"] = pd.cut(G.dist, [-np.inf, 0.7, 1.0, 1.4, np.inf], right=False, labels=["<0.7", "0.7-1.0", "1.0-1.4", ">=1.4"])
    D_[per] = {f"{v}|{d}": {"n": int(len(g)), "M2": round(float(g.M2.mean()), 2)} for (v, d), g in G.groupby(["vb", "db"], observed=True)}
OUT["grid_vol_x_dist"] = D_
VO = L5[m21 & vo]
OUT["vol_only_by_clv_2004_21"] = {"clv<0.5": arm(VO[VO.clv < 0.5]), "clv>=0.5": arm(VO[VO.clv >= 0.5])}
OUT["status_by_arm_2004_21"] = {a: L5[m21 & L5[a].to_numpy()].status.value_counts(normalize=True).round(3).to_dict() for a in ("VOL_ONLY", "NEITHER")}
# origin sample (ranks 501-2000), descriptive
T = load(f"{RO}/explosive_break_v1/data/events.parquet", "row", "volx", "dist")
OUT["origin_501_2000"] = {w: {k: v for k, v in contrast(T, w).items() if k in ("D", "raw_D", "block_ub", "day_ub")} for w in ("MINE", "VERIFY", "HOLDOUT", "2004-21")}
OUT["final"] = {"H1_VOL_ONLY": {"verdict": H1["verdict"]},
                "note": f"liquid-500 MINE D {H1['MINE'].get('D')} ({'first test STOP' if stop else 'first test pass'}); VERIFY D {V.get('D')} raw {V.get('raw_D')} block ub {V.get('block_ub')}"}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=lambda o: o.item() if hasattr(o, "item") else str(o))
log("done", OUT["final"])
