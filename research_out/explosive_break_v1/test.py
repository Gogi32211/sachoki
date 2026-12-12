"""EXPLOSIVE_BREAK_V1 — sealed test. usage (repo root): backend/.venv/bin/python research_out/explosive_break_v1/test.py <seal16>"""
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
E = pd.read_parquet(f"{H}/data/events.parquet")
r = E.row.to_numpy(); ok = bk.ok[r] & np.isfinite(M2[r]); E = E[ok].reset_index(drop=True); r = E.row.to_numpy()
E["M2"] = M2[r]; E["R2"] = R2[r]; E["day"] = bk.D[r]
WINS = {k: tuple(W[k]) for k in ("MINE", "VERIFY", "HOLDOUT")}; WINS["2004-21"] = (W["MINE"][0], W["VERIFY"][1])
for w, (lo, hi) in WINS.items():
    E[w] = bk.in_window(r, lo, hi)
log("eligible events", len(E), "explosive", int(E.explosive.sum()))


def _boot_idx(nd, reps, mb, rng):
    out = np.empty((reps, nd), np.int64)
    for k in range(reps):
        i = 0
        while i < nd:
            s = rng.integers(nd); L = rng.geometric(1 / mb) if mb > 1 else 1
            n = min(L, nd - i); out[k, i:i + n] = (s + np.arange(n)) % nd; i += n
    return out


def boot_diff(dA, xA, dB, xB, mb=20, reps=5000, alpha=ALPHA):
    days = np.unique(np.r_[dA, dB]); nd = len(days); ia = np.searchsorted(days, dA); ib = np.searchsorted(days, dB)
    sA = np.bincount(ia, xA, nd); cA = np.bincount(ia, minlength=nd).astype(float)
    sB = np.bincount(ib, xB, nd); cB = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); res = []
    for ch in range(0, reps, 500):
        I = _boot_idx(nd, min(500, reps - ch), mb, rng)
        res.append(sA[I].sum(1) / np.maximum(cA[I].sum(1), 1) - sB[I].sum(1) / np.maximum(cB[I].sum(1), 1))
    return float(xA.mean() - xB.mean()), float(np.quantile(np.concatenate(res), alpha))


def arm_stats(X):
    return {"n": int(len(X)), "days": int(X.day.nunique()), "tickers": int(X.ticker.nunique()), "M2": round(float(X.M2.mean()), 3),
            "raw": round(float(X.R2.mean()), 3), "raw_median": round(float(X.R2.median()), 3), "win": round(float((X.R2 > 0).mean() * 100), 1)}


def contrast(mask, a_mask, b_mask):
    A, B_ = E[mask & a_mask], E[mask & b_mask]
    if len(A) < 20 or len(B_) < 20:
        return {"n_arm": int(len(A))}
    D, lb = boot_diff(A.day.to_numpy(), A.M2.to_numpy(), B_.day.to_numpy(), B_.M2.to_numpy())
    _, lbd = boot_diff(A.day.to_numpy(), A.M2.to_numpy(), B_.day.to_numpy(), B_.M2.to_numpy(), mb=1)
    return {"D": round(D, 3), "raw_D": round(float(A.R2.mean() - B_.R2.mean()), 3), "block_lb": round(lb, 3), "day_lb": round(lbd, 3),
            "arm": arm_stats(A), "base": arm_stats(B_)}


X_ = E.explosive.to_numpy()
OUT = {"seal": SEAL, "built": time.strftime("%Y-%m-%dT%H:%M:%S"), "H1": {}}
H1 = OUT["H1"]
for w in ("MINE", "VERIFY", "HOLDOUT", "2004-21"):
    H1[w] = contrast(E[w].to_numpy(), X_, ~X_); log("H1", w, {k: H1[w].get(k) for k in ("D", "raw_D", "block_lb", "day_lb")})
yrs = {}
m21 = E["2004-21"].to_numpy()
for y in range(2004, 2022):
    my = m21 & (E.day.str[:4] == str(y)).to_numpy(); a, b = E[my & X_], E[my & ~X_]
    if len(a) >= 10 and len(b) >= 10:
        yrs[y] = round(float(a.M2.mean() - b.M2.mean()), 3)
H1["years"] = yrs; H1["years_pos"] = f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}"
H1["eras"] = {}
for nm, lo, hi in (("2004-07", "2004", "2007"), ("2008-12", "2008", "2012"), ("2013-17", "2013", "2017"), ("2018-21", "2018", "2021")):
    me = m21 & (E.day.str[:4] >= lo).to_numpy() & (E.day.str[:4] <= hi).to_numpy()
    H1["eras"][nm] = round(float(E[me & X_].M2.mean() - E[me & ~X_].M2.mean()), 3)
H1["bands"] = {nm: round(float(E[m21 & X_ & (E.band == bi).to_numpy()].M2.mean() - E[m21 & ~X_ & (E.band == bi).to_numpy()].M2.mean()), 3)
               for bi, nm in enumerate(("$8-21", "$21-89", ">=$89"))}
dd, vv = (E.dist >= 1.4).to_numpy(), (E.volx >= 1.5).to_numpy()
H1["components_2004_21"] = {nm: arm_stats(E[m21 & m]) for nm, m in (("explosive", dd & vv), ("dist_only", dd & ~vv), ("vol_only", ~dd & vv), ("neither", ~dd & ~vv))}
H1["components_HOLDOUT"] = {nm: arm_stats(E[E.HOLDOUT.to_numpy() & m]) for nm, m in (("explosive", dd & vv), ("dist_only", dd & ~vv), ("vol_only", ~dd & vv), ("neither", ~dd & ~vv))}
H1["explosive_share_by_year"] = E.groupby(E.day.str[:4]).explosive.mean().round(3).to_dict()
stop = H1["MINE"].get("D", -9) < 0.25
V = H1["VERIFY"]; P = H1["2004-21"]
sup = (not stop) and V.get("D", -9) >= 0.5 and V.get("raw_D", -9) > 0 and V.get("block_lb", -9) > 0 and sum(v > 0 for v in yrs.values()) >= 12 \
      and P.get("arm", {}).get("days", 0) >= 200 and P.get("arm", {}).get("tickers", 0) >= 100
weak = (not stop) and V.get("D", -9) >= 0.25 and V.get("day_lb", -9) > 0
H1["first_test_STOP"] = bool(stop); H1["verdict"] = "SUPPORTED" if sup else ("WEAK" if weak else "NULL")
OUT["final"] = {"H1_EXPLOSIVE": {"verdict": H1["verdict"]},
                "note": f"MINE D {H1['MINE'].get('D')} ({'first test STOP' if stop else 'first test pass'}); VERIFY D {V.get('D')} raw {V.get('raw_D')} block {V.get('block_lb')}"}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=lambda o: o.item() if hasattr(o, "item") else str(o))
log("done", OUT["final"])
