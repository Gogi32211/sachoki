"""EXPLOSIVE_BREAK_FWD_V1 — the ONE forward read. usage (repo root): backend/.venv/bin/python research_out/explosive_break_fwd_v1/read.py <seal16>
Refuses before spec.read.not_before and if RESULT.json already exists."""
import os, sys, json, hashlib, time, datetime as dt
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H}/spec.json"))
CENSUS = len(sys.argv) > 2 and sys.argv[2] == "--census"          # counts only (no outcome), any date: --census LO HI [LIMIT]
if not CENSUS and dt.date.today().isoformat() < SPEC["read"]["not_before"]:
    sys.exit(f"refused: read not before {SPEC['read']['not_before']}")
if not CENSUS and os.path.exists(f"{H}/RESULT.json"):
    sys.exit("refused: already read (RESULT.json exists)")
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from analytics import paths  # noqa: E402
from ai_journal.structure import box_causal  # noqa: E402
LO, HI = SPEC["events"]["window"]; SEED = SPEC["seed"]; ALPHA = 0.05
LIMIT = None
if CENSUS:
    LO, HI = sys.argv[3], sys.argv[4]; LIMIT = int(sys.argv[5]) if len(sys.argv) > 5 else None
B = pq.read_table(paths.BARS, columns=["ticker", "d", "high", "low", "close", "volume", "atr_14", "avg_vol_20d"]).to_pandas()
O = pq.read_table(paths.OUTCOMES, columns=["R_book60", "matured_book60", "eligible"]).to_pandas()
assert len(B) == len(O)
today = dt.date.today().isoformat()
el = O.eligible.to_numpy(bool); R = O.R_book60.to_numpy(float)
mat = O.matured_book60.astype(str).to_numpy(); R[~(~np.isin(mat, ["None", "nan", "NaT", ""]) & (mat <= today))] = np.nan
D = B.d.astype(str).to_numpy(); dv = B.close.to_numpy(float) * B.avg_vol_20d.to_numpy(float)
rk = pd.Series(np.where(el, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
L5 = el & (rk <= 500) & (D >= LO) & (D <= HI)
okR = el & np.isfinite(R); dmean = pd.Series(R[okR]).groupby(D[okR]).mean()
tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
h, l, c, a = (B[x].to_numpy(float) for x in ("high", "low", "close", "atr_14")); vol = B.volume.to_numpy(float); av = B.avg_vol_20d.to_numpy(float)
ev = []; nch = 0
for s, e in zip(starts, ends):
    if e - s < 60 or not L5[s:e].any():
        continue
    nch += 1
    if LIMIT and nch > LIMIT:
        break
    bases, exits = box_causal(h[s:e], l[s:e], c[s:e], a[s:e])
    drawn = {int(x["i"]) for x in exits if x["dir"] == "up"}
    for bb in bases:
        ex = bb.get("exit")
        if not ex or ex[1] != "up" or int(ex[0]) not in drawn:
            continue
        r = s + int(ex[0])
        if not L5[r]:
            continue
        ce = float(bb["rep"]["ceil"]); dist = (c[r] - ce) / a[r]; volx = vol[r] / av[r - 1] if av[r - 1] > 0 else np.nan
        ev.append((r, tk[r], D[r], dist, volx))
E = pd.DataFrame(ev, columns=["row", "ticker", "d", "dist", "volx"])
E["explosive"] = (E.dist >= 1.4) & (E.volx >= 1.5)
if CENSUS:
    print(json.dumps({"census": [LO, HI], "chains": nch, "events": int(len(E)), "explosive": int(E.explosive.sum()), "share": round(float(E.explosive.mean()), 3) if len(E) else None}))
    sys.exit(0)
E["R"] = R[E.row]; E["M"] = E.R - E.d.map(dmean)
E = E[np.isfinite(E.M)].reset_index(drop=True)


def boot(dA, xA, dB, xB, mb):
    days = np.unique(np.r_[dA, dB]); nd = len(days); ia = np.searchsorted(days, dA); ib = np.searchsorted(days, dB)
    sA = np.bincount(ia, xA, nd); cA = np.bincount(ia, minlength=nd).astype(float); sB = np.bincount(ib, xB, nd); cB = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); res = []
    for _ in range(5000):
        idx, i = [], 0
        while i < nd:
            st = rng.integers(nd); L = rng.geometric(1 / mb) if mb > 1 else 1; k = min(L, nd - i); idx.append((st + np.arange(k)) % nd); i += k
        I = np.concatenate(idx); res.append(sA[I].sum() / max(cA[I].sum(), 1) - sB[I].sum() / max(cB[I].sum(), 1))
    return float(np.quantile(res, ALPHA))


A, Bs = E[E.explosive], E[~E.explosive]
Dv = float(A.M.mean() - Bs.M.mean()); rawD = float(A.R.mean() - Bs.R.mean())
lb = boot(A.d.to_numpy(), A.M.to_numpy(), Bs.d.to_numpy(), Bs.M.to_numpy(), 20); lbd = boot(A.d.to_numpy(), A.M.to_numpy(), Bs.d.to_numpy(), Bs.M.to_numpy(), 1)
v = "CONFIRMED" if (Dv >= 0.5 and rawD > 0 and lb > 0 and len(A) >= 100) else ("WEAK" if (Dv >= 0.25 and lbd > 0) else "NULL")
OUT = {"seal": SEAL, "read_on": today, "n_explosive": int(len(A)), "n_other": int(len(Bs)), "D": round(Dv, 3), "raw_D": round(rawD, 3), "block_lb": round(lb, 3),
       "day_lb": round(lbd, 3), "M_explosive": round(float(A.M.mean()), 3), "M_other": round(float(Bs.M.mean()), 3), "final": {"H1_EXPLOSIVE_FWD": {"verdict": v}}}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1); print(json.dumps(OUT, indent=1))
