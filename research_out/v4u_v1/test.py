"""V4U_V1 — the sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/v4u_v1/test.py <seal16>"""
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 3; MINDAY = 30
bk = Book21(first="2021-07-01", last="2026-10-28")
log("frame", bk.n, "eligible", int(bk.ok.sum()))
S = pd.read_parquet(f"{H}/data/scores.parquet")
rows = bk.rows_of("sym", S.ticker.to_numpy(), S.date.to_numpy())
S = S[rows >= 0].assign(r=rows[rows >= 0])
S = S[bk.ok[S.r.to_numpy()] & np.isfinite(bk.A2[S.r.to_numpy()])].copy()
S["a2"] = bk.A2[S.r.to_numpy()]; S["d"] = bk.D[S.r.to_numpy()]; S["band"] = bk.band[S.r.to_numpy()]
idx = S.r.to_numpy()
S["win"] = np.where(bk.in_window(idx, *WIN["A"]), "A", np.where(bk.in_window(idx, *WIN["B"]), "B", ""))
S = S[S.win != ""]
log("joined eligible bars", len(S), "days", S.d.nunique(), "tickers", S.ticker.nunique())


def daily(df):
    """per day: Spearman IC of v4 / u100 / uf with a2, and the top-decile mean a2 of each score."""
    out = []
    for d, g in df.groupby("d", sort=True):
        if len(g) < MINDAY:
            continue
        ra = g.a2.rank().to_numpy()
        rec = {"d": d, "win": g.win.iat[0], "n": len(g), "mean": g.a2.mean()}
        for s in ("v4", "u100", "uf"):
            x = g[s].to_numpy(float)
            rec[f"ic_{s}"] = np.corrcoef(pd.Series(x).rank().to_numpy(), ra)[0, 1] if np.std(x) > 0 else np.nan
            rec[f"top_{s}"] = g.a2[x >= np.quantile(x, 0.9)].mean()
        out.append(rec)
    return pd.DataFrame(out)


Dd = daily(S)
log("days", len(Dd))
res = {"spec": f"seal {SEAL}", "sizes": {"bars": int(len(S)), "days": int(len(Dd)), "tickers": int(S.ticker.nunique())}, "tests": {}}


def summarize(x, d, w, thr):
    x = np.asarray(x, float); m = np.isfinite(x); x, d, w = x[m], np.asarray(d)[m], np.asarray(w)[m]
    return {"mean": round(float(x.mean()), 4), "A": round(float(x[w == "A"].mean()), 4), "B": round(float(x[w == "B"].mean()), 4),
            "block_bound": round(block_bound(x, d, ALPHA, +1), 4), "day_bound": round(day_bound(x, d, ALPHA, +1), 4),
            "share_days_pos": round(float((x > 0).mean()), 3), "days": int(len(x))}


for name, col, base, thr, first in (("H1", "ic_u100", "ic_v4", 0.01, "ic"), ("H2", "ic_uf", "ic_v4", 0.01, "ic"),
                                     ("H3", "top_u100", "top_v4", 0.25, "pp")):
    diff = (Dd[col] - Dd[base]).to_numpy()
    s = summarize(diff, Dd.d.to_numpy(), Dd.win.to_numpy(), thr)
    # first test (window A, ΔIC of the score this hypothesis is about)
    ftc = "ic_uf" if name == "H2" else "ic_u100"
    fA = float((Dd[ftc] - Dd["ic_v4"])[Dd.win == "A"].mean())
    stop = fA < 0.005
    lo = s["day_bound"]
    if not stop and s["mean"] >= thr and s["block_bound"] > 0 and s["A"] > 0 and s["B"] > 0:
        v = "FORWARD_CANDIDATE"
    elif lo > -(0.005 if first == "ic" else 0.25):
        v = "NO_WORSE"
    else:
        v = "WORSE" if s["mean"] < 0 else "NULL"
    res["tests"][name] = {**s, "first_test_A_dIC": round(fA, 4), "STOP": bool(stop), "verdict": v}
    log(name, res["tests"][name])
# descriptive
desc = {}
for s in ("v4", "u100", "uf"):
    ic = Dd[f"ic_{s}"]
    desc[f"ic_{s}"] = {"all": round(float(ic.mean()), 4), "A": round(float(ic[Dd.win == "A"].mean()), 4), "B": round(float(ic[Dd.win == "B"].mean()), 4),
                       "day_bound_vs0": round(day_bound(ic.to_numpy(), Dd.d.to_numpy(), ALPHA, +1), 4),
                       "by_year": ic.groupby(Dd.d.str[:4]).mean().round(4).to_dict()}
    desc[f"top_{s}_minus_daymean"] = round(float((Dd[f"top_{s}"] - Dd["mean"]).mean()), 3)
bands = {}
for bi, bn in enumerate(("$5-21", "$21-89", "$89+")):
    Db = daily(S[S.band == bi])
    if len(Db):
        bands[bn] = {"days": int(len(Db)), "ic_v4": round(float(Db.ic_v4.mean()), 4), "ic_u100": round(float(Db.ic_u100.mean()), 4),
                     "ic_uf": round(float(Db.ic_uf.mean()), 4), "dIC_u100": round(float((Db.ic_u100 - Db.ic_v4).mean()), 4)}
desc["bands"] = bands
res["descriptive"] = desc
log("descriptive", json.dumps(desc, ensure_ascii=False)[:900])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("done")
