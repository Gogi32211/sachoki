"""HOLD_HORIZON_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/hold_horizon_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1")
import numpy as np, pandas as pd  # noqa: E401
from numba import njit
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
from hbook import S_  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]


@njit(cache=False)
def trail_T(o, h, l, c, atrp, idx, ends_of, S, T):
    out = np.full(len(idx), np.nan); xb = np.full(len(idx), -1)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + T + 1, jend); r = np.nan; q = b + 1
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S; break
            if l[q] <= hd: r = -0.15 - S; break
            ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S; break
            if l[q] <= ts: r = ts / e - 1 - S; break
            pk = max(pk, h[q])
        if r != r: r = c[end - 1] / e - 1 - S; q = end - 1
        out[k] = r; xb[k] = q
    return out, xb


bk = Book21(first=WIN["MINE"][0], last=WIN["VERIFY"][1])
n = bk.n; D = bk.D; tk = bk.tk; el = np.flatnonzero(bk.ok).astype(np.int64)
R, HB, MX = {}, {}, {}
for T in (60, 120, 250):
    r, xb = trail_T(bk.o, bk.h, bk.l, bk.c, bk.atrp, el, bk.ends_of, S_, T)
    R[T] = np.full(n, np.nan); R[T][el] = r * 100; HB[T] = np.full(n, np.nan); HB[T][el] = np.where(xb >= 0, xb - el, np.nan)
    ok = np.isfinite(R[T]); dm = pd.Series(R[T][ok]).groupby(D[ok]).mean(); MX[T] = R[T] - dm.reindex(D).to_numpy()
    log("T", T, "done")
chk = np.nanmax(np.abs(R[60] - bk.R2)); log("T=60 reproduces Book60: max |diff|", chk); assert chk < 1e-9
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet")
F["r"] = bk.rows_of("sym", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
F = F[(F.r >= 0)]; F = F[bk.ok[F.r.to_numpy()]]
ev = np.unique(F.r.to_numpy())
end250 = D[np.minimum(ev + 251, bk.ends_of[ev]) - 1]
EW = {w: (D[ev] >= a) & (end250 <= b) for w, (a, b) in WIN.items()}
ev_all = ev[EW["MINE"] | EW["VERIFY"]]
log("fire rows", len(F), "unique events", len(ev), "in windows", len(ev_all))
r3 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 3)
still60 = HB[60][ev_all] >= 59
res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {"still_open_at_60_pct": r3(still60.mean() * 100)}}


def stats(e):
    out = {}
    for T in (60, 120, 250):
        out[f"R{T}"] = r3(np.nanmean(R[T][e])); out[f"R{T}_median"] = r3(np.nanmedian(R[T][e])); out[f"M{T}"] = r3(np.nanmean(MX[T][e]))
        out[f"held{T}"] = r3(np.nanmean(HB[T][e])); out[f"CE{T}"] = r3(np.nansum(MX[T][e]) / np.nansum(HB[T][e]) * 60)
    return out


for h, T in (("H1", 120), ("H2", 250)):
    Tt = {}
    for w in WIN:
        e = ev[EW[w]]; x = MX[T][e] - MX[60][e]; k = np.isfinite(x)
        Tt[w] = {"delta": r3(x[k].mean()), "n": int(k.sum()), **stats(e)}
    e = ev_all; x = MX[T][e] - MX[60][e]; k = np.isfinite(x); x, de = x[k], D[e][k]
    Tt["pooled"] = {"delta": r3(x.mean()), "n": int(len(x)), "days": int(len(np.unique(de))), "tickers": int(len(np.unique(tk[e][k]))),
                    "block_bound": r3(block_bound(x, de, ALPHA, +1)), "day_bound": r3(day_bound(x, de, ALPHA, +1)),
                    "years_pos": f"{int((pd.Series(x).groupby(de.astype('U4')).mean() > 0).sum())}/{len(np.unique(de.astype('U4')))}"}
    mine = Tt["MINE"]["delta"]; p = Tt["pooled"]; stop = mine is None or mine < SPEC["first_test"]["mine_min"]
    ce_ok = all((Tt[w][f"CE{T}"] or -99) >= (Tt[w]["CE60"] or 99) for w in WIN)
    sup = p["delta"] >= 0.19 and p["block_bound"] > 0 and all((Tt[w]["delta"] or -9) > 0 for w in WIN)
    Tt["first_test"] = {"MINE_delta": mine, "STOP": bool(stop)}
    Tt["verdict"] = ("NULL (first-test STOP)" if stop else "SUPPORTED" if sup and ce_ok else "LONGER_BUT_SLOWER" if sup else
                     "WEAK" if p["delta"] > 0 and p["day_bound"] > 0 else "NULL")
    Tt["years"] = pd.Series(x).groupby(de.astype("U4")).mean().round(3).to_dict()
    Tt["still_open_at_60_delta"] = r3(np.nanmean((MX[T][e] - MX[60][e])[still60]))
    res["tests"][h] = Tt
    log(h, Tt["verdict"], {w: Tt[w]["delta"] for w in WIN}, p)
    log("   per window", {w: {k: Tt[w][k] for k in (f"M60", f"M{T}", "CE60", f"CE{T}", "held60", f"held{T}", "R60_median", f"R{T}_median")} for w in WIN})
fam = {}
setups = F.groupby("setup").r.apply(lambda s: np.unique(s.to_numpy()))
groups = {"core:Coil-Floor": [s for s in setups.index if "Coil-Floor" in s], "core:RS": [s for s in setups.index if "🏆RS" in s],
          "core:DR": [s for s in setups.index if "🕐DR" in s or "🔄DR" in s]}
for s in F.setup.value_counts().index[:10]:
    groups[s] = [s]
for g, ss in groups.items():
    e = np.intersect1d(np.unique(np.concatenate([setups[s] for s in ss])) if ss else np.array([], np.int64), ev_all)
    if len(e) < 100:
        continue
    fam[g] = {"n": int(len(e)), **{f"d{T}": r3(np.nanmean(MX[T][e] - MX[60][e])) for T in (120, 250)}, **stats(e)}
res["descriptive"]["families"] = fam
for g, v in fam.items():
    log("fam", g, v["n"], "Δ120", v["d120"], "Δ250", v["d250"], "CE60/120/250", v["CE60"], v["CE120"], v["CE250"])
log("still open at 60 %", res["descriptive"]["still_open_at_60_pct"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
