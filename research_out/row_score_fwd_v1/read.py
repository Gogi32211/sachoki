"""ROW_SCORE_FWD_V1 — forward read. usage:
  backend/.venv/bin/python research_out/row_score_fwd_v1/read.py <seal16> --amend <amend16> [--early | --interim | --dry LO HI]
final (default) opens 2028-01-03 · --early opens 2027-07-01 (AMEND_1: DECISIVE for SUPPORTED, signals 2026-12-01..2027-05-31)
· --interim (descriptive, superseded by --early) · --dry LO HI = code check on SEEN days (no verdict meaning).
AMEND_1.json (2026-12-05): two looks, alpha 0.05/3/2 at both; --amend <sha256(AMEND_1.json)[:16]> is required while it exists."""
import os, sys, json, hashlib, time, subprocess
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); FZ = SP["frozen"]
assert hashlib.sha256(open(f"{ROOT}/{FZ['points']}", "rb").read()).hexdigest() == FZ["points_sha256"], "frozen points changed → STOP"
blob = subprocess.run(["git", "-C", ROOT, "hash-object", FZ["scorer"]], capture_output=True, text=True).stdout.strip()
assert blob == FZ["scorer_git_blob"], f"scorer changed ({blob}) → STOP"
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from numba import njit
from analytics import paths
from book2 import Book21, block_bound, day_bound

AM = None                                                                      # AMEND_1 (2026-12-05): early decisive look, alpha split
if os.path.exists(f"{H}/AMEND_1.json"):
    assert "--amend" in sys.argv, "AMEND_1.json exists → pass --amend <seal16>"
    A16 = hashlib.sha256(open(f"{H}/AMEND_1.json", "rb").read()).hexdigest()[:16]
    assert A16 == sys.argv[sys.argv.index("--amend") + 1], f"amendment seal mismatch ({A16})"
    AM = json.load(open(f"{H}/AMEND_1.json")); assert AM["parent_seal"] == SEAL

today = time.strftime("%Y-%m-%d")
mode = "dry" if "--dry" in sys.argv else "early" if "--early" in sys.argv else "interim" if "--interim" in sys.argv else "final"
if mode == "dry":
    lo, hi = sys.argv[sys.argv.index("--dry") + 1: sys.argv.index("--dry") + 3]
elif mode == "early":
    assert AM is not None, "--early needs AMEND_1.json"
    assert today >= AM["early"]["opens"], f"early read opens {AM['early']['opens']}"; lo, hi = AM["early"]["signal_days"]
elif mode == "interim":
    assert today >= "2027-07-01", "interim opens 2027-07-01"; lo, hi = SP["windows"]["FORWARD"]
else:
    assert today >= "2028-01-03", "final read opens 2028-01-03"; lo, hi = SP["windows"]["FORWARD"]
K = 3; ALPHA = AM["alpha_per_look"] if AM else 0.05 / K; S = 0.0015; SEED = 20261124
EARLY = json.load(open(f"{H}/EARLY.json")) if (AM and mode == "final" and os.path.exists(f"{H}/EARLY.json")) else None


@njit(cache=False)
def sim(o, h, l, c, idx, ends, S, stop, target, hold):                       # verbatim from row_score3/check_any.py
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends[b]
        if b + hold >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        sp = e * (1 - stop) if stop > 0 else -1.0; tp = e * (1 + target) if target > 0 else 1e300; r = np.nan
        for q in range(b + 1, b + hold + 1):
            if q > b + 1 and o[q] <= sp: r = o[q] / e - 1 - S; break
            if q > b + 1 and o[q] >= tp: r = o[q] / e - 1 - S; break
            if l[q] <= sp: r = sp / e - 1 - S; break
            if h[q] >= tp: r = tp / e - 1 - S; break
        if r != r: r = c[b + hold] / e - 1 - S
        out[k] = r * 100
    return out


# ── data
RS = pd.read_parquet(f"{ROOT}/data/row_score.parquet", columns=["sym", "d", "A", "B", "C"])
RS = RS[(RS.d >= lo) & (RS.d <= hi)].reset_index(drop=True)
BR = pd.read_parquet(paths.BARS, columns=["sym", "d", "close", "atr_14"]); BR["d"] = BR.d.astype(str)
D_last = BR.d.max()
if mode == "early":                                                            # every exit of the early window must have matured
    cal = np.sort(BR.d.unique()); k_hi = int(np.searchsorted(cal, hi, side="right")) - 1
    assert k_hi + 20 <= len(cal) - 1, f"early window not matured (last bar {D_last})"
bk = Book21(first="2004-01-02", last=D_last, hist=paths.BARS)
assert len(bk.o) == len(BR), "Book21 rows not aligned with bars_1d"
pos = pd.Series(np.arange(len(BR)), index=pd.MultiIndex.from_arrays([BR.sym, BR.d]))
RS["i"] = pos.reindex(pd.MultiIndex.from_arrays([RS.sym, RS.d])).to_numpy(); RS = RS.dropna(subset=["i"]).reset_index(drop=True)
el = RS.i.to_numpy(np.int64)
o, h, l, c = (np.asarray(x, np.float64) for x in (bk.o, bk.h, bk.l, bk.c)); ends = np.asarray(bk.ends_of, np.int64)
EXIT = {"A": (0.0, 0.0), "B": (0.08, 0.0), "C": (0.07, 0.10)}
for s, (stp, tgt) in EXIT.items():
    RS["r" + s] = sim(o, h, l, c, el, ends, S, stp, tgt, 20)
px = BR.close.to_numpy(float)[el]; RS["band"] = np.where(px < 21, 0, np.where(px < 89, 1, 2))
atrp = BR.atr_14.to_numpy(float)[el] / px
RS["atrq"] = RS.assign(a=atrp).groupby("d").a.rank(pct=True).mul(5).apply(np.ceil).clip(1, 5).fillna(3).astype(int)
rng = np.random.default_rng(SEED); jit = rng.random(len(RS)) * 1e-3
RS["month"] = RS.d.str[:7]


def deciles(df, s, by=("d",)):
    """equal-size deciles of score s inside each `by` cell (jittered ties) → decile 0-9."""
    sc = df[s].astype(float) + jit[df.index.to_numpy()]
    q = sc.groupby([df[b] for b in by]).rank(pct=True, method="first")
    return np.minimum((q * 10).apply(np.floor), 9).astype(int)


def day_deltas(df, s, by=("d",)):
    df = df[np.isfinite(df["r" + s])]
    n = df.groupby("d")["r" + s].transform("size"); df = df[n >= 100].copy()
    df["dec"] = deciles(df, s, by)
    g = df.groupby(["d", "dec"])["r" + s].mean().unstack()
    return (g[9] - g[0]).dropna(), df


out = {"name": SP["name"], "seal": SEAL, "amend_seal": A16 if AM else None, "alpha": ALPHA, "mode": mode, "window": [lo, hi],
       "read_on": today, "data_last_bar": D_last, "note": "scores recomputed at read time from the frozen points (no per-night snapshot)"}
for s in "ABC":
    dd, df = day_deltas(RS, s)
    if len(dd) < 20:
        out["H_" + s] = {"days": int(len(dd)), "verdict": "NO_DATA"}; continue
    x = dd.to_numpy(); d = dd.index.to_numpy().astype(str)
    mean = float(x.mean()); bb = block_bound(x, d, ALPHA, +1, mb=20); db = day_bound(x, d, ALPHA, +1)
    mon = dd.groupby(dd.index.str[:7]).mean()
    curve = df.groupby("dec")["r" + s].agg(["mean", "median", lambda v: (v > 0).mean() * 100, "size"])
    rec = {"days": int(len(dd)), "tickers": int(df.sym.nunique()), "bars": int(len(df)), "delta": round(mean, 3),
           "delta_median_day": round(float(np.median(x)), 3), "block_bound": round(bb, 3), "day_bound": round(db, 3),
           "months_pos": f"{int((mon > 0).sum())}/{len(mon)}", "months": {k: round(float(v), 3) for k, v in mon.items()},
           "decile_mean": [round(float(v), 3) for v in curve["mean"]], "decile_median": [round(float(v), 3) for v in curve["median"]],
           "decile_win": [round(float(v), 1) for v in curve.iloc[:, 2]], "bars_per_decile": [int(v) for v in curve["size"]]}
    bands = {}
    for b, nm in enumerate(("$8-21", "$21-89", ">=$89")):
        sub = RS[RS.band == b]
        if len(sub) > 5000:
            bd, _ = day_deltas(sub, s)
            bands[nm] = {"days": int(len(bd)), "delta": round(float(bd.mean()), 3) if len(bd) else None}
    rec["bands_within"] = bands
    ff, _ = day_deltas(RS, s, by=("d", "band", "atrq")); rec["factor_free_delta"] = round(float(ff.mean()), 3) if len(ff) else None
    ok = np.isfinite(RS["r" + s]); sub = RS[ok]; q = (sub[s].astype(float) + jit[sub.index.to_numpy()]).rank(pct=True, method="first")
    b10 = np.minimum((q * 10).apply(np.floor), 9).astype(int); yp = sub.groupby(b10)["r" + s].mean()
    rec["year_pooled_delta"] = round(float(yp[9] - yp[0]), 3)
    need = 8                                                                   # of the 12 signal months
    early_ok = bool(AM and mean >= 0.5 and bb > 0 and int((mon > 0).sum()) >= AM["early"]["months_pos_min"] and len(dd) >= AM["early"]["days_min"])
    if AM:
        rec["early_rule"] = "SUPPORTED" if early_ok else "CONTINUE"
    if mode == "early":
        rec["verdict"] = "SUPPORTED (early look)" if early_ok else "CONTINUE (decided at the final read)"
    elif mode != "final":
        rec["verdict"] = f"DESCRIPTIVE ({mode})"
    elif EARLY and str(EARLY.get("H_" + s, {}).get("verdict", "")).startswith("SUPPORTED"):
        rec["verdict"] = "SUPPORTED (early look; final numbers descriptive)"
    elif mean >= 0.5 and bb > 0 and int((mon > 0).sum()) >= need and len(dd) >= 200:
        rec["verdict"] = "SUPPORTED"
    elif mean > 0 and bb > 0:
        rec["verdict"] = "WEAK"
    else:
        rec["verdict"] = "NULL"
    out["H_" + s] = rec
    print(s, {k: rec[k] for k in ("days", "delta", "block_bound", "months_pos", "factor_free_delta", "year_pooled_delta", "verdict")}, rec.get("early_rule"), flush=True)

fn = {"final": "RESULT.json", "early": "EARLY.json", "interim": "INTERIM.json", "dry": f"DRY_{lo}_{hi}.json"}[mode]
json.dump(out, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False)
print("wrote", fn)
