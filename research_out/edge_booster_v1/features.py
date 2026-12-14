"""EDGE_BOOSTER_V1 — features only (no outcome, no bar after t). Plan approved by the user 2026-12-14 ("ki, daiwye"): which of our signals, on the bar of an Edge fire, separate the
better fires from the worse ones of the SAME setup on the SAME day — small improvements of what the Brain already trades, not a new signal.
Rows   = the liquid-500 EVAL rows of research_out/up_combo_mine_v1 (Book21 ok rows in the day's top 500 by dollar volume, >= 60 bars, no close step > 35 % into t-19 … t).
Fires  = rows with an Edge fire: any lake EDGE:* atom (hist setups, dates <= 2021-06-30) or EDGEP:* atom (prod codes, dates >= 2021-07-01). Setups tagged 🟡 (watch only) and
         🧱OB (the order-block variants once carried a lookahead) are left out. One (fire, setup) PAIR per setup on the bar.
Signals = every lake atom on bar t with 20-year coverage (FURIE phase atoms excluded; EDGE / EDGEP atoms have no 20-year coverage entry and are not signals here) and the dense context
          as one atom per value (P:* quintiles, C:rs, C:spy). Excluded before any outcome: the ↑ ↓ arrow marks of the TZ rows (selected on 2004-12 outcomes, read on 2013-21) and the
          families ⟲ROW, TOP·58, TURN·58 (points / tiers fitted on years that include 2013-21) and shape_arrow (banned as in UP_COMBO_MINE_V1; it is only the bar's direction, which
          other shape marks still carry). Pre-seal review: the Edge setup flags v4:uf_edge_* / v4:x_edge_* are setups, not signals (13 are identical to EDGE:* atoms) → excluded.
          Kept when on >= 3,000 and off >= 3,000 MINE-date fires (d <= 2012-12-31), on >= 300 fires dated >= 2021-07-01 (so that the score exists in the last window) and MIXED
          (some fires on, some off) on >= 200 MINE days — a day-constant mark (e.g. C:spy) has no contrast inside a (setup, day) group (pre-seal review).
→ data/fires.parquet (pos = position in up_combo_mine_v1/data/rows.parquet, row = Book21 frame row, sym, d), data/pairs.parquet (fire = index into fires.parquet, setup = id),
  data/setups.json, data/inc.npz (indptr, idx = sorted fire indices per kept atom), data/atoms.json, data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/edge_booster_v1/features.py"""
import os, sys, json, time, gc, re
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from analytics import paths  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
LA = f"{paths.LAKE}/atoms"; MINE_HI, HIST_HI = "2012-12-31", "2021-06-30"; MIN_ON, MIN_HOLD = 3000, 300
ARROW = re.compile(r"^T\|TZ (1D|1H|4H|W|M)\|.*[↑↓]$"); FITTED = ("shape_arrow", "⟲ROW", "TOP·58", "TURN·58"); SETUPFLAG = re.compile(r"^v4:(uf|x)_edge_"); MIN_MIXED = 200
R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"]); nR = len(R)
L = pd.read_parquet(paths.BARS, columns=["sym", "d"]); NL = len(L); L["lr"] = np.arange(NL, dtype=np.int64)
L = L[L.sym.isin(set(R.sym.unique())) & (L.d >= "2003-12-01")].drop_duplicates(["sym", "d"], keep="last")
lr = R.merge(L, on=["sym", "d"], how="left").lr.to_numpy(); del L; gc.collect()
assert np.isfinite(lr).all(); lr = lr.astype(np.int64); assert len(np.unique(lr)) == nR, "two rows share a lake bar"
l2e = np.full(NL, -1, np.int32); l2e[lr] = np.arange(nR, dtype=np.int32); d = R.d.to_numpy().astype(str); hist = d <= HIST_HI
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); cov = meta["coverage"]
on_rows = lambda j: (lambda e: np.sort(e[e >= 0]))(l2e[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])])

setups, pp, ps, left_out = [], [], [], []
for j, x in enumerate(names):
    if not x.startswith(("EDGE:", "EDGEP:")): continue
    if "🟡" in x or "🧱OB" in x: left_out.append(x); continue
    e = on_rows(j); e = e[hist[e]] if x.startswith("EDGE:") else e[~hist[e]]
    if len(e): pp.append(e); ps.append(np.full(len(e), len(setups), np.int32)); setups.append(x)
pp = np.concatenate(pp); ps = np.concatenate(ps); fp = np.unique(pp); nF = len(fp); f_of = np.full(nR, -1, np.int32); f_of[fp] = np.arange(nF, dtype=np.int32)
F = pd.DataFrame({"pos": fp.astype(np.int32), "row": R.row.to_numpy()[fp].astype(np.int32), "sym": R.sym.to_numpy()[fp], "d": d[fp]}); F.to_parquet(f"{H}/data/fires.parquet", index=False)
PR = pd.DataFrame({"fire": f_of[pp], "setup": ps}); assert not PR.duplicated().any(); PR.to_parquet(f"{H}/data/pairs.parquet", index=False)
json.dump(setups, open(f"{H}/data/setups.json", "w"), ensure_ascii=False); fd = F.d.to_numpy(); mine = fd <= MINE_HI; hold = fd > HIST_HI; n_mine = int(mine.sum())
log("fires", nF, "| pairs", len(PR), "| setups", len(setups), "| MINE-date fires", n_mine)
keep, parts, n_seen, n_banned, day_const = [], [], 0, 0, []
fday = pd.factorize(pd.Series(fd), sort=True)[0]; tot = np.bincount(fday); mine_day = np.zeros(len(tot), bool); mine_day[fday[mine]] = True


def offer(nm, e):
    k = int(mine[e].sum())
    if not (MIN_ON <= k <= n_mine - MIN_ON and int(hold[e].sum()) >= MIN_HOLD): return
    c_ = np.bincount(fday[e], minlength=len(tot))
    if int(((c_ > 0) & (c_ < tot) & mine_day).sum()) < MIN_MIXED: day_const.append(nm); return
    keep.append(nm); parts.append(e.astype(np.int32))


for j, nm in enumerate(names):
    if not cov.get(nm, {}).get("hist") or "〰 FURIE" in nm: continue
    if ARROW.match(nm) or SETUPFLAG.match(nm) or any(f_ in nm for f_ in FITTED): n_banned += 1; continue
    n_seen += 1; e = f_of[on_rows(j)]; e = e[e >= 0]
    if len(e): offer(nm, e)
for dn in ("P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi", "C:rs", "C:spy"):
    a = np.asarray(np.load(f"{LA}/dense/{dn}.npy", mmap_mode="r"))[lr[fp]]
    for v in np.unique(a[a >= 0]): offer(f"{dn}={int(v)}", np.flatnonzero(a == v))
np.savez(f"{H}/data/inc.npz", indptr=np.r_[0, np.cumsum([len(p) for p in parts])].astype(np.int64), idx=np.concatenate(parts)); json.dump(keep, open(f"{H}/data/atoms.json", "w"), ensure_ascii=False)
per = np.where(mine, "2004-12", np.where(hold, "2021H2-26", "2013-21H1")); spf = np.bincount(PR.fire.to_numpy(), minlength=nF)
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "liquid_rows": int(nR), "fires": int(nF), "fires_by_period": {p_: int((per == p_).sum()) for p_ in ("2004-12", "2013-21H1", "2021H2-26")},
     "pairs": int(len(PR)), "setups": len(setups), "setups_left_out": left_out, "setups_per_fire_mean": round(float(spf.mean()), 2), "share_of_liquid_rows_that_fire_%": round(100 * nF / nR, 1),
     "tickers": int(F.sym.nunique()), "days": int(F.d.nunique()), "lake_atoms_considered": int(n_seen), "atoms_banned_arrow_fitted_or_setup_flag": int(n_banned), "atoms_dropped_day_constant": day_const, "atoms_kept": len(keep),
     "first_prod_fire": str(fd[hold].min()), "last_hist_fire": str(fd[~hold].max())}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(M, indent=1, ensure_ascii=False)); log("done")
