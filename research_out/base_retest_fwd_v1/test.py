"""BASE_RETEST_FWD_V1 forward read (spec.json). Frozen detector (detect_frozen.walk, bases_frozen) run on the app's nightly lake.
usage: backend/.venv/bin/python research_out/base_retest_fwd_v1/test.py <seal16> [--dry <from> <to>] [--interim]"""
import os, sys, json, hashlib, datetime, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert len(sys.argv) > 1 and SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json"))
for f, s in SP["data"]["frozen_sha16"].items():
    assert hashlib.sha256(open(f"{H}/{f}", "rb").read()).hexdigest()[:16] == s, f"{f} changed"
sys.path[:0] = [H, f"{ROOT}/backend", f"{RO}/protocol_v2"]
import numpy as np, pandas as pd
import multiprocessing as mp
import logging; logging.disable(logging.WARNING)
import detect_frozen as DT
from book2 import Book21, block_bound, day_bound, day_demean
DRY = "--dry" in sys.argv; INTERIM = "--interim" in sys.argv
if DRY:
    i = sys.argv.index("--dry"); LO, HI = sys.argv[i + 1], sys.argv[i + 2]
else:
    LO, HI = SP["windows"]["FORWARD"][0], "2099-12-31"
    rd = SP["read"]["interim"] if INTERIM else SP["read"]["final"]
    if datetime.date.today().isoformat() < rd:
        sys.exit(f"REFUSED: {'interim ' if INTERIM else ''}read date is {rd}")
ALPHA = SP["tests"]["alpha"]; WARM = SP["definitions"]["walk_start_years_before"]
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)

from analytics import paths
bk = Book21(hist=paths.BARS, first=(pd.Timestamp(LO) - pd.DateOffset(years=WARM)).strftime("%Y-%m-%d"), last=min(HI, datetime.date.today().isoformat()))
B = bk.B; tk = bk.tk; D = bk.D.astype(str); n = bk.n
log("lake frame", n, str(pd.Series(D).min()), str(pd.Series(D).max()))
dv = pd.Series(B.close.to_numpy(float) * B.avg_vol_20d.to_numpy(float)).where(B.close.to_numpy(float) >= 5)
L1000 = (dv.groupby(D).rank(ascending=False, method="first") <= 1000).to_numpy()
wstart = (pd.Timestamp(LO) - pd.DateOffset(years=WARM)).strftime("%Y-%m-%d")
st_ = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en_ = np.r_[st_[1:], n]
inwin = (D >= LO) & (D <= HI)
need = pd.Series(L1000 & inwin).groupby(tk).any()
jobs = []
o_, h_, l_, c_, v_ = (B[x].to_numpy(float) for x in ("open", "high", "low", "close", "volume"))
atr_ = B.atr_14.to_numpy(float); atr_ = np.where(np.isfinite(atr_) & (atr_ > 0), atr_, np.nan); av_ = B.avg_vol_20d.to_numpy(float)
for a, z in zip(st_, en_):
    if not need.get(tk[a], False):
        continue
    a2 = a + int(np.searchsorted(D[a:z], wstart))
    if z - a2 < DT.MIN_LEN + 5:
        continue
    sl = slice(a2, z)
    jobs.append((tk[a], int(a2), (o_[sl], h_[sl], l_[sl], c_[sl], v_[sl], atr_[sl], av_[sl], bk.D[sl])))
log("chains", len(jobs))
with mp.get_context("fork").Pool(6) as P:                         # fork: children never re-run this script
    parts = []
    for t, base, ev, err in P.imap_unordered(DT._chain, jobs, chunksize=4):
        if err or not ev:
            continue
        df = pd.DataFrame(ev)
        for c in ("i", "brk_i", "base_s", "base_t"):
            df[c] = df[c].astype(np.int64) + base
        parts.append(df.rename(columns={"i": "row", "brk_i": "brk_row"}))
E = pd.concat(parts, ignore_index=True)
E["ticker"] = tk[E.row]; E["sym"] = B.sym.to_numpy()[E.row]; E["d"] = D[E.row]; E["close"] = c_[E.row]; E["L1000"] = L1000[E.row]
M2 = bk.market_excess(); E["R2"] = bk.R2[E.row]; E["M2"] = M2[E.row]; E["ok"] = bk.ok[E.row]
src = open(f"{RO}/base_retest_v1/atlas.py").read()
assert hashlib.sha256(src.encode()).hexdigest()[:16] == SP["data"]["atlas_sha16"], "atlas.py (_ema_turn) changed"
ns = {}; exec("import numpy as np\nfrom numba import njit\n" + src[src.index("@njit(cache=False)"):src.index("_c = bk.B.close")], ns)
ang, run = ns["_ema_turn"](c_, atr_, np.r_[True, tk[1:] != tk[:-1]], 200, 10); E["turn200"] = run[E.row]
E = E[E.L1000 & E.ok & np.isfinite(E.R2) & np.isfinite(E.M2) & bk.in_window(E.row.to_numpy(), LO, HI)].copy()
inner = E.type.str.startswith("I"); E = E[(inner & (E.fam_seq == 0)) | (~inner & (E.fam_seq == 1))].copy()
E["lv"] = E.level.round(4); E = E.sort_values("scale").drop_duplicates(["ticker", "d", "type", "lv"], keep="first")
from analytics.engine import Store
stx = Store.get(); LB = pd.read_parquet(paths.BARS, columns=["ticker", "d"]); LB["d"] = LB.d.astype(str)
pos = pd.Series(np.arange(len(LB)), index=pd.MultiIndex.from_arrays([LB.ticker.astype(str).to_numpy(), LB.d.to_numpy()])); pos = pos[~pos.index.duplicated()]
R = E[E.type.isin(["O_RETEST1", "O_RETEST2"])].copy()
lr = pos.reindex(pd.MultiIndex.from_arrays([R.ticker.astype(str).to_numpy(), R.d.to_numpy()])).to_numpy()   # B is the lake itself
match = round(float(np.isfinite(lr).mean()), 4) if len(lr) else None
R = R[np.isfinite(lr)].copy(); lr = lr[np.isfinite(lr)].astype(np.int64)
cm = np.zeros(stx.N, bool); cm[stx.atom_rows("combo_sig:CONSO")] = True; R["conso"] = cm[lr]
R["quality"] = R.conso & (R.close < 89) & (R.turn200 > 0) & (R.ret20 <= 0.095)
OUT = {"name": SP["name"], "seal": SEAL, "mode": "dry" if DRY else ("interim" if INTERIM else "final"), "window": [LO, HI], "lake_match": match,
       "events": E.type.value_counts().to_dict()}


def verdict(x, d, t):
    k = np.isfinite(x); x, d, t = x[k], d[k], t[k]
    out = {"n": int(len(x)), "days": int(len(np.unique(d))), "tickers": int(len(np.unique(t)))}
    if len(x) < 30:
        return out | {"verdict": "UNDERPOWERED (n<30)"}
    m = float(x.mean()); bb = block_bound(x, d, ALPHA, side=1); db = day_bound(x, d, ALPHA, side=1)
    if out["days"] < 200 or out["tickers"] < 100: v = "UNDERPOWERED"
    elif INTERIM or DRY: v = "DESCRIPTIVE (" + OUT["mode"] + ")"
    elif m >= 0.19 and bb > 0: v = "CONFIRMED"
    elif m >= 0.095 and db > 0: v = "WEAK"
    else: v = "NULL"
    return out | {"mean": round(m, 3), "median": round(float(np.median(x)), 3), "block_bound": round(bb, 3), "day_bound": round(db, 3), "verdict": v}


q = R.quality.to_numpy()
x1 = day_demean(R.M2.to_numpy(), R.d.to_numpy(), ~q)
OUT["H1"] = verdict(x1[q], R.d.to_numpy()[q], R.ticker.to_numpy()[q]) | {"quality_M2": round(float(R.M2[q].mean()), 3) if q.any() else None,
                                                                        "other_M2": round(float(R.M2[~q].mean()), 3) if (~q).any() else None}
br = E[E.type == "OUTER_BREAK"].set_index(["ticker", "scale", "fam"]); rt = E[(E.type == "O_RETEST1") & ~E.after_rec].set_index(["ticker", "scale", "fam"])
both = br.index.intersection(rt.index); br = br.loc[both]; rt = rt.loc[both]
x3 = rt.M2.to_numpy() - br.M2.to_numpy()
OUT["H3"] = verdict(x3, rt.d.to_numpy(), rt.reset_index().ticker.to_numpy()) | {"break_M2": round(float(br.M2.mean()), 3) if len(br) else None,
                                                                                  "retest_M2": round(float(rt.M2.mean()), 3) if len(rt) else None}
OUT["secs"] = round(time.time() - t0)
fn = f"{H}/DRY_{LO}_{HI}.json" if DRY else f"{H}/{'INTERIM' if INTERIM else 'RESULT'}.json"
json.dump(OUT, open(fn, "w"), indent=1, ensure_ascii=False, default=str)
log(json.dumps(OUT, ensure_ascii=False, default=str))
