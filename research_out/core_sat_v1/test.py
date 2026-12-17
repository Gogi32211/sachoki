"""CORE_SAT_V1 — sealed test. usage: test.py <seal16>   (RA_DRY=1 → trade and SPY returns replaced by seeded noise; RA_DRY_LOOSE=1
opens the first tests). Goal = beat SPY total return.

Trades: every arm fire (data/fires.parquet, CF / RS / DR families) on a Book21 eligible bar (as-traded universe, 2026-12-17).
Entry open[t+1] + 15 bp, Book exit (trail_v2: hard −15 %, trail clip(12·ATR%, 15, 60) %, 60 bars, −15 bp) = Book21 R2.
SPY leg of the same trade: SPY open on the entry session → SPY close on the exit session, dividends with ex-date in (entry, exit].
  H1 (trade level): x = R2 − SPY_TR(same window), pp. First test: MINE mean x < +0.5 → STOP.
     SUPPORTED = verdict_v2(x) on MINE ∪ VERIFY is SUPPORTED (mean ≥ +0.5, block bound > 0, ≥ 12/18 years, …) AND MINE > 0 AND VERIFY > 0.
  H2 (account): 100 % SPY TR; each session's arm fires (random order, seed per path) open positions of 5 % of equity, max 10 at a
     time, one per chain, funded from SPY at the signal close; position marked at the close (c / entry), exit at the Book exit value,
     proceeds back to SPY. 50 paths. Placebo: the same engine with the same NUMBER of candidates per day drawn from eligible non-arm
     bars, 50 paths. First test: MINE median-path excess CAGR vs SPY TR < +1.0 %/yr → STOP.
     SUPPORTED = median-path excess CAGR ≥ +1.0 in MINE AND VERIFY, median-path maxDD not worse than SPY by > 5 pp in either, and
     median-path excess > placebo median excess in both. WEAK = excess > 0 in both. Else NULL.
Windows: MINE 2004-01-02..2012-12-31, VERIFY 2013-01-02..2021-12-31 (purged by bk.in_window for H1), HOLDOUT 2022-01-03..2026-10-02
descriptive (prod fires)."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
from book2 import Book21, trail_v2, S_, verdict_v2, block_bound  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
assert os.environ.get("PROTOCOL_V3") != "1", "PROTOCOL_V3 switch would change the sealed verdict rules"
DRY = os.environ.get("RA_DRY") == "1"; LOOSE = DRY and os.environ.get("RA_DRY_LOOSE") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
LAST = "2026-10-02"; SLOTS, SIZE, NPATH = 10, 0.05, 50

bk = Book21(first="2004-01-02", last=LAST); assert bk.price_basis == "traded"
D = bk.D.astype(str); n = bk.n
log("frame", n, "ok", int(bk.ok.sum()), "splits", bk.split_stats)
# ── fires → frame rows (raw sym first, hist series id as fallback)
Fz = pd.read_parquet(f"{H}/data/fires.parquet")
r1 = bk.rows_of("sym", Fz.key.to_numpy(), Fz.d.to_numpy()); r2 = bk.rows_of("series", Fz.key.to_numpy(), Fz.d.to_numpy())
hist_ = (Fz.src == "hist").to_numpy()
Fz["row"] = np.where(hist_, np.where(r2 >= 0, r2, r1), np.where(r1 >= 0, r1, r2))
log("join conflicts (sym row ≠ series row)", int(((r1 >= 0) & (r2 >= 0) & (r1 != r2)).sum()))
log("fires", len(Fz), "matched", f"{(Fz.row >= 0).mean():.3f}", "by src", Fz.assign(m=Fz.row >= 0).groupby("src").m.mean().round(3).to_dict())
Fz = Fz[Fz.row >= 0]; Fz = Fz[bk.ok[Fz.row.to_numpy()]].drop_duplicates("row")
arm = np.zeros(n, bool); arm[Fz.row.to_numpy()] = True
log("arm rows on eligible bars", int(arm.sum()))
# ── SPY total return
sp = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet"); sp["d"] = sp.d.astype(str); sp = sp.set_index("d").sort_index()
dv = pd.read_parquet(f"{RO}/e1_account_v1/data/spy_div.parquet"); dv["d"] = pd.to_datetime(dv.ex_dividend_date).dt.strftime("%Y-%m-%d")
dv = dv.groupby("d").cash_amount.sum()
cal = sp.index[(sp.index >= "2004-01-02") & (sp.index <= LAST)].to_numpy()
divd = dv.reindex(sp.index).fillna(0.0)
spy_cc = ((sp.close + divd) / sp.close.shift(1) - 1).reindex(cal).fillna(0.0).to_numpy()      # close→close TR
cumdiv = divd.cumsum()
def spy_tr(a, b):
    """SPY open on session a → close on session b, dividends ex-dated in (a, b]."""
    return (sp.close.reindex(b).to_numpy() + cumdiv.reindex(b).to_numpy() - cumdiv.reindex(a).to_numpy()) / sp.open.reindex(a).to_numpy() - 1
rng = np.random.default_rng(SEED)
# ── trade paths (Book exit) for every row we may need: arm + placebo pool computed lazily
def book(rows):
    r, xb = trail_v2(bk.o, bk.h, bk.l, bk.c, bk.atrp, np.asarray(rows, np.int64), bk.ends_of, S_); return r, xb
ar = np.flatnonzero(arm); rA, xA = book(ar)
ent = D[np.minimum(ar + 1, n - 1)]; ext = D[np.maximum(xA, 0)]
sA = spy_tr(ent, ext)
if DRY:
    rA = rng.normal(0.0, 0.12, len(ar)); sA = rng.normal(0.0, 0.05, len(ar))
x = 100 * (rA - sA)
good = np.isfinite(x) & (xA > ar)
log("trades", int(good.sum()), "SPY leg missing", int((~np.isfinite(sA)).sum()))
RES = {"name": SPEC["name"], "seal": SEAL, "dry": DRY, "H1": {}, "H2": {}}
# ── H1 trade level
inw = {w: bk.in_window(ar, *W[w]) & good for w in ("MINE", "VERIFY", "HOLDOUT")}
for w, m in inw.items():
    RES["H1"][w] = {"n": int(m.sum()), "days": int(len(np.unique(D[ar[m]]))), "tickers": int(len(np.unique(bk.tk[ar[m]]))),
                    "mean_x": round(float(x[m].mean()), 3), "median_x": round(float(np.median(x[m])), 3),
                    "mean_R2": round(float(100 * rA[m].mean()), 3), "mean_SPY": round(float(100 * sA[m].mean()), 3),
                    "beats_spy_%": round(float(100 * (x[m] > 0).mean()), 1), "A2": None if DRY else round(float(np.nanmean(bk.A2[ar[m]])), 3)}
    log("H1", w, RES["H1"][w])
mineH1 = RES["H1"]["MINE"]["mean_x"]
RES["H1"]["first_test_pass"] = bool(mineH1 >= 0.5 or LOOSE)
mv = inw["MINE"] | inw["VERIFY"]
v = verdict_v2(x[mv], D[ar[mv]], bk.tk[ar[mv]], ALPHA, mine_sign=mineH1)
RES["H1"]["pooled"] = v
fam = Fz.set_index("row").fam.reindex(ar).to_numpy()
RES["H1"]["by_family"] = {f: {w: round(float(x[m & pd.Series(fam).str.contains(f).to_numpy()].mean()), 3) for w, m in inw.items()} for f in ("CF", "RS", "DR")}
yr = pd.Series(x[mv]).groupby(D[ar[mv]].astype("U4")).mean().round(2).to_dict(); RES["H1"]["years"] = yr
ok1 = RES["H1"]["first_test_pass"] and v["verdict"] == "SUPPORTED" and RES["H1"]["MINE"]["mean_x"] > 0 and RES["H1"]["VERIFY"]["mean_x"] > 0
RES["H1"]["verdict"] = "STOP" if not RES["H1"]["first_test_pass"] else ("SUPPORTED" if ok1 else ("WEAK" if v["verdict"] in ("SUPPORTED", "WEAK") else "NULL"))
log("H1 verdict", RES["H1"]["verdict"], v)

# ── H2 account
day_of = {d: i for i, d in enumerate(cal)}
# rows by signal day (only signal days inside the calendar and with a next session)
def by_day(rows):
    out = {}
    for rr in rows:
        out.setdefault(D[rr], []).append(rr)
    return out
A_day = by_day(ar[good])
trade = {int(rr): (float(r_), int(xb_)) for rr, r_, xb_ in zip(ar[good], rA[good], xA[good])}
elig = np.flatnonzero(bk.ok & ~arm & (np.arange(n) + 1 < bk.ends_of))
_gi = pd.Series(elig).groupby(D[elig]).indices; elig_by_day = {k: elig[v] for k, v in _gi.items()}
def run(day_cands, tr, seed):
    """one account path. day_cands: {signal day: rows}; tr: {row: (r, xb)}."""
    g = np.random.default_rng(seed); spy_v = 1.0; pos = []; held = set(); eq = np.empty(len(cal)); ntr = 0
    for i, d in enumerate(cal):
        spy_v *= 1 + spy_cc[i]
        keep = []
        for p in pos:                       # p = [row, alloc, e_price, xb, r, ptr]
            while p[5] < p[3] and D[p[5]] < d: p[5] += 1
            if D[p[3]] <= d:
                spy_v += p[1] * (1 + p[4]); held.discard(bk.tk[p[0]]); continue
            keep.append(p)
        pos = keep
        def val(p):
            if DRY: return p[1]
            q = p[5]
            if D[q] > d:                    # no bar of this chain today
                if q == p[0] + 1: return p[1]          # entered at tomorrow's open: still the allocated cash
                q -= 1                                  # halted / missing day: last known close
            return p[1] * bk.c[q] / p[2]
        mtm = sum(val(p) for p in pos)
        total = spy_v + mtm; eq[i] = total
        cands = day_cands.get(d)
        if cands is not None and len(pos) < SLOTS:
            for rr in g.permutation(cands):
                if len(pos) >= SLOTS: break
                rr = int(rr)
                if bk.tk[rr] in held or rr not in tr: continue
                r_, xb_ = tr[rr]; a = SIZE * total
                if spy_v < a: break
                spy_v -= a; held.add(bk.tk[rr]); ntr += 1
                pos.append([rr, a, bk.o[rr + 1] * (1 + S_), xb_, r_, rr + 1])
    return eq, ntr
def stats(eq, lo, hi):
    m = (cal >= lo) & (cal <= hi); e = eq[m]; yrs = m.sum() / 252
    ret = np.diff(np.log(e)); cagr = (e[-1] / e[0]) ** (1 / yrs) - 1
    dd = float((e / np.maximum.accumulate(e) - 1).min())
    return {"cagr": round(100 * cagr, 2), "maxdd": round(100 * dd, 1), "sharpe": round(float(ret.mean() / ret.std() * np.sqrt(252)), 2) if ret.std() > 0 else 0.0}
spy_eq = np.cumprod(1 + spy_cc)
if DRY:
    spy_cc = rng.normal(0.0003, 0.01, len(cal)); spy_eq = np.cumprod(1 + spy_cc)
WIN = {"MINE": W["MINE"], "VERIFY": W["VERIFY"], "HOLDOUT": [W["HOLDOUT"][0], LAST]}
RES["H2"]["SPY_TR"] = {w: stats(spy_eq, *WIN[w]) for w in WIN}
log("SPY_TR", RES["H2"]["SPY_TR"])
paths = []; ntrs = []
for k in range(NPATH):
    eq, ntr = run(A_day, trade, SEED + k); paths.append({w: stats(eq, *WIN[w]) for w in WIN}); ntrs.append(ntr)
    if k == 0:
        log("path 0", paths[0], "trades", ntr)
        yy = pd.Series(eq, index=pd.to_datetime(cal)).resample("YE").last(); sy = pd.Series(spy_eq, index=pd.to_datetime(cal)).resample("YE").last()
        RES["H2"]["years_path0_vs_spy"] = {str(i.year): [round(100 * a, 1), round(100 * b, 1)] for i, a, b in
                                            zip(yy.index, yy.pct_change().fillna(yy.iloc[0] - 1), sy.pct_change().fillna(sy.iloc[0] - 1))}
# placebo: same number of candidates per signal day from eligible non-arm bars
pl = []
for k in range(NPATH):
    g = np.random.default_rng(SEED + 1000 + k); cands = {}
    for d, rows in A_day.items():
        pool = elig_by_day.get(d)
        if pool is None or not len(pool): continue
        cands[d] = g.choice(pool, size=min(len(rows), len(pool)), replace=False)
    allr = np.unique(np.concatenate(list(cands.values()))); rP, xP = book(allr)
    if DRY: rP = g.normal(0.0, 0.12, len(allr))
    okP = np.isfinite(rP) & (xP > allr); trP = {int(a): (float(b), int(c)) for a, b, c in zip(allr[okP], rP[okP], xP[okP])}
    eq, _ = run(cands, trP, SEED + 2000 + k); pl.append({w: stats(eq, *WIN[w]) for w in WIN})
    if k % 10 == 0: log("placebo path", k)
def med(L, w, key): return float(np.median([p[w][key] for p in L]))
for w in WIN:
    ex = [p[w]["cagr"] - RES["H2"]["SPY_TR"][w]["cagr"] for p in paths]; exP = [p[w]["cagr"] - RES["H2"]["SPY_TR"][w]["cagr"] for p in pl]
    RES["H2"][w] = {"median_cagr": round(med(paths, w, "cagr"), 2), "median_excess": round(float(np.median(ex)), 2),
                    "p10_excess": round(float(np.percentile(ex, 10)), 2), "p90_excess": round(float(np.percentile(ex, 90)), 2),
                    "median_maxdd": round(med(paths, w, "maxdd"), 1), "median_sharpe": round(med(paths, w, "sharpe"), 2),
                    "placebo_median_excess": round(float(np.median(exP)), 2), "placebo_p90_excess": round(float(np.percentile(exP, 90)), 2),
                    "paths_beating_spy": f"{sum(e > 0 for e in ex)}/{NPATH}"}
    log("H2", w, RES["H2"][w])
RES["H2"]["trades_per_path_median"] = int(np.median(ntrs))
m2 = RES["H2"]["MINE"]["median_excess"]; RES["H2"]["first_test_pass"] = bool(m2 >= 1.0 or LOOSE)
dd_ok = all(RES["H2"][w]["median_maxdd"] >= RES["H2"]["SPY_TR"][w]["maxdd"] - 5 for w in ("MINE", "VERIFY"))
beats_pl = all(RES["H2"][w]["median_excess"] > RES["H2"][w]["placebo_median_excess"] for w in ("MINE", "VERIFY"))
sup = all(RES["H2"][w]["median_excess"] >= 1.0 for w in ("MINE", "VERIFY")) and dd_ok and beats_pl
weak = all(RES["H2"][w]["median_excess"] > 0 for w in ("MINE", "VERIFY"))
RES["H2"]["verdict"] = "STOP" if not RES["H2"]["first_test_pass"] else ("SUPPORTED" if sup else ("WEAK" if weak else "NULL"))
RES["final"] = {"H1": RES["H1"]["verdict"], "H2": RES["H2"]["verdict"]}
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=float)
log("done", RES["final"])
