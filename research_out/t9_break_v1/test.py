"""T9_BREAK_V1 — the sealed test. usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/t9_break_v1/test.py <seal16>
RA_DRY=1 → returns replaced by seeded noise, nothing written."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); DRY = os.environ.get("RA_DRY") == "1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3, day_bound, day_demean, trail_v2, S_  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; BAR = 0.19
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D.astype(str); tk = bk.tk; idx = np.arange(n)
F = pd.read_parquet(f"{H}/data/flags.parquet"); row = F.row.to_numpy(); uni = np.zeros(n, bool); uni[row] = True
assert (bk.B.sym.astype(str).to_numpy()[row[::5000]] == F.sym.to_numpy()[::5000]).all() and (D[row[::5000]] == F.d.to_numpy()[::5000]).all(), "row order"


def full(col, fill=0):
    v = F[col].to_numpy(); out = np.full(n, fill, dtype=v.dtype); out[row] = v; return out


R2 = bk.R2.copy()
if DRY: R2 = np.where(np.isfinite(R2), np.random.default_rng(1).normal(0, 12, n), np.nan)
ok = uni & np.isfinite(R2); M = day_demean(R2, bk.D, ok); M = np.where(ok, M, np.nan)
MB = bk.market_excess() if not DRY else M
au, cu, ad, cd = full("arm_up"), full("ctl_up"), full("arm_dn"), full("ctl_dn"); rs = full("rs21", False)
af, cf, al = full("arm_floor", False), full("ctl_floor", False), full("arm_l34", False)
arm, ctl = ok & (au > 0), ok & (cu > 0); arm3, ctl3 = arm & rs & af, ctl & rs & cf; dna, dnc = ok & (ad > 0), ok & (cd > 0)
inw = {w: np.zeros(n, bool) for w in ("MINE", "VERIFY", "HOLDOUT")}
for w in inw: inw[w][row[bk.in_window(row, *W[w])]] = True
dec = inw["MINE"] | inw["VERIFY"]
dcode, days = pd.factorize(pd.Series(D), sort=True); yr = pd.Series(D).str[:4].astype(int).to_numpy(); band = bk.band
cell = dcode.astype(np.int64) * 15 + np.searchsorted(bk.qs, bk.atrp) * 3 + band


def vs_cell(a, b, v, q):
    """v(row of a) minus the mean v of the b rows in the same date x band x ATR cell (>= q of them)."""
    b = b & np.isfinite(v); g = pd.Series(v[b]).groupby(cell[b]); mu, cn = g.mean(), g.size(); r = np.flatnonzero(a & np.isfinite(v)); x = np.full(n, np.nan)
    x[r] = np.where(cn.reindex(cell[r]).fillna(0).to_numpy() >= q, v[r] - mu.reindex(cell[r]).to_numpy(), np.nan); return x


def st(mask, v):
    m = mask & np.isfinite(v)
    if m.sum() < 30: return {"n": int(m.sum())}
    return {"n": int(m.sum()), "days": int(len(np.unique(dcode[m]))), "mean": round(float(v[m].mean()), 3), "median": round(float(np.median(v[m])), 3),
            "CI95": [round(day_bound(v[m], dcode[m], 0.025, nb=1000), 3), round(day_bound(v[m], dcode[m], 0.025, side=-1, nb=1000), 3)]}


def win(mask, v): return {"MINE": st(mask & inw["MINE"], v), "VERIFY": st(mask & inw["VERIFY"], v), "POOLED": st(mask & dec, v), "HOLDOUT_2022_26": st(mask & inw["HOLDOUT"], v)}


def hyp(a, v):
    m = a & np.isfinite(v); mine, ver, pool = m & inw["MINE"], m & inw["VERIFY"], m & dec; r = {"n_arm": int(a.sum())}
    r["first_test_MINE"] = round(float(v[mine].mean()), 3); r["STOP"] = bool(v[mine].mean() < BAR); r.update(win(m, v))
    v3 = verdict_v3(R2[pool], v[pool], D[pool], tk[pool], ALPHA, side=1, bar=BAR, a2=bk.A2[pool] if not DRY else None); r["verdict_v3"] = v3; lab = v3["verdict"].split(" (")[0]
    if r["STOP"]: lab = "NULL"
    elif lab == "SUPPORTED" and not (v[mine].mean() > 0 and v[ver].mean() > 0): lab = "WEAK"
    r["verdict"] = lab
    yy = pd.Series(v[m]).groupby(yr[m]).agg(["size", "mean"]); r["yearly"] = {int(k): [int(q), round(float(b), 2)] for k, (q, b) in yy.iterrows()}
    r["bands"] = {nm: st(pool & (band == i), v) for i, nm in enumerate(("<21", "21-89", ">=89"))}
    topt = pd.Series(v[pool]).groupby(tk[pool]).sum().sort_values(ascending=False).index[:20]
    r["top20_tickers_removed_mean"] = round(float(v[pool & ~np.isin(tk, topt)].mean()), 3)
    return r


@njit(cache=False)
def pat_stop(o, h, l, c, atrp, stop, ix, ends_of, S):
    """trail_v2 with the initial stop at the pattern low instead of entry -15 %; NaN when the entry open is already at or below it."""
    out = np.full(len(ix), np.nan)
    for k in range(len(ix)):
        b = ix[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S); hd = stop[k]
        if not (e > 0) or o[b + 1] <= hd: continue
        tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; end = min(b + 61, jend); r = np.nan
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S; break
            if l[q] <= hd: r = hd / e - 1 - S; break
            ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S; break
            if l[q] <= ts: r = ts / e - 1 - S; break
            pk = max(pk, h[q])
        if r != r: r = c[end - 1] / e - 1 - S
        out[k] = r * 100
    return out


OUT = {"seal": SEAL, "counts": {"universe": int(ok.sum()), "arm": int(arm.sum()), "ctl": int(ctl.sum()), "arm3": int(arm3.sum()), "ctl3": int(ctl3.sum())}}
x2 = vs_cell(arm, ctl, M, 3); x3 = vs_cell(arm3, ctl3, M, 1); HY = {"H1_T9BREAK_vs_MARKET": (arm, M), "H2_T9BREAK_vs_ORDINARY_BREAK": (arm, x2), "H3_RS_FLOOR_T9BREAK_vs_ORDINARY": (arm3, x3)}
for hn, (a, v) in HY.items():
    r = OUT[hn] = hyp(a, v); log(hn, r["verdict"], "| MINE", r["first_test_MINE"], "VERIFY", r["VERIFY"].get("mean"), "| pooled", r["verdict_v3"].get("mkt_mean"), "bb", r["verdict_v3"].get("block_bound"), "| HOLDOUT", r["HOLDOUT_2022_26"].get("mean"))
# ── descriptive ──
ev = np.flatnonzero(arm | ctl); bot = np.where(au[ev] > 0, full("arm_bot", np.nan)[ev], full("ctl_bot", np.nan)[ev])
RS = np.full(n, np.nan); RS[ev] = pat_stop(bk.o, bk.h, bk.l, bk.c, bk.atrp, bot, ev.astype(np.int64), bk.ends_of, S_)
# self-check of the copied simulator: with the stop at entry -15 % it must reproduce trail_v2
sm = ev[:: max(len(ev) // 20000, 1)].astype(np.int64); e_ = bk.o[sm + 1] * (1 + S_); OUT["sim_check_max_abs_diff"] = float(np.nanmax(np.abs(pat_stop(bk.o, bk.h, bk.l, bk.c, bk.atrp, e_ * 0.85, sm, bk.ends_of, S_) - trail_v2(bk.o, bk.h, bk.l, bk.c, bk.atrp, sm, bk.ends_of, S_)[0] * 100)))
if DRY: RS = np.where(np.isfinite(RS), np.random.default_rng(2).normal(0, 12, n), np.nan)
mkt = R2 - M
DES = {"raw_R_T9break": win(arm, R2), "raw_R_ordinary_break": win(ctl, R2), "ordinary_break_vs_market": win(ctl, M), "T9break_vs_ALL_ok_rows_market": win(arm, MB),
       "RS_FLOOR_T9break_vs_market": win(arm3, M), "RS_FLOOR_ordinary_break_vs_market": win(ctl3, M),
       "pattern_stop": {"raw_R": win(arm, RS), "minus_market": win(arm, RS - mkt), "win_%": round(100 * float((RS[arm & dec & np.isfinite(RS)] > 0).mean()), 1), "book_win_%": round(100 * float((R2[arm & dec] > 0).mean()), 1),
                        "vs_ordinary_break_same_stop": win(arm, vs_cell(arm, ctl, RS, 3)), "RS_FLOOR_minus_market": win(arm3, RS - mkt)},
       "down_break": {"T9_vs_market": win(dna, M), "T9_vs_ordinary_down_break": win(dna, vs_cell(dna, dnc, M, 3)), "ordinary_vs_market": win(dnc, M), "T9up_vs_T9down_same_cell": win(arm, vs_cell(arm, dna, M, 1))},
       "T9_with_L34_vs_market": win(arm & al, M), "T9_with_L34_vs_ordinary": win(arm & al, x2),
       "bars_waited": {k: {"vs_market": win(arm & (au == k), M), "vs_ordinary_same_wait": win(arm & (au == k), vs_cell(arm & (au == k), ctl & (cu == k), M, 3))} for k in (1, 2, 3)}}
OUT["descriptive"] = DES; OUT["final"] = {hn: {"verdict": OUT[hn]["verdict"]} for hn in HY}
OUT["final"]["note"] = "; ".join(f"{hn}: " + (f"first-test STOP (MINE {OUT[hn]['first_test_MINE']} < +0.19)" if OUT[hn]["STOP"] else f"pooled {OUT[hn]['verdict_v3'].get('mkt_mean')}, block bound {OUT[hn]['verdict_v3'].get('block_bound')}") for hn in HY)
if not DRY: json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=None if DRY else 1, ensure_ascii=False, default=float)[:3000 if DRY else None]); log("done")
