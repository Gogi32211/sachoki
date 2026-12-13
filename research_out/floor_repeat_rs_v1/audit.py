"""FLOOR_REPEAT_RS_V1 — POST-HOC kill audit (after the sealed run; descriptive, changes no verdict). Tries to break H2 and to say what carries it.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/floor_repeat_rs_v1/audit.py"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, day_bound, block_bound  # noqa: E402
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); R2 = bk.R2; D = bk.D.astype(str); tk = bk.tk
F = pd.read_parquet(f"{H}/data/flags.parquet"); row = F.row.to_numpy()
fl = {k: np.zeros(n, bool) for k in ("green", "floor", "rep", "rep_lt", "rs21")}
for k in fl: fl[k][row] = F[k].to_numpy()
ok = bk.ok & np.isfinite(M2); gr, fo, rp, rs = fl["green"], fl["floor"], fl["rep"], fl["rs21"]
full = ok & gr & fo & rp & rs; idx = np.arange(n)
inw = {w: np.zeros(n, bool) for w in ("MINE", "VERIFY", "HOLDOUT")}
for w in inw: inw[w][idx[bk.in_window(idx, *W[w])]] = True
dec = inw["MINE"] | inw["VERIFY"]
dcode, days = pd.factorize(pd.Series(D), sort=True); ND = len(days); yr = pd.Series(D).str[:4].astype(int).to_numpy()
cell = dcode.astype(np.int64) * 15 + np.searchsorted(bk.qs, bk.atrp) * 3 + bk.band
rng = np.random.default_rng(20261214)


def excess(arm, ctl):
    g = pd.Series(M2[ctl]).groupby(cell[ctl]); cm, cn = g.mean(), g.size(); r = np.flatnonzero(arm)
    x = np.full(n, np.nan); x[r] = np.where(cn.reindex(cell[r]).to_numpy() >= 3, M2[r] - cm.reindex(cell[r]).to_numpy(), np.nan)
    return x


def rep(x, mask, name):
    m = mask & np.isfinite(x); v = x[m]
    lo, hi = np.percentile(v, [1, 99]); top = pd.Series(v).groupby(tk[m]).sum().sort_values(ascending=False).index
    s = np.bincount(dcode[m], weights=v, minlength=ND); c_ = np.bincount(dcode[m], minlength=ND); kk = c_ > 0
    yy = pd.Series(v).groupby(yr[m]).mean()
    out = {"n": int(m.sum()), "mean": round(float(v.mean()), 3), "median": round(float(np.median(v)), 3), "day_CI95": [round(day_bound(v, D[m], 0.025), 3), round(day_bound(v, D[m], 0.025, side=-1), 3)],
           "block_bound_2.5%": round(block_bound(v, D[m], 0.025), 3), "trim_1_99": round(float(np.clip(v, lo, hi).mean()), 3), "drop_top20_tickers": round(float(v[~np.isin(tk[m], top[:20])].mean()), 3),
           "drop_top50_tickers": round(float(v[~np.isin(tk[m], top[:50])].mean()), 3), "equal_per_day": round(float((s[kk] / c_[kk]).mean()), 3),
           "MINE": round(float(x[m & inw["MINE"]].mean()), 3), "VERIFY": round(float(x[m & inw["VERIFY"]].mean()), 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}"}
    print(name, json.dumps(out)); return out


OUT = {}
ctl = ok & gr & rs & ~full; x = excess(full, ctl)
OUT["H2 as sealed (2004-21)"] = rep(x, full & dec, "H2 as sealed")
# placebo for the tail checks: random control rows of the same size, same statistic
pool = np.flatnonzero(ctl & dec); xs = excess(ctl, ctl)                    # control rows vs their own cell mean (~0 by construction)
pl = []
for i in range(20):
    pick = rng.choice(pool, size=int((full & dec).sum()), replace=False); m = np.zeros(n, bool); m[pick] = True; m &= np.isfinite(xs); v = xs[m]
    top = pd.Series(v).groupby(tk[m]).sum().sort_values(ascending=False).index[:20]
    pl.append((float(v.mean()), float(v[~np.isin(tk[m], top)].mean())))
pl = np.array(pl); OUT["placebo same-size random control rows"] = {"mean": round(float(pl[:, 0].mean()), 3), "after_drop_top20": round(float(pl[:, 1].mean()), 3),
                                                                  "drop_size": round(float((pl[:, 0] - pl[:, 1]).mean()), 3), "sd_of_mean": round(float(pl[:, 0].std()), 3)}
print("placebo", OUT["placebo same-size random control rows"])
# first bar of each episode (no FULL in the previous 10 bars of the same ticker)
sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); prev = np.zeros(n, bool); cs = np.r_[0, np.cumsum(full)]
lo_ = np.maximum(idx - 10, sof); first = full & ((cs[idx] - cs[lo_]) == 0)
OUT["H2 first bar of an episode only"] = rep(x, first & dec, "first-of-episode")
# what the repetition adds AT THE FLOOR inside RS + green (same cells): REP vs not REP
a = ok & gr & fo & rs & rp; b = ok & gr & fo & rs & ~rp; x2 = excess(a, b)
OUT["REP vs no REP inside RS+GREEN+FLOOR, same cells"] = rep(x2, a & dec, "REP at the floor")
OUT["... HOLDOUT 2022-26"] = rep(x2, a & inw["HOLDOUT"], "REP at the floor HOLDOUT")
# the same without the floor: REP vs no REP inside RS + green, not at the floor
a3 = ok & gr & ~fo & rs & rp; b3 = ok & gr & ~fo & rs & ~rp; x3 = excess(a3, b3)
OUT["REP vs no REP inside RS+GREEN, NOT at the floor"] = rep(x3, a3 & dec, "REP away from the floor")
# which mark carries REP: at least 2 of each alone needs the raw marks -> use rep_lt (L34/T9) vs rep-only-through-L43
a4 = ok & gr & fo & rs & fl["rep_lt"]; x4 = excess(a4, b)
OUT["REP via L34/T9 only vs no REP (RS+GREEN+FLOOR)"] = rep(x4, a4 & dec, "L34/T9 only")
a5 = ok & gr & fo & rs & rp & ~fl["rep_lt"]; x5 = excess(a5, b)
OUT["REP that needs L43 vs no REP (RS+GREEN+FLOOR)"] = rep(x5, a5 & dec, "needs L43")
json.dump(OUT, open(f"{H}/audit.json", "w"), indent=1, ensure_ascii=False)
