"""RS_DIP_WAIT_V1 — the sealed test. usage (repo root): backend/.venv/bin/python research_out/rs_dip_wait_v1/test.py <seal16>
RA_DRY=1 → prices replaced by a random walk (RA_PLANT = pp over the 20 bars after an RS dip); nothing is written."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); DRY = os.environ.get("RA_DRY") == "1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import STITCHED, verdict_v3, block_bound, day_bound  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:4.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; AL = SPEC["tests"]["alpha"]
B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "d", "open", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)      # same order as HBook
F = pd.read_parquet(f"{H}/data/flags.parquet"); r = F.row.to_numpy(); n = len(B); DA = B.d.astype(str).to_numpy()
assert (B.sym.astype(str).to_numpy()[r[::50]] == F.sym.to_numpy()[::50]).all() and (DA[r[::50]] == F.d.to_numpy()[::50]).all(), "row order"
tka = B.ticker.to_numpy(); new = np.r_[True, tka[1:] != tka[:-1]]; st = np.flatnonzero(new); en = np.r_[st[1:], n]; ends = np.repeat(en, en - st); o, c = B.open.to_numpy(float), B.close.to_numpy(float)
del B; full = lambda k: (lambda z: (z.__setitem__(r, F[k].to_numpy()), z)[1])(np.zeros(n, F[k].dtype))
uni, bas, rs21, above, state, first, dec, wait, q = (full(k) for k in ("uni", "basket", "rs21", "above", "state", "first", "dec", "wait", "q"))
if DRY:
    g = np.random.default_rng(int(os.environ.get("RA_SEED", 3))); on, dy = g.normal(0, .008, n), g.normal(.0004, .022, n); pl = np.zeros(n); a = np.flatnonzero(first & rs21)
    for k in range(1, 21): j = a + k; j = j[j < n]; pl[j] = float(os.environ.get("RA_PLANT", 0)) / 2000
    lc = np.cumsum(np.log1p(on) + np.log1p(dy + pl)); c = np.exp(lc - np.repeat(lc[st], en - st)) * 50; o = c / (1 + dy + pl)
log("loaded", n); days, dc = np.unique(DA, return_inverse=True); nd = len(days); pc = np.r_[np.nan, c[:-1]]; pc[new] = np.nan; pb = np.r_[False, bas[:-1]] & ~new     # member at the previous close
okp = pb & (o > 0) & (pc > 0) & np.isfinite(c); mean_d = lambda v: np.bincount(dc[okp], v[okp], nd) / np.maximum(np.bincount(dc[okp], minlength=nd), 1)
co, oc = 1 + mean_d(np.where(okp, o / np.where(okp, pc, 1) - 1, 0)), 1 + mean_d(np.where(okp, c / np.where(okp, o, 1) - 1, 0)); LC = np.cumsum(np.log(co) + np.log(oc)); LO = LC - np.log(oc)      # basket value at each close / open
yr = pd.Series(DA).str[:4].to_numpy(); nxd = lambda i, k: np.minimum(dc[i] + k, nd - 1)


def s(v, i, ci=True):
    k = np.isfinite(v); x, j = v[k], i[k]
    if len(x) < 30: return {"n": len(x)}
    z = {"n": len(x), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3)}
    if ci: z["CI95_day"] = [round(day_bound(x, dc[j], .025, nb=1000), 3), round(day_bound(x, dc[j], .025, side=-1, nb=1000), 3)]
    return z


def hyp(v, raw, i, end, stop, strictly):
    """v = decision number per event row i; end = calendar index of the exit (purge)."""
    k = np.isfinite(v) & np.isfinite(raw); v, raw, i, end = v[k], raw[k], i[k], end[k]; ed = days[end]; inw = {w: (DA[i] >= W[w][0]) & (ed <= W[w][1]) for w in ("MINE", "VERIFY", "RECENT")}
    p = inw["MINE"] | inw["VERIFY"]; z = verdict_v3(raw[p], v[p], DA[i[p]], tka[i[p]], AL, 1); z["windows"] = {w: s(v[m], i[m]) for w, m in inw.items()}; m0 = z["windows"]["MINE"]["mean"]
    z["first_test"] = {"MINE_mean": m0, "STOP": bool(m0 <= stop if strictly else m0 < stop)}; z["yearly"] = pd.Series(v).groupby(yr[i]).mean().round(2).to_dict()
    z["block60_bound"] = round(block_bound(v[p], DA[i[p]], AL, 1, mb=60), 3); z["final"] = "NULL" if z["first_test"]["STOP"] else z["verdict"]; return z, p


# ---- H1
u = np.flatnonzero(uni); xb = np.minimum(u + 20, ends[u] - 1); R = 100 * (c[xb] / np.where(o[u + 1] > 0, o[u + 1], np.nan) - 1); cell = dc[u] * 5 + q[u]; nc = nd * 5
def minus(v, key, m, need, size):
    m = m & np.isfinite(v); cn = np.bincount(key[m], minlength=size); return v - np.where(cn >= need, np.bincount(key[m], v[m], size) / np.maximum(cn, 1), np.nan)[key]
rsu, ab, stt, fi = rs21[u], above[u], state[u], first[u]; arm = fi & rsu; ctl = rsu & ab & ~stt; X = minus(R, cell, ctl, 5, nc); M = minus(R, dc[u], np.ones(len(u), bool), 1, nd)
OUT = {"seal": SEAL}; OUT["H1_WHICH_RS_STOCK"], _ = hyp(X[arm], R[arm], u[arm], nxd(u[arm], 20), 0.10, False); z = OUT["H1_WHICH_RS_STOCK"]; log("H1", z["final"], z["mkt_mean"], "bb", z["block_bound"], {k: v.get("mean") for k, v in z["windows"].items()})
# ---- H2
e = np.flatnonzero(dec); w = wait[e].astype(int); xe = np.minimum(e + 40, ends[e] - 1); ce = nxd(e, 40); hit = w > 0; b = e + w + 1
Sx = lambda a_, z_: c[z_] / np.where(o[a_] > 0, o[a_], np.nan); BO = lambda i_, j_: np.exp(LO[j_] - LO[i_]); BC = lambda i_, j_: np.exp(LC[j_] - LO[i_]); d1 = dc[np.minimum(e + 1, n - 1)]
A = 100 * (Sx(e + 1, xe) - 1); full_b = 100 * (BC(d1, ce) - 1)
def waited(ww, h_):
    b_ = np.minimum(e + ww + 1, xe); h_ = h_ & (e + ww + 1 <= xe); return np.where(h_, 100 * (BO(d1, dc[b_]) * Sx(b_, xe) - 1), full_b)
Bp = waited(w, hit); T = Bp - A; OUT["H2_WAIT_vs_NOW"], _ = hyp(T, Bp, e, ce, 0.0, True); z = OUT["H2_WAIT_vs_NOW"]; log("H2", z["final"], z["mkt_mean"], "bb", z["block_bound"], {k: v.get("mean") for k, v in z["windows"].items()})
OUT["final"] = {k: {"verdict": OUT[k]["final"]} for k in ("H1_WHICH_RS_STOCK", "H2_WAIT_vs_NOW")}
# ---- descriptive (all years unless said)
sp = pd.read_parquet(f"{H}/data/spy.parquet"); sc = pd.Series(sp.c.to_numpy(), index=sp.d.astype(str).str[:10]).reindex(days).ffill().to_numpy(); div = 1.9 / 252; spy = lambda i_, j_: 100 * (sc[j_] / sc[i_] - 1) + div * (j_ - i_)
dn, up = np.where(np.isfinite(R), 100. * (R <= -10), np.nan), np.where(np.isfinite(R), 100. * (R >= 10), np.nan); n1 = fi & ~rsu; cn1 = ab & ~rsu & ~stt; g = np.random.default_rng(SPEC["seed"]); dv = s(R[arm] - spy(dc[u[arm]], nxd(u[arm], 20)), u[arm])
perm = np.empty_like(w); yy = yr[e]
for y in np.unique(yy): k = np.flatnonzero(yy == y); perm[k] = w[g.permutation(k)]
wspy = np.where(hit, 100 * ((1 + spy(dc[e], dc[np.minimum(e + w, n - 1)]) / 100) * Sx(np.minimum(b, xe), xe) - 1), spy(dc[e], ce)); lo, hi = np.nanquantile(R, [.01, .99]); top = pd.Series(X[arm]).groupby(tka[u[arm]]).sum().nlargest(20).index; kt = arm & ~np.isin(tka[u], top)
OUT["descriptive"] = {
    "H1_raw_arm": {**s(R[arm], u[arm], False), "win_%": round(100 * float((R[arm] > 0).mean()), 1)}, "H1_raw_control": {**s(R[ctl], u[ctl], False), "win_%": round(100 * float((R[ctl] > 0).mean()), 1)}, "H1_vs_whole_market": s(M[arm], u[arm]), "RS_no_dip_vs_whole_market": s(M[ctl], u[ctl], False),
    "H1_minus_SPY": dv, "H1_dn10": {"arm": s(dn[arm], u[arm], False).get("mean"), "diff": s(minus(dn, cell, ctl, 5, nc)[arm], u[arm])}, "H1_up10": {"arm": s(up[arm], u[arm], False).get("mean"), "diff": s(minus(up, cell, ctl, 5, nc)[arm], u[arm])},
    "H1_winsor": s(minus(np.clip(R, lo, hi), cell, ctl, 5, nc)[arm], u[arm]), "H1_top20_tickers_removed": s(X[kt], u[kt]), "H1_ATR_quintile": {int(k) + 1: s(X[arm & (q[u] == k)], u[arm & (q[u] == k)]) for k in range(5)},
    "same_dip_without_RS21_vs_its_uptrend_peers": s(minus(R, cell, cn1, 5, nc)[n1], u[n1]), "RS_dip_vs_nonRS_dip_same_cell": s(minus(R, cell, n1, 1, nc)[arm], u[arm]),
    "H2_bought_%": round(100 * float(hit.mean()), 1), "H2_now_raw": s(A, e), "H2_wait_raw": s(Bp, e), "H2_now_minus_RS_basket": s(A - full_b, e), "H2_diff_when_dip_came": s(T[hit], e[hit]), "H2_diff_when_no_dip": s(T[~hit], e[~hit]),
    "H2_placebo_waits_shuffled": s(waited(perm, perm > 0) - A, e), "H2_real_minus_placebo": s(Bp - waited(perm, perm > 0), e), "H2_money_in_SPY_while_waiting": s(wspy - A, e), "H2_now_minus_SPY": s(A - spy(dc[e], ce), e), "H2_wait_in_SPY_minus_SPY": s(wspy - spy(dc[e], ce), e),
    "H2_loss_of_10%_or_more": {"now": round(100 * float((A <= -10).mean()), 2), "wait": round(100 * float((Bp <= -10).mean()), 2)}}
if not DRY: json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
for k, v in OUT.items():
    if isinstance(v, dict): [print(k, "|", a_, "|", json.dumps(b_, default=float)) for a_, b_ in v.items() if not DRY or a_ in ("mkt_mean", "block_bound", "windows", "H2_placebo_waits_shuffled", "H2_now_minus_RS_basket")]
log("done")
