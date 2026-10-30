"""Post-hoc descriptive (after the sealed result): FT and A2 by breakout-bar volume ratio for events AND the control — is the volume lift specific to 10/11 zones? Not a test."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2, verdict_v2, block_bound                                 # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
MINE, VER, HOLD = ("2004-01-02", "2012-12-31"), ("2013-01-02", "2021-12-31"), ("2022-01-03", "2026-10-28")
ALPHA = 0.05 / 4
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; o, h, l, c = bk.o, bk.h, bk.l, bk.c
log("frame", n, "eligible", int(bk.ok.sum()))

# ---- TZ codes (as T11_RSI6080_V1)
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-09-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IN ('Z10','Z11','T10','T11')""").fetchdf()
con.close()
TKU, TKC = np.unique(tk, return_inverse=True); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = TKC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]
xt = np.searchsorted(TKU, X.ticker.to_numpy()); xt_ok = xt < len(TKU); xt_ok[xt_ok] &= TKU[xt[xt_ok]] == X.ticker.to_numpy()[xt_ok]
xd = X.d.to_numpy().astype(str); xdc = np.searchsorted(DAYS, xd); xd_ok = xdc < len(DAYS); xd_ok[xd_ok] &= DAYS[xdc[xd_ok]] == xd[xd_ok]
q = xt.astype(np.int64) * 10000 + xdc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = xt_ok & xd_ok & (SK[pos] == q)
fi = ORD[pos[hit]]
sh_ok = (np.abs(X.cl.to_numpy()[hit] / X.o.to_numpy()[hit] - c[fi] / o[fi]) < 1e-3) & (np.abs(X.hi.to_numpy()[hit] / X.lo.to_numpy()[hit] - h[fi] / l[fi]) < 1e-3)
isQ = np.zeros(n, bool); isQ[fi[sh_ok]] = True
log("Q bars on frame", int(isQ.sum()), "of DB Q rows", len(X), "shape ok", round(float(sh_ok.mean()), 4)); del X, q, pos, KEYS, SK, ORD

TID = TKC.astype(np.int64)
start = np.r_[0, np.flatnonzero(TID[1:] != TID[:-1]) + 1]; start_of = np.repeat(start, np.diff(np.r_[start, n]))
cs = np.r_[0, np.cumsum(isQ)]; idx = np.arange(n); full = idx - 13 >= start_of
n4 = np.where(full, cs[idx + 1] - cs[np.maximum(idx - 13, 0)], 0)
cond = full & (n4 >= 3); prevc = np.r_[False, cond[:-1]] & (np.r_[False, TID[1:] == TID[:-1]])
on = np.flatnonzero(cond & ~prevc & (D >= "2004-01-02"))
keep = []; lt, li = -1, -10**9
for i in on:
    if TID[i] == lt and i - li < 14: continue
    keep.append(i); lt, li = TID[i], i
EV = np.array(keep, np.int64); log("zone events", len(EV))
ends = bk.ends_of


@njit(cache=False)
def process(o, h, l, c, isQ, ev, spanL, ends):
    m = len(ev); top = np.full(m, np.nan); bot = np.full(m, np.nan); span = np.zeros(m, np.int64)
    b = np.full(m, -1); dr = np.zeros(m, np.int8); ft = np.zeros(m, np.int8); outc = np.zeros(m, np.int8)
    fb = np.zeros(m, np.int8); rc = np.full(m, -1)
    for k in range(m):
        t = ev[k]; jend = ends[t]
        if spanL[k] > 0: s0 = t - spanL[k] + 1
        else:
            s0 = t
            for j in range(t - 13, t + 1):
                if isQ[j]: s0 = j; break
        tp = -1e18; bt = 1e18
        for j in range(s0, t + 1):
            tp = max(tp, h[j]); bt = min(bt, l[j])
        top[k] = tp; bot[k] = bt; span[k] = t - s0 + 1; Hh = tp - bt
        for q in range(t + 1, min(t + 21, jend)):
            if c[q] > tp: b[k] = q; dr[k] = 1; break
            if c[q] < bt: b[k] = q; dr[k] = -1; break
        if b[k] < 0 or Hh <= 0: continue
        bb = b[k]; outc[k] = 0
        for q in range(bb + 1, min(bb + 21, jend)):
            if dr[k] == 1:
                if l[q] <= bt: outc[k] = 2; break
                if h[q] >= tp + Hh: outc[k] = 1; break
            else:
                if h[q] >= tp: outc[k] = 2; break
                if l[q] <= bt - Hh: outc[k] = 1; break
        ft[k] = 1 if outc[k] == 1 else 0
        for q in range(bb + 1, min(bb + 6, jend)):
            if (dr[k] == 1 and c[q] <= tp) or (dr[k] == -1 and c[q] >= bt): fb[k] = 1; break
        if dr[k] == -1:
            for q in range(bb + 1, min(bb + 6, jend)):
                if c[q] > bt: rc[k] = q; break
    return top, bot, span, b, dr, ft, outc, fb, rc


top, bot, span, B, DR, FT, OUT, FB, RC = process(o, h, l, c, isQ, EV, np.zeros(len(EV), np.int64), ends)
atr = bk.atrp * c
E = pd.DataFrame({"t": EV, "top": top, "bot": bot, "span": span, "b": B, "dir": DR, "ft": FT, "outc": OUT, "fb": FB, "rc": RC})
E["Hatr"] = (E.top - E.bot) / atr[E.t]
log("events: dir share", E.dir.value_counts(normalize=True).round(4).to_dict())
# control sample
rng = np.random.default_rng(20261030)
cand = np.flatnonzero(full & (n4 <= 1) & (D >= "2004-01-02") & (rng.random(n) < 0.05))
Ls = rng.choice(E.span.to_numpy(), size=len(cand))
ct, cb_, cs_, cB, cDR, cFT, cOUT, cFB, cRC = process(o, h, l, c, isQ, cand.astype(np.int64), Ls.astype(np.int64), ends)
C = pd.DataFrame({"t": cand, "top": ct, "bot": cb_, "span": cs_, "b": cB, "dir": cDR, "ft": cFT, "outc": cOUT, "fb": cFB, "rc": cRC})
C["Hatr"] = (C.top - C.bot) / atr[C.t]
log("control: n", len(C), "dir share", C.dir.value_counts(normalize=True).round(4).to_dict())


def prep(F):
    F = F[(F.b >= 0) & np.isfinite(F.Hatr) & (F.Hatr > 0)].copy(); bb = F.b.to_numpy()
    F = F[bk.ok[bb] & np.isfinite(A2[bb])].copy(); bb = F.b.to_numpy()
    F["W"] = np.select([bk.in_window(bb, *MINE), bk.in_window(bb, *VER), bk.in_window(bb, *HOLD)], ["MINE", "VERIFY", "HOLDOUT"], "")
    F["A2"] = A2[bb]; F["d"] = D[bb]; F["tk"] = tk[bb]; F["band"] = bk.band[bb]
    F["rsi_t"] = bk.rsi[F.t.to_numpy()]
    av = bk.B.avg_vol_20d.to_numpy(float); vol = bk.B.volume.to_numpy(float)
    F["vr"] = vol[bb] / av[bb - 1]
    return F[F.W != ""]


EE, CC = prep(E), prep(C)
QC = np.quantile(EE.Hatr[EE.W == "MINE"], [0.2, 0.4, 0.6, 0.8])
for F in (EE, CC): F["hq"] = np.searchsorted(QC, F.Hatr)
out = {}
for nm, F in (("events", EE), ("control", CC)):
    F = F[F.W.isin(["MINE", "VERIFY"])]; vrb = np.select([F.vr < 1, F.vr < 2], ["<1", "1-2"], ">=2")
    for dr, dn in ((1, "UP"), (-1, "DOWN")):
        for v in ("<1", "1-2", ">=2"):
            m = (F.dir == dr).to_numpy() & (vrb == v)
            out[f"{nm}|{dn}|{v}"] = {"n": int(m.sum()), "FT": round(float(F.ft[m].mean() * 100), 2), "fail": round(float((F.outc[m] == 2).mean() * 100), 2),
                                     "A2": round(float(F.A2[m].mean()), 3),
                                     "FT_by_window": {w: round(float(F.ft[m & (F.W == w).to_numpy()].mean() * 100), 2) for w in ("MINE", "VERIFY")}}
json.dump(out, open(f"{H}/DESC_VOL.json", "w"), indent=1)
for k, v in out.items(): print(k, v)
