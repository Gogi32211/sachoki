"""TC_EVENTS_V1 — sealed spec; VERIFY read once."""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015

@njit(cache=True)
def trail_ret(o, h, l, c, atrp, b, jend):
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_
        if l[q] <= hd: return -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_

@njit(cache=True)
def turn_label(c, l, atr, t, jend):
    tgt = c[t] + 2 * atr[t]; stp = l[t] - atr[t]; end = min(t + 21, jend)
    for q in range(t + 1, end):
        if l[q] < stp: return 0
        if c[q] >= tgt: return 1
    return 0

@njit(cache=True)
def indicators(o, h, l, c, s, e, out):
    """out[:, k] per bar: 0 macd-sig diff, 1 mom12, 2 cci20, 3 stochK, 4 stochD, 5 wpr14, 6 rsi14, 7 sma21, 8 sma50, 9 sma200, 10 bb_lo, 11 bb_hi"""
    n = e - s
    if n < 60: return
    ema12 = c[s]; ema26 = c[s]; sig = 0.0; macd = 0.0
    g = 0.0; ls_ = 0.0
    for i in range(n):
        t = s + i
        ema12 = c[t] * (2 / 13) + ema12 * (11 / 13); ema26 = c[t] * (2 / 27) + ema26 * (25 / 27)
        macd = ema12 - ema26; sig = macd * 0.2 + sig * 0.8 if i > 0 else macd
        out[t, 0] = macd - sig
        if i >= 12: out[t, 1] = c[t] - c[t - 12]
        if i >= 19:
            tp = 0.0
            for j in range(t - 19, t + 1): tp += (h[j] + l[j] + c[j]) / 3
            m = tp / 20; md = 0.0
            for j in range(t - 19, t + 1): md += abs((h[j] + l[j] + c[j]) / 3 - m)
            md /= 20
            out[t, 2] = ((h[t] + l[t] + c[t]) / 3 - m) / (0.015 * md) if md > 0 else 0.0
            sm = 0.0; ss = 0.0
            for j in range(t - 19, t + 1): sm += c[j]
            sm /= 20
            for j in range(t - 19, t + 1): ss += (c[j] - sm) ** 2
            sd = (ss / 20) ** 0.5; out[t, 10] = sm - 2 * sd; out[t, 11] = sm + 2 * sd
        if i >= 13:
            hh = h[t]; ll = l[t]
            for j in range(t - 13, t + 1):
                if h[j] > hh: hh = h[j]
                if l[j] < ll: ll = l[j]
            rng = hh - ll
            k = 100 * (c[t] - ll) / rng if rng > 0 else 50.0
            out[t, 3] = k; out[t, 5] = -100 * (hh - c[t]) / rng if rng > 0 else -50.0
            if i >= 15: out[t, 4] = (out[t, 3] + out[t - 1, 3] + out[t - 2, 3]) / 3
        # Wilder RSI 14
        if i == 14:
            g = 0.0; ls_ = 0.0
            for j in range(t - 13, t + 1):
                d = c[j] - c[j - 1]
                if d > 0: g += d
                else: ls_ -= d
            g /= 14; ls_ /= 14
            out[t, 6] = 100 - 100 / (1 + g / ls_) if ls_ > 0 else 100.0
        elif i > 14:
            d = c[t] - c[t - 1]
            g = (g * 13 + (d if d > 0 else 0.0)) / 14; ls_ = (ls_ * 13 + (-d if d < 0 else 0.0)) / 14
            out[t, 6] = 100 - 100 / (1 + g / ls_) if ls_ > 0 else 100.0
        if i >= 20:
            sm = 0.0
            for j in range(t - 20, t + 1): sm += c[j]
            out[t, 7] = sm / 21
        if i >= 49:
            sm = 0.0
            for j in range(t - 49, t + 1): sm += c[j]
            out[t, 8] = sm / 50
        if i >= 199:
            sm = 0.0
            for j in range(t - 199, t + 1): sm += c[j]
            out[t, 9] = sm / 200

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
IND = np.full((n, 12), np.nan)
for s, e in zip(starts, ends): indicators(o, h, l, c, s, e, IND)
log("indicators done", n)
same = np.zeros(n, bool); same[1:] = tk[1:] == tk[:-1]
def prev(x): p = np.full_like(x, np.nan); p[1:] = x[:-1]; p[~same] = np.nan; return p
def xup(x, lvl): return (x > lvl) & (prev(x) <= lvl)
def xdn(x, lvl): return (x < lvl) & (prev(x) >= lvl)
macd, mom, cci, sk, sd, wpr, rsi, s21, s50, s200, bbl, bbh = (IND[:, i] for i in range(12))
# Williams %R rule: crossed -50 up having been <= -80 in the last 14 bars
wmin = pd.Series(wpr).rolling(14, min_periods=1).min().to_numpy(); wmax = pd.Series(wpr).rolling(14, min_periods=1).max().to_numpy()
ret5 = np.full(n, np.nan); ret5[5:] = c[5:] / c[:-5] - 1; ok5 = np.zeros(n, bool); ok5[5:] = tk[5:] == tk[:-5]; ret5[~ok5] = np.nan
ph, pl_, po, pc = prev(h), prev(l), prev(o), prev(c)
inside = (h < ph) & (l > pl_)
eng_b = (c > o) & (pc < po) & (c >= po) & (o <= pc); eng_s = (c < o) & (pc > po) & (c <= po) & (o >= pc)
BULL = {"MACD": xup(macd, 0), "MOM": xup(mom, 0), "CCI": xup(cci, -100), "STOCH": (sk > sd) & (prev(sk) <= prev(sd)) & (sk < 20),
        "WPR": xup(wpr, -50) & (wmin <= -80), "RSI50": xup(rsi, 50), "MA21": xup(c - s21, 0), "MA50": xup(c - s50, 0), "MA200": xup(c - s200, 0),
        "BB": xup(c - bbl, 0), "INSIDE": inside & (ret5 < 0), "ENGULF": eng_b}
BEAR = {"MACD": xdn(macd, 0), "MOM": xdn(mom, 0), "CCI": xdn(cci, 100), "STOCH": (sk < sd) & (prev(sk) >= prev(sd)) & (sk > 80),
        "WPR": xdn(wpr, -50) & (wmax >= -20), "RSI50": xdn(rsi, 50), "MA21": xdn(c - s21, 0), "MA50": xdn(c - s50, 0), "MA200": xdn(c - s200, 0),
        "BB": xdn(c - bbh, 0), "INSIDE": inside & (ret5 > 0), "ENGULF": eng_s}
for d_ in (BULL, BEAR):
    for k_ in d_: d_[k_] = np.nan_to_num(d_[k_].astype(float), nan=0).astype(bool)
nb1 = sum(v.astype(np.int8) for v in BULL.values()); ns1 = sum(v.astype(np.int8) for v in BEAR.values())
def win3(x):
    y = x.astype(np.int16).copy()
    for k in (1, 2):
        sh = np.zeros_like(y); sh[k:] = x[:-k]; ok = np.zeros(n, bool); ok[k:] = tk[k:] == tk[:-k]; sh[~ok] = 0; y += sh
    return y
NB = win3(nb1); NS = win3(ns1)
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
E = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_n"]); evmap = pd.Series(E.ev_n.to_numpy(), index=(E.ticker + "|" + E.date).to_numpy()); del E
inwin = (D >= "2021-10-01") & (D <= "2026-07-20") & (c >= 8) & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of) & np.isfinite(s200)
log("events: bull total", int(nb1[inwin].sum()), "bear", int(ns1[inwin].sum()), "| bars", int(inwin.sum()))
rng = np.random.default_rng(99)
K = 26; Q = 0.05 / K / 2 * 100
def boot_mean(x, dd):
    days, ix = np.unique(dd, return_inverse=True); ys = np.bincount(ix, weights=x); ns_ = np.bincount(ix)
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns_[I].sum(1); return float(x.mean()), *np.percentile(bs, [Q, 100 - Q])
# control
ph_ = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ph_ = ph_[inwin[ph_]]
def frame(idx):
    F = pd.DataFrame({"d": D[idx], "close": c[idx], "atrp": atrp[idx], "clv": (c[idx] - l[idx]) / atr[idx],
                      "ret": [trail_ret(o, h, l, c, atrp, i, ends_of[i]) * 100 for i in idx],
                      "turn": [turn_label(c, l, atr, i, ends_of[i]) for i in idx]})
    F["band"] = np.where(F.close >= 21, np.where(F.close <= 89, "21-89", "89+"), "8-21"); F["yr"] = F.d.str[:4]; return F
C = frame(ph_); qs = np.quantile(C.atrp, [0.2, 0.4, 0.6, 0.8]); C["aq"] = np.searchsorted(qs, C.atrp); C = C[C.ret.notna()]
cm_all = {lab: C[M].groupby(["d", "band", "aq"]).ret.mean() for lab, M in (("MINE", C.d <= "2023-12-31"), ("VERIFY", C.d > "2023-12-31"))}
def contrast(F, lab):
    cref = cm_all[lab].reindex(pd.MultiIndex.from_frame(F[["d", "band", "aq"]])).to_numpy(); ok = np.isfinite(cref) & np.isfinite(F.ret.to_numpy())
    return F.ret.to_numpy()[ok] - cref[ok], F.d.to_numpy()[ok], F.ret.to_numpy()[ok], F.yr.to_numpy()[ok]
print("\n===== INDIVIDUAL EVENTS, $21-89 (Δ = event − matched control, long book-exit, pp; CI α 0.05/26) =====")
rows_out = []
for side, DICT in (("BULL", BULL), ("BEAR", BEAR)):
    for name, mask in DICT.items():
        idx = np.flatnonzero(mask & inwin); F = frame(idx); F["aq"] = np.searchsorted(qs, F.atrp); F = F[F.ret.notna()]
        for band in ("21-89", "8-21"):
            G = F[F.band == band]
            line = f"{side:4s} {name:7s} {band:6s}"
            for lab, M in (("MINE", G.d <= "2023-12-31"), ("VERIFY", G.d > "2023-12-31")):
                dx, dd, sr, yv = contrast(G[M], lab)
                if len(dx) < 100: line += f" | {lab} thin"; continue
                pt_, lo, hi = boot_mean(dx, dd); yrs = " ".join(f"{dx[yv == y].mean():+.2f}" for y in sorted(set(yv)))
                flag = "✓" if lab == "VERIFY" and (lo > 0 or hi < 0) else " "
                line += f" | {lab} N {len(dx):6d} raw {sr.mean():+.2f} Δ {pt_:+.2f} [{lo:+.2f},{hi:+.2f}]{flag} yrs {yrs}"
            print(line)
# ladder on NB (bull count in t-2..t), VERIFY, $21-89 and $8-21: matched return + P(turn) by candle quartile
print("\n===== LADDER: number of distinct bullish TC events in t-2..t (VERIFY) =====")
idxA = np.flatnonzero(inwin & (D > "2023-12-31")); FA = frame(idxA); FA["nb"] = np.minimum(NB[idxA], 3); FA["ns"] = np.minimum(NS[idxA], 3); FA["aq"] = np.searchsorted(qs, FA.atrp)
FA["ev"] = [evmap.get(f"{t}|{d}", np.nan) for t, d in zip(tk[idxA], FA.d)]
FA = FA[FA.ret.notna()]; FA["cq"] = pd.qcut(FA.clv, 4, labels=False, duplicates="drop")
for band in ("21-89", "8-21"):
    G = FA[FA.band == band]
    print(f"-- {band}: N {len(G)}")
    for lab, col in (("bull NB", "nb"), ("bear NS", "ns")):
        parts = []
        for k_ in range(4):
            S = G[G[col] == k_]; dx, dd, sr, yv = contrast(S, "VERIFY")
            if len(dx) < 100: parts.append(f"{k_}: thin"); continue
            pt_, lo, hi = boot_mean(dx, dd)
            # P(turn) candle-matched vs the k=0 group
            base = G[G[col] == 0].groupby("cq").turn.mean(); pt_turn = S.turn.mean(); exp_turn = base.reindex(S.cq).mean()
            parts.append(f"{k_}{'+' if k_==3 else ''}: N {len(S)} Δret {pt_:+.2f} [{lo:+.2f},{hi:+.2f}] P(turn) {pt_turn:.3f} vs candle-exp {exp_turn:.3f} yrs {' '.join(f'{dx[yv==y].mean():+.2f}' for y in sorted(set(yv)))}")
        print(f"   {lab}: " + " | ".join(parts))
    # bear count at EVIDENCE bottoms (contrarian reading)
    for evb, m in (("⚖️≤2", G.ev <= 2), ("⚖️≥4", G.ev >= 4)):
        S0 = G[m & (G.ns == 0)]; S2 = G[m & (G.ns >= 2)]
        if len(S0) > 100 and len(S2) > 100:
            d0, dd0, _, _ = contrast(S0, "VERIFY"); d2, dd2, _, _ = contrast(S2, "VERIFY")
            print(f"   {evb}: bear-count 0 Δ {d0.mean():+.2f} (N {len(d0)}) · bear-count ≥2 Δ {d2.mean():+.2f} (N {len(d2)}) | P(turn) {S0.turn.mean():.3f} vs {S2.turn.mean():.3f}")
# confirmation: EVIDENCE>=4 bar (A) vs first bar within 6 with >=3 bull events (B)
print("\n===== CONFIRMATION: ⚖️≥4 bar entry (A) vs first TC-cluster (≥3 bull events) within 6 bars (B), VERIFY =====")
evn_all = np.array([evmap.get(f"{t}|{d}", np.nan) for t, d in zip(tk, D)], float)
isA = inwin & (evn_all >= 4) & (D > "2023-12-31")
for band_lo, band_hi, bname in ((21, 89, "21-89"), (8, 21, "8-21")):
    rA = []; rB = []; dA = []; hasB = []; rA_all = []; dA_all = []
    for t in np.flatnonzero(isA):
        if not (band_lo <= c[t] < band_hi + (1 if band_hi == 89 else 0)): continue
        ra = trail_ret(o, h, l, c, atrp, t, ends_of[t]); found = -1
        for q in range(t + 1, min(t + 7, ends_of[t] - 2)):
            if nb1[q] >= 3: found = q; break
        if np.isfinite(ra):
            rA_all.append(ra * 100); dA_all.append(D[t]); hasB.append(found >= 0)
        if found >= 0:
            rb = trail_ret(o, h, l, c, atrp, found, ends_of[found])
            if np.isfinite(ra) and np.isfinite(rb): rA.append(ra * 100); rB.append(rb * 100); dA.append(D[t])
    rA = np.array(rA); rB = np.array(rB); dA = np.array(dA); rA_all = np.array(rA_all); hasB = np.array(hasB); dA_all = np.array(dA_all)
    if len(rA) >= 100:
        pt_, lo, hi = boot_mean(rB - rA, dA)
        print(f"-- {bname}: ⚖️≥4 bars {len(rA_all)} · with a TC cluster ≤6 bars {hasB.mean()*100:.1f}% | paired B−A {pt_:+.2f} [{lo:+.2f},{hi:+.2f}] (A {rA.mean():+.2f} B {rB.mean():+.2f}, n {len(rA)}) | A-bars WITH later cluster {rA_all[hasB].mean():+.2f} vs WITHOUT {rA_all[~hasB].mean():+.2f} (descriptive, non-PIT)")
# model
print("\n===== MODEL: LightGBM OOS, label = turn (+2ATR before −1ATR, 20 bars), train MINE → test VERIFY, $8+ =====")
try:
    import lightgbm as lgb
    from sklearn.metrics import roc_auc_score
    idx = np.flatnonzero(inwin); keep = idx[np.isfinite(evn_all[idx])]
    sub = keep[rng.random(len(keep)) < 0.35]      # 35 % subsample for speed
    X = np.column_stack([evn_all[sub], NB[sub], NS[sub]] + [BULL[k][sub] for k in BULL] + [BEAR[k][sub] for k in BEAR]).astype(float)
    clv = (c[sub] - l[sub]) / atr[sub]
    y = np.array([turn_label(c, l, atr, i, ends_of[i]) for i in sub]); tr = D[sub] <= "2023-12-31"; te = ~tr
    def fit(cols):
        m = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=15, min_child_samples=500, subsample=0.8, colsample_bytree=0.8, verbose=-1)
        m.fit(cols[tr], y[tr]); return roc_auc_score(y[te], m.predict_proba(cols[te])[:, 1])
    base_cols = np.column_stack([X[:, 0], clv]); full_cols = np.column_stack([X, clv])
    a0 = fit(base_cols); a1 = fit(full_cols)
    print(f"n train {tr.sum()} test {te.sum()} | AUC ev_n+candle {a0:.4f} | + 24 TC events + NB/NS {a1:.4f} | Δ {a1-a0:+.4f} (gate +0.02)")
except Exception as ex:
    print("model skipped:", ex)
log("done")
