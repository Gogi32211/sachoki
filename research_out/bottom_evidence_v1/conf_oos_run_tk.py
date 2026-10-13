import sys, os, json, hashlib, time, itertools
import numpy as np, pandas as pd, duckdb
from numba import njit
B = "/Users/sachoki/Desktop/sachoki-desktop/backend"; sys.path.insert(0, B); os.chdir(B)
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U
from research_tzq_centre import book_returns_vec
from bottom_cluster_forward import ATR_CUTS
import conf_score
HERE = os.path.dirname(os.path.abspath(__file__))
assert hashlib.sha256(open(f"{HERE}/spec.json", "rb").read()).hexdigest()[:16] == "f2c58c767c4e08aa"
t0 = time.time(); S_ = 0.0015
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
cols = [r[1] for r in a.execute("PRAGMA table_info(bars)").fetchall()]
SIGC = [c for c in cols if c.startswith('sig_')]
EXTRA = [c for c in ('bo_up','bx_up','be_up','vbo_up','fbo_bull','fbo_bear','load','bf_buy','bf_sell',
 'rocket','hilo_buy','best_long','tz_bull','w2_sc','w2_ar','w2_st','w2_spring','w2_sos','w2_jac','w2_lps',
 'w2_evr','w2_accum','w2_break','wt_sos','wt_spring','wt_lps','wt_evr','ad_fresh','ad_cluster',
 'prebreak_prime','prebreak_ready','prebreak_watch','pb_lvbo','pb_wvf_confirm','pb_pp_rtv','pb_fly_cd_c',
 'pb_follow_confirm','wyc_spring','wyc_sos','wyc_in_tr','wyc_sow') if c in cols]
BIN = list(dict.fromkeys(SIGC + EXTRA))
BINSEL = ", ".join(f'coalesce(CAST("{c}" AS TINYINT),0) AS "{c}"' for c in BIN)
D = a.execute(f"""SELECT ticker, CAST(date AS DATE) d, open, high, low, close, volume, rsi_14, cci_20,
  coalesce(t_sig,'') tt, coalesce(z_sig,'') zz, coalesce(l_sig,'') ll,
  coalesce(bar_gap_class,'') gap, coalesce(vol_bucket,'') vb, coalesce(wyc_phase,'') wp,
  coalesce(setup_tokens,'') sut, coalesce(context_tokens,'') cxt, {BINSEL}
  FROM bars WHERE close>=5 AND universe<>'index'
  QUALIFY row_number() OVER (PARTITION BY ticker,date ORDER BY {U})=1 ORDER BY ticker,date""").fetchdf()
a.close()
assert not D.duplicated(["ticker", "d"]).any(), "data contract"
n = len(D); print(f"frame {n:,} ({time.time()-t0:.0f}s)", flush=True)
o, h, lo_, c, v = (D[x].to_numpy(float) for x in ("open", "high", "low", "close", "volume"))
tk = D.ticker.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]

@njit(cache=True)
def pathsim(o, h, lo_, c, starts, ends, S_):
    ps = np.full(len(o), np.nan)
    for k in range(len(starts)):
        i, j = starts[k], ends[k] - 1
        for b in range(i, j):
            e = o[b+1] * (1 + S_)
            if e <= 0: continue
            pk = e; hd = e * 0.85; end = min(b + 61, j + 1); r = np.nan; done = False
            for q in range(b+1, end):
                if q > b+1 and o[q] <= hd: r = o[q]/e - 1 - S_; done = True; break
                if lo_[q] <= hd: r = -0.15 - S_; done = True; break
                pk = max(pk, h[q]); ts = pk * 0.75
                if q > b+1 and o[q] <= ts: r = o[q]/e - 1 - S_; done = True; break
                if lo_[q] <= ts: r = ts/e - 1 - S_; done = True; break
            ps[b] = r if done else c[end-1]/e - 1 - S_
    return ps
ps = pathsim(o, h, lo_, c, starts, ends, S_)
f20 = pd.Series(c).groupby(tk).shift(-20).to_numpy()
r20 = f20 / c - 1
pc = pd.Series(c).groupby(tk).shift(1)
tr = np.maximum(h - lo_, np.maximum(np.abs(h - pc), np.abs(lo_ - pc)))
atr = pd.Series(tr).groupby(tk).transform(lambda s: s.ewm(alpha=1/14, adjust=False, min_periods=14).mean()).to_numpy()
book = book_returns_vec(o, h, lo_, c, np.nan_to_num(atr), tk, np.arange(n))
print(f"path-sims done ({time.time()-t0:.0f}s)", flush=True)
ds = D.d.astype(str).to_numpy(); yr = np.array([x[:4] for x in ds])
dv = c * v
hav = (dv >= 3e6) & ~np.isnan(r20) & ~np.isnan(ps)
MINE = (ds >= "2021-01-01") & (ds <= "2023-09-30")
# ── features exactly as all_vs_all (thresholds scaled for the MINE half) ──
F = {}
for cn in BIN:
    x = D[cn].to_numpy() == 1
    if (x & MINE).sum() >= 500: F[cn[4:] if cn.startswith('sig_') else cn] = x
tta = D.tt.to_numpy(); zza = D.zz.to_numpy(); lla = D.ll.to_numpy()
for t_ in ('T1','T1G','T2','T2G','T3','T4','T5','T6','T9','T10','T11','T12'): F['T='+t_] = tta == t_
for z_ in ('Z1','Z1G','Z2','Z2G','Z3','Z4','Z5','Z6','Z7','Z9','Z10','Z11'): F['Z='+z_] = zza == z_
for l_ in ('L12','L46','L25','L3','L5','L34'): F['L='+l_] = lla == l_
F['L34red'] = (lla == 'L34') & (c < o)
for gp in ('G1','G2','G3'): F['gap='+gp] = D.gap.to_numpy() == gp
for vb_ in ('B','VB','W','N','L'): F['vol='+vb_] = D.vb.to_numpy() == vb_
rs = D.rsi_14.to_numpy(float); cc = D.cci_20.to_numpy(float)
F['RSI<30']=rs<30; F['RSI30-40']=(rs>=30)&(rs<40); F['RSI40-50']=(rs>=40)&(rs<50)
F['RSI50-60']=(rs>=50)&(rs<60); F['RSI60+']=rs>=60
F['CCI<-100']=cc<-100; F['CCI-100..0']=(cc>=-100)&(cc<0); F['CCI0..100']=(cc>=0)&(cc<100); F['CCI>100']=cc>=100
g = pd.Series(c).groupby(tk)
e20 = g.transform(lambda s: s.ewm(span=20, adjust=False).mean()).to_numpy()
e50 = g.transform(lambda s: s.ewm(span=50, adjust=False).mean()).to_numpy()
e200 = g.transform(lambda s: s.ewm(span=200, adjust=False).mean()).to_numpy()
F['c>e200']=c>e200; F['c<e200']=c<=e200; F['stack e20>e50>e200']=(e20>e50)&(e50>e200)
F['dip c<e20 up']=(c<e20)&(e50>e200); F['c>e200 near-hi']=F['c>e200']
F['px5-21']=(c>=5)&(c<21); F['px21-89']=(c>=21)&(c<89); F['px89+']=c>=89
for w_ in ('MARKUP','MKDN','ACC_TR','DIST_TR'): F['wyc='+w_] = D.wp.to_numpy() == w_
M = hav & MINE
F = {k: x for k, x in F.items() if (x & M).sum() >= 250}
# ── selection on MINE only ──
mi = np.flatnonzero(M)
r20m, psm, yrm = r20[mi], ps[mi], yr[mi]
Fm = {k: x[mi] for k, x in F.items()}
YRS = ['2021', '2022', '2023']
ym = {y: yrm == y for y in YRS}
by = {y: 100 * (r20m[ym[y]] > 0).mean() for y in YRS}
trm = np.isin(yrm, ('2021', '2022')); tem = yrm == '2023'
def stats(m):
    nn = int(m.sum())
    if nn < 150: return None
    u = 100 * (r20m[m] > 0).mean(); pm = 100 * psm[m].mean()
    k = t = 0
    for y in YRS:
        my = m & ym[y]
        if my.sum() < 15: continue
        t += 1
        if 100 * (r20m[my] > 0).mean() > by[y]: k += 1
    a_ = m & trm; b_ = m & tem
    ptr = 100 * psm[a_].mean() if a_.sum() >= 30 else np.nan
    pte = 100 * psm[b_].mean() if b_.sum() >= 30 else np.nan
    return nn, u, pm, k, t, ptr, pte
solo = {}
for k in Fm:
    st = stats(Fm[k])
    if st: solo[k] = st[1]
keys = [k for k in Fm if k in solo]
print(f"features {len(keys)} → pairs {len(keys)*(len(keys)-1)//2:,} ({time.time()-t0:.0f}s)", flush=True)
qual = []
for a1, b1 in itertools.combinations(keys, 2):
    m = Fm[a1] & Fm[b1]
    st = stats(m)
    if st is None: continue
    nn, u, pm, kk, tt, ptr, pte = st
    base = max(solo[a1], solo[b1]); lo_b = min(solo[a1], solo[b1])
    bull = (u - base >= 3) and pm > 0.8 and (np.isnan(ptr) or ptr > -0.3) and pte > 0 and kk >= 2
    bear = (u - lo_b <= -3) and pm < -0.5 and (tt - kk) >= 2
    if bull or bear:
        qual.append(("BULL" if bull else "BEAR", a1, b1, nn, round(u, 1), round(pm, 2)))
Q = pd.DataFrame(qual, columns=["dir", "a", "b", "n", "up", "ps"])
Q.to_csv(f"{HERE}/cells_mine.csv", index=False)
print(f"qualified MINE cells {len(Q)} (bull {(Q.dir=='BULL').sum()} bear {(Q.dir=='BEAR').sum()}) ({time.time()-t0:.0f}s)", flush=True)
# ── score: conf_score._aggregate's score math (lines 203-223) verbatim, without its per-bar
#    tooltip detail (that step stacks cells × bars = ~35 GB on the whole universe) ──
def agg(Qx, Fx):
    side = {"BULL": {}, "BEAR": {}}
    for _, r in Qx.iterrows():
        if r.a not in Fx or r.b not in Fx: continue
        m = Fx[r.a] & Fx[r.b]
        if not m.any(): continue
        cand = np.where(m, float(r.ps), 0.0)
        for feat in (r.a, r.b):
            prev = side[r.dir].get(feat)
            side[r.dir][feat] = cand if prev is None else np.where(np.abs(cand) > np.abs(prev), cand, prev)
    s = np.zeros(n)
    for arr in side["BULL"].values(): s += np.maximum(arr, 0)
    for arr in side["BEAR"].values(): s += np.minimum(arr, 0)
    return s
def score_from(Qx, Fx):
    Qx = Qx.copy(); Qx["a"] = Qx.a.map(conf_score._norm_feat); Qx["b"] = Qx.b.map(conf_score._norm_feat)
    Qx["_k"] = Qx.apply(lambda r: (r["dir"],) + tuple(sorted((r["a"], r["b"]))), axis=1)
    Qx = Qx.drop_duplicates("_k")
    Fx = {conf_score._norm_feat(k): x for k, x in Fx.items()}
    return agg(Qx.reset_index(drop=True), Fx)
conf_mine = score_from(Q, F)
# served score, in-sample descriptive
Qs = conf_score.cells()
feats = set(Qs.a) | set(Qs.b)
D2 = D[["ticker", "open", "close", "rsi_14", "cci_20", "tt", "zz", "ll", "gap", "vb", "wp", "sut", "cxt"] + BIN].copy()
D2["e20"], D2["e50"], D2["e200"] = e20, e50, e200
Fs = conf_score.build_features(D2, feats)
conf_srv = agg(Qs, Fs)
print(f"scores done ({time.time()-t0:.0f}s)", flush=True)
ab = np.digitize(np.nan_to_num(atr) / c, ATR_CUTS)
out = pd.DataFrame({"ticker": tk, "d": ds, "yr": yr, "c": c, "ab": ab, "book": book, "hav": hav, "mine": MINE,
                    "conf_mine": conf_mine, "conf_srv": conf_srv})
out = out[(dv >= 3e6) & ~np.isnan(book)]
out["xbook"] = out.book - out.groupby(["d", "ab"]).book.transform("mean")
out.to_parquet(f"{HERE}/scored_tk.parquet")
print("saved", len(out), f"({time.time()-t0:.0f}s)")
