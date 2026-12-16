"""RESID_DELTA_V1 (descriptive, no outcome): daily volume delta from 1m bars (TradingView intrabar-polarity method)
+ residual delta = the part of delta NOT explained by the day's own candle (causal rolling OLS, past 250 days only).
Regular session 09:30-16:00 ET. Usage: build.py SYM [SYM ...] [--store B|A]"""
import sys, numpy as np, pandas as pd, pathlib
ROOT = pathlib.Path('/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m')
OUT = pathlib.Path(__file__).parent / 'data'

def polarity(o, c):
    s = np.sign(c - o)                       # +1 buy, -1 sell, 0 unchanged
    pc = np.r_[np.nan, c[:-1]]
    z = s == 0
    s[z] = np.sign(c[z] - pc[z])             # vs previous close
    s = pd.Series(s).replace(0, np.nan).ffill().fillna(0).to_numpy()   # inherit previous status
    return s

def daily(sym, stores=('A', 'B'), dirs=None):
    fr = []
    for p in (dirs or [ROOT / st / sym for st in stores]):
        p = pathlib.Path(p)
        if p.exists():
            fr += [x for x in (pd.read_parquet(f) for f in sorted(p.glob('*.parquet'))) if len(x)]
    m = pd.concat(fr, ignore_index=True).drop_duplicates('t').sort_values('t').reset_index(drop=True)
    ts = pd.to_datetime(m.t, unit='ms', utc=True).dt.tz_convert('America/New_York')
    mins = ts.dt.hour * 60 + ts.dt.minute
    m = m[(mins >= 570) & (mins < 960)].copy()
    m['d'] = ts.loc[m.index].dt.tz_localize(None).dt.normalize()
    m['s'] = polarity(m.o.to_numpy(), m.c.to_numpy())
    m['bv'] = np.where(m.s > 0, m.v, 0.0); m['sv'] = np.where(m.s < 0, m.v, 0.0)
    g = m.groupby('d')
    D = pd.DataFrame({'o': g.o.first(), 'h': g.h.max(), 'l': g.l.min(), 'c': g.c.last(), 'v': g.v.sum(),
                      'bv': g.bv.sum(), 'sv': g.sv.sum(), 'n1m': g.size()})
    D = D[D.n1m >= 200]                                     # drop half-days / thin days
    D['delta'] = D.bv - D.sv
    D['dpct'] = D.delta / D.v                               # 1m-polarity delta share, -1..+1
    rng = (D.h - D.l).replace(0, np.nan)
    D['clv'] = ((D.c - D.l) - (D.h - D.c)) / rng            # close location
    lw = np.minimum(D.o, D.c) - D.l; uw = D.h - np.maximum(D.o, D.c); body = (D.c - D.o)
    D['cand_dpct'] = ((lw + body.clip(lower=0)) - (uw + (-body).clip(lower=0))) / rng   # our delta_engine candle method
    pc = D.c.shift(1)
    tr = np.maximum(D.h, pc) - np.minimum(D.l, pc)
    D['atr'] = tr.rolling(14, min_periods=14).mean()
    D['r_atr'] = (D.c - pc) / D.atr.shift(1)                # day move in ATRs (knowable at close)
    D['body_atr'] = body / D.atr.shift(1)
    # residual: dpct - fit(dpct ~ 1 + r_atr + clv + body_atr) on the PAST 250 days only (t excluded)
    X = np.c_[np.ones(len(D)), D.r_atr.clip(-6, 6), D.clv, D.body_atr.clip(-6, 6)]
    y = D.dpct.to_numpy(); res = np.full(len(D), np.nan); q2 = np.full(len(D), np.nan); sd = np.full(len(D), np.nan)
    W = 250
    for i in range(W + 15, len(D)):
        Xi, yi = X[i - W:i], y[i - W:i]
        ok = np.isfinite(Xi).all(1) & np.isfinite(yi)
        if ok.sum() < 150 or not np.isfinite(X[i]).all(): continue
        b, *_ = np.linalg.lstsq(Xi[ok], yi[ok], rcond=None)
        e = yi[ok] - Xi[ok] @ b
        res[i] = y[i] - X[i] @ b; sd[i] = e.std(); q2[i] = 1 - e.var() / yi[ok].var()
    D['resid'] = res; D['resid_z'] = res / sd; D['fitq'] = q2
    D['sym'] = sym
    return D.reset_index()

def jobs_l500():
    """liquid-500 universe (up_combo_mine_v1 EVAL rows, raw sym per date). Pre-2022 from A series (sym = series' symbol),
    2022+ from B or C; an A series of the same sym that runs into 2021-11+ is prepended so the 250-day fit has history."""
    import os
    r = pd.read_parquet(OUT.parent.parent / 'up_combo_mine_v1/data/rows.parquet', columns=['sym', 'd'])
    S21 = set(r.sym[r.d < '2022-01-01']); S22 = set(r.sym[r.d >= '2022-01-01'])
    H = pd.read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet', columns=['ticker', 'sym', 'd'])
    sp = H.groupby('ticker').agg(sym=('sym', 'first'), d1=('d', 'max'))
    sp = sp[sp.index.isin(set(os.listdir(ROOT / 'A')))]
    Bd, Cd = set(os.listdir(ROOT / 'B')), set(os.listdir(ROOT / 'C'))
    J = {}
    for ser, x in sp[sp.sym.isin(S21 | S22)].iterrows():
        J.setdefault(x.sym, []).append((str(x.d1)[:10], ROOT / 'A' / ser))
    out = []
    for sym in sorted(S21 | S22):
        a = sorted(J.get(sym, []))
        if sym in S22:
            st = 'B' if sym in Bd else ('C' if sym in Cd else None)
            tail = [ROOT / st / sym] if st else []
            late = [d for e, d in a if e >= '2021-11-01']
            early = [d for e, d in a if e < '2021-11-01']
            for d in early: out.append((sym, [d]))
            if late or tail: out.append((sym, late[-1:] + tail))
        else:
            for e, d in a: out.append((sym, [d]))
    return out

def _one(job):
    sym, dirs = job
    try:
        D = daily(sym, dirs=dirs); D['src'] = '+'.join(pathlib.Path(d).parent.name + ':' + pathlib.Path(d).name for d in dirs)
        return D
    except Exception as e:
        print('ERR', sym, dirs, e, flush=True); return None

def build_l500(workers=6):
    import time
    from multiprocessing import Pool
    t0 = time.time(); J = jobs_l500(); print('jobs', len(J), flush=True); fr = []
    with Pool(workers) as P:
        for k, D in enumerate(P.imap_unordered(_one, J, chunksize=4)):
            if D is not None and len(D): fr.append(D)
            if k % 300 == 0: print(f'[{time.time()-t0:5.0f}s] {k}/{len(J)}', flush=True)
    A = pd.concat(fr, ignore_index=True)
    n0 = len(A); A = A.sort_values(['sym', 'd', 'v']).drop_duplicates(['sym', 'd'], keep='last')
    print('rows', n0, 'dup (sym,d) dropped', n0 - len(A), flush=True)
    A.to_parquet(OUT / 'l500_daily.parquet', index=False)
    print('done', len(A), A.sym.nunique(), A.d.min(), A.d.max(), f'{time.time()-t0:.0f}s', flush=True)

if __name__ == '__main__':
    if '--l500' in sys.argv:
        build_l500(); sys.exit()
    syms = [a for a in sys.argv[1:] if not a.startswith('--')]
    for s in syms:
        D = daily(s); D.to_parquet(OUT / f'{s}.parquet')
        print(s, len(D), D.d.min().date(), D.d.max().date(),
              'corr(1m,candle)=%.2f' % D[['dpct', 'cand_dpct']].corr().iloc[0, 1],
              'R2 median=%.2f' % np.nanmedian(D.fitq), flush=True)
