"""AMD case anatomy 1W / 2W / 1M (descriptive). Monthly: range %, range vs median of prior 12 months (rr), volume vs mean of prior
12 months (vr), close position; big move = max high over the next 3 months / this month's close − 1 ≥ 40 %."""
import sys, pandas as pd, numpy as np, duckdb
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); import studio.paths as P
B = pd.read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet', filters=[('sym', '==', 'AMD')],
                    columns=['d', 'open', 'high', 'low', 'close', 'volume'])
c = duckdb.connect(P.ANALYTICS_DB, read_only=True)
A = c.execute("select distinct cast(date as varchar) d,open,high,low,close,volume from bars where ticker='AMD' and date > '2026-10-28' order by d").fetchdf()
X = pd.concat([B, A]).drop_duplicates('d').sort_values('d'); X['d'] = pd.to_datetime(X.d); X = X.set_index('d')
agg = {'open': 'first', 'high': 'max', 'low': 'min', 'close': 'last', 'volume': 'sum'}
def feats(W, k):
    W = W.copy(); W['rng'] = (W.high / W.low - 1) * 100; W['body'] = (W.close / W.open - 1) * 100
    W['cp'] = (W.close - W.low) / (W.high - W.low)
    W['rr'] = W.rng / W.rng.shift(1).rolling(k).median(); W['vr'] = W.volume / W.volume.shift(1).rolling(k).mean()
    return W
M = feats(X.resample('MS').agg(agg).dropna(), 12)
fh = pd.concat([M.high.shift(-i) for i in (1, 2, 3)], axis=1).max(axis=1)
M['fwd3max'] = (fh / M.close - 1) * 100; M['fwd3'] = (M.close.shift(-3) / M.close - 1) * 100
M['big'] = M.fwd3max >= 40
M.to_csv('/Users/sachoki/Desktop/sachoki-desktop/research_out/mtf_month_squeeze/amd_monthly.csv')
pd.set_option('display.width', 220)
print("AMD big-move months (fwd 3-month max high ≥ +40 % from this month's close) and the 3 months before:")
big = M.index[M.big & (M.index >= '2012-01-01')]
starts = [d for i, d in enumerate(big) if i == 0 or (d - big[i - 1]).days > 100]
for s in starts:
    w = M.loc[s - pd.DateOffset(months=3): s, ['close', 'rng', 'rr', 'body', 'cp', 'vr', 'fwd3max', 'fwd3']].round(2)
    print("\n== start", s.date()); print(w.to_string())
print("\nBase rate since 2012: P(big) =", round(M.big[M.index >= '2012'].mean(), 3))
sm = (M.rr < 0.8) & (M.rr.shift(1) < 0.8)
print("2 small months in a row (rr<0.8 both):", int(sm[M.index >= '2012'].sum()), "→ P(big next) =", round(M.big[sm & (M.index >= '2012')].mean(), 3))
sv = sm & (M.vr > 1.0)
print("…and volume rising (vr>1):", int(sv[M.index >= '2012'].sum()), "→ P(big) =", round(M.big[sv & (M.index >= '2012')].mean(), 3))
print(M.loc['2025-10-01':, ['open','high','low','close','rng','rr','body','cp','vr']].round(2).to_string())
