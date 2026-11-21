"""Per-day 1m volume anatomy for one ticker: spikes (minute ≥ N× same-slot avg of prior 20 sessions) and dryness.
usage: ticker_days.py SYM START END"""
import sys, numpy as np, pandas as pd
sym, lo, hi = sys.argv[1], sys.argv[2], sys.argv[3]
B = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B"
yrs = range(int(lo[:4]) - (1 if lo[5:7] < "03" else 0), int(hi[:4]) + 1)
df = pd.concat([pd.read_parquet(f"{B}/{sym}/{y}.parquet") for y in yrs])
ts = pd.to_datetime(df.t, unit="ms", utc=True).dt.tz_convert("America/New_York")
df["d"] = ts.dt.date.astype(str); df["slot"] = (ts.dt.hour * 60 + ts.dt.minute) - 570
df = df[(df.slot >= 0) & (df.slot < 390)]
days = sorted(df.d.unique()); di = {d: i for i, d in enumerate(days)}
V = np.zeros((len(days), 390)); C = np.full((len(days), 390), np.nan); O = C.copy(); H = C.copy(); L = C.copy()
r, s = df.d.map(di).to_numpy(), df.slot.to_numpy()
V[r, s] = df.v; C[r, s] = df.c; O[r, s] = df.o; H[r, s] = df.h; L[r, s] = df.l
C = pd.DataFrame(C).ffill(axis=1).to_numpy()
rows = []
for i in range(20, len(days)):
    d = days[i]
    if not (lo <= d <= hi): continue
    avg = V[i - 20:i].mean(0); dayavg = V[i - 20:i].sum(1).mean()
    v = V[i]; x = np.where(avg > 0, v / np.where(avg > 0, avg, 1), np.nan)
    j = int(np.nanargmax(x)); top = np.sort(v)[::-1]
    cl = C[i][~np.isnan(C[i])]
    dry = x < 0.5
    run = mx = 0
    for b in dry: run = run + 1 if b else 0; mx = max(mx, run)
    rows.append(dict(d=d, close=round(cl[-1], 2), day_ret=None, rvol=round(v.sum() / dayavg, 2),
                     n20=int((x >= 20).sum()), n10=int((x >= 10).sum()), n5=int((x >= 5).sum()),
                     max_x=round(x[j], 1), at=f"{(570 + j) // 60:02d}:{(570 + j) % 60:02d}",
                     dir="▲" if C[i][j] > O[i][j] else "▼" if C[i][j] < O[i][j] else "·", px=round(C[i][j], 2),
                     top1_share=round(top[0] / v.sum() * 100, 1), top10_share=round(top[:10].sum() / v.sum() * 100, 1),
                     med_x=round(np.nanmedian(x), 2), dry_pct=round(dry.mean() * 100, 0), dry_run=mx))
R = pd.DataFrame(rows)
R["day_ret"] = (R.close.pct_change() * 100).round(1)
R.to_csv(f"research_out/m1_spike_map_v1/{sym}_{lo}_{hi}_days.csv", index=False)
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 300)
print(R.to_string(index=False))
