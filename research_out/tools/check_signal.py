"""Simple signal check — RAW forward returns, nothing hidden (user 2026-11-08: "minda ubralod pythonit shevamowmo xolme chemi signalebi").

You give a condition on the app's 1D bars table (SQL WHERE, any column: t_sig, z_sig, l_sig, rsi_14, close, vol_bucket,
context_tokens, sig_* …). For every bar that matches it shows what happened next:
  entry = next day's OPEN, exit = CLOSE after h bars (h = 5 / 10 / 20 by default) — plain % return, no stop, no adjustment
  % up · mean · median · how many tickers
  vs ALL bars on the same days (does the signal beat simply buying anything that day?)
  vs RANDOM: the same number of bars drawn at random from the same days, 200 times → how often random does as well (p)
  by year (does it hold every year or only in one?)
Data: data/studio_analytics.duckdb (read-only), 2018 → today.

usage examples (from the project folder):
  backend/.venv/bin/python research_out/tools/check_signal.py "t_sig = 'T1' AND rsi_14 < 40"
  backend/.venv/bin/python research_out/tools/check_signal.py "context_tokens LIKE '%LDP%' AND context_tokens LIKE '%BCT%'" --liquid
  backend/.venv/bin/python research_out/tools/check_signal.py "vol_bucket = 'VB' AND close > open" --h 3,10 --from 2023-01-01
options: --h 5,10,20  --from 2018-01-01  --to 2099-12-31  --liquid (close ≥ $5 and ≥ $3M traded a day)  --show 15 (example rows)"""
import argparse, sys
import duckdb, numpy as np, pandas as pd

DB = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
p = argparse.ArgumentParser(); p.add_argument("where"); p.add_argument("--h", default="5,10,20"); p.add_argument("--from", dest="lo", default="2018-01-01")
p.add_argument("--to", dest="hi", default="2099-12-31"); p.add_argument("--liquid", action="store_true"); p.add_argument("--show", type=int, default=15)
a = p.parse_args(); H = [int(x) for x in a.h.split(",")]

con = duckdb.connect(DB, read_only=True)
leads = ", ".join(f"lead(close, {h}) over w AS c{h}" for h in H)
sql = f"""
with b as (select * from (select *, row_number() over (partition by ticker, date order by universe) rn from bars) where rn = 1),
x as (select ticker, date, open, close, avg_vol_20d, ({a.where}) AS sig, lead(open, 1) over w AS o1, {leads}
      from b window w as (partition by ticker order by date))
select * from x where date between DATE '{a.lo}' and DATE '{a.hi}' and o1 > 0"""
print("reading bars …", flush=True)
df = con.execute(sql).fetchdf()
df["sig"] = df.sig.fillna(False).astype(bool)
if a.liquid:
    df = df[(df.close >= 5) & (df.close * df.avg_vol_20d >= 3e6)]
for h in H:
    df[f"r{h}"] = (df[f"c{h}"] / df.o1 - 1) * 100
S = df[df.sig]
print(f"\nsignal: {a.where}{'  (liquid only)' if a.liquid else ''}\nbars {len(S):,} · tickers {S.ticker.nunique():,} · {S.date.min()} → {S.date.max()}  (all bars in the period: {len(df):,})")
if len(S) < 20:
    sys.exit("fewer than 20 signal bars — nothing to measure")
rng = np.random.default_rng(1); by_day = {d: g.index.to_numpy() for d, g in df.groupby("date")}
for h in H:
    r = S[f"r{h}"].dropna(); base = df.groupby("date")[f"r{h}"].mean()
    vs = (S[f"r{h}"] - S.date.map(base)).dropna()
    # random: the same count per day from that day's bars
    cnt = S.groupby("date").size(); rnd = []
    for _ in range(200):
        pick = np.concatenate([rng.choice(by_day[d], size=min(k, len(by_day[d])), replace=False) for d, k in cnt.items()])
        rnd.append(df.loc[pick, f"r{h}"].mean())
    rnd = np.array(rnd); pv = float((rnd >= r.mean()).mean())
    print(f"\n── {h} bars after (buy next open, sell close of bar {h}) ──")
    print(f"  up {100 * (r > 0).mean():5.1f} %   mean {r.mean():+6.2f} %   median {r.median():+6.2f} %   n {len(r):,}")
    upd = df.assign(u=df[f"r{h}"] > 0).groupby("date").u.mean()
    print(f"  all bars on the signal's days: up {100 * S.date.map(upd).mean():5.1f} %, mean {S.date.map(base).mean():+6.2f} %  →  signal minus same-day average: {vs.mean():+6.2f} % (median {vs.median():+.2f})")
    print(f"  random same-size picks from the same days: mean {rnd.mean():+6.2f} % (95 % of them between {np.percentile(rnd, 2.5):+.2f} and {np.percentile(rnd, 97.5):+.2f}) → random did as well {pv * 100:.1f} % of the time")
    y = S.assign(y=S.date.astype(str).str[:4]).groupby("y")[f"r{h}"].agg(n="count", up=lambda s: 100 * (s > 0).mean(), mean="mean", median="median").round(2)
    print("  by year:\n" + "\n".join("    " + line for line in y.to_string().splitlines()))
if a.show:
    h = H[len(H) // 2]
    print(f"\nlast {a.show} signal bars ({h}-bar result):")
    print(S.sort_values("date").tail(a.show)[["ticker", "date", "close", "o1", f"c{h}", f"r{h}"]].round(2).to_string(index=False))
