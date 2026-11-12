"""Intraday bar cache built once from the Massive 1m store (2026-11-12, user "ki, gaakete").

Why: every intraday study on 2022-26 rebuilt 1H / 4H from 1m (~35 min each). This writes the regular-session bars once, with Wilder
RSI14, so later studies read them in seconds.

Source  /Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B/<sym>/<year>.parquet   (prod tickers + ETFs, 2022 → today; UTC ms)
Output  /Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/{15m,1h,4h}/<sym>.parquet
        columns: day (YYYY-MM-DD, America/New_York), b (bin index in the day), open, high, low, close, volume, rsi14
Bins (regular session 09:30-16:00 ET, matching the hist intraday stores):
  15m  26 bins from 09:30 · 1h  7 bins from 09:30 (last 15:30-16:00) · 4h  2 bins: 09:30-13:30 and 13:30-16:00
RSI14 = Wilder (ewm alpha 1/14, adjust False) on bin closes from the symbol's first 2022 bar → the first ~2 weeks (1h) / ~7 days
(4h needs ~1 month) are warm-up. Validated against the hist 1H / 4H stores via the A store (research_out/rsi_coil_mtf_hold_v1,
rsi_coil_4h_v1 features.out: close match 1.0, RSI corr 1.0, mean |diff| 0.025).
Incremental: a symbol is rebuilt only when one of its 1m year files is newer than its cached file. No fork, no subprocess.
usage:  nice -n 15 backend/.venv/bin/python backend/intraday_bars_cache.py [--only AMD,AAPL] [--force]"""
import argparse, os, sys, time
import numpy as np
import pandas as pd

SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B"
DST = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m"
TFS = {"15m": 15, "1h": 60, "4h": None}


def rsi14(c):
    d = np.diff(c, prepend=np.nan); up = pd.Series(np.where(d > 0, d, 0.0)); dn = pd.Series(np.where(d < 0, -d, 0.0))
    return (100 - 100 / (1 + up.ewm(alpha=1 / 14, adjust=False).mean() / dn.ewm(alpha=1 / 14, adjust=False).mean())).to_numpy()


def build(sym: str) -> dict:
    files = sorted(f for f in os.listdir(f"{SRC}/{sym}") if f.endswith(".parquet"))
    x = pd.concat([pd.read_parquet(f"{SRC}/{sym}/{f}", columns=["t", "o", "h", "l", "c", "v"]) for f in files]).sort_values("t").drop_duplicates("t")
    ts = pd.to_datetime(x.t, unit="ms", utc=True).dt.tz_convert("America/New_York"); mins = (ts.dt.hour * 60 + ts.dt.minute).to_numpy()
    k = (mins >= 570) & (mins < 960)
    base = pd.DataFrame({"day": ts.dt.strftime("%Y-%m-%d").to_numpy()[k], "m": mins[k] - 570,
                         "o": x.o.to_numpy()[k], "h": x.h.to_numpy()[k], "l": x.l.to_numpy()[k], "c": x.c.to_numpy()[k], "v": x.v.to_numpy()[k]})
    out = {}
    for tf, w in TFS.items():
        b = base.assign(b=(base.m // w) if w else (base.m >= 240).astype(int))
        g = b.groupby(["day", "b"], sort=True).agg(open=("o", "first"), high=("h", "max"), low=("l", "min"), close=("c", "last"), volume=("v", "sum")).reset_index()
        g["rsi14"] = np.round(rsi14(g.close.to_numpy(float)), 2)
        out[tf] = g
    return out


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--only", default=""); ap.add_argument("--force", action="store_true"); a = ap.parse_args()
    syms = [s.strip().upper() for s in a.only.split(",") if s.strip()] or sorted(os.listdir(SRC))
    for tf in TFS:
        os.makedirs(f"{DST}/{tf}", exist_ok=True)
    t0 = time.time(); done = skipped = failed = 0
    for i, s in enumerate(syms):
        src_m = max((os.path.getmtime(f"{SRC}/{s}/{f}") for f in os.listdir(f"{SRC}/{s}") if f.endswith(".parquet")), default=0) if os.path.isdir(f"{SRC}/{s}") else 0
        if not src_m:
            continue
        dst = f"{DST}/1h/{s}.parquet"
        if not a.force and os.path.exists(dst) and os.path.getmtime(dst) >= src_m and all(os.path.exists(f"{DST}/{tf}/{s}.parquet") for tf in TFS):
            skipped += 1; continue
        try:
            for tf, g in build(s).items():
                tmp = f"{DST}/{tf}/{s}.parquet.tmp"; g.to_parquet(tmp, index=False); os.replace(tmp, f"{DST}/{tf}/{s}.parquet")
            done += 1
        except Exception as e:
            failed += 1; print(f"FAIL {s}: {e}", flush=True)
        if i % 250 == 0:
            print(f"[{time.time() - t0:5.0f}s] {i}/{len(syms)} built {done} skipped {skipped} failed {failed}", flush=True)
    print(f"[{time.time() - t0:5.0f}s] DONE built {done} skipped {skipped} failed {failed} of {len(syms)}", flush=True)


if __name__ == "__main__":
    sys.exit(main())
