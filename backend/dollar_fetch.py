"""Dollar proxies while the Massive Advanced plan is active (2026-10-27, user: "dxy indexi ar gvaqvs chamowerili?").
The DXY index itself is not on our Massive plan (I:DXY returns no data; FX pairs are limited to 2 years on Currencies
Basic), so the dollar is captured through its ETFs: UUP (Invesco DB US Dollar Bullish, tracks the USDX futures index) and
UDN (the bearish twin), 2007-02 (inception) .. today, at 1d / 1h / 15m / 1m, split-adjusted, all sessions.
Output: /Volumes/QUANT_RESEARCH/source_data/massive/dollar/{tf}/{SYM}.parquet  (t = UTC ms, o h l c v vw n)."""
import os, sys, datetime
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import hist_1m_fetch as f1

OUT = "/Volumes/QUANT_RESEARCH/source_data/massive/dollar"; TODAY = datetime.date.today().isoformat()
TF = {"1d": (1, "day"), "1h": (1, "hour"), "15m": (15, "minute"), "1m": (1, "minute")}
for tf, (m, unit) in TF.items():
    os.makedirs(f"{OUT}/{tf}", exist_ok=True)
    for sym in ("UUP", "UDN"):
        path = f"{OUT}/{tf}/{sym}.parquet"
        if os.path.exists(path): continue
        rows = []
        for y in range(2007, int(TODAY[:4]) + 1):
            url = f"https://api.massive.com/v2/aggs/ticker/{sym}/range/{m}/{unit}/{y}-01-01/{min(f'{y}-12-31', TODAY)}?adjusted=true&sort=asc&limit=50000&apiKey={f1.KEY}"
            while url:
                js = f1._get(url); rows += js.get("results") or []
                nxt = js.get("next_url"); url = f"{nxt}&apiKey={f1.KEY}" if nxt else None
        df = pd.DataFrame(rows, columns=f1.COLS).drop_duplicates("t").sort_values("t")
        df.to_parquet(path, index=False, compression="zstd")
        print(tf, sym, len(df), pd.to_datetime(df.t.min(), unit="ms").date() if len(df) else None, "→", pd.to_datetime(df.t.max(), unit="ms").date() if len(df) else None, flush=True)
