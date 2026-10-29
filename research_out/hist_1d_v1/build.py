"""HIST_1D_V1 — research bar frame 2003-09 .. 2021-12-31 from the grouped-daily store (backend/hist_backfill_fetch.py;
Developer plan 2016-10.., Advanced plan 2003-09..; ticker types = current CS/ADRC lists + historical snapshots per half-year).
A symbol whose consecutive sessions are > 10 sessions apart starts a NEW series ("SYM~1", …) — over 20 years symbols get
reused by different companies, and a series must never run across such a gap. coverage.json reports, per year, the share
of liquid traded volume whose symbol is typed CS/ADRC and the largest untyped liquid symbols.

Output /Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet: ticker, d, open, high, low, close, volume,
atr_14, rsi_14, avg_vol_20d — the SAME formulas as studio/enricher.py (Wilder ATR/RSI via ewm alpha 1/14, adjust=False;
avg_vol_20d rolling 20, min_periods 1). Universe: common stocks + ADRs (Massive reference types CS / ADRC, active AND
delisted), so the frame is survivorship-free. Split-adjusted as of the download day. Research only — no production DB.
usage: backend/.venv/bin/python research_out/hist_1d_v1/build.py [--types]"""
import os, sys, glob, gzip, json, time
import numpy as np, pandas as pd, requests
from dotenv import load_dotenv

R = "/Users/sachoki/Desktop/sachoki-desktop"; load_dotenv(f"{R}/backend/.env"); KEY = os.environ["MASSIVE_API_KEY"]
SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"
OUTD = "/Volumes/QUANT_RESEARCH/source_data/hist_1d"; os.makedirs(OUTD, exist_ok=True)
TYPES = f"{OUTD}/ticker_types.json"
# EARN_E123_V1 stage 1 (2026-10-29): HIST_OUT / HIST_COV write an extended frame beside the old one (bars_hist.parquet is never overwritten)
OUT = os.environ.get("HIST_OUT", f"{OUTD}/bars_hist.parquet"); COV = os.environ.get("HIST_COV", f"{OUTD}/coverage.json")


def fetch_types():
    """{ticker: type} for CS and ADRC, active and delisted (a reused symbol keeps any qualifying type)."""
    out = {}
    for typ in ("CS", "ADRC"):
        for active in ("true", "false"):
            url = f"https://api.massive.com/v3/reference/tickers?market=stocks&type={typ}&active={active}&limit=1000&apiKey={KEY}"
            while url:
                js = requests.get(url, timeout=60).json()
                for r in js.get("results", []):
                    out[r["ticker"]] = typ
                url = js.get("next_url"); url = f"{url}&apiKey={KEY}" if url else None
            print(typ, active, len(out), flush=True)
    json.dump(out, open(TYPES, "w")); return out


def main():
    t0 = time.time()
    types = fetch_types() if ("--types" in sys.argv or not os.path.exists(TYPES)) else json.load(open(TYPES))
    # old delisted names carry type=None in the reference API (RIMM, BRCM, NXTL …) → classified by name
    # (scratch classify step, saved as untyped_classified.json): 'stock' / 'stock_by_name' join the universe as 'CS*'
    CL = f"{OUTD}/untyped_classified.json"
    if os.path.exists(CL):
        for t, c in json.load(open(CL))["class"].items():
            if c in ("stock", "stock_by_name"): types.setdefault(t, "CS*")
    rows, cov = [], {}
    for p in sorted(glob.glob(f"{SRC}/*.json.gz")):
        d = os.path.basename(p)[:10]
        df = pd.DataFrame(json.load(gzip.open(p)))[["T", "o", "h", "l", "c", "v"]]
        dv = df.c * df.v; liq = (df.c >= 8) & (dv >= 3e6); typed = df["T"].isin(types)
        y = cov.setdefault(d[:4], {"liq_dv": 0.0, "typed_dv": 0.0, "untyped": {}})
        y["liq_dv"] += float(dv[liq].sum()); y["typed_dv"] += float(dv[liq & typed].sum())
        for t, v in zip(df["T"][liq & ~typed], dv[liq & ~typed]):
            y["untyped"][t] = y["untyped"].get(t, 0.0) + float(v)
        df = df[typed]; df.insert(1, "d", d); rows.append(df)
    json.dump({yy: {"typed_share_of_liquid_dollar_volume": round(v["typed_dv"] / v["liq_dv"], 3),
                    "top_untyped": [k for k, _ in sorted(v["untyped"].items(), key=lambda kv: -kv[1])[:15]]}
               for yy, v in cov.items()}, open(COV, "w"), indent=1)
    B = pd.concat(rows, ignore_index=True).rename(columns={"T": "ticker", "o": "open", "h": "high", "l": "low", "c": "close", "v": "volume"})
    B = B.dropna(subset=["open", "high", "low", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    sess = {d: k for k, d in enumerate(sorted(B.d.unique()))}; si = B.d.map(sess).to_numpy()
    new_seg = np.r_[True, (B.ticker.to_numpy()[1:] != B.ticker.to_numpy()[:-1]) | (np.diff(si) > 10)]
    seg = pd.Series(new_seg.astype(int)).groupby(B.ticker).cumsum().to_numpy() - 1
    B["sym"] = B.ticker; B["ticker"] = np.where(seg > 0, B.ticker + "~" + seg.astype(str), B.ticker)
    B = B.sort_values(["ticker", "d"]).reset_index(drop=True)
    print("rows", len(B), "tickers", B.ticker.nunique(), "sessions", B.d.nunique(), f"{time.time()-t0:.0f}s", flush=True)
    g = B.groupby("ticker", sort=False)
    pc = g.close.shift(1)
    tr = pd.concat([(B.high - B.low).abs(), (B.high - pc).abs(), (B.low - pc).abs()], axis=1).max(axis=1)
    B["atr_14"] = tr.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False).mean())
    delta = g.close.diff(); up = delta.clip(lower=0); dn = (-delta).clip(lower=0)
    ru = up.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean())
    rd = dn.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean())
    B["rsi_14"] = (100 - 100 / (1 + ru / rd.replace(0, 1e-10))).round(1)
    B["avg_vol_20d"] = g.volume.transform(lambda s: s.rolling(20, min_periods=1).mean())
    B["type"] = B.sym.map(types)
    B.to_parquet(OUT, index=False)
    print("written", OUT, f"{time.time()-t0:.0f}s")


if __name__ == "__main__":
    main()
