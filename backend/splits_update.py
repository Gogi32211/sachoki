"""Reverse-split store for 🅡 RITA RS↓ (2026-12-01, user "RS↓ chipi daamate"; RSPLIT_PUMP_V1: bars 3-180 after a ≥ 2:1 reverse
split h20 vs market −3.1 (2013-21) / −13.7 (2022-26), median −14). → data/splits_reverse.parquet (ticker, d, ratio).
Seeded from the full Massive history (/Volumes/QUANT_RESEARCH/source_data/massive/splits/splits_all.parquet, 2003-26) when present;
then every night adds Massive /v3/reference/splits with execution_date ≥ (last stored date − 30 days). Key from backend/.env.
Read-only for the app DBs. Atomic replace.
2026-12-13: also writes data/splits_record.parquet (ticker, d, k = split_from / split_to, EVERY split with |ln k| ≥ ln 1.2) for the
1D split self-heal (studio/split_rebase.reference_seams) — forward splits (MNST 2:1, SNEX 3:2, …) were invisible to it. Same API
pages, no extra calls. `since` is capped at today − 45 d: one future-dated record (2027-02-08) had pushed it to 2027-01-09, so
splits announced late for the coming weeks were never fetched."""
from __future__ import annotations

import datetime
import json
import os
import time
import urllib.request

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
OUT = os.path.join(ROOT, "data", "splits_reverse.parquet")
OUT_ALL = os.path.join(ROOT, "data", "splits_record.parquet")
SEED = "/Volumes/QUANT_RESEARCH/source_data/massive/splits/splits_all.parquet"


def _key() -> str:
    for line in open(os.path.join(HERE, ".env")):
        if line.startswith("MASSIVE_API_KEY="):
            return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise SystemExit("MASSIVE_API_KEY missing")


def _reverse(df: pd.DataFrame) -> pd.DataFrame:
    df = df[(df.split_to > 0) & (df.split_from / df.split_to >= 2)].copy()
    return pd.DataFrame({"ticker": df.ticker.astype(str).str.upper(), "d": df.execution_date.astype(str).str[:10],
                         "ratio": (df.split_from / df.split_to).astype(float)})


def _all(df: pd.DataFrame) -> pd.DataFrame:
    df = df[(df.split_to > 0) & (df.split_from > 0)].copy()
    k = (df.split_from / df.split_to).astype(float)
    df = df[(k >= 1.2) | (k <= 1 / 1.2)]; k = k[df.index]
    return pd.DataFrame({"ticker": df.ticker.astype(str).str.upper(), "d": df.execution_date.astype(str).str[:10], "k": k})


def _save(df: pd.DataFrame, path: str) -> None:
    tmp = path + ".tmp"; df.to_parquet(tmp, index=False); os.replace(tmp, path)


def main() -> None:
    cur = pd.read_parquet(OUT) if os.path.exists(OUT) else pd.DataFrame(columns=["ticker", "d", "ratio"])
    if cur.empty and os.path.exists(SEED):
        cur = _reverse(pd.read_parquet(SEED)); print("seeded", len(cur))
    cur_all = pd.read_parquet(OUT_ALL) if os.path.exists(OUT_ALL) else pd.DataFrame(columns=["ticker", "d", "k"])
    if cur_all.empty and os.path.exists(SEED):
        cur_all = _all(pd.read_parquet(SEED)); print("seeded all", len(cur_all))
    since = (pd.to_datetime(cur.d.max()) - pd.Timedelta(days=30)).date().isoformat() if len(cur) else "2003-01-01"
    since = min(since, (datetime.date.today() - datetime.timedelta(days=45)).isoformat())
    url = f"https://api.massive.com/v3/reference/splits?execution_date.gte={since}&limit=1000&order=asc&sort=execution_date"
    key = _key(); rows = []
    while url:
        js = json.load(urllib.request.urlopen(url + ("&" if "?" in url else "?") + "apiKey=" + key, timeout=60))
        rows += js.get("results") or []; url = js.get("next_url"); time.sleep(0.2)
    new = _reverse(pd.DataFrame(rows)) if rows else cur.iloc[:0]
    out = pd.concat([cur, new]).drop_duplicates(["ticker", "d"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    _save(out, OUT)
    new_all = _all(pd.DataFrame(rows)) if rows else cur_all.iloc[:0]
    out_all = pd.concat([cur_all, new_all]).drop_duplicates(["ticker", "d"], keep="last").sort_values(["ticker", "d"]).reset_index(drop=True)
    _save(out_all, OUT_ALL)
    print(f"all splits {len(out_all)} (+{len(out_all) - len(cur_all)})")
    print(f"reverse splits {len(out)} (+{len(out) - len(cur)}) · fetched since {since} · last {out.d.max()} · {datetime.datetime.now():%F %T}")


if __name__ == "__main__":
    main()
