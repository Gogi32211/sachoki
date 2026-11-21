"""MDRY_RALLY_V1 1m feature (frozen at seal): dry% of an event = share of regular-session minutes (09:30-15:59 ET) in sessions
t-4..t whose volume is < 0.5 x that minute-slot's mean over sessions t-24..t-5 (slots whose baseline mean is 0 are skipped).
A missing minute counts as 0 volume. Coverage: >= 20 of the 25 sessions must have any 1m volume, else NaN.
Stores: A = /Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/A/<sym>/<year>.parquet (2003-21), B = .../B (2022+)."""
import os, numpy as np, pandas as pd

ROOT = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"


def load(sym, years):
    parts = []
    for y in years:
        st = "A" if y <= 2021 else "B"
        f = f"{ROOT}/{st}/{sym}/{y}.parquet"
        if os.path.exists(f):
            parts.append(pd.read_parquet(f, columns=["t", "v"]))
    if not parts:
        return None
    df = pd.concat(parts)
    ts = pd.to_datetime(df.t, unit="ms", utc=True).dt.tz_convert("America/New_York")
    slot = (ts.dt.hour * 60 + ts.dt.minute).to_numpy() - 570
    k = (slot >= 0) & (slot < 390)
    return pd.DataFrame({"d": ts.dt.strftime("%Y-%m-%d").to_numpy()[k], "s": slot[k], "v": df.v.to_numpy(float)[k]})


def dry_pct(G, sessions):
    """G = loaded frame for the symbol, sessions = 25 daily dates t-24..t (strings). Returns dry share in % or NaN."""
    sub = G[G.d.isin(sessions)]
    if sub.d.nunique() < 20:
        return np.nan
    di = {d: i for i, d in enumerate(sessions)}
    V = np.zeros((25, 390)); V[sub.d.map(di).to_numpy(), sub.s.to_numpy()] = sub.v.to_numpy()
    base = V[:20].mean(0); ok = base > 0
    if ok.sum() < 100:
        return np.nan
    x = V[20:][:, ok] < 0.5 * base[ok]
    return float(x.mean() * 100)


def task(args):
    sym, evs = args            # evs: list of (row_id, [25 session dates])
    yrs = sorted({int(s[:4]) for _, ss in evs for s in (ss[0], ss[-1])})
    G = load(sym, yrs)
    if G is None:
        return [(r, np.nan) for r, _ in evs]
    return [(r, dry_pct(G, ss)) for r, ss in evs]
