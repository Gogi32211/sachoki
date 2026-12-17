"""As-traded close for a split-adjusted frame (SPLIT_FILTER_AUDIT, 2026-12-17, user ✅ "gaasworet baza da Book21").

The frames (stitched 1D, hist 1D, lake bars) are split-ADJUSTED: a bar before a later 1→10 split shows 1/10 of the price it traded
at. The liquid filter (close ≥ $8) and the price bands ($21 / $89) are statements about the price people actually paid, so applied
to adjusted closes they select on the FUTURE (later splitters = future winners dropped, later reverse-splitters = future losers
kept). traded_close() undoes the adjustment with the Massive split record:

  c_traded[t] = c_adj[t] × Π split_to/split_from over every split of the same series block executed AFTER t

A split is applied only when the frame itself is adjusted for it (no raw jump at the execution date); a split the frame does not
reflect is left alone. Splits are matched to a block by (raw symbol, first session on/after the execution date).
The result is cached next to the frame (keyed by frame path, size, mtime, row count and the split file's mtime)."""
import os, json, hashlib
import numpy as np, pandas as pd

SPLITS = "/Volumes/QUANT_RESEARCH/source_data/massive/splits/splits_all.parquet"


def _key(frame_path, n):
    parts = [str(frame_path), str(n)]
    for p in (frame_path, SPLITS):
        if p and os.path.exists(p):
            st = os.stat(p); parts += [str(st.st_size), str(int(st.st_mtime))]
    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:16]


def traded_close(sym, D, c, ends_of, frame_path=None, log=None):
    """sym, D (str dates), c (adjusted close) and ends_of (end index of each row's series block; rows sorted by block, then date).
    Returns (c_traded, stats)."""
    n = len(c)
    cache = None
    if frame_path and os.path.exists(frame_path):
        cache = os.path.join(os.path.dirname(frame_path), f".traded_factor_{_key(frame_path, n)}.npy")
        if os.path.exists(cache):
            F = np.load(cache)
            if len(F) == n:
                st = json.load(open(cache + ".json")) if os.path.exists(cache + ".json") else {}
                return c * F, st
    S = pd.read_parquet(SPLITS, columns=["ticker", "execution_date", "split_from", "split_to"])
    S = S[(S.split_from > 0) & (S.split_to > 0) & (S.split_from != S.split_to)]
    r_ = (S.split_to / S.split_from).to_numpy(float)
    D = np.asarray(D).astype(str); sym = np.asarray(sym)
    pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([sym, D])); pos = pos[~pos.index.duplicated()]
    days = np.unique(D)
    F = np.ones(n); st = {"applied": 0, "not_adjusted_in_frame": 0, "no_row": 0}
    for s, ed, r in zip(S.ticker.to_numpy(), S.execution_date.astype(str).to_numpy(), r_):
        j = np.searchsorted(days, ed)
        if j >= len(days):
            st["no_row"] += 1; continue
        i = pos.get((s, days[j]), None)
        if i is None or i == 0 or ends_of[i - 1] != ends_of[i]:
            st["no_row"] += 1; continue
        jump = c[i] / c[i - 1]
        if not (jump > 0):
            st["no_row"] += 1; continue
        if abs(np.log(r)) > 0.2 and abs(np.log(jump * r)) < 0.5 * abs(np.log(jump)):
            st["not_adjusted_in_frame"] += 1; continue          # the frame shows the raw split jump → prices before it are already as traded
        start = np.searchsorted(ends_of, ends_of[i], side="left")
        F[start:i] *= r; st["applied"] += 1
    if cache:
        try:
            np.save(cache, F.astype(np.float64)); json.dump(st, open(cache + ".json", "w"))
        except OSError:
            pass
    if log:
        log("traded_close", st)
    return c * F, st
