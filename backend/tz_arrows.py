"""T/Z arrows ↑ / ↓ (2026-12-02, user "ki, gaakete isrebi da forward testic daluqe").

Rules (tz_arrows_rules.json = research_out/tz_arrows_fwd_v1/rules.json, frozen): 15 TZ codes where TZ_MINE_ALL_V1 found signals far
above chance; 43 ↑ atoms / 58 ↓ atoms that passed out of sample (chosen on 2004-12, same sign in 2013-21 and 2022-26) on ≥ 3 codes.
On a code bar: '↓' if ≥ 6 distinct ↓ atoms (t or t-5..t); else '↑' if ≥ 2 ↑ atoms and ≤ 1 ↓ atom. 2004-26 (in-sample for the
atoms): ↑ +0.34 / +0.45 / +0.75, none ≈ 0, ↓ −0.34 / −0.50 / −2.01 h20 vs market (2004-12 / 2013-21 / 2022-26).
Forward test: TZ_ARROWS_FWD_V1 (research_out/tz_arrows_fwd_v1, sealed). Display only.

Atoms come from the analytics lake (nightly), so the arrow for a day exists after the nightly lake + zone store.
  build:  python tz_arrows.py build   → data/tz_arrows.parquet (ticker, date, code, arrow) for coded bars since 2021-01-01
  app:    attach_bars(result, ticker) adds b['tz_arrow'] = 'up'|'dn' when the store's code equals the bar's tz."""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
RULES = json.load(open(os.path.join(HERE, "tz_arrows_rules.json")))
STORE = os.path.join(ROOT, "data", "tz_arrows.parquet")
ZONE = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet"


def compute(st, paths, since=None) -> pd.DataFrame:
    """Same logic as research_out/tz_arrows_fwd_v1/arrows.py (frozen copy there)."""
    N = st.N; tid = np.asarray(st.tid)
    B = pd.read_parquet(paths.BARS, columns=["sym", "d"])
    sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); dd = B.d.astype(str).str[:10].to_numpy(); del B
    zz = pd.read_parquet(ZONE, columns=["sym", "d", "tz"])
    zz = zz[zz.tz.astype(str).isin(RULES["codes"])]; zz["sym"] = zz.sym.astype(str).str.split("~").str[0]; zz["d"] = zz.d.astype(str).str[:10]
    key = pd.DataFrame({"sym": sym, "d": dd, "i": np.arange(N)})
    if since:
        zz = zz[zz.d >= since]; key = key[key.d >= since]
    j = key.merge(zz[["sym", "d", "tz"]], on=["sym", "d"]).drop_duplicates("i")
    ev = j.i.to_numpy(np.int64)
    prevs = []
    for k in range(1, 6):
        i2 = ev - k; ok = i2 >= 0; i3 = np.where(ok, i2, 0); prevs.append((i3, ok & (tid[i3] == tid[ev])))
    buf = np.zeros(N, bool)

    def count_of(lst):
        out = np.zeros(len(ev), np.int16)
        for nm, win in lst:
            if nm not in st.idx:
                continue
            rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev]
            if win != "t":
                h = h.copy()
                for i3, okk in prevs:
                    h |= okk & buf[i3]
            buf[rows] = False; out += h
        return out
    nd_, nu_ = count_of(RULES["dn"]), count_of(RULES["up"])
    arrow = np.where(nd_ >= RULES["dn_min"], "dn", np.where((nu_ >= RULES["up_min"]) & (nd_ <= RULES["up_dn_max"]), "up", ""))
    return pd.DataFrame({"row": ev, "sym": j.sym.to_numpy(), "d": j.d.to_numpy(), "code": j.tz.astype(str).to_numpy(), "arrow": arrow,
                         "n_up": nu_, "n_dn": nd_})


def build(since: str = "2021-01-01") -> None:
    import sys
    import time
    sys.path.insert(0, HERE)
    from analytics import paths
    from analytics.engine import Store
    t0 = time.time()
    A = compute(Store.get(), paths, since)
    out = A[A.arrow != ""][["sym", "d", "code", "arrow", "n_up", "n_dn"]].rename(columns={"sym": "ticker", "d": "date"})
    tmp = STORE + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, STORE)
    print(f"tz arrows: {len(out)} rows (↑ {int((out.arrow == 'up').sum())} · ↓ {int((out.arrow == 'dn').sum())}) of {len(A)} coded bars since {since}"
          f" · last {out.date.max()} · {time.time() - t0:.0f}s")


def attach_bars(result: list, ticker: str) -> None:
    if not os.path.exists(STORE):
        return
    import duckdb
    with duckdb.connect() as cc:                          # own connection (never the shared default)
        rows = cc.execute(f"SELECT date, code, arrow, n_up, n_dn FROM '{STORE}' WHERE ticker = ?", [ticker.upper()]).fetchall()
    m = {str(d)[:10]: (c, a, u, n) for d, c, a, u, n in rows}
    for b in result:
        v = m.get(str(b.get("date"))[:10])
        if v and v[0] == b.get("tz"):
            b["tz_arrow"] = v[1]; b["tz_arrow_n"] = [int(v[2]), int(v[3])]


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build(sys.argv[2] if len(sys.argv) > 2 else "2021-01-01")
