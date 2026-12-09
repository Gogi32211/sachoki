"""T/Z arrows ↑ / ↓ — v2 (2026-12-02, user: v1 "miafucheche" → "satitaod", one code at a time).

Per code, rules approved one by one (backend/tz_arrows_v2_rules.json, exported from research_out/tz_arrows_v2/RESULT_<code>_auto.json):
ATR × price-band matched; atoms selected on 2004-12 by day-clustered |t| with a shuffle-calibrated threshold; co-occurrence families
(Jaccard ≥ 0.6); score = #up families − #down families on the bar; ↑ score ≥ +2, ↓ score ≤ −2; tested on 2013-21 / 2022-26.
Only the arrows listed in a code's "show" are displayed. v1 (TZ_ARROWS_RULES_V1) is retired from the app; its sealed forward test
(research_out/tz_arrows_fwd_v1) runs on its own frozen files.
  build:  python tz_arrows.py build   → data/tz_arrows.parquet (ticker, date, code, arrow, score, n_up, n_dn) since 2021-01-01
  app:    attach_bars(result, ticker) → b['tz_arrow'] ('up'|'dn'), b['tz_arrow_n'] = [up families, down families], b['tz_score']."""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
RULES = json.load(open(os.path.join(HERE, "tz_arrows_v2_rules.json")))
STORE = os.path.join(ROOT, "data", "tz_arrows.parquet")
HIST = os.path.join(ROOT, "data", "hist", "tz_arrows_hist.parquet")      # 2004-2020, hist_build/hist_arrows_rowscore.py
ZONE = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet"


def compute(st, paths, since=None) -> pd.DataFrame:
    N = st.N; tid = np.asarray(st.tid)
    codes = list(RULES["codes"])
    B = pd.read_parquet(paths.BARS, columns=["sym", "d"])
    sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); dd = B.d.astype(str).str[:10].to_numpy(); del B
    zz = pd.read_parquet(ZONE, columns=["sym", "d", "tz"])
    zz = zz[zz.tz.astype(str).isin(codes)]; zz["sym"] = zz.sym.astype(str).str.split("~").str[0]; zz["d"] = zz.d.astype(str).str[:10]
    key = pd.DataFrame({"sym": sym, "d": dd, "i": np.arange(N)})
    if since:
        zz = zz[zz.d >= since]; key = key[key.d >= since]
    j = key.merge(zz[["sym", "d", "tz"]], on=["sym", "d"]).drop_duplicates("i")
    out = []
    buf = np.zeros(N, bool)
    for code, R in RULES["codes"].items():
        jj = j[j.tz.astype(str) == code]; ev = jj.i.to_numpy(np.int64)
        if not len(ev):
            continue
        prevs = []
        for k in range(1, 6):
            i2 = ev - k; ok = i2 >= 0; i3 = np.where(ok, i2, 0); prevs.append((i3, ok & (tid[i3] == tid[ev])))
        up = np.zeros(len(ev), np.int16); dn = np.zeros(len(ev), np.int16)
        for f in R["families"]:
            pres = np.zeros(len(ev), bool)
            for nm, win in f["members"]:
                if nm.startswith(("P:", "C:")):
                    a, v = nm.split("="); pres |= np.asarray(st.dense_arr(a))[ev] == int(v); continue
                if nm not in st.idx:
                    continue
                rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev]
                if win != "t":
                    h = h.copy()
                    for i3, okk in prevs:
                        h |= okk & buf[i3]
                buf[rows] = False; pres |= h
            if f["sign"] > 0:
                up += pres
            else:
                dn += pres
        score = up - dn
        arrow = np.where((score >= 2) & ("up" in R["show"]), "up", np.where((score <= -2) & ("dn" in R["show"]), "dn", ""))
        out.append(pd.DataFrame({"row": ev, "sym": jj.sym.to_numpy(), "d": jj.d.to_numpy(), "code": code, "arrow": arrow,
                                 "score": score, "n_up": up, "n_dn": dn}))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame(columns=["row", "sym", "d", "code", "arrow", "score", "n_up", "n_dn"])


def build(since: str = "2021-01-01") -> None:
    import sys
    import time
    sys.path.insert(0, HERE)
    from analytics import paths
    from analytics.engine import Store
    t0 = time.time()
    A = compute(Store.get(), paths, since)
    out = A[["sym", "d", "code", "arrow", "score", "n_up", "n_dn"]].rename(columns={"sym": "ticker", "d": "date"})
    tmp = STORE + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, STORE)
    print(f"tz arrows v2: {len(out)} coded bars ({', '.join(RULES['codes'])}) · ↑ {int((out.arrow == 'up').sum())} · ↓ {int((out.arrow == 'dn').sum())}"
          f" since {since} · last {out.date.max() if len(out) else '—'} · {time.time() - t0:.0f}s")


def attach_pairs(result: list) -> None:
    """⚠️ Z10→T9 (2026-12-02, user 'ki, orive gaakete'): T9 bar whose previous bar is Z10 → b['tz_pair'] = 'Z10T9'.
    Display only (ZFLOOR_COIL_V1 H4 STOPPED on its first test; later eras seen post-hoc; forward Z10T9_FWD_V1 seal
    d5397e646af6a984, read 2029-12-31). Causal: uses bar t and t−1 only."""
    for i in range(1, len(result)):
        if result[i].get("tz") == "T9" and result[i - 1].get("tz") == "Z10":
            result[i]["tz_pair"] = "Z10T9"


def attach_bars(result: list, ticker: str) -> None:
    attach_pairs(result)
    if not os.path.exists(STORE):
        return
    import duckdb
    with duckdb.connect() as cc:                          # own connection (never the shared default)
        rows = cc.execute(f"SELECT date, code, arrow, score, n_up, n_dn FROM '{STORE}' WHERE ticker = ?", [ticker.upper()]).fetchall()
        # history 2004-2020 (2026-12-10, user "db bazashi sheinaxe rom arsebobdes"): hist_build/hist_arrows_rowscore.py, same rules
        if result and str(result[0].get("date"))[:10] < "2021-01-01" and os.path.exists(HIST):
            rows += cc.execute(f"SELECT date, code, arrow, score, n_up, n_dn FROM '{HIST}' WHERE ticker = ?", [ticker.upper()]).fetchall()
    m = {str(d)[:10]: (c, a, s, u, n) for d, c, a, s, u, n in rows}
    for b in result:
        v = m.get(str(b.get("date"))[:10])
        if v and v[0] == b.get("tz"):
            b["tz_score"] = int(v[2]); b["tz_arrow_n"] = [int(v[3]), int(v[4])]
            if v[1]:
                b["tz_arrow"] = v[1]


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build(sys.argv[2] if len(sys.argv) > 2 else "2021-01-01")
