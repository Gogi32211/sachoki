"""COOCCUR_V3 — the last four TABLE rows that had no per-bar history (user 2026-11-02 "ki"): 📉CONF20, 💥30m/1H, 🔄30m/1H
(+ 🔄+30m/1H), 🏅 RANK. Each is rebuilt with the app's OWN code path, the same way main.api_bar_signals fills the row:

  conf20   conf20.compute() on main's CONF frame (prod 1D, ticker by ticker)          → tokens ▼LO (≤ train p10) / ▲HI (≥ p90)
  tf       15m bars summed into 30 / 60-minute blocks from the day's first bar (main.py vol30/vol60): O / C / M ratios,
           crel = C ÷ median C of the previous 60 sessions (min 40). 💥 tokens = lib/vol15.js VOL_TH for that TF
           (zone 🟦 b / 🟧 o / 🟪 f, O ≥ O_lime, M > M_sky, crel > 1.3). 🔄 = turn_pct.tf_state_codes → tf_turn_pct,
           🔄+ = tf_turn_p → turn_plus(model = plus_tf_model()[tf]) on the same TURN%+ features as turn_pct_build;
           tokens pct / plus ≥50 · 40-49 · 30-39 (the 🔄% row's bins)
  rank     rank_v1._build_rank_map over the WHOLE warm edge frame (60 months, 3M $) instead of the last 270 sessions
           → tokens rank≥90 / 75-89 / 50-74 / <50 (the 🏅 chip tiers)
Writes data_extra/table_parts/{conf20,vol_tf,turn_tf,rank}_000.parquet (ticker, date, row, token), dates ≥ 2021-07-01.
usage (repo root, one stage at a time — 16 GB machine):
  backend/.venv/bin/python research_out/cooccur_v3/build_extra_rows.py conf20|tf|rank"""
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); BK = f"{ROOT}/backend"
sys.path.insert(0, BK); os.chdir(BK)
import duckdb  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

OUT = f"{H}/data_extra/table_parts"; FIRST = "2021-07-01"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
# lib/vol15.js VOL_TH (frequency-matched to 15m) — copied, the JS file is the source of truth
VOL_TH = {"30m": dict(O_blue=3.81, M_blue=2.07, C_blue_fallback=2.99, dl_zone=0.25, dlo_zone=0.2, O_lime=2.62, M_sky=2.25),
          "1h": dict(O_blue=3.29, M_blue=1.55, C_blue_fallback=1.57, dl_zone=0.09, dlo_zone=0.13, O_lime=2.35, M_sky=1.64)}


def _save(name, parts):
    df = pd.concat([p for p in parts if len(p)], ignore_index=True) if parts else pd.DataFrame(columns=["ticker", "date", "row", "token"])
    df = df[df.date >= FIRST].astype(str)
    df.to_parquet(f"{OUT}/{name}_000.parquet", index=False)
    log(name, "rows", len(df), df.groupby(["row", "token"]).size().to_dict())


def conf20():
    import conf20 as C20
    from conf_score import needed_raw_columns
    from studio.paths import ANALYTICS_DB
    raw = needed_raw_columns()
    rawsel = ", ".join(f'coalesce(CAST("{c}" AS TINYINT),0) AS "{c}"' for c in raw)
    a = duckdb.connect(ANALYTICS_DB, read_only=True); a.execute("SET memory_limit='5GB'")
    TK = [r[0] for r in a.execute("SELECT DISTINCT ticker FROM bars WHERE universe<>'index' ORDER BY 1").fetchall()]
    parts = []
    for k in range(0, len(TK), 200):
        ch = TK[k:k + 200]
        df = a.execute(f"""WITH r AS (SELECT ticker, date, open, close, rsi_14, cci_20,
                coalesce(t_sig,'') tt, coalesce(z_sig,'') zz, coalesce(l_sig,'') ll,
                coalesce(bar_gap_class,'') gap, coalesce(vol_bucket,'') vb, coalesce(wyc_phase,'') wp,
                coalesce(setup_tokens,'') sut, coalesce(context_tokens,'') cxt, {rawsel},
                row_number() OVER (PARTITION BY ticker,date ORDER BY universe) rn
                FROM bars WHERE ticker IN (SELECT unnest(?)))
                SELECT * EXCLUDE rn FROM r WHERE rn = 1 ORDER BY ticker, date""", [ch]).fetchdf()
        for tk, g in df.groupby("ticker", sort=False):
            if len(g) < 30:
                continue
            g = g.reset_index(drop=True)
            _, tail, _ = C20.compute(g)
            tail = np.asarray(tail).astype(str)
            m = np.isin(tail, ["LO", "HI"])
            if m.any():
                parts.append(pd.DataFrame({"ticker": tk, "date": g.date.astype(str).str[:10].to_numpy()[m], "row": "📉CONF20",
                                           "token": np.where(tail[m] == "LO", "▼LO ≤p10", "▲HI ≥p90")}))
        log("conf20", k + len(ch), "/", len(TK))
    a.close()
    _save("conf20", parts)


def tf():
    import turn_pct as tp
    from studio.paths import ANALYTICS_DB, db_path
    from studio.db import UNIVERSE_PRIORITY_SQL
    c = duckdb.connect(db_path("15m"), read_only=True); c.execute("SET memory_limit='6GB'")
    V = {}
    for mins, tf_ in ((30, "30m"), (60, "1h")):
        q = c.execute(f"""
            WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars WHERE volume > 0),
            f AS (SELECT ticker, d, min(t) t0 FROM b GROUP BY ticker, d),
            k AS (SELECT b.ticker, b.d, date_diff('minute', f.t0, b.t) // {mins} blk, sum(b.v) v
                  FROM b JOIN f USING (ticker, d) GROUP BY 1, 2, 3),
            g AS (SELECT ticker, d, count(*) n, sum(v) sv, arg_min(v, blk) vf, arg_max(v, blk) vl, min(blk) b0, max(blk) b1
                  FROM k GROUP BY 1, 2 HAVING count(*) >= 3),
            mm AS (SELECT k.ticker, k.d, max(k.v) midmax FROM k JOIN g USING (ticker, d) WHERE k.blk > g.b0 AND k.blk < g.b1 GROUP BY 1, 2)
            SELECT g.ticker, CAST(g.d AS VARCHAR) d,
                   g.vf / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) o,
                   g.vl / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) c,
                   mm.midmax / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) m
            FROM g LEFT JOIN mm USING (ticker, d) ORDER BY g.ticker, g.d""").fetchdf()
        q = q[(q.o > 0) & (q.c > 0) & q.m.notna()].reset_index(drop=True)      # main skips days whose middle mean is 0
        gc = q.groupby("ticker", sort=False).c
        q["crel"] = q.c / gc.transform(lambda s: s.shift(1).rolling(60, min_periods=40).median())
        q["cp"] = gc.shift(1)
        V[tf_] = q
        log(tf_, "cells", len(q))
    c.close()
    # 💥 tokens (lib/vol15.js vol15() for tf != 15m: values rounded to 2 decimals, ≤ on the zone edges)
    parts = []
    for tf_, q in V.items():
        T = VOL_TH[tf_]; r2 = lambda x: np.round(x.to_numpy(float), 2)
        o, cc, m = r2(q.o), r2(q.c), r2(q.m); dl = np.round(m - cc, 2); dlo = np.round(o - m, 2)
        light = np.where(q.crel.notna(), q.crel < 0.8, cc < T["C_blue_fallback"])
        blue = (o >= T["O_blue"]) & (m >= T["M_blue"]) & light
        inD = np.abs(dl) <= T["dl_zone"]; inDO = np.abs(dlo) <= T["dlo_zone"]
        zone = np.where(blue, "b🟦", np.where(inD & inDO, "o🟧", np.where(inD, "f🟪", "")))
        lab = "💥30m" if tf_ == "30m" else "💥1H"
        for tok, msk in (("zone", zone != ""), ("O≥lime", o >= T["O_lime"]), ("M>sky", m > T["M_sky"]), ("C>1.3× norm", (q.crel > 1.3).to_numpy())):
            parts.append(pd.DataFrame({"ticker": q.ticker[msk], "date": q.d[msk], "row": lab,
                                       "token": zone[msk] if tok == "zone" else tok}))
    _save("vol_tf", parts)
    # 🔄 / 🔄+ on the same cells (turn_pct_build's frame: location codes + TURN%+ features from 1D / 1H / 4H)
    a = duckdb.connect(ANALYTICS_DB, read_only=True)
    D = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open, high, low, close, atr_14, rsi_14,
                      coalesce(rsi2_state, '') rsi2, cci_20 FROM bars WHERE universe <> 'index'
                      QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UNIVERSE_PRIORITY_SQL}) = 1
                      ORDER BY ticker, date""").fetchdf()
    a.close()
    D["st"] = np.concatenate([tp.location_codes(g.high.to_numpy(), g.low.to_numpy(), g.close.to_numpy())
                              for _, g in D.groupby("ticker", sort=False)])
    D["pc"] = D.groupby("ticker", sort=False).close.shift(1)
    for tf2 in ("1h", "4h"):
        ic = duckdb.connect(db_path(f"studio_{tf2}.duckdb"), read_only=True)
        I = ic.execute(tp.INTRADAY_DAY_SQL.format(where="TRUE")).fetchdf(); ic.close()
        D = D.merge(I.rename(columns={k: f"{k}_{tf2}" for k in ("rsi_last", "green_last", "rsi_min", "rev")}), on=["ticker", "d"], how="left")
    parts = []
    for tf_, q in V.items():
        X = D.merge(q[["ticker", "d", "o", "c", "m", "crel", "cp"]], on=["ticker", "d"], how="inner").reset_index(drop=True)
        sx = tp.tf_state_codes(X.o, X.c, X.m, X.crel, X.cp, tf_)
        st = X.st.to_numpy()
        p, _, _ = tp.tf_turn_pct(st, sx, tf_)
        F = tp.plus_features(X.open, X.high, X.low, X.close, X.pc, X.atr_14, X.rsi_14, X.rsi2, X.cci_20, X.rsi_last_1h,
                             X.rsi_last_4h, X.rsi_min_1h, X.rev_1h, X.rev_4h, X.green_last_1h)
        pt = tp.tf_turn_p(st, sx, tf_)
        pp, _ = tp.turn_plus(st, pt, F, model=tp.plus_tf_model()[tf_])
        lab = "🔄30m" if tf_ == "30m" else "🔄1H"
        for nm, v in (("pct", np.asarray(p, float)), ("plus", np.asarray(pp, float))):
            tok = np.where(v >= 50, f"{nm}≥50", np.where(v >= 40, f"{nm}40-49", np.where(v >= 30, f"{nm}30-39", "")))
            msk = tok != ""
            parts.append(pd.DataFrame({"ticker": X.ticker[msk], "date": X.d[msk], "row": lab, "token": tok[msk]}))
        log(lab, "cells", len(X), "pct≥50", int((np.asarray(p, float) >= 50).sum()))
    _save("turn_tf", parts)


def rank():
    import edge_replay as E
    import rank_v1 as R
    model = R.load_model(); assert model, "data/rank_v1_model.json missing"
    grp, as_of = E._frame(60, 3_000_000)
    log("edge frame", len(grp), "tickers, as_of", as_of)
    R.LOOKBACK_SESSIONS = 10 ** 6                  # the whole frame, not the Superchart's last 270 sessions
    M = R._build_rank_map(model, grp, as_of)
    rows = [(t, d, v["rank_pct"]) for (t, d), v in M.items()]
    df = pd.DataFrame(rows, columns=["ticker", "date", "p"])
    df["token"] = np.where(df.p >= 90, "rank≥90", np.where(df.p >= 75, "rank75-89", np.where(df.p >= 50, "rank50-74", "rank<50")))
    df["row"] = "🏅"
    log("rank fire-days", len(df), "dates", df.date.min(), df.date.max())
    _save("rank", [df[["ticker", "date", "row", "token"]]])


if __name__ == "__main__":
    {"conf20": conf20, "tf": tf, "rank": rank}[sys.argv[1]]()
    log("done")
