"""ACC_EPISODE_V1 — accumulation / breakout episode table, stage 1 (descriptive, NO outcomes).

Implements the user's schema the user's accumulation/breakout schema v1 (2026-10-12; summarised in research_out/ACC_EPISODE_V1_STAGE1.md) on the whole universe:
  data/acc_zones_v1.parquet   one row per swing zone (HH → next low pivot), incl. zones where nothing happened
  data/acc_events_v1.parquet  one row per zone × level event inside the tracking window, with the memory and the
                              context that were KNOWN at that bar's close
  data/ACC_EPISODE_V1.json    build meta
No forward-looking column is written (no fwd_*, book, MFE/MAE, pivot-after). A pivot exists only from its 3rd
right bar on; a bar that is both a pivot high and a pivot low is skipped (schema §1).

  python acc_episode_build.py [TICKER ...]
"""
from __future__ import annotations
import json, os, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import duckdb
import numpy as np
import pandas as pd

from studio.paths import ANALYTICS_DB, DATA_DIR
from studio.db import UNIVERSE_PRIORITY_SQL

LR = 3                      # Williams 3-3
TRACK = 120                 # bars tracked after the zone is confirmed
TOUCH_ATR = 0.25            # wick "touch" of L: low within L .. L + 0.25·ATR while the close stays ≥ L
EMAS = (9, 20, 34, 50, 89, 200)
PD_COLS = ["sig_p2", "sig_p3", "sig_p50", "sig_p55", "sig_p66", "sig_p89",
           "sig_d2", "sig_d3", "sig_d50", "sig_d55", "sig_d66", "sig_d89"]
OUT_Z = os.path.join(DATA_DIR, "acc_zones_v1.parquet")
OUT_E = os.path.join(DATA_DIR, "acc_events_v1.parquet")
META = os.path.join(DATA_DIR, "ACC_EPISODE_V1.json")


def _pivots(h: np.ndarray, l: np.ndarray):
    """swing_classifier.classify_swings Step 1 (bar == max/min of the 7-bar window, ties allowed)."""
    n = len(h); ph = np.zeros(n, bool); pl = np.zeros(n, bool)
    if n >= 2 * LR + 1:
        win_h = np.lib.stride_tricks.sliding_window_view(h, 2 * LR + 1)
        win_l = np.lib.stride_tricks.sliding_window_view(l, 2 * LR + 1)
        ph[LR:n - LR] = h[LR:n - LR] == win_h.max(1)
        pl[LR:n - LR] = l[LR:n - LR] == win_l.min(1)
    both = ph & pl
    return ph & ~both, pl & ~both


def _zones(h, l):
    """HH followed IMMEDIATELY by a low pivot (HL or LL). Confirmed at the low pivot + 3 bars."""
    ph, pl = _pivots(h, l)
    seq = sorted([(i, "H") for i in np.flatnonzero(ph)] + [(i, "L") for i in np.flatnonzero(pl)])
    out, prev_h, prev_l = [], None, None
    for k, (i, kind) in enumerate(seq):
        if kind == "H":
            is_hh = prev_h is not None and h[i] > h[prev_h]
            prev_h = i
            if is_hh and k + 1 < len(seq) and seq[k + 1][1] == "L":
                j = seq[k + 1][0]
                low_type = "HL" if (prev_l is not None and l[j] > l[prev_l]) else ("LL" if prev_l is not None else None)
                if low_type:
                    out.append((i, j, low_type))
        else:
            prev_l = i
    return out


def build(tickers: list[str] | None = None) -> dict:
    t0 = time.time()
    a = duckdb.connect(ANALYTICS_DB, read_only=True)
    flt = ""
    if tickers:
        flt = "AND ticker IN (" + ",".join("'" + t.replace("'", "''") + "'" for t in tickers) + ")"
    D = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v,
            coalesce(sig_abs, 0) abs_, coalesce(sig_clm, 0) clm, coalesce(load, 0) load_, coalesce(sig_strong, 0) strong,
            coalesce(vbo_up, 0) vbo, coalesce(u_sig, '') u, coalesce(dn_sig, '') dn,
            {", ".join(f"coalesce({c}, 0) {c}" for c in PD_COLS)}
        FROM bars WHERE universe <> 'index' {flt}
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UNIVERSE_PRIORITY_SQL}) = 1
        ORDER BY ticker, date""").fetchdf()
    a.close()
    assert not D.duplicated(["ticker", "d"]).any(), "data contract: duplicate ticker-date"
    max_date = D.d.max()
    Z, E = [], []
    zid = 0
    for tkr, g in D.groupby("ticker", sort=False):
        g = g.reset_index(drop=True)
        n = len(g)
        if n < 30:
            continue
        o, h, l, c = (g[k].to_numpy(float) for k in ("o", "h", "l", "c"))
        d = g.d.to_numpy()
        pc = np.r_[np.nan, c[:-1]]
        tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
        atr = pd.Series(tr).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean().to_numpy()
        ema = {p: pd.Series(c).ewm(span=p, adjust=False).mean().to_numpy() for p in EMAS}
        above = np.stack([c > ema[p] for p in EMAS], 1)                                  # n × 6
        ema_prev = {p: np.r_[np.nan, ema[p][:-1]] for p in EMAS}
        x_up = np.stack([(pc <= ema_prev[p]) & (c > ema[p]) for p in EMAS], 1)          # close-state regained
        x_dn = np.stack([(pc > ema_prev[p]) & (c <= ema[p]) for p in EMAS], 1)
        body_up = np.stack([(o < ema[p]) & (ema[p] < c) for p in EMAS], 1)
        open_above = np.stack([o > ema[p] for p in EMAS], 1)
        e20, e50, e89 = ema[20], ema[50], ema[89]
        stack = np.where((e20 > e50) & (e50 > e89), "20>50>89", np.where((e20 < e50) & (e50 < e89), "20<50<89", "mixed"))
        src = (g.abs_.to_numpy() > 0) | (g.clm.to_numpy() > 0) | (g.load_.to_numpy() > 0)
        src_ix = np.where(src, np.arange(n), -1); src_last = np.maximum.accumulate(src_ix)   # last source bar ≤ j
        src_cum = np.cumsum(src)
        pd_set = np.array(["+".join(col[4:].upper() for col in PD_COLS if g[col].iat[i]) for i in range(n)], dtype=object) \
            if n else np.array([], dtype=object)
        bitmask = lambda arr: (arr * (1 << np.arange(len(EMAS)))).sum(1)   # bit k = EMAS[k]
        for hi, lo, ltype in _zones(h, l):
            c0 = lo + LR
            if c0 >= n:
                continue
            H, L = float(h[hi]), float(l[lo]); M = (H + L) / 2
            if not (H > L) or not np.isfinite(atr[c0]) or atr[c0] <= 0:
                continue
            zid += 1
            end = min(n - 1, c0 + TRACK)
            Z.append({"zone_id": zid, "ticker": tkr, "pair": f"HH→{ltype}", "hh_date": d[hi], "low_date": d[lo],
                      "confirm_date": d[c0], "H": H, "L": L, "M": M, "height_atr": (H - L) / atr[c0],
                      "close_at_confirm": c[c0], "pos_at_confirm": (c[c0] - L) / (H - L),
                      "ema_above_mask_at_confirm": int(bitmask(above[c0:c0 + 1])[0]), "ema_stack_at_confirm": stack[c0],
                      "bars_tracked": end - c0, "censored": bool(end - c0 < TRACK)})
            if end <= c0:
                continue
            j = np.arange(c0 + 1, end + 1)
            cj, pj, lj, hj = c[j], pc[j], l[j], h[j]
            ev = {
                "L_LOSS": (pj >= L) & (cj < L), "L_RECOVER": (pj < L) & (cj >= L),
                "L_WICK_BREACH": (pj >= L) & (lj < L) & (cj >= L),
                "L_WICK_TOUCH": (pj >= L) & (lj >= L) & (lj <= L + TOUCH_ATR * atr[j]) & (cj >= L),
                "M_UP": (pj <= M) & (cj > M), "M_DOWN": (pj > M) & (cj <= M),
                "H_UP": (pj <= H) & (cj > H), "H_LOSS": (pj > H) & (cj <= H),
                "H_WICK": (pj <= H) & (hj > H) & (cj <= H),
            }
            cum = {k: np.cumsum(v) for k, v in ev.items()}
            below_L = cj < L
            bars_below_L = np.cumsum(below_L)
            depth = np.minimum.accumulate(np.minimum(0.0, (lj - L) / atr[j]))          # deepest breach so far (ATR, ≤ 0)
            # consecutive closes on the current side of each level
            def run_len(side):
                r = np.zeros(len(side), int); cur = 0; prev = None
                for k, s in enumerate(side):
                    cur = cur + 1 if s == prev else 1; prev = s; r[k] = cur
                return r
            run_L, run_M, run_H = run_len(cj >= L), run_len(cj > M), run_len(cj > H)
            held = np.minimum.accumulate(above[c0:end + 1], axis=0)[1:]                 # above since confirm (incl.)
            levels_up = ev["L_RECOVER"].astype(int) + ev["M_UP"] + ev["H_UP"]
            for name, m in ev.items():
                for k in np.flatnonzero(m):
                    jj = j[k]
                    sl = src_last[jj]
                    E.append({
                        "zone_id": zid, "ticker": tkr, "date": d[jj], "event": name if name != "H_UP" else
                        ("H_BREAK" if cum["H_UP"][k] == 1 else "H_REBREAK"),
                        "event_n": int(cum[name][k]), "bars_since_confirm": int(jj - c0),
                        "position": (cj[k] - L) / (H - L), "close_eq_level": bool(cj[k] in (L, M, H)),
                        "levels_crossed_up_this_bar": int(levels_up[k]),
                        "n_L_loss": int(cum["L_LOSS"][k]), "n_L_recover": int(cum["L_RECOVER"][k]),
                        "n_L_wick": int(cum["L_WICK_BREACH"][k]), "n_M_up": int(cum["M_UP"][k]),
                        "n_M_down": int(cum["M_DOWN"][k]), "n_H_up": int(cum["H_UP"][k]), "n_H_loss": int(cum["H_LOSS"][k]),
                        "bars_below_L": int(bars_below_L[k]), "deepest_L_breach_atr": float(depth[k]),
                        "below_L_now": bool(below_L[k]), "H_lost_not_regained": bool(cum["H_UP"][k] > 0 and cj[k] <= H),
                        "run_side_L": int(run_L[k]), "run_side_M": int(run_M[k]), "run_side_H": int(run_H[k]),
                        "ema_above_mask": int(bitmask(above[jj:jj + 1])[0]), "ema_regain_mask": int(bitmask(x_up[jj:jj + 1])[0]),
                        "ema_lost_mask": int(bitmask(x_dn[jj:jj + 1])[0]), "ema_body_up_mask": int(bitmask(body_up[jj:jj + 1])[0]),
                        "ema_open_above_mask": int(bitmask(open_above[jj:jj + 1])[0]),
                        "ema_held_since_confirm_mask": int(bitmask(held[k:k + 1])[0]), "ema_stack": stack[jj],
                        "pd_set": pd_set[jj], "u": g.u.iat[jj], "dn": g.dn.iat[jj],
                        "vbo_up": bool(g.vbo.iat[jj]), "strong": bool(g.strong.iat[jj]),
                        "src_date": d[sl] if sl >= 0 else None, "src_age": int(jj - sl) if sl >= 0 else None,
                        "src_high": float(h[sl]) if sl >= 0 else None, "src_low": float(l[sl]) if sl >= 0 else None,
                        "src_set": "+".join(nm for nm, col in (("ABS", "abs_"), ("CLIMB", "clm"), ("LOAD", "load_"))
                                            if sl >= 0 and g[col].iat[sl]) if sl >= 0 else "",
                        "src_before_confirm": bool(sl >= 0 and sl <= c0),
                        "src_replacements_since_confirm": int(src_cum[jj] - src_cum[c0]),
                        "atr": float(atr[jj]),
                    })
    Zdf = pd.DataFrame(Z); Edf = pd.DataFrame(E)
    for df_, out in ((Zdf, OUT_Z), (Edf, OUT_E)):
        df_.to_parquet(out + ".tmp", index=False); os.replace(out + ".tmp", out)
    meta = {"built_at": time.strftime("%Y-%m-%d %H:%M:%S"), "max_date": max_date, "zones": len(Zdf), "events": len(Edf),
            "tickers": int(Zdf.ticker.nunique()) if len(Zdf) else 0, "track_bars": TRACK, "pivot_lr": LR, "touch_atr": TOUCH_ATR,
            "schema": "research_out/ACC_EPISODE_V1_STAGE1.md", "note": "descriptive only — no outcome columns",
            "seconds": round(time.time() - t0, 1)}
    if not tickers:
        json.dump(meta, open(META, "w"), indent=1)
    print(meta, flush=True)
    return meta


if __name__ == "__main__":
    build(sys.argv[1:] or None)
