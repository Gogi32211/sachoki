"""MTF_PIVOT_V1 step 2 — what the lower timeframe shows at each 1D / 1W swing-path event (descriptive features, all known at the
event's confirmation bar).
1D events × 4H / 1H / 15m (15m: the 400 most-liquid symbols, as in SWING_LAWS_MTF — say so in the report):
  st_piv   LTF structure state (UP HH+HL · DOWN LH+LL · EXPAND HH+LL · CONTRACT LH+HL, pivots known on pivot + 3) at the pivot day's close
  st_conf  … at the confirmation day's close          st_leg  … at the close of the day the leg into the pivot started
  ext_bin  in which LTF bar of the pivot day the daily extreme printed (0 = first), nb = bars that day
  turn     LTF turn pivots after the daily extreme, confirmed by the conf-day close: low side HL count, high side LH count
  turn_bars LTF bars from the extreme to the first such turn pivot
  ext_leg  LTF extremes inside the leg into the pivot: low side LL count, high side HH count
1W events × 1D (Book21 daily pivots) and 4H, same fields (the week's daily extreme row is the pivot bar).
Bars: hist_{tf}.duckdb ≤ 2021 + bars_from_1m ≥ 2022, ET days, rescaled per day to the Book21 close (SWING_LAWS_MTF run_intraday).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/mtf_pivot_v1/ltf.py"""
import os
import sys
import time

import duckdb
import numpy as np
import pandas as pd
from numba import njit

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, f"{RO}/swing_laws_mtf"); sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import laws as LW  # noqa: E402
import run_intraday as RI  # noqa: E402
from mtf import bar_states  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SRC = "/Volumes/QUANT_RESEARCH/source_data"
FC = ["st_piv", "st_conf", "ext_bin", "nb", "turn", "ext_leg", "turn_bars", "st_leg"]


@njit(cache=False)
def ltf_feats(h, l, PB, PT, PSD, st, dstart, dend, side, pdi, cdi, ldi, xbar):
    """per event: day indices (into the LTF day list) of the pivot / conf / leg-start day (−1 = missing); xbar ≥ 0 forces the extreme bar."""
    m = len(side); out = np.full((m, 8), -1.0)
    for i in range(m):
        pd_ = pdi[i]; cd = cdi[i]; ld = ldi[i]
        if pd_ < 0 or cd < 0 or cd < pd_:
            continue
        a = dstart[pd_]; b = dend[pd_]
        x = a
        if xbar[i] >= 0:
            x = xbar[i]
        else:
            for j in range(a, b + 1):
                if side[i] == 0:
                    if l[j] < l[x]:
                        x = j
                else:
                    if h[j] > h[x]:
                        x = j
        last = dend[cd]
        out[i, 0] = st[b]; out[i, 1] = st[last]; out[i, 2] = x - a; out[i, 3] = b - a + 1
        j0 = np.searchsorted(PB, x, side="right")
        cnt = 0; first = -1
        for j in range(j0, len(PB)):
            if PB[j] + 3 > last:
                break
            if (side[i] == 0 and PSD[j] == -1 and PT[j] == 4) or (side[i] == 1 and PSD[j] == 1 and PT[j] == 2):
                cnt += 1
                if first < 0:
                    first = PB[j] - x
        out[i, 4] = cnt; out[i, 6] = first
        if ld >= 0 and ld <= pd_:
            la = dstart[ld]; c2 = 0
            j1 = np.searchsorted(PB, la, side="left")
            for j in range(j1, len(PB)):
                if PB[j] > x:
                    break
                if (side[i] == 0 and PSD[j] == -1 and PT[j] == 5) or (side[i] == 1 and PSD[j] == 1 and PT[j] == 1):
                    c2 += 1
            out[i, 5] = c2; out[i, 7] = st[dend[ld]]
    return out


def series_feats(h, l, days, ev, piv_col, conf_col, leg_col, xbar=None):
    """pivots + states of one LTF series and the features of the events ev (columns hold ISO dates)."""
    n = len(h)
    S, P, SD, T, PR, RN = LW.pivots(h, l, np.array([0], np.int64), np.array([n], np.int64))
    st = bar_states(S, P, SD, T, np.array([0], np.int64), np.array([n], np.int64), n)
    ud, first = np.unique(days, return_index=True); last = np.r_[first[1:] - 1, n - 1]

    def idx(col):
        q = ev[col].to_numpy(); k = np.searchsorted(ud, q)
        okk = (k < len(ud)) & (ud[np.minimum(k, len(ud) - 1)] == q)
        return np.where(okk, k, -1).astype(np.int64)
    side = (ev.side.to_numpy() == "high").astype(np.int64)
    xb = np.full(len(ev), -1, np.int64) if xbar is None else xbar
    return ltf_feats(h, l, P.astype(np.int64), T.astype(np.int64), SD.astype(np.int64), st, first.astype(np.int64), last.astype(np.int64),
                     side, idx(piv_col), idx(conf_col), idx(leg_col), xb)


def dint(x):
    return pd.Series(np.asarray(x)).astype(str).str[:10].str.replace("-", "").astype(np.int32).to_numpy()


def main():
    import pyarrow.parquet as pq
    lim = int(os.environ.get("LIMIT", 0))
    E1 = pd.read_parquet(f"{H_}/data/ev_1d_real.parquet")
    EW = pd.read_parquet(f"{H_}/data/ev_1w_real.parquet")
    T = pq.read_table(f"{H_}/data/daily_ref.parquet", columns=["tk", "d", "h", "l"], read_dictionary=["tk", "d"])
    tkc = T.column("tk").combine_chunks().indices.to_numpy(zero_copy_only=False)
    D = dint(T.column("d").combine_chunks().dictionary.to_numpy(zero_copy_only=False))[T.column("d").combine_chunks().indices.to_numpy(zero_copy_only=False)]
    h = T.column("h").to_numpy(); l = T.column("l").to_numpy(); del T
    starts = np.r_[0, np.flatnonzero(tkc[1:] != tkc[:-1]) + 1]; ends = np.r_[starts[1:], len(tkc)]; del tkc
    for col in ("d_piv", "d_conf"):
        E1[col] = dint(E1[col]); EW[col] = dint(EW[col])
    E1["d_leg"] = D[E1.leg0.to_numpy()]
    EW["d_pext"] = D[EW.piv_dext.to_numpy()]; EW["d_cend"] = D[EW.conf_dend.to_numpy()]; EW["d_leg"] = D[EW.leg0_dend.to_numpy()]
    E1["k"] = np.arange(len(E1)); EW["k"] = np.arange(len(EW))
    # ── 1W × 1D (Book21 daily series of the event's chain)
    outw = np.full((len(EW), 8), -1.0)
    for i, (t_, g) in enumerate(EW.groupby("tk")):
        if lim and i >= lim:
            break
        si = np.searchsorted(starts, int(g.conf_dend.iloc[0]), side="right") - 1
        s, e = starts[si], ends[si]
        xb = (g.piv_dext.to_numpy() - s).astype(np.int64)
        outw[g.k.to_numpy()] = series_feats(h[s:e], l[s:e], D[s:e], g, "d_pext", "d_cend", "d_leg", xbar=xb)
    W1 = pd.DataFrame(outw, columns=[f"d1_{c}" for c in FC]); W1["k"] = EW.k.to_numpy()
    log("1W × 1D features", int((W1.d1_st_conf >= 0).sum()), "of", len(W1))
    del h, l
    # ── intraday: the Book21 close of each event symbol's days (rescale)
    syms = sorted(set(E1.sym) | set(EW.sym))
    con = duckdb.connect()
    ref = con.execute(f"""SELECT sym, CAST(replace(d, '-', '') AS INTEGER) d, c FROM read_parquet('{H_}/data/daily_ref.parquet')
                          WHERE sym IN (SELECT unnest(?))""", [syms]).fetchdf(); con.close()
    refg = {s: g.set_index("d").c for s, g in ref.groupby("sym")}; del ref
    log("reference closes for", len(refg), "symbols")
    res1 = {"k": E1.k.to_numpy()}; resw = {}
    top = E1.groupby("sym").size().sort_values(ascending=False)
    for tf in ("4h", "1h", "15m"):
        syms_tf = list(top.index[:400]) if tf == "15m" else list(top.index)
        if lim:
            syms_tf = syms_tf[:lim]
        con = duckdb.connect(f"{SRC}/hist_1d/intraday/hist_{tf}.duckdb", read_only=True)
        o1 = np.full((len(E1), 8), -1.0); ow = np.full((len(EW), 8), -1.0)
        e1g = dict(tuple(E1.groupby("sym"))); ewg = dict(tuple(EW.groupby("sym")))
        nb_ok = 0
        for i, s in enumerate(syms_tf):
            x = RI.load_sym(con, tf, s)
            if x is None or len(x) < 50 or s not in refg:
                continue
            x["di"] = dint(x.d)
            lastc = x.groupby("di").close.last()
            f = (refg[s].reindex(lastc.index) / lastc).replace([np.inf, -np.inf], np.nan)
            x["f"] = x.di.map(f); x = x[np.isfinite(x.f) & (x.f > 0)]
            if len(x) < 50:
                continue
            hh_ = (x.high * x.f).to_numpy(float); ll_ = (x.low * x.f).to_numpy(float); dd = x.di.to_numpy()
            g = e1g.get(s)
            if g is not None:
                o1[g.k.to_numpy()] = series_feats(hh_, ll_, dd, g, "d_piv", "d_conf", "d_leg"); nb_ok += 1
            if tf == "4h":
                g = ewg.get(s)
                if g is not None:
                    ow[g.k.to_numpy()] = series_feats(hh_, ll_, dd, g, "d_pext", "d_cend", "d_leg")
            if (i + 1) % 300 == 0:
                log(f"  {tf} {i + 1}/{len(syms_tf)} symbols")
        con.close()
        for j, c_ in enumerate(FC):
            res1[f"{tf}_{c_}"] = o1[:, j]
            if tf == "4h":
                resw[f"h4_{c_}"] = ow[:, j]
        log(tf, "symbols", len(syms_tf), "with bars", nb_ok, "| 1D events with a conf-day state", int((o1[:, 1] >= 0).sum()), "of", len(E1))
    sfx = "_test" if lim else ""
    pd.DataFrame(res1).to_parquet(f"{H_}/data/ltf_1d{sfx}.parquet", index=False)
    W1 = W1.assign(**resw); W1.to_parquet(f"{H_}/data/ltf_1w{sfx}.parquet", index=False)
    log("done")


if __name__ == "__main__":
    main()
