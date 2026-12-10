"""WHY_ZERO_V1 — descriptive diagnostic (no edge claim, not sealed). User 2026-12-10: "we see these signals at the turns and the turns
happen, yet every study gives 0 — what are we not seeing?"
Four measurements on Book21 2004-01-02 … 2021-12-31 (liquid-500 and all eligible bars):
  D1 recall vs chance — at a VISIBLE reversal bottom, how often does the signal sit within ±3 bars, and how often would it sit within
     ±3 bars of a RANDOM bar (signal density)?
  D2 precision lift — given a fire at t, how often was t−3 … t a reversal bottom, vs the same for a random bar?
  D3 lateness — when the signal fires 0-3 bars after the bottom, how much of the visible rebound is already done at the next open?
  D4 absolute vs relative — raw h20 after the fire, the same-day market average, and the difference (M).
VISIBLE reversal bottom (uses the future on purpose — it is what the eye sees on a finished chart): close[t] is the lowest close of
t−19 … t AND the highest close of t+1 … t+20 is ≥ 1.10 × close[t].
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/why_zero_v1/diag.py > research_out/why_zero_v1/diag.out 2>&1"""
import json, os, sys, time
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/p89_ladder_v1")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)

ATOMS = {"P89": ["sig_p89"], "P2": ["sig_p2"], "L34": ["l_sig:L34"], "FRI34": ["sig_fri34"], "T9": ["sig_t9"], "T1": ["sig_t1"],
         "T6": ["sig_t6"], "BEST": ["sig_best"], "HILO↑": ["v4:hilo_buy"], "HL💪🏆": ["T|▽△|HL💪🏆 <10%", "T|▽△|HL💪🏆 +10%+"],
         "U3": ["U/DN:U3"], "G1L": ["GOG:G1L"], "FLY": ["sig_fly_abcd"], "T2G": ["sig_t2g"], "CLM": ["sig_clm"]}


@njit(cache=True)
def roll(c, starts, ends):
    n = len(c); lo20 = np.zeros(n, np.bool_); fmax = np.full(n, np.nan)
    for s, e in zip(starts, ends):
        for t in range(s, e):
            if t - 19 >= s:
                m = c[t]
                for k in range(t - 19, t):
                    if c[k] < m: m = c[k]
                lo20[t] = c[t] <= m
            if t + 20 < e:
                m = -1.0
                for k in range(t + 1, t + 21):
                    if c[k] > m: m = c[k]
                fmax[t] = m
    return lo20, fmax


def main():
    from book2 import Book21
    from analytics.engine import Store
    from features import lake_to_book
    bk = Book21(first="2004-01-02", last="2021-12-31"); n = bk.n; D = bk.D; tk = bk.tk
    o, c = np.asarray(bk.o, float), np.asarray(bk.c, float)
    starts = bk.starts.astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    lo20, fmax = roll(c, starts, ends)
    REV = lo20 & np.isfinite(fmax) & (fmax >= 1.10 * c)
    idx = np.arange(n); ent = o[np.minimum(idx + 1, n - 1)]
    g = idx + 20 < bk.ends_of; h20 = np.full(n, np.nan); h20[g] = (c[idx[g] + 20] / ent[g] - 1) * 100; h20[~bk.ok] = np.nan
    dv = c * bk.B.avg_vol_20d.to_numpy(float)
    L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
    U = {"liquid-500": L500 & (D <= "2021-12-31"), "all eligible": bk.ok & (D <= "2021-12-31")}
    DM = {u: pd.Series(h20[m & np.isfinite(h20)]).groupby(D[m & np.isfinite(h20)]).mean().reindex(D).to_numpy() for u, m in U.items()}
    pos_in = idx - np.repeat(starts, ends - starts)
    def win_any(f, a, b):
        """any(f on rows j−b … j−a), same series; a may be negative (future side)."""
        cs = np.r_[0, np.cumsum(f)]; lo = np.maximum(idx - b, idx - pos_in); hi = np.minimum(idx - a + 1, np.repeat(ends, ends - starts))
        return (cs[np.maximum(hi, lo)] - cs[lo]) > 0
    REV_back = win_any(REV, 0, 3)                 # a reversal bottom on t−3 … t
    log("Book21", n, "| visible reversal bottoms (all rows)", int(REV.sum()), "| share of ok bars", round(float(REV[bk.ok].mean() * 100), 2), "%")
    # signals
    l2b, cov, _ = lake_to_book(bk); st = Store.get()
    SIG = {}
    for k, names in ATOMS.items():
        f = np.zeros(n, bool)
        for a in names:
            r = l2b[st.atom_rows(a)]; f[r[r >= 0]] = True
        SIG[k] = f
    F = pd.read_parquet(f"{RO}/contra_setup_v1/data/fires_book21.parquet", columns=["setup", "family", "row"])
    for lab, m_ in (("Edge any", np.ones(len(F), bool)), ("🧊Coil-Floor", F.setup.to_numpy() == "🧊Coil-Floor"), ("Washout fam", F.family.to_numpy() == "Washout"),
                    ("Zone-Retest fam", F.family.to_numpy() == "Zone-Retest")):
        f = np.zeros(n, bool); f[F.row.to_numpy(np.int64)[m_]] = True; SIG[lab] = f
    ANY = np.zeros(n, bool)
    for k in ATOMS: ANY |= SIG[k]
    SIG["any of the 15 marks"] = ANY
    log("signals ready")
    out = {}
    for u, um in U.items():
        base_prec = float(REV_back[um].mean()); rev_rows = np.flatnonzero(REV & um)
        rnd = np.random.default_rng(20261124).choice(np.flatnonzero(um), 200000, replace=False)
        res = {"bars": int(um.sum()), "reversal_bottoms": int(len(rev_rows)), "base: P(bottom on t−3..t) for a random bar %": round(base_prec * 100, 2), "signals": {}}
        log(f"== {u}: bars {res['bars']} | visible bottoms {len(rev_rows)} | base precision {base_prec * 100:.2f} %")
        for k, f in SIG.items():
            near = win_any(f, -3, 3)
            fr = f & um & np.isfinite(h20)
            rec = float(near[rev_rows].mean()); chance = float(near[rnd].mean())
            prec = float(REV_back[fr].mean()) if fr.any() else np.nan
            raw = h20[fr]; mk = DM[u][fr]
            # lateness: bottom at b, first fire at b … b+3
            late = []
            for b in rev_rows[:: max(1, len(rev_rows) // 20000)]:
                se = bk.ends_of[b]; e_ = min(b + 4, se)
                j = np.flatnonzero(f[b:e_])
                if len(j) and b + j[0] + 1 < se and np.isfinite(fmax[b]):
                    t = b + j[0]; tot = fmax[b] / c[b] - 1
                    if tot > 0 and t + 1 < n: late.append(((o[t + 1] / c[b] - 1) / tot, fmax[b] / o[t + 1] - 1))
            late = np.array(late) if late else np.zeros((0, 2))
            s = {"fires": int(fr.sum()), "fires per stock-year": round(float(fr.sum() / max(um.sum(), 1) * 252), 2),
                 "D1 recall: bottoms with the mark within ±3 bars %": round(rec * 100, 1), "D1 chance: random bars with the mark within ±3 bars %": round(chance * 100, 1),
                 "D2 precision: fires that sit 0-3 bars after a bottom %": round(prec * 100, 2), "D2 lift vs random bar": round(prec / base_prec, 2) if base_prec > 0 else None,
                 "D3 lateness: share of the rebound done at entry (median)": round(float(np.median(late[:, 0])), 2) if len(late) else None,
                 "D3 left from entry to the 20-bar high (median %)": round(float(np.median(late[:, 1]) * 100), 1) if len(late) else None,
                 "D4 raw h20 mean %": round(float(np.nanmean(raw)), 2), "D4 raw win %": round(float((raw > 0).mean() * 100), 1),
                 "D4 same-day market %": round(float(np.nanmean(mk)), 2), "D4 M (raw − market)": round(float(np.nanmean(raw - mk)), 2)}
            res["signals"][k] = s
            log(f"{k:18s} fires {s['fires']:>8} ({s['fires per stock-year']:5.1f}/stock-yr) | recall {s['D1 recall: bottoms with the mark within ±3 bars %']:5.1f} vs chance {s['D1 chance: random bars with the mark within ±3 bars %']:5.1f}"
                f" | precision {s['D2 precision: fires that sit 0-3 bars after a bottom %']:5.2f} lift {s['D2 lift vs random bar']} | late {s['D3 lateness: share of the rebound done at entry (median)']} left {s['D3 left from entry to the 20-bar high (median %)']}"
                f" | raw {s['D4 raw h20 mean %']:+.2f} win {s['D4 raw win %']} mkt {s['D4 same-day market %']:+.2f} M {s['D4 M (raw − market)']:+.2f}")
        out[u] = res
    json.dump(out, open(f"{H}/diag.json", "w"), indent=1, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    main()
