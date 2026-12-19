"""TZZT_RECLAIM_V1 — POST-HOC descriptive (user 2026-12-19: 'romeli TZZT tanmimdevroba aris shemobruneba da romeli ara').
Not a test: many code sequences are compared, so anything found here can only become a NEW sealed / forward test.
Per event (liquid-500 TZZT, reclaim or not): x = Book R2 − same day × band × ATR-cell mean of other T bars (H1 unit);
turn10 = from the next open, +1 ATR(t) is hit before −1 ATR(t) within 10 bars (stop-first on the same bar).
usage (repo root): taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/tzzt_reclaim_v1/posthoc_codes.py > research_out/tzzt_reclaim_v1/posthoc_codes.out 2>&1"""
import json, time, sys, os
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import numpy as np, pandas as pd
from numba import njit
from tzzt_frame import build
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
X = build(); bk, n, D, tk, idx, TZ, M = X["bk"], X["n"], X["D"], X["tk"], X["idx"], X["TZ"], X["M"]
R2 = bk.R2; fin = np.isfinite(R2)
days_u, di = np.unique(D, return_inverse=True); di = di.astype(np.int64)
aq = np.full(n, -1, np.int64); el = np.flatnonzero(bk.ok); aq[el] = bk.aq(el)
key = di * 100 + bk.band.astype(np.int64) * 10 + aq
ctrl = M["otherT"] & fin
cm = pd.Series(R2[ctrl]).groupby(key[ctrl]).mean()
ev = np.flatnonzero((M["arm"] | M["noreclaim"]) & fin)
x = R2[ev] - pd.Series(key[ev]).map(cm).to_numpy(float)


@njit(cache=False)
def turn(o, h, l, c, atrp, rows, ends):
    out = np.full(len(rows), np.nan)
    for k in range(len(rows)):
        i = rows[k]
        if i + 11 >= ends[i]:
            continue
        e = o[i + 1]; a = atrp[i] * c[i]; up = e + a; dn = e - a; r = 0.0
        for q in range(i + 1, i + 11):
            if l[q] <= dn:
                r = 0.0; break
            if h[q] >= up:
                r = 1.0; break
        out[k] = r
    return out


tu = turn(bk.o, bk.h, bk.l, bk.c, bk.atrp, ev.astype(np.int64), bk.ends_of)
cr = np.flatnonzero(ctrl); base_turn = np.nanmean(turn(bk.o, bk.h, bk.l, bk.c, bk.atrp, cr[::7].astype(np.int64), bk.ends_of))
lag = lambda k: TZ[ev - k]
E = pd.DataFrame({"d": D[ev], "seq": [f"{a} {b} {c} {d}" for a, b, c, d in zip(lag(3), lag(2), lag(1), TZ[ev])],
                  "zz_t": [f"{b} {c} {d}" for b, c, d in zip(lag(2), lag(1), TZ[ev])], "x": x, "turn": tu,
                  "reclaim": M["arm"][ev]})
SUB = sys.argv[1] if len(sys.argv) > 1 else "all"
if SUB != "all":
    E = E[E.reclaim == (SUB == "reclaim")].reset_index(drop=True)
E["win"] = np.where(E.d <= "2012-12-31", "MINE", np.where(E.d <= "2021-12-31", "VERIFY", "HOLDOUT"))
log("subset", sys.argv[1:] , "events", len(E), "base turn10 other T", round(base_turn * 100, 1), "TZZT turn10", round(np.nanmean(tu) * 100, 1))


def table(col, nmin):
    g = E.groupby([col, "win"]).agg(n=("x", "size"), x=("x", "mean"), turn=("turn", "mean"), rec=("reclaim", "mean")).unstack("win")
    g = g[(g[("n", "MINE")] >= nmin) & (g[("n", "VERIFY")] >= nmin)]
    t = pd.DataFrame({"n_M": g[("n", "MINE")], "n_V": g[("n", "VERIFY")], "n_H": g[("n", "HOLDOUT")].fillna(0).astype(int),
                      "x_M": g[("x", "MINE")], "x_V": g[("x", "VERIFY")], "x_H": g[("x", "HOLDOUT")],
                      "turn_M": g[("turn", "MINE")] * 100, "turn_V": g[("turn", "VERIFY")] * 100, "turn_H": g[("turn", "HOLDOUT")] * 100,
                      "reclaim%": g[("rec", "VERIFY")] * 100}).round(2)
    t["both_pos"] = (t.x_M > 0) & (t.x_V > 0); t["both_neg"] = (t.x_M < 0) & (t.x_V < 0)
    return t.sort_values("x_V")


OUT = {"base_turn10_otherT_pct": round(base_turn * 100, 2), "tzzt_turn10_pct": round(float(np.nanmean(tu) * 100), 2)}
for col, nmin in (("zz_t", 150), ("seq", 100)):
    t = table(col, nmin)
    # consistency vs chance: share of sequences whose MINE and VERIFY signs agree (≈ 50 % if nothing is there)
    agree = float(((t.x_M > 0) == (t.x_V > 0)).mean()); rho = float(t.x_M.rank().corr(t.x_V.rank()))
    rt = float(t.turn_M.rank().corr(t.turn_V.rank()))
    OUT[col] = {"n_groups": int(len(t)), "sign_agree_M_V": round(agree, 3), "rank_corr_x_M_V": round(rho, 3), "rank_corr_turn_M_V": round(rt, 3),
                "both_pos": int(t.both_pos.sum()), "both_neg": int(t.both_neg.sum()), "table": t.reset_index().to_dict("records")}
    log(col, {k: v for k, v in OUT[col].items() if k != "table"})
    with pd.option_context("display.width", 250, "display.max_rows", 400):
        print(t.to_string(), flush=True)
OUT["subset"] = SUB
json.dump(OUT, open(f"{H}/POSTHOC_CODES" + ("" if SUB == "all" else "_" + SUB) + ".json", "w"), indent=1, default=str); log("done")
