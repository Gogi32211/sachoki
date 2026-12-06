"""STRUCT v2 calibration — how the causal box / triangle (the algorithm the Pine twin runs) compares with the Bases / Triangles
tabs (hindsight selection) on the most liquid tickers. Not a return test: only WHEN breaks are marked.
Output: converge.json + printed table (recall = share of tab breaks that v2 marks within ±5 bars, same direction;
precision = share of v2 marks that the tab also has; per-year counts)."""
import os, sys, json, time, itertools, logging
import numpy as np
H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(H, "..", "..", "backend"))
logging.disable(logging.WARNING)
from ai_journal.spike_zones import _load
from ai_journal.structure import box_causal, tri_causal
from ai_journal.bases import for_ticker_hindsight as bases_for          # the tab as it was until 2026-12-06
from ai_journal.triangles import for_ticker_hindsight as tri_for

N, LOOK, TOL = int(os.environ.get("N", 150)), 1400, 5
G = _load("1d", None, LOOK)
G["dv"] = G.close * G.avg_vol_20d
tickers = list(G.groupby("ticker").dv.median().sort_values(ascending=False).index[:N])
VARS = [dict(min_touch=mt, min_len=15) for mt in (6, 7, 8, 9)]


def match(A, B):
    """share of A events with a B event of the same direction within ±TOL bars"""
    if not A:
        return 0, 0
    return sum(1 for i, d in A if any(d == d2 and abs(i - j) <= TOL for j, d2 in B)), len(A)


acc = {"box": [0, 0, 0, 0, 0, 0]}
FWD = {k: [] for k in ("tab_box_up", "tab_box_down", "v2_box_up", "v2_box_down", "tab_tri_up", "tab_tri_down", "v2_tri_up", "v2_tri_down")}
for v in VARS:
    acc[f"tri_{v['min_touch']}_{v['min_len']}"] = [0, 0, 0, 0, 0, 0]
t0 = time.time()
for n, tk in enumerate(tickers):
    g = G[G.ticker == tk].reset_index(drop=True)
    if len(g) < 400:
        continue
    d = [str(x)[:10] for x in g.date]; pos = {x: i for i, x in enumerate(d)}
    h, l, c, a = (g[k].to_numpy(float) for k in ("high", "low", "close", "atr_14"))
    o = g.open.to_numpy(float)
    def fw(ev, key):
        for i, dr in ev:
            if i + 20 < len(c) and o[i + 1] > 0:
                FWD[f"{key}_{dr}"].append((c[i + 20] / o[i + 1] - 1) * 100)
    v1b = [(pos[b["break_date"]], b["status"]) for b in bases_for(tk, "1d", LOOK)["bases"] if b.get("break_date") in pos]
    v1t = [(pos[p["break_date"]], p["status"]) for p in tri_for(tk, "1d", LOOK)["patterns"]
           if p.get("break_date") in pos and p.get("last_touch") in pos and pos[p["break_date"]] - pos[p["last_touch"]] >= 3]
    _, bx = box_causal(h, l, c, a)
    v2b = [(e["i"], e["dir"]) for e in bx]
    fw(v1b, "tab_box"); fw(v2b, "v2_box"); fw(v1t, "tab_tri")
    r1, n1 = match(v1b, v2b); r2, n2 = match(v2b, v1b)
    x = acc["box"]; x[0] += r1; x[1] += n1; x[2] += r2; x[3] += n2; x[4] += len(v1b); x[5] += len(v2b)
    for v in VARS:
        _, tb = tri_causal(h, l, c, a, min_touch=v["min_touch"], min_len=v["min_len"])
        v2t = [(e["i"], e["dir"]) for e in tb]
        if v["min_touch"] == 6 and v["min_len"] == 15:
            fw(v2t, "v2_tri")
        r1, n1 = match(v1t, v2t); r2, n2 = match(v2t, v1t)
        x = acc[f"tri_{v['min_touch']}_{v['min_len']}"]; x[0] += r1; x[1] += n1; x[2] += r2; x[3] += n2; x[4] += len(v1t); x[5] += len(v2t)
    if n % 25 == 0:
        print(f"{n}/{len(tickers)} {time.time() - t0:.0f}s", flush=True)

out = {}
yrs = LOOK / 252
print(f"\n{len(tickers)} tickers, {LOOK} bars (~{yrs:.1f} y each), match = same direction within ±{TOL} bars")
print("| piece | tab marks / ticker-yr | v2 marks / ticker-yr | recall (tab found by v2) | precision (v2 also in tab) |\n|---|---|---|---|---|")
for k, x in acc.items():
    rec = x[0] / x[1] if x[1] else 0; pre = x[2] / x[3] if x[3] else 0
    out[k] = dict(recall=round(rec, 3), precision=round(pre, 3), tab_per_ty=round(x[4] / len(tickers) / yrs, 2), v2_per_ty=round(x[5] / len(tickers) / yrs, 2))
    print(f"| {k} | {out[k]['tab_per_ty']} | {out[k]['v2_per_ty']} | {rec:.0%} | {pre:.0%} |")
print("\nAUDIT — raw 20-bar return from the next open (not market-adjusted): n · mean · median · win")
for k, v in FWD.items():
    v = np.array(v)
    if len(v):
        out[f"fwd_{k}"] = dict(n=len(v), mean=round(v.mean(), 2), median=round(float(np.median(v)), 2), win=round((v > 0).mean() * 100, 1))
        print(f"  {k:14s} {len(v):6d} · {v.mean():+6.2f} · {np.median(v):+6.2f} · {(v > 0).mean() * 100:4.0f} %")
json.dump(out, open(os.path.join(H, "converge.json"), "w"), indent=1)
