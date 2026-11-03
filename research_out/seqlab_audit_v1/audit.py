"""SEQLAB_AUDIT_V1 — DESCRIPTIVE audit of the Studio Seq Lab table on leak-free fixed horizons (not a sealed edge test).
Every mode x bars x horizon: per sequence win% lift over the half's baseline in A = 2021-07..2023-12 and B = 2024-01..2026-10.
Pick the top 1 % (>= 5) by A lift among sequences with n >= 250 in both halves; read their B lift vs 2,000 random picks of
the same size from the same eligible pool (placebo) and the rank IC (A lift vs B lift). Same for the bottom 1 % (side −).
usage: backend/.venv/bin/python research_out/seqlab_audit_v1/audit.py"""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
from scipy.stats import spearmanr
from studio.db import get_conn
from studio.seq_lab import _token_expr

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
HZ = ("fwd_1d", "fwd_3d", "fwd_5d", "fwd_10d"); MODES = ("color", "signal", "lsig", "vol", "combo"); NB = (3, 4, 5)
NMIN, NPL = 250, 2000; rng = np.random.default_rng(20261124)
for _ in range(120):                       # the backend takes the writer lock for short bursts — wait it out
    try:
        c = get_conn(read_only=True); break
    except Exception as e:
        log("db locked, retry", str(e)[:60]); time.sleep(10)
out = []
for mode in MODES:
    sep = "" if mode == "color" else "|"
    for nb in NB:
        lags = [f"LAG(tk,{k}) OVER w" for k in range(nb - 1, 0, -1)] + ["tk"]
        seq = (" || '|' || " if sep else " || ").join(lags)
        q = f"""
        WITH b AS (SELECT ticker, date, {_token_expr(mode)} AS tk, {', '.join(HZ)} FROM bars WHERE universe <> 'index'
                   QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1),
             s AS (SELECT date, {seq} AS seq, {', '.join(HZ)} FROM b WINDOW w AS (PARTITION BY ticker ORDER BY date))
        SELECT CASE WHEN date < DATE '2024-01-01' THEN 'A' ELSE 'B' END AS half, seq,
               {', '.join(f"count({h}) n_{h}, avg(({h}>0)::int) w_{h}, avg(CASE WHEN isfinite({h}) AND abs({h})<200 THEN {h} END) r_{h}" for h in HZ)}
        FROM s WHERE seq IS NOT NULL AND date >= DATE '2021-07-01' AND date <= DATE '2026-10-16'
          AND (CASE WHEN '{mode}' IN ('color') THEN TRUE ELSE seq NOT LIKE '%.%' END)
        GROUP BY ALL"""
        g = c.execute(q).df()
        base = c.execute(f"""SELECT CASE WHEN date < DATE '2024-01-01' THEN 'A' ELSE 'B' END half,
                 {', '.join(f"avg(({h}>0)::int) w_{h}, avg(CASE WHEN isfinite({h}) AND abs({h})<200 THEN {h} END) r_{h}" for h in HZ)}
                 FROM bars WHERE universe<>'index' AND date >= DATE '2021-07-01' AND date <= DATE '2026-10-16' GROUP BY 1""").df().set_index("half")
        for h in HZ:
            A = g[g.half == "A"].set_index("seq"); B = g[g.half == "B"].set_index("seq")
            j = A[[f"n_{h}", f"w_{h}", f"r_{h}"]].join(B[[f"n_{h}", f"w_{h}", f"r_{h}"]], lsuffix="_A", rsuffix="_B", how="inner")
            j = j[(j[f"n_{h}_A"] >= NMIN) & (j[f"n_{h}_B"] >= NMIN)]
            if len(j) < 20:
                continue
            la = (j[f"w_{h}_A"] - base.loc["A", f"w_{h}"]) * 100; lb = (j[f"w_{h}_B"] - base.loc["B", f"w_{h}"]) * 100
            ra = j[f"r_{h}_A"] - base.loc["A", f"r_{h}"]; rb = j[f"r_{h}_B"] - base.loc["B", f"r_{h}"]
            k = max(5, int(round(0.01 * len(j))))
            top = la.nlargest(k).index; bot = la.nsmallest(k).index
            pl = np.array([lb.to_numpy()[rng.choice(len(lb), k, replace=False)].mean() for _ in range(NPL)])
            rec = {"mode": mode, "bars": nb, "h": h, "eligible": len(j), "k": k,
                   "top_A_win_lift": round(float(la[top].mean()), 2), "top_B_win_lift": round(float(lb[top].mean()), 2),
                   "top_B_ret_lift": round(float(rb[top].mean()), 2), "placebo_p95": round(float(np.quantile(pl, .95)), 2),
                   "bot_A_win_lift": round(float(la[bot].mean()), 2), "bot_B_win_lift": round(float(lb[bot].mean()), 2),
                   "placebo_p5": round(float(np.quantile(pl, .05)), 2),
                   "rank_ic_win": round(float(spearmanr(la, lb).correlation), 3), "rank_ic_ret": round(float(spearmanr(ra, rb).correlation), 3),
                   "top_pass": bool(lb[top].mean() > np.quantile(pl, .95)), "bot_pass": bool(lb[bot].mean() < np.quantile(pl, .05)),
                   "top_seqs": [(s, round(float(la[s]), 1), round(float(lb[s]), 1), int(j.loc[s, f"n_{h}_A"] + j.loc[s, f"n_{h}_B"])) for s in top[:5]]}
            out.append(rec)
            log(mode, nb, h, "elig", len(j), "top A", rec["top_A_win_lift"], "→ B", rec["top_B_win_lift"], "p95", rec["placebo_p95"],
                "| bot", rec["bot_A_win_lift"], "→", rec["bot_B_win_lift"], "p5", rec["placebo_p5"], "| IC", rec["rank_ic_win"], rec["rank_ic_ret"])
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
log("done")
