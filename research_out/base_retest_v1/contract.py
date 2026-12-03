"""BASE_RETEST_V1 · step 2 contract (PLAN.md) — no outcomes. usage: contract.py → CONTRACT.json
1. no duplicate (chain, scale, d, type, level, fam) rows
2. causality self-test: 300 random events (stratified by type) re-detected on data truncated at the event bar — same type,
   same level (1e-9), same bar — must be 100 %
3. calibration: VEEV / NTAP 2026 events
4. counts: by type / scale / year, L500 / L1000 share, seam and right-edge shares"""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import detect as DT                                                           # noqa: E402

t0 = time.time()
E = pd.read_parquet(sys.argv[1] if len(sys.argv) > 1 else os.path.join(H, "data", "events.parquet"))
B = DT.load()
out = {"events": int(len(E))}
key = ["ticker", "scale", "d", "type", "level", "fam"]
out["duplicates"] = int(E.duplicated(key).sum())
# frame identity: the stored row must be the same (chain, d)
out["row_identity"] = float((B.ticker.to_numpy()[E.row] == E.ticker.to_numpy()).mean())
# 2. causality self-test
rng = np.random.default_rng(20261203)
pick = E[E.type != "DOWN_BREAK"].groupby("type", group_keys=False).apply(lambda g: g.sample(min(len(g), 30), random_state=20261203))
pick = pick.sample(min(300, len(pick)), random_state=20261203)
tk = B.ticker.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; start_of = dict(zip(tk[st], st))
ok = 0; bad = []
for _, e in pick.iterrows():
    a = start_of[e.ticker]; z = int(e.row) + 1; sl = slice(a, z)
    atr = B.atr_14.to_numpy(float)[sl]; atr = np.where(np.isfinite(atr) & (atr > 0), atr, np.nan)
    ev = DT.walk(B.open.to_numpy(float)[sl], B.high.to_numpy(float)[sl], B.low.to_numpy(float)[sl], B.close.to_numpy(float)[sl],
                 B.volume.to_numpy(float)[sl], atr, B.avg_vol_20d.to_numpy(float)[sl], B.d.to_numpy()[sl], cfg=DT.SCALES[e.scale])
    hit = any(x["type"] == e.type and x["i"] == z - 1 - a and abs(x["level"] - e.level) < 1e-9 for x in ev)
    ok += hit
    if not hit:
        bad.append((e.ticker, e.d, e.type, e.scale))
out["causality"] = {"tested": int(len(pick)), "reproduced": int(ok), "share": round(ok / max(len(pick), 1), 4), "misses": bad[:20]}
# 3. calibration
cal = E[E.sym.isin(["VEEV", "NTAP"]) & (E.d >= "2026-01-01") & (E.type != "DOWN_BREAK")]
out["calibration"] = cal[["sym", "scale", "d", "type", "level", "fam", "fam_seq", "since_brk", "after_rec"]].astype(str).values.tolist()
# 4. counts
out["by_type"] = E.type.value_counts().to_dict()
out["by_scale"] = E.scale.value_counts().to_dict()
out["by_year"] = E[E.type == "OUTER_BREAK"].d.str[:4].value_counts().sort_index().to_dict()
out["share_L500"] = round(float(E.L500.mean()), 3); out["share_L1000"] = round(float(E.L1000.mean()), 3)
out["share_seam"] = round(float(E.seam.mean()), 4); out["share_right_edge"] = round(float(E.right_edge.mean()), 4)
out["fam_seq1_share_of_breaks"] = round(float((E[E.type == "OUTER_BREAK"].fam_seq == 1).mean()), 3)
out["pass"] = bool(out["duplicates"] == 0 and out["row_identity"] == 1.0 and out["causality"]["share"] == 1.0)
out["secs"] = round(time.time() - t0)
json.dump(out, open(os.path.join(H, "CONTRACT.json" if len(sys.argv) == 1 else "data/contract_test.json"), "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps({k: v for k, v in out.items() if k != "calibration"}, ensure_ascii=False, default=str)[:3000])
print("calibration:"); [print("  ", r) for r in out["calibration"][:40]]
