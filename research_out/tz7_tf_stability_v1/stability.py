"""TZ7 atlas: era stability of the left-4 law across 1D / 1H / 1W, at EQUAL sample size (descriptive only).
Cell = the TZ codes of p-3 .. p0 (left-4, as the atlas). Statistic: Spearman ρ over cells of P(LL | cell) (and P(HH | cell)) between
two disjoint groups of windows. 1H has ~33× and 1D ~5× the windows of 1W, so raw ρ mixes 'law stability' with 'sample noise';
here every TF is subsampled to the SAME per-group size, from the same eras:
  cross-era   E1 vs E2, E2 vs E3, E1 vs E3      — does the law move with time?
  same-era    two disjoint ticker halves of E2 — noise ceiling at that size (what ρ would be if nothing moved)
  ratio       cross / same: 1.0 = the era difference is pure sampling noise; lower = the law really drifts.
Group size N = 1W's smallest era window count / 2 (so 1W fits too); cells need ≥ 30 windows in both groups; 5 seeds, mean ± sd.
usage: backend/.venv/bin/python research_out/tz7_tf_stability_v1/stability.py"""
import json, numpy as np, pandas as pd, duckdb
RO = "/Users/sachoki/Desktop/sachoki-desktop/research_out"
WIN = {"1D": f"{RO}/tz7_codes_v1/data/windows/*.parquet", "1H": f"{RO}/tz7_codes_1h_v1/data/windows/*.parquet", "1W": f"{RO}/tz7_codes_1w_v1/data/windows/*.parquet"}
c = duckdb.connect(); c.execute("SET memory_limit='3GB'"); c.execute("SET threads=4")
K = "\"fm3_TZ\"::BIGINT*16777216 + \"fm2_TZ\"::BIGINT*65536 + \"fm1_TZ\"::BIGINT*256 + \"fp0_TZ\"::BIGINT"
NE = {tf: dict(c.execute(f"SELECT era, count(*) FROM read_parquet('{p}') GROUP BY 1").fetchall()) for tf, p in WIN.items()}
N = min(NE["1W"].values()) // 2; print("era windows", NE, "→ group size N", N, flush=True)
R = {"N": N, "era_windows": {tf: {int(k): int(v) for k, v in d.items()} for tf, d in NE.items()}, "tf": {}}
for tf, p in WIN.items():
    # compact table: key, era, ticker-half, LL, HH, random u — one pass
    c.execute(f"""CREATE OR REPLACE TABLE W AS SELECT {K} k, era, (hash(ticker) % 2)::INT th, (low_lab = 1)::INT ll, (high_lab = 1)::INT hh, hash(ticker, {K}, era, low_lab, high_lab, "fp1_TZ", "fp2_TZ") h
                  FROM read_parquet('{p}')""")
    out = {}
    for seed in range(5):
        def grp(where, n):                      # n random windows of a group (deterministic hash order per seed)
            return c.execute(f"""SELECT k, count(*) n, sum(ll) ll, sum(hh) hh FROM (SELECT * FROM W WHERE {where} ORDER BY hash(h, {seed}) LIMIT {n}) GROUP BY k""").fetchdf().set_index("k")
        G = {e: grp(f"era = {e}", N) for e in (0, 1, 2)}; G["2a"] = grp("era = 1 AND th = 0", N); G["2b"] = grp("era = 1 AND th = 1", N)
        for a, b, nm in ((0, 1, "E1-E2"), (1, 2, "E2-E3"), (0, 2, "E1-E3"), ("2a", "2b", "same E2")):
            j = G[a].join(G[b], lsuffix="a", rsuffix="b", how="inner"); j = j[(j.na >= 30) & (j.nb >= 30)]
            for t in ("ll", "hh"):
                rho = (j[f"{t}a"] / j.na).corr(j[f"{t}b"] / j.nb, method="spearman")
                out.setdefault(f"{t} {nm}", []).append(rho); out.setdefault(f"cells {nm}", []).append(len(j))
    S = {k: [round(float(np.mean(v)), 3), round(float(np.std(v)), 3)] for k, v in out.items()}
    for t in ("ll", "hh"):
        for nm in ("E1-E2", "E2-E3", "E1-E3"): S[f"{t} ratio {nm}"] = round(S[f"{t} {nm}"][0] / S[f"{t} same E2"][0], 3)
    R["tf"][tf] = S; print(tf, json.dumps(S), flush=True)
json.dump(R, open(f"{RO}/tz7_tf_stability_v1/RESULT.json", "w"), indent=1)
