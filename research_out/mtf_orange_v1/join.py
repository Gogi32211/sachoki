"""MTF_ORANGE_V1 — join (copied from research_out/mtf_tangle_v1/join.py) the EOD snapshots to the Book21 frame (no outcome). Hist rows (d <= 2021-12-31) join on the frame's `series` id, prod rows (d >= 2022-01-03) on
the raw symbol. Arms are EPISODES: the first day of a state with no day of the same state in the previous 5 frame bars of the chain. CTRL = warm, clean, ok rows with a
snapshot. CLEAN = no close-to-close step > 35 % in t-23 .. t (frame basis). Grid combos g_<a>_<b>_<c> = a4_a ∧ b1_b ∧ c15_c (27).
→ data/rows.parquet (row, sym, d, covd, k0, smxc, k0_ep, smxc_ep, g_*_ep, g_* (state), spread_*, order_*), data/meta_join.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/mtf_tangle_v1/join.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n; D = bk.D.astype(str); tk = bk.tk; c = bk.c.astype(float)
key = np.where(D <= "2021-12-31", B.series.astype(str).to_numpy(), B.sym.astype(str).to_numpy())
st = np.asarray(bk.starts, np.int64); en = np.r_[st[1:], n]; sof = np.repeat(st, en - st); idx = np.arange(n)
pc = np.r_[np.nan, c[:-1]]; pc[st] = np.nan
with np.errstate(invalid="ignore", divide="ignore"): step = ((c <= 0) | (np.abs(c / pc - 1) > 0.35)).astype(np.int64)
cs = np.r_[0, np.cumsum(step)]; clean = (cs[idx + 1] - cs[np.maximum(idx - 23, sof)]) == 0
S = pd.concat([pd.read_parquet(f"{H}/data/snap_hist.parquet").query("d <= '2021-12-31'"), pd.read_parquet(f"{H}/data/snap_prod.parquet").query("d >= '2022-01-03'")], ignore_index=True)
S = S[S.warm].drop(columns="warm"); log("warm snapshot rows", len(S))
F = pd.DataFrame({"row": idx, "key": key, "d": D}).merge(S, on=["key", "d"], how="left"); assert len(F) == n and (F.row.to_numpy() == idx).all()
cov = F.k0.notna().to_numpy(); BOOL = [x for x in S.columns if x not in ("key", "d") and not x.startswith(("spread", "order"))]
for x in BOOL: F[x] = F[x].fillna(False).astype(bool)
G = {}
for a in (1, 2, 3):
    for b in (1, 2, 3):
        for cc in "abc": G[f"g_{a}_{b}_{cc}"] = (F[f"a4_{a}"] & F[f"b1_{b}"] & F[f"c15_{cc}"]).to_numpy()


def episode(state):
    s = state.astype(np.int64); cum = np.r_[0, np.cumsum(s)]; prev = cum[idx] - cum[np.maximum(idx - 5, sof)]
    return state & (prev == 0)


ok = bk.ok & clean & cov
out = {"row": idx, "sym": B.sym.astype(str).to_numpy(), "d": D, "covd": ok}
for nm in ("orange", "ll", "up", "upup", "k0", "smxc"): st_ = F[nm].to_numpy() & cov; out[nm] = st_; out[nm + "_ep"] = episode(st_) & ok
for nm, st_ in G.items(): st_ = st_ & cov; out[nm] = st_; out[nm + "_ep"] = episode(st_) & ok
for x in [c_ for c_ in S.columns if c_.startswith(("spread", "order"))]: out[x] = F[x].to_numpy(np.float32)
R = pd.DataFrame(out); R = R[bk.ok].reset_index(drop=True); R.to_parquet(f"{H}/data/rows.parquet", index=False)
yr = R.d.str[:4].astype(int); per = lambda m: {"2004-12": int((m & (yr <= 2012)).sum()), "2013-21": int((m & (yr >= 2013) & (yr <= 2021)).sum()), "2022-26": int((m & (yr >= 2022)).sum())}
cov_y = R.groupby(yr)["covd"].mean().mul(100).round(1).to_dict()
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "ok_rows": int(len(R)), "covered_clean_rows": per(R.covd), "coverage_%_by_year": cov_y,
     **{f"{v}_episodes": per(R[v + "_ep"]) for v in ("orange", "ll", "up", "upup")}, "k0_episodes": per(R.k0_ep), "grid_episodes_2004_12": {g: int((R[g + "_ep"] & (yr <= 2012)).sum()) for g in G}}
json.dump(M, open(f"{H}/data/meta_join.json", "w"), indent=1); print(json.dumps(M, indent=1)); log("done")
