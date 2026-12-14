"""REVERSAL_ANATOMY_LTF_V1 — features only (no outcome, no bar after t). Add-on to REVERSAL_ANATOMY_V1 for the rows that study did not
hold: TZ 4H · TZ 1H · TZ W · TZ M and the daily ↑ ↓ arrows, now lake marks 'T|TZ …|…' (research_out/tz_rows_lake, 2026-12-14).
Same anchors and placebo rows as REVERSAL_ANATOMY_V1 (its data files, hashes pinned in spec.json).
Knowability at the close of t: a 4H / 1H arrow of day d uses that day's regular-session bar and the PREVIOUS day's lake marks; a W / M
code is stamped on the last trading day of a COMPLETE period; a daily arrow uses lake marks of bars <= t.
  U3   >= 1 ↑ arrow on TZ 4H or TZ 1H on t, t-1 or t-2          D3   >= 1 ↓ arrow on TZ 4H or TZ 1H on t, t-1 or t-2
  (per-TF versions u4 / u1 / d4 / d1, the daily arrow on t and in t-2 … t, the MOST RECENT completed week's / month's code side)
  COVERAGE (pre-seal review 2026-12-14: "no arrow" must not mean "no data"): cov4 / cov1 / covd = the chain has at least one TZ 4H /
  TZ 1H / TZ 1D arrow mark on its last 250 bars up to t (t included; trailing, so nothing after t is read). It is a data-availability
  flag, never a feature; arms, controls and model rows are taken inside covered rows only.
  tz_X  every 'T|TZ …' mark as "on t" and "any of t-7 … t-1", kept when it fires on 0.5 % … 99.5 % of the MINE-period anchors
        (a column true on more than half of the anchors is stored as its complement, "NOT …") — the REVERSAL_ANATOMY_V1 construction.
→ data/tz_flags.parquet (anchors + placebo rows), data/tz_X.npz + data/tz_cols.json (anchors), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/reversal_anatomy_ltf_v1/features.py"""
import os, sys, json, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO); RA = f"{RO}/reversal_anatomy_v1"
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import scipy.sparse as sp  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
LA = f"{paths.LAKE}/atoms"; MINE_HI = "2012-12-31"
A = pd.read_parquet(f"{RA}/data/anchors.parquet", columns=["row", "sym", "d"]); P = pd.read_parquet(f"{RA}/data/placebo.parquet", columns=["row", "sym", "d"])
nA = len(A); E = pd.concat([A, P], ignore_index=True)
L = pd.read_parquet(paths.BARS, columns=["ticker", "sym", "d"]); NL = len(L)
tid = pd.factorize(L.ticker)[0].astype(np.int32); L["lr"] = np.arange(NL, dtype=np.int64)
c0 = np.r_[0, np.flatnonzero(tid[1:] != tid[:-1]) + 1]                                    # first lake row of every chain
Ls = L[L.sym.isin(set(E.sym.unique())) & (L.d >= "2003-06-01")][["sym", "d", "lr"]].drop_duplicates(["sym", "d"], keep="last"); del L; gc.collect()
lr = E.merge(Ls, on=["sym", "d"], how="left").lr.to_numpy(); del Ls
assert np.isfinite(lr).all(), f"rows without a lake bar: {int((~np.isfinite(lr)).sum())}"
lr = lr.astype(np.int64)
lag = []
for k in range(24):                                                                  # 0 … 7 for the windows, up to 23 for the last month's code
    i = lr - k; ok = (i >= 0); i = np.where(ok, i, 0); ok &= tid[i] == tid[lr]; lag.append(np.where(ok, i, NL))        # NL = absent
log("rows", len(E), "| anchors", nA, "| t-7 on the same chain %", round(100 * float((lag[7] < NL).mean()), 3))
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); cov = meta["coverage"]
tz = [x for x in names if x.startswith("T|TZ ")]
assert len(tz) >= 150 and all(cov.get(x, {}).get("hist") for x in tz), ("TZ rows missing from the lake or without history", len(tz))
bm = np.zeros(NL + 1, bool)


def col(nm, ks):
    k_ = names.index(nm); rr = np.asarray(rows_all[indptr[k_]:indptr[k_] + nrows[k_]]); bm[rr] = True
    out = bm[lag[ks[0]]].copy()
    for k in ks[1:]: out |= bm[lag[k]]
    bm[rr] = False
    return out


W3 = (0, 1, 2)
F = pd.DataFrame({"row": E.row.to_numpy(), "sym": E.sym.to_numpy(), "d": E.d.to_numpy(), "anchor": np.r_[np.ones(nA, bool), np.zeros(len(E) - nA, bool)],
                  "u4": col("T|TZ 4H|↑", W3), "u1": col("T|TZ 1H|↑", W3), "d4": col("T|TZ 4H|↓", W3), "d1": col("T|TZ 1H|↓", W3),
                  "dayup_t": col("T|TZ 1D|↑", (0,)), "daydn_t": col("T|TZ 1D|↓", (0,)), "dayup_3": col("T|TZ 1D|↑", W3), "daydn_3": col("T|TZ 1D|↓", W3)})
F["U3"] = F.u4 | F.u1; F["D3"] = F.d4 | F.d1


def union(nms):
    u = np.zeros(NL + 1, bool)
    for nm in nms:
        k_ = names.index(nm); u[np.asarray(rows_all[indptr[k_]:indptr[k_] + nrows[k_]])] = True
    return u


for tf, row, back in (("w", "TZ W", 5), ("m", "TZ M", 23)):                          # the MOST RECENT completed period's code within the last 5 / 23 bars
    codes = [x for x in tz if x.startswith(f"T|{row}|") and not x.endswith(("↑", "↓"))]
    uT = union([x for x in codes if x.split("|")[2].startswith("T")]); uZ = union([x for x in codes if x.split("|")[2].startswith("Z")])
    fT = np.zeros(len(E), bool); fZ = np.zeros(len(E), bool); found = np.zeros(len(E), bool)
    for k in range(back):
        t_k = uT[lag[k]]; z_k = uZ[lag[k]]; new = ~found & (t_k | z_k)
        fT |= new & t_k; fZ |= new & z_k & ~t_k; found |= new
    F[f"{tf}T"] = fT; F[f"{tf}Z"] = fZ
    del uT, uZ
start_lr = c0[np.searchsorted(c0, lr, side="right") - 1]                                # the chain's first lake row, per evaluated row
for nm_, row in (("cov4", "TZ 4H"), ("cov1", "TZ 1H"), ("covd", "TZ 1D")):               # data availability: a mark of the row on the chain's last 250 bars
    cs = np.r_[0, np.cumsum(union([x for x in tz if x.startswith(f"T|{row}|")])[:NL], dtype=np.int64)]
    F[nm_] = (cs[lr + 1] - cs[np.maximum(lr - 249, start_lr)]) > 0
    del cs
gc.collect()
F.to_parquet(f"{H}/data/tz_flags.parquet", index=False)
log("flags written")
mine = (A.d.to_numpy() <= MINE_HI); cols, ri, ci = [], [], []; lagA = [x[:nA] for x in lag]
for nm in tz:
    k_ = names.index(nm); rr = np.asarray(rows_all[indptr[k_]:indptr[k_] + nrows[k_]]); bm[rr] = True
    on_t = bm[lagA[0]]; win = bm[lagA[1]].copy()
    for k in range(2, 8): win |= bm[lagA[k]]
    bm[rr] = False
    for tag, f in (("t", on_t), ("w", win)):
        s_ = float(f[mine].mean())
        if 0.005 <= s_ <= 0.995:
            neg = float(f.mean()) > 0.5
            r_ = np.flatnonzero(~f if neg else f); ri.append(r_.astype(np.int32)); ci.append(np.full(len(r_), len(cols), np.int32)); cols.append(("NOT " if neg else "") + f"{nm}@{tag}")
X = sp.csr_matrix((np.ones(sum(map(len, ri)), np.float32), (np.concatenate(ri), np.concatenate(ci))), shape=(nA, len(cols)))
sp.save_npz(f"{H}/data/tz_X.npz", X); json.dump(cols, open(f"{H}/data/tz_cols.json", "w"), ensure_ascii=False)
FA = F[F.anchor]; yr = FA.d.str[:4].astype(int); per = np.where(yr <= 2012, "2004-12", np.where(yr <= 2021, "2013-21", "2022-26"))
pct = lambda s: round(100 * float(s.mean()), 2)
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "tz_marks_in_lake": len(tz), "tz_columns_kept": len(cols), "anchors": int(nA), "placebo": int(len(E) - nA),
     "anchors_true_%": {k_: pct(FA[k_]) for k_ in F.columns[4:]}, "placebo_true_%": {k_: pct(F[~F.anchor][k_]) for k_ in F.columns[4:]},
     "covered_4H_and_1H_%": {p_: pct((FA.cov4 & FA.cov1)[per == p_]) for p_ in ("2004-12", "2013-21", "2022-26")},
     "covered_4H_1H_1D_%": {p_: pct((FA.cov4 & FA.cov1 & FA.covd)[per == p_]) for p_ in ("2004-12", "2013-21", "2022-26")},
     "H1_arm_U3_covered": {p_: int((FA.U3 & FA.cov4 & FA.cov1 & (per == p_)).sum()) for p_ in ("2004-12", "2013-21", "2022-26")},
     "H1_control_no_arrow_covered": {p_: int((~FA.U3 & ~FA.D3 & FA.cov4 & FA.cov1 & (per == p_)).sum()) for p_ in ("2004-12", "2013-21", "2022-26")},
     "no_arrow_rows_NOT_covered (left out)": {p_: int((~FA.U3 & ~FA.D3 & ~(FA.cov4 & FA.cov1) & (per == p_)).sum()) for p_ in ("2004-12", "2013-21", "2022-26")},
     "only_down_arrow_excluded": {p_: int((~FA.U3 & FA.D3 & (per == p_)).sum()) for p_ in ("2004-12", "2013-21", "2022-26")},
     "U3_by_year_%": {int(y_): pct(g.U3) for y_, g in FA.groupby(yr)}, "columns": cols}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps({k_: v_ for k_, v_ in M.items() if k_ != "columns"}, indent=1, ensure_ascii=False)); log("done")
