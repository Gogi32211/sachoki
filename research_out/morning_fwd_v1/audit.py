"""MORNING_FWD_V1 — pre-seal AUDIT (descriptive, all windows seen). Two threats to "weak next morning beats strong" before a forward seal:
 1. TIMING: S1030 enters at 10:30 but the market mean MK runs from the OPEN → the market's own first hour sits inside the benchmark.
    Corrected: S1030c = s × (R1030 − (MK − FHm)), FHm = same-day mean first-hour return of all Book21 ok names (data/fh.parquet).
 2. PLACEBO: is it a break law or every stock-day's first-hour reversal? Placebo = all Book21 ok rows that are not breaks, same
    first-hour bins (ATR units, the same measurement for events and placebo), long (+1) and short (−1) side.
usage (repo root): backend/.venv/bin/python research_out/morning_fwd_v1/audit.py box|swing"""
import os, sys, json
HERE = os.path.dirname(os.path.abspath(__file__)); kind = sys.argv[1]
__file__ = os.path.join(HERE, f"_frame_{kind}.py")
exec(open(__file__).read())
F = pd.read_parquet(f"{HERE}/data/fh.parquet")
sym_b = bk.B["sym"].to_numpy().astype(str); atr_b = bk.B["atr_14"].to_numpy(float); cB = np.asarray(bk.c, float)
key_b = pd.MultiIndex.from_arrays([sym_b, D])
pos = pd.MultiIndex.from_frame(F[["sym", "d"]]).get_indexer(key_b)          # row i → fh of (sym[i], D[i])
okF = pos >= 0
o1 = np.full(n, np.nan); c4 = o1.copy(); cl = o1.copy()
o1[okF], c4[okF], cl[okF] = (F[k].to_numpy(float)[pos[okF]] for k in ("o1", "c4", "cl"))
fhr = (c4 / o1 - 1) * 100; fhr[~np.isfinite(fhr) | (np.abs(fhr) > 20)] = np.nan
ii = np.arange(n); nxt = np.minimum(ii + 1, n - 1); same = (ii + 1 < E_)
fh_next = np.where(same, fhr[nxt], np.nan)                                       # entry-day first hour for row t
m2 = bk.ok & np.isfinite(fh_next)
FHm = pd.Series(fh_next[m2]).groupby(D[m2]).mean().reindex(D).to_numpy()        # keyed by row date t (entry = t+1), same for all names
fh_atr = np.where(same, (c4[nxt] - o1[nxt]) / o1[nxt] * cB / atr_b, np.nan)      # entry-day first hour in ATR units of day t
p1030 = np.where(same, c4[nxt] * cB[nxt] / cl[nxt], np.nan)
R = np.where(valid & np.isfinite(p1030), (c[jj] / p1030 - 1) * 100, np.nan)
log("FHm coverage of ok days", round(float(np.isfinite(FHm[bk.ok]).mean()), 4), "| FHm sd", round(float(np.nanstd(FHm)), 3))
sX = np.where(X.up.to_numpy(bool), 1.0, -1.0)
X["FHm"] = FHm[r]; X["fha"] = fh_atr[r] * sX; X["R"] = R[r]
X["S1030c"] = sX * (X.R - (MK[r] - X.FHm)); X["S1030o"] = sX * (X.R - MK[r])
ev_rows = np.zeros(n, bool); ev_rows[r] = True
seam_all = (cb[np.minimum(idx + 22, n)] - cb[np.maximum(idx - 20, 0)]) > 0
pl = bk.ok & ~ev_rows & np.isfinite(R) & np.isfinite(fh_atr) & np.isfinite(FHm) & ~seam_all & np.isfinite(MK)
cuts = np.nanquantile(X[(X.up) & (X.d <= "2021-12-31")].fha, [1 / 3, 2 / 3])
log("first-hour cuts (ATR units, from up breaks 2004-21)", np.round(cuts, 3), "| placebo rows", int(pl.sum()))
WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "PROD": ("2022-01-03", "2026-09-30")}
end_all = D[jj]
res = {"cuts": cuts.tolist()}
for w, (lo_, hi_) in WINS.items():
    Z = X[(X.d >= lo_) & (X.end <= hi_)].dropna(subset=["fha", "S1030c"]).copy()
    pw = pl & (D >= lo_) & (end_all <= hi_)
    for dn, upv, sg in (("up", True, 1.0), ("down", False, -1.0)):
        G = Z[Z.up == upv].copy(); G["bin"] = np.digitize(G.fha, cuts)
        G["adjc"] = G.S1030c - G.groupby("cell").S1030c.transform("mean"); G["adjo"] = G.S1030o - G.groupby("cell").S1030o.transform("mean")
        pb = np.digitize(sg * fh_atr[pw], cuts); pc_ = sg * (R[pw] - (MK[pw] - FHm[pw])); po_ = sg * (R[pw] - MK[pw])
        e_c = G.groupby("bin").S1030c.mean(); e_o = G.groupby("bin").S1030o.mean()
        p_c = pd.Series(pc_).groupby(pb).mean(); p_o = pd.Series(po_).groupby(pb).mean(); p_n = pd.Series(pb).value_counts()
        a, b = G[G.bin == 0], G[G.bin == 2]
        out = {"n": int(len(G)), "bins_n": G.bin.value_counts().sort_index().to_dict(),
               "event_raw_old": {int(k): round(float(v), 3) for k, v in e_o.items()}, "event_raw_corr": {int(k): round(float(v), 3) for k, v in e_c.items()},
               "placebo_old": {int(k): round(float(v), 3) for k, v in p_o.items()}, "placebo_corr": {int(k): round(float(v), 3) for k, v in p_c.items()},
               "placebo_n": {int(k): int(v) for k, v in p_n.sort_index().items()},
               "W_S_event_old_cell": round(float(a.adjo.mean() - b.adjo.mean()), 3), "W_S_event_corr_cell": round(float(a.adjc.mean() - b.adjc.mean()), 3),
               "W_S_placebo_old": round(float(p_o.get(0) - p_o.get(2)), 3), "W_S_placebo_corr": round(float(p_c.get(0) - p_c.get(2)), 3),
               "event_minus_placebo_corr_by_bin": {int(k): round(float(e_c.get(k) - p_c.get(k)), 3) for k in (0, 1, 2)}}
        yrs = {}
        for y in sorted(set(G.d.str[:4])):
            A_, B_ = a[a.d.str[:4] == y], b[b.d.str[:4] == y]
            if len(A_) > 20 and len(B_) > 20: yrs[y] = round(float(A_.adjc.mean() - B_.adjc.mean()), 2)
        out["W_S_event_corr_years_pos"] = f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}"
        res[f"{w}_{dn}"] = out; log(kind, w, dn, json.dumps(out, ensure_ascii=False))
json.dump(res, open(f"{HERE}/audit_{kind}.json", "w"), indent=1)
