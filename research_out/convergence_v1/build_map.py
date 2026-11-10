"""🤝 CONVERGENCE_V1 map builder (descriptive, outcome-free). Reads bar_signals JSON files (one per ticker, /api/bar_signals ... bars=750)
from a directory and writes backend/convergence_map.json + research_out/convergence_v1/MAP.md.
usage (repo root): backend/.venv/bin/python research_out/convergence_v1/build_map.py <dir_with_ticker_json>"""
import json, glob, os, sys, collections, datetime
import numpy as np, pandas as pd
from scipy import sparse
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(ROOT, "backend"))
from convergence import acts, atoms_of, state, MAP_PATH  # noqa: E402

SIDE_X, MERGE_LIFT, MIN_FIRES = 1.5, 1.8, 100
recs = []
files = sorted(glob.glob(os.path.join(sys.argv[1], "*.json")))
for fn in files:
    try:
        B = json.load(open(fn))
    except Exception:
        continue
    if not isinstance(B, list) or len(B) < 100 or not isinstance(B[0], dict) or "close" not in B[0]:
        continue
    A = acts(B); rsi, dd = state(B)
    for t, b in enumerate(B):
        if np.isfinite(rsi[t]) and np.isfinite(dd[t]):
            recs.append((os.path.basename(fn)[:-5], b["date"][:10], rsi[t], dd[t], atoms_of(b, A[t])))
R = pd.DataFrame(recs, columns=["tk", "d", "rsi", "dd", "atoms"])
rsi_cuts = np.quantile(R.rsi, np.linspace(0.1, 0.9, 9)).round(3).tolist(); dd_cuts = np.quantile(R.dd, np.linspace(0.1, 0.9, 9)).round(5).tolist()
R["rq"] = np.digitize(R.rsi, rsi_cuts); R["dq"] = np.digitize(R.dd, dd_cuts); R["s"] = R.rq * 10 + R.dq
cnt = collections.Counter(a for s in R.atoms for a in s)
ATOMS = sorted(a for a, n in cnt.items() if n >= MIN_FIRES); col = {a: j for j, a in enumerate(ATOMS)}
ri, ci = zip(*[(r, col[a]) for r, s in enumerate(R.atoms) for a in s if a in col])
M = sparse.csr_matrix((np.ones(len(ri), np.float32), (ri, ci)), shape=(len(R), len(ATOMS)))
fr = np.asarray(M.mean(0)).ravel()
Z = {"bottom": ((R.rq <= 2) & (R.dq <= 2)).to_numpy(), "top": ((R.rq >= 7) & (R.dq >= 7)).to_numpy()}
S = R.s.to_numpy(); n_s = np.bincount(S, minlength=100)
out = {"built": datetime.datetime.now().isoformat(timespec="seconds"), "tickers": int(R.tk.nunique()), "bars": int(len(R)),
       "range": [R.d.min(), R.d.max()], "rsi_cuts": rsi_cuts, "dd_cuts": dd_cuts,
       "rule": f"side ≥ {SIDE_X}× base rate in the zone; rows merged when conditional lift ≥ {MERGE_LIFT} (average linkage); atoms ≥ {MIN_FIRES} fires"}
md = [f"# 🤝 CONVERGENCE_V1 map — {out['tickers']} tickers, {out['bars']:,} bars, {out['range'][0]} … {out['range'][1]}", "", out["rule"], ""]
for side, zm in Z.items():
    fz = np.asarray(M[zm].mean(0)).ravel(); x = fz / np.maximum(fr, 1e-9)
    sel = [a for a, xx in zip(ATOMS, x) if xx >= SIDE_X]
    rows = sorted({a.split(":")[0] for a in sel})
    VR = {rw: (M[:, [col[a] for a in sel if a.split(":")[0] == rw]].sum(1).A1 > 0) for rw in rows}
    V = np.column_stack([VR[r] for r in rows]).astype(float)
    P = np.vstack([np.bincount(S, V[:, j], 100) / np.maximum(n_s, 1) for j in range(len(rows))]).T
    O = V.T @ V; E = (P * n_s[:, None]).T @ P
    L = O / np.maximum(E, 1e-9); np.fill_diagonal(L, np.nan)
    groups = [[j] for j in range(len(rows))]
    while True:
        best, pair = MERGE_LIFT, None
        for i in range(len(groups)):
            for k in range(i + 1, len(groups)):
                m = np.nanmean([L[a, b] for a in groups[i] for b in groups[k]])
                if m >= best:
                    best, pair = m, (i, k)
        if not pair:
            break
        groups[pair[0]] += groups[pair[1]]; groups.pop(pair[1])
    voters = []
    for g in sorted(groups, key=lambda g: -V[:, g].any(1).mean()):
        rr = [rows[j] for j in g]; vv = V[:, g].any(1)
        rate = (np.bincount(S, vv.astype(float), 100) / np.maximum(n_s, 1)).round(4)
        rate = np.where(n_s > 0, rate, float(vv.mean()))
        name = rr[0] if len(rr) == 1 else "+".join(rr)
        voters.append({"name": name, "rows": rr, "atoms": sorted(a for a in sel if a.split(":")[0] in rr), "share": round(float(vv.mean()), 4),
                       "rate": [round(float(r), 4) for r in rate]})
    off = sorted({a.split(":")[0] for a in ATOMS} - set(rows))
    pairs = [L[i, k] for i in range(len(rows)) for k in range(i + 1, len(rows)) if np.isfinite(L[i, k])]
    Kc = sum(V[:, g].any(1).astype(float) for g in groups); EXPc = sum(np.asarray(v["rate"])[S] for v in voters); SURc = Kc - EXPc
    pc = {f"p{q}": round(float(np.percentile(SURc, q)), 2) for q in (50, 80, 90, 95, 99)}
    out[side] = {"voters": voters, "rows_without_side_atoms": off, "median_row_lift": round(float(np.median(pairs)), 3), "sur_pct": pc}
    md += [f"SUR percentiles ({side}): {pc}", ""]
    md += [f"## {side} — {len(voters)} voters from {len(rows)} rows (median conditional lift between rows {np.median(pairs):.2f})", "",
           "| voter | rows | side atoms | fires on % of bars |", "|---|---|---|---|"]
    md += [f"| {v['name']} | {', '.join(v['rows'])} | {len(v['atoms'])} | {v['share'] * 100:.1f} |" for v in voters]
    md += ["", f"Rows with no {side} atoms: {', '.join(off)}", ""]
json.dump(out, open(MAP_PATH, "w"), ensure_ascii=False, indent=0)
open(os.path.join(H, "MAP.md"), "w").write("\n".join(md))
print("\n".join(md))
