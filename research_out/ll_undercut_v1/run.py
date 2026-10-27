"""LL_UNDERCUT_V1 — buy the LL undercut after a confirmed wave-1 top once price closes back above the LL, Protocol v2 (spec.json).
The trade engine, the same-stop control and evaluate() are taken verbatim from ll_hl_wave2_v1/run.py.
usage: backend/.venv/bin/python research_out/ll_undercut_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd, duckdb
from numba import njit
from book2 import Book2, S_

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
K = 3; AF, AC = 0.05 / K, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + K); NB, MB = 5000, 20
SRC = open(f"{RO}/ll_hl_wave2_v1/run.py").read()
exec(SRC[SRC.index("@njit(cache=False)\ndef sim_one"):SRC.index("el = np.flatnonzero")])     # sim_one, sim_events, ctrl_mean
exec(SRC[SRC.index("def block_W"):SRC.index("F = CA[CA[")])                                    # block_W, evaluate

X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
  SELECT ticker, CAST(date AS VARCHAR)[:10] d, high h, low l, close cl, coalesce(swing_type_3,'') sw, coalesce(is_pivot_high_3,0) ph
  FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
tk = X.ticker.to_numpy(); D = X.d.to_numpy(); xh, xl, xc = (X[k].to_numpy(float) for k in ("h", "l", "cl")); sw = X.sw.to_numpy()
tid = pd.factorize(tk)[0].astype(np.int64)


@njit(cache=False)
def scan(tid, h, l, c, isLL, ph, isTop):
    n = len(tid); nph = np.full(n + 1, -1); out = []
    for i in range(n - 1, -1, -1):
        nph[i] = i if ph[i] else (nph[i + 1] if i + 1 < n and tid[i + 1] == tid[i] else -1)
    for a in range(n):
        if not isLL[a] or a + 1 >= n or tid[a + 1] != tid[a]: continue
        hh = nph[a + 1]
        if hh < 0 or not isTop[hh]: continue
        mx = -1.0; p = hh + 1
        while p < n and tid[p] == tid[a] and p <= hh + 60:
            mx = max(mx, h[p])
            if mx >= h[hh]: break
            if p >= hh + 3 and l[p] < l[a]:
                if c[p] > l[a]:
                    out.append((a, hh, p, p, 1, p))                         # S1: event bar = u, stop index range u..u
                else:
                    for r in range(p + 1, min(p + 4, n)):
                        if tid[r] != tid[a]: break
                        if c[r] > l[a]:
                            out.append((a, hh, p, r, 2, r)); break
                break
            p += 1
    return out


C = np.array(scan(tid, xh, xl, xc, sw == "LL", X.ph.to_numpy().astype(bool), np.isin(sw, ["HH", "LH"])), dtype=np.int64)
E = pd.DataFrame(C, columns=["a", "hh", "u", "r", "kind", "ev"]); E["d"] = D[E.ev]; E["tk"] = tk[E.ev]; E["H1"] = sw[E.hh]
log(f"undercut events {len(E):,} · S1 {(E.kind == 1).sum():,} · S2 {(E.kind == 2).sum():,}")

Bk = Book2(seed=20261208, first="2004-01-02", last="2020-12-31")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
look = lambda ix: pos.reindex(pd.MultiIndex.from_arrays([tk[ix], D[ix]])).to_numpy()
for c_, src in (("ii", "ev"), ("ia", "a"), ("ih", "hh"), ("iu", "u")): E[c_] = look(E[src].to_numpy())
E = E[E[["ii", "ia", "ih", "iu"]].notna().all(1)].copy(); E[["ii", "ia", "ih", "iu"]] = E[["ii", "ia", "ih", "iu"]].astype(np.int64)
E = E[(E.ii - E.iu) == (E.ev - E.u)]                                             # contiguous mapping between DB and Book rows
E = E[Bk.ok[E.ii.to_numpy()]].copy(); ii = E.ii.to_numpy()
stop_lvl = np.array([Bk.l[u:i + 1].min() for u, i in zip(E.iu.to_numpy(), ii)])
ent = Bk.o[ii + 1] * (1 + S_); keep = Bk.o[ii + 1] > stop_lvl
E["risk"] = np.minimum(1 - stop_lvl / ent, 0.15); E["depth_atr"] = (Bk.l[E.ia.to_numpy()] - Bk.l[E.iu.to_numpy()]) / (Bk.atrp[E.iu.to_numpy()] * Bk.c[E.iu.to_numpy()])
E = E[keep].copy(); ii = E.ii.to_numpy()
E["win"] = np.where(Bk.in_window(ii, *W["MINE"]), "M", np.where(Bk.in_window(ii, *W["VERIFY"]), "V", ""))
E = E[E.win != ""].reset_index(drop=True); ii = E.ii.to_numpy().astype(np.int64); E["y"] = E.d.str[:4]
log("eligible", E.groupby(["kind", "win"]).size().to_dict())

el = np.flatnonzero(Bk.ok); cell = pd.MultiIndex.from_arrays([Bk.D[el], Bk.band[el], Bk.aq(el)])
cid, _ = pd.factorize(cell); members = el[np.argsort(cid, kind="stable")].astype(np.int64); offs = np.r_[0, np.cumsum(np.bincount(cid))].astype(np.int64)
cell_of = np.full(Bk.n, -1, np.int64); cell_of[el] = cid
risk = E.risk.to_numpy(float); R_ev, stopped = sim_events(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, ii, Bk.ends_of, risk, S_)
R_ct = ctrl_mean(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.ends_of, members, offs, cell_of[ii], risk, S_); log("events + same-stop controls done")
E["ret"] = R_ev * 100; E["ctrl"] = R_ct * 100; E["A"] = E.ret - E.ctrl; E["stopped"] = stopped.astype(bool); E["R_mult"] = R_ev / risk
H1hi = Bk.h[E.ih.to_numpy()]; jend = Bk.ends_of[ii]
E["broke_w1_top"] = [bool((Bk.h[b + 1:min(b + 61, je)] > hv).any()) for b, je, hv in zip(ii, jend, H1hi)]
WV = pd.read_parquet(f"{RO}/ll_hl_wave2_v1/events.parquet"); WV = WV[WV["first"] == 1]

R = {"seal": SEAL, "tests": {}}
R["tests"]["S1"] = evaluate("S1 same-bar reclaim", E[E.kind == 1], None, 20261208)
R["tests"]["S2"] = evaluate("S2 reclaim in 1-3 bars", E[E.kind == 2], None, 20261218)
R["tests"]["S3"] = evaluate("S3 undercut - wave-2 early", E, WV, 20261228)


def desc(df):
    return {"n": int(len(df)), "A_s": round(float(df.A.mean()), 3), "ret_mean": round(float(df.ret.mean()), 3), "ret_median": round(float(df.ret.median()), 3),
            "ctrl_mean": round(float(df.ctrl.mean()), 3), "stop_hit_%": round(float(df.stopped.mean() * 100), 1), "broke_w1_top_60b_%": round(float(df.broke_w1_top.mean() * 100), 1),
            "R_mean": round(float(df.R_mult.mean()), 3), "risk_median_%": round(float(df.risk.median() * 100), 2), "win_%": round(float((df.ret > 0).mean() * 100), 1)}


band = np.array(["$8-21", "$21-89", "$89+"]); E["band"] = band[Bk.band[ii]]
E["db"] = pd.cut(E.depth_atr, [-1e9, 0.5, 1.0, 1e9], labels=["<0.5ATR", "0.5-1ATR", ">1ATR"])
R["descriptive"] = {w: {**{f"S{k}": desc(E[(E.win == w) & (E.kind == k)]) for k in (1, 2)},
                        **{f"S{k}_{t}": desc(E[(E.win == w) & (E.kind == k) & (E.H1 == t)]) for k in (1, 2) for t in ("HH", "LH")},
                        **{f"all_{b}": desc(E[(E.win == w) & (E.band == b)]) for b in band},
                        **{f"all_depth_{x}": desc(E[(E.win == w) & (E.db == x)]) for x in ("<0.5ATR", "0.5-1ATR", ">1ATR")}} for w in ("M", "V")}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); E.to_parquet(f"{H}/events.parquet", index=False)
for w in ("M", "V"):
    print(f"\n── descriptive {'MINE' if w == 'M' else 'VERIFY'}"); print(pd.DataFrame(R["descriptive"][w]).T.to_string())
log("done", {k: v["verdict"] for k, v in R["tests"].items()})
