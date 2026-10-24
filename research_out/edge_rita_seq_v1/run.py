"""EDGE_RITA_SEQ_V1 — Edge fire (bottom) then a RITA entry code within 10 bars (exit from the bottom). k=3. See spec.json.
usage: backend/.venv/bin/python research_out/edge_rita_seq_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, log

ENTRY = ["LBR", "BRK", "BCONT", "TCE", "TCBR", "PCONT", "BR"]
LVL = 100 - 2 * 100 * 0.05 / 3
Bk = Book(seed=20261025); rng = Bk.rng; n = Bk.n; tk = Bk.tk; D = Bk.D

E = edge_fires(); E["i"] = Bk.index_of(E.ticker, E.d); E = E[E.i.notna()]
edge = np.zeros(n, bool); edge[E.i.astype(np.int64).to_numpy()] = True
S = pd.read_parquet(os.path.join(R, "data", "rita_signals.parquet"))
S["i"] = Bk.index_of(S.ticker, S.date); S = S[S.i.notna()].copy(); S["i"] = S.i.astype(np.int64)
first_code = np.full(n, "", dtype=object); ritacode = np.zeros(n, bool); codes_at = {}
for i, c in zip(S.i.to_numpy(), S.rita):
    cs = [x for x in ENTRY if x in c.split()]
    if cs:
        ritacode[i] = True; first_code[i] = cs[0]; codes_at[i] = cs
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]
tick_start = np.repeat(start, np.diff(np.r_[start, n]))
adj_cache = {}


def adj(ix):
    ix = np.asarray(ix, np.int64); need = [i for i in ix if i not in adj_cache]
    if need:
        v = Bk.adj(np.array(need, np.int64))
        adj_cache.update(zip(need, v))
    return np.array([adj_cache[i] for i in ix])


def sequences(W):
    pairs = []
    for i in np.flatnonzero(edge):
        for j in range(i + 1, min(i + 1 + W, n)):
            if tk[j] != tk[i]:
                break
            if ritacode[j]:
                pairs.append((i, j)); break
    return pd.DataFrame(pairs, columns=["i", "j"])


def summarize(x, d, lvl=95):
    out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w)
        out[nm] = ci_mean(rng, x[m], d[m], lvl if nm == "VERIFY" else 95) + [int(m.sum())]
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["years"] = {y: round(float(np.nanmean(x[mv & (y4 == y)])), 3) for y in ("2024", "2025", "2026") if (mv & (y4 == y)).any()}
    return out


def passed(o):
    v, mi = o["VERIFY"], o["MINE"]
    return bool(v[0] >= 1.0 and v[1] > 0 and mi[0] > 0 and sum(z > 0 for z in o["years"].values()) >= 2)


RES = {"seal": SEAL}
P = sequences(10)
P = P[Bk.ok[P.j.to_numpy()]].reset_index(drop=True)
RES["share_edge_followed_10"] = round(float(len(P.i.unique()) / max(1, edge.sum())), 4)
J = P.drop_duplicates("j")
xj = adj(J.j.to_numpy()); dj = D[J.j.to_numpy()]; ok = np.isfinite(xj)
RES["T1"] = summarize(xj[ok], dj[ok], LVL); RES["T1"]["PASS"] = passed(RES["T1"])
log("T1 sequence events", int(ok.sum()), RES["T1"])

# T2: RITA entry bars with a prior Edge (j-10..j-1) vs with no Edge in j-10..j
rj = np.flatnonzero(ritacode & Bk.ok)
prior = np.zeros(len(rj), bool); none = np.zeros(len(rj), bool)
for k, j in enumerate(rj):
    lo = max(tick_start[j], j - 10)
    pe = edge[lo:j].any(); prior[k] = pe; none[k] = (not pe) and (not edge[j])
xr = adj(rj); dr = D[rj]; fc = first_code[rj]
t2 = {}
for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    m = window(dr, w) & np.isfinite(xr) & (prior | none)
    y = xr[m] - pd.Series(xr[m]).groupby(fc[m]).transform("mean").to_numpy()
    f = prior[m]; d_ = dr[m]
    t2[nm] = ci_diff(rng, y[f], d_[f], y[~f], d_[~f], LVL if nm == "VERIFY" else 95) + [int(f.sum()), int((~f).sum())]
    if nm == "VERIFY":
        y4 = d_.astype("U4")
        t2["years"] = {yy: round(float(y[f & (y4 == yy)].mean() - y[~f & (y4 == yy)].mean()), 3) for yy in ("2024", "2025", "2026")}
t2["PASS"] = passed(t2); RES["T2"] = t2
log("T2", t2)

# T3: paired, waiting for RITA (entry at j) minus buying the Edge fire (entry at i)
Pi = P.drop_duplicates("i")
Pi = Pi[Bk.ok[Pi.i.to_numpy()]]
dif = adj(Pi.j.to_numpy()) - adj(Pi.i.to_numpy()); di = D[Pi.i.to_numpy()]; ok3 = np.isfinite(dif)
RES["T3"] = summarize(dif[ok3], di[ok3], LVL); RES["T3"]["PASS"] = passed(RES["T3"])
RES["T3"]["edge_entry_mean_verify"] = round(float(np.nanmean(adj(Pi.i.to_numpy())[window(di, VERIFY)])), 3)
RES["T3"]["rita_entry_mean_verify"] = round(float(np.nanmean(adj(Pi.j.to_numpy())[window(di, VERIFY)])), 3)
log("T3", RES["T3"])

# descriptive
desc = {}
for W in (5, 20):
    Q = sequences(W); Q = Q[Bk.ok[Q.j.to_numpy()]].drop_duplicates("j")
    x = adj(Q.j.to_numpy()); d = D[Q.j.to_numpy()]; m = np.isfinite(x)
    desc[f"T1_window_{W}"] = summarize(x[m], d[m])
desc["by_code"] = {}
for c in ENTRY:
    sel = np.array([c in codes_at.get(j, []) for j in J.j.to_numpy()])
    if sel.sum() > 50:
        desc["by_code"][c] = summarize(xj[sel & ok], dj[sel & ok])
kk = (J.j - J.i).to_numpy()
desc["by_k"] = {int(k): [round(float(np.nanmean(xj[(kk == k) & ok & window(dj, VERIFY)])), 3), int(((kk == k) & ok & window(dj, VERIFY)).sum())]
                for k in range(1, 11)}
bnd = Bk.band[J.j.to_numpy()]
desc["bands_verify"] = {lab: round(float(np.nanmean(xj[(bnd == b) & ok & window(dj, VERIFY)])), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
RES["descriptive"] = desc
p = [RES[k]["PASS"] for k in ("T1", "T2", "T3")]
RES["verdict"] = "FORWARD_CANDIDATE" if any(p) else "NULL"
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps({k: RES[k] for k in ("verdict", "share_edge_followed_10", "T1", "T2", "T3")}, indent=1, default=str))
print(json.dumps(desc, indent=1, default=str)[:3000])
