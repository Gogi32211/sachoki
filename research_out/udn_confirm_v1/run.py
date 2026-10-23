"""UDN_CONFIRM_V1 — U as long confirmation, DN as long veto, on EDGE fires and ▽△ rev+RS anchors (k=4). See spec.json."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, R, log

LVL = 100 - 5 / 4
Bk = Book(); rng = Bk.rng; D = Bk.D
F = edge_fires(); i = Bk.index_of(F.ticker, F.d); E = np.unique(i[np.isfinite(i)].astype(np.int64)); E = E[Bk.ok[E]]
AN = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "v", "rs"])
AN = AN[(AN.v == "rev") & AN.rs.fillna(False).astype(bool)]
j = Bk.index_of(AN.ticker, AN.date.astype(str).str[:10]); A = np.unique(j[np.isfinite(j)].astype(np.int64)); A = A[Bk.ok[A]]
log("EDGE fires", len(E), "· ANAT anchors", len(A))
adjE = Bk.adj(E); adjA = Bk.adj(A)


def first_u(ix):
    q = np.full(len(ix), -1, np.int64)
    for k in range(1, 6):
        c = ix + k; valid = (q < 0) & (c < Bk.ends_of[ix])
        cc = np.where(valid, c, 0); hit = valid & Bk.u_now[cc] & (cc + 61 < Bk.ends_of[cc])
        q[hit] = c[hit]
    return q


def contrast(ix, adj, flag):
    d = D[ix]; out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w); lvl = LVL if nm == "VERIFY" else 95
        out[nm] = dict(diff_ci=ci_diff(rng, adj[m & flag], d[m & flag], adj[m & ~flag], d[m & ~flag], lvl),
                       with_=ci_mean(rng, adj[m & flag], d[m & flag]), without=ci_mean(rng, adj[m & ~flag], d[m & ~flag]),
                       n_with=int((m & flag).sum()), n_without=int((m & ~flag).sum()))
    mv = window(d, VERIFY)
    out["VERIFY_years"] = {y: round(float(np.nanmean(adj[mv & flag & (d.astype("U4") == y)]) - np.nanmean(adj[mv & ~flag & (d.astype("U4") == y)])), 3)
                           for y in ("2024", "2025", "2026")}
    out["VERIFY_bands"] = {lab: ci_diff(rng, adj[mv & flag & (Bk.band[ix] == b)], d[mv & flag & (Bk.band[ix] == b)],
                                        adj[mv & ~flag & (Bk.band[ix] == b)], d[mv & ~flag & (Bk.band[ix] == b)])
                           for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
    return out


def wait_test(ix, adj_now):
    q = first_u(ix); got = q >= 0
    adj_w = np.full(len(ix), np.nan); adj_w[got] = Bk.adj(q[got])
    diff = adj_w - adj_now; d = D[ix]; out = {"share_u_within_5": round(float(got.mean()), 3)}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w) & got; lvl = LVL if nm == "VERIFY" else 95
        out[nm] = dict(paired_ci=ci_mean(rng, diff[m], d[m], lvl), wait=ci_mean(rng, adj_w[m], d[m]), now_same=ci_mean(rng, adj_now[m], d[m]),
                       now_no_u=ci_mean(rng, adj_now[window(d, w) & ~got], d[window(d, w) & ~got]), n=int(m.sum()))
    mv = window(d, VERIFY) & got
    out["VERIFY_years"] = {y: round(float(np.nanmean(diff[mv & (d.astype("U4") == y)])), 3) for y in ("2024", "2025", "2026")}
    return out


def verdict(mine_pt, ver_ci, yrs):
    s = np.sign(ver_ci[0]); excl = (ver_ci[1] > 0) or (ver_ci[2] < 0)
    same = np.sign(mine_pt) == s; ny = sum(1 for v in yrs.values() if v is not None and np.sign(v) == s)
    return dict(PASS=bool(excl and same and ny >= 2), direction="+" if s > 0 else "−", mine_same_sign=bool(same), verify_ci_excludes_0=bool(excl), years_same_sign=ny)


res = {"seal": SEAL, "n_edge": len(E), "n_anat": len(A)}
res["A1"] = contrast(E, adjE, Bk.u3[E]); res["B1"] = contrast(E, adjE, Bk.dn3[E])
res["A2"] = wait_test(E, adjE); res["A3"] = wait_test(A, adjA)
for t in ("A1", "B1"):
    r = res[t]; r["verdict"] = verdict(r["MINE"]["diff_ci"][0], r["VERIFY"]["diff_ci"], r["VERIFY_years"])
for t in ("A2", "A3"):
    r = res[t]; r["verdict"] = verdict(r["MINE"]["paired_ci"][0], r["VERIFY"]["paired_ci"], r["VERIFY_years"])
log("tests done")

# descriptive: every code on all eligible bars
ok = np.flatnonzero(Bk.ok); adj_all = Bk.adj(ok)
r20 = Bk.c[ok + 20] / Bk.o[ok + 1] - 1
g = pd.DataFrame({"d": D[ok], "b": Bk.band[ok], "q": Bk.aq(ok), "r20": r20 * 100})
g["a20"] = g.r20 - g.groupby(["d", "b", "q"]).r20.transform("mean"); g["adj"] = adj_all
g["u"] = Bk.B.u.to_numpy()[ok]; g["dn"] = Bk.B.dn.to_numpy()[ok]; g["un"] = Bk.B.un.to_numpy()[ok]; g["dnn"] = Bk.B.dnn.to_numpy()[ok]
g["ver"] = g.d >= VERIFY[0]
desc = {}
for col in ("u", "dn", "un", "dnn"):
    t = g[g[col].astype(str).isin([""]) == False].groupby([col, "ver"]).agg(n=("adj", "size"), book_adj=("adj", "mean"), a20=("a20", "mean")).round(3)
    desc[col] = {f"{k[0]}|{'VER' if k[1] else 'MINE'}": v for k, v in t.to_dict("index").items()}
res["descriptive_codes"] = desc
res["base_all_bars"] = dict(book_adj=round(float(np.nanmean(adj_all)), 3), n=len(ok))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for t in ("A1", "A2", "A3", "B1"):
    r = res[t]; print(f"\n## {t}  verdict {r['verdict']}")
    for k, v in r.items():
        if k != "verdict": print(f"   {k}: {v}")
print("\n## codes (book_adj / a20 by window)")
for col in ("u", "dn", "un", "dnn"):
    for k, v in sorted(desc[col].items()): print(f"   {col:3s} {k:12s} n {v['n']:>7}  book {v['book_adj']:+.2f}  a20 {v['a20']:+.2f}")
