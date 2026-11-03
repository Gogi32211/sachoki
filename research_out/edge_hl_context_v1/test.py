"""EDGE_HL_CONTEXT_V1 — the sealed test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/edge_hl_context_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert len(sys.argv) > 1 and SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                                # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2
bk = Book21(first="2004-01-02", last="2021-09-30"); n = bk.n
el = bk.ok & np.isfinite(bk.A2)


@njit(cache=True)
def context(l, starts, ends):
    """ctx[t] = type of the most recent pivot low confirmed by t (p + 3 <= t): 1 = LL, 2 = HL, 0 = none yet."""
    ctx = np.zeros(len(l), np.int8)
    for s, e in zip(starts, ends):
        prev = -1.0; cur = 0
        for t in range(s, e):
            p = t - 3
            if p >= s + 3 and p < e - 3:
                ok = True
                for j in range(p - 3, p + 4):
                    if l[j] < l[p]:
                        ok = False; break
                if ok:
                    if prev > 0:
                        cur = 2 if l[p] > prev else 1
                    prev = l[p]
            ctx[t] = cur
    return ctx


st_ = np.asarray(bk.starts, np.int64); en_ = np.r_[st_[1:], n].astype(np.int64)
CTX = context(bk.l.astype(float), st_, en_)
F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")], ignore_index=True)
F["row"] = bk.rows_of("sym", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
F = F[F.row >= 0]; F = F[el[F.row.to_numpy()]].copy()
F["ctx"] = CTX[F.row]; F["A2"] = bk.A2[F.row]; F["y"] = F.d.astype(str).str[:4]
F["x"] = F.A2 - F.groupby(["setup", "y"]).A2.transform("mean")
log("fires", len(F), "context share", F.ctx.value_counts(normalize=True).round(3).to_dict())
F = F[F.ctx > 0]
E = F.groupby("row").agg(x=("x", "mean"), ctx=("ctx", "first"), nset=("setup", "size")).reset_index()
r = E.row.to_numpy(np.int64)
W = {w: bk.in_window(r, *WIN[w]) for w in ("MINE", "VERIFY")}
D = bk.D[r]; TK = bk.tk[r]; X = E.x.to_numpy()


def stats(m):
    x = X[m]
    if len(x) == 0:
        return {"n": 0}
    return {"n": int(len(x)), "days": int(len(np.unique(D[m]))), "tickers": int(len(np.unique(TK[m]))), "mean": round(float(x.mean()), 3),
            "median": round(float(np.median(x)), 3)}


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
for arm, c, side in (("H1_HL_CONTEXT_BOOST", 2, +1), ("H2_LL_CONTEXT_VETO", 1, -1)):
    ev = (E.ctx.to_numpy() == c)
    mine = stats(ev & W["MINE"]); ver = stats(ev & W["VERIFY"])
    stop = mine.get("n", 0) == 0 or (side * mine["mean"] < 0.25)
    m = ev & (W["MINE"] | W["VERIFY"])
    vv = verdict_v2(X[m], D[m], TK[m], ALPHA, mine_sign=mine.get("mean", 0) or 0, side=side)
    rec = {"first_test_MINE": mine.get("mean"), "STOP": bool(stop), "MINE": mine, "VERIFY": ver, "pooled": vv,
           "verdict": "NULL (STOP)" if stop else vv["verdict"],
           "yearly": pd.Series(X[m]).groupby(pd.Series(D[m]).str[:4]).mean().round(2).to_dict(),
           "bands": {b: stats(m & (bk.band[r] == i)) for i, b in enumerate(("$8-21", "$21-89", ">=$89"))}}
    res["tests"][arm] = rec
    log(arm, "MINE", mine, "VERIFY", ver, "→", rec["verdict"], vv)
rows = []
for s, g in F.groupby("setup"):
    if len(g) < 300:
        continue
    hl = g[g.ctx == 2]; ll = g[g.ctx == 1]
    rows.append({"setup": s, "n": len(g), "HL_ctx_%": round(len(hl) / len(g) * 100, 1), "A2_HL": round(hl.A2.mean(), 2) if len(hl) >= 30 else None,
                 "A2_LL": round(ll.A2.mean(), 2) if len(ll) >= 30 else None})
res["descriptive"]["per_setup"] = rows
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
T = pd.DataFrame(rows).sort_values("n", ascending=False)
print(T.head(45).to_string(index=False))
log("done")
