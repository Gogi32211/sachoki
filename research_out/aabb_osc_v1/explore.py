"""AABB_OSC — user's Pine 261026_AABB_OSC ported 1:1 and DESCRIBED on 20 years (no seal, user: "ar daluqo … gaanalizo").
State of the current bar's open/close vs the BODY of the bar k back (k = 1 T, 2 H, 3 K, 5 R); value map and composite
(equal weights) exactly as the script. Outcome = hbook Book.adj (entry next open — the state is known at the close).
Halves 2004-12 / 2013-21 shown side by side; nothing is selected or sealed."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd
from hbook import HBook

NAME = ["AA", "AI", "AB", "IA", "II", "IB", "BA", "BI", "BB"]; VAL = np.array([1, -2, -4, 3, 0, -3, 4, 2, -1], float)
Bk = HBook(seed=20261118, first="2004-01-02", last="2021-09-30"); n = Bk.n; tk = Bk.tk; o, c = Bk.o, Bk.c
el = np.flatnonzero(Bk.ok); A = np.full(n, np.nan); A[el] = Bk.adj(el)


def state(k):
    ro = np.r_[np.full(k, np.nan), o[:-k]]; rc = np.r_[np.full(k, np.nan), c[:-k]]
    same = np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]; top = np.fmax(ro, rc); bot = np.fmin(ro, rc)
    z = lambda p: np.where(p > top, 0, np.where(p < bot, 2, 1))
    s = z(o) * 3 + z(c); return np.where(same & np.isfinite(top), s, -1)


S = {nm: state(k) for nm, k in (("T", 1), ("H", 2), ("K", 3), ("R", 5))}
ok = Bk.ok & np.isfinite(A) & np.all([S[x] >= 0 for x in S], axis=0)
V = {x: VAL[np.where(S[x] >= 0, S[x], 0)] for x in S}; comp = (V["T"] + V["H"] + V["K"] + V["R"]) / 4
half = np.where(Bk.D <= "2012-12-31", "A 2004-12", "B 2013-21")
F = pd.DataFrame({"adj": A[ok], "half": half[ok], "comp": comp[ok], "green": (c > o)[ok], **{x: np.array(NAME)[S[x][ok]] for x in S}})
print("bars", len(F))
out = {}
for x in ("T", "H", "K", "R"):
    t = F.groupby([x, "half"]).adj.agg(["mean", "size"]).unstack("half").round(2)
    t.columns = [f"{a}_{b[0]}" for a, b in t.columns]; t["share_%"] = (F[x].value_counts(normalize=True) * 100).round(1)
    t["value"] = [VAL[NAME.index(s)] for s in t.index]; t = t.sort_values("value", ascending=False)
    print(f"\n=== depth {x}: Book.adj by state (mean pp / n)"); print(t.to_string()); out[x] = t.reset_index().to_dict("records")
bins = [-4.01, -3, -2, -1, -0.01, 0.01, 1, 2, 3, 4.01]; F["cb"] = pd.cut(F.comp, bins)
t = F.groupby(["cb", "half"], observed=True).adj.agg(["mean", "size"]).unstack("half").round(2)
print("\n=== composite bucket"); print(t.to_string()); out["composite"] = {str(k): {f"{a}|{b}": v for (a, b), v in r.items()} for k, r in t.to_dict("index").items()}
# the sealed SWALLOW veto analogue: green bar crossing BOTH prior bodies = BA on T and H
m = (F["T"] == "BA") & (F["H"] == "BA")
lst = F[m].groupby("half").adj.agg(["mean", "size"]).round(2); print("\n=== T=BA & H=BA (≈ LST|UP green double swallow)"); print(lst.to_string())
cor = pd.DataFrame({x: V[x][ok] for x in V}).corr().round(2); print("\n=== correlation of the four depth values"); print(cor.to_string())
json.dump({"by_depth": out, "lst_like": lst.reset_index().to_dict("records"), "corr": cor.to_dict()}, open(f"{H}/explore.json", "w"), indent=1, default=str)
