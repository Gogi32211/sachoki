"""PULLBACK_ENTRY_V1 — POST-HOC magnitude audit (run after the sealed test; not part of the seal). usage: backend/.venv/bin/python research_out/pullback_entry_v1/audit.py"""
import sys
src = open("/Users/sachoki/Desktop/sachoki-desktop/research_out/pullback_entry_v1/test.py").read()
src = src[:src.index("out = {")]
sys.argv = ["x", "c543bcf8e5227546"]
__file__ = "/Users/sachoki/Desktop/sachoki-desktop/research_out/pullback_entry_v1/test.py"
exec(compile(src, "test_pre", "exec"))
sym = bk.B["sym"].to_numpy() if "sym" in bk.B.columns else tk

def plac(b0, ent, S, T, at, spct, tr):
    dec_row = b0 - 1
    ek = dayi[dec_row].astype(np.int64) * 15 + bk.band[dec_row] * 5 + bk.aq(dec_row)
    lo_ = np.searchsorted(ks, ek, "left"); hi_ = np.searchsorted(ks, ek, "right")
    rng = np.random.default_rng(20261124); dS = (ent - S) / at; dT = (T - ent) / at
    pb, pE, pS, pT, pidx = [], [], [], [], []
    for x in np.flatnonzero(tr):
        cand = rs_[lo_[x]:hi_[x]]; cand = cand[tk[cand] != tk[b0[x]]]
        if len(cand) == 0: continue
        for cr in rng.choice(cand, size=K, replace=True):
            e2 = bk.o[cr + 1]; a2 = bk.atrp[cr] * bk.c[cr]
            pb.append(cr + 1); pE.append(e2); pS.append(e2 * (1 - spct) if spct else e2 - dS[x] * a2); pT.append(e2 + dT[x] * a2); pidx.append(x)
    pb, pE, pS, pT, pidx = (np.array(z) for z in (pb, pE, pS, pT, pidx))
    Rp, _, kp = trade(bk.o, bk.h, bk.l, bk.c, bk.ends_of, pb, pE, pS, pT, np.zeros(len(pb), bool), HZN, COST)
    okp = kp > 0; s_ = np.bincount(pidx[okp], Rp[okp], len(b0)); n_ = np.bincount(pidx[okp], minlength=len(b0))
    Rpl = np.full(len(b0), np.nan); Rpl[n_ > 0] = s_[n_ > 0] / n_[n_ > 0]; return Rpl

def run(b0, ent, S, T, ib, at, spct):
    R, Pc, kind = trade(bk.o, bk.h, bk.l, bk.c, bk.ends_of, b0, ent, S, T, ib, HZN, COST); tr = kind > 0
    Rpl = plac(b0, ent, S, T, at, spct, tr); pair = tr & np.isfinite(Rpl)
    endb = D[np.minimum(b0 + HZN, bk.ends_of[np.maximum(b0, 0)] - 1)]
    Wv = {w: (D[b0] >= a) & (endb <= b) for w, (a, b) in WIN.items()}
    return R, Pc, kind, Rpl, pair, Wv

def line(tag, R, Rpl, pair, Wv, Pc=None, extra=None):
    s = []
    for w in WIN:
        m = pair & Wv[w] if extra is None else pair & Wv[w] & extra
        s.append(f"{w} n {m.sum()} R {np.nanmean(R[m]):+.3f} pl {np.nanmean(Rpl[m]):+.3f} Δ {np.nanmean(R[m] - Rpl[m]):+.3f}" + (f" pct {np.nanmean(Pc[m])*100:+.2f}" if Pc is not None else ""))
    print(tag, "|", " · ".join(s), flush=True)

# 1. who makes the +9 % in 2004-12
b0, ent, S, T, ib, at, sp = V["B3"]
R, Pc, kind, Rpl, pair, Wv = run(b0, ent, S, T, ib, at, sp)
m = pair & Wv["MINE"]; idx = np.flatnonzero(m)[np.argsort(-Pc[m])[:12]]
print("B3 MINE top trades by %:")
for i in idx:
    print("   ", sym[b0[i]], D[b0[i]], "fill", round(ent[i], 2), "target", round(T[i], 2), "R", round(R[i], 1), "pct", round(Pc[i] * 100), "%", "kind", kind[i])
print("B3 MINE pct share from top-20 trades:", round(np.sort(Pc[m])[-20:].sum() / Pc[m].sum() * 100, 1), "% | median pct", round(np.median(Pc[m]) * 100, 2), "| median R", round(np.median(R[m]), 3))
sane = T / ent < 3
line("B3 target < 3× fill", R, Rpl, pair, Wv, Pc, sane)
for nm in ("B5", "B7", "BATR"):
    b0_, ent_, S_, T_, ib_, at_, sp_ = V[nm]; R_, Pc_, k_, Rpl_, pair_, Wv_ = run(b0_, ent_, S_, T_, ib_, at_, sp_)
    line(f"{nm} target < 3× fill", R_, Rpl_, pair_, Wv_, Pc_, T_ / ent_ < 3)
# 2. touch-only vs trade-through fills (B ATR)
b0, ent, S, T, ib, at, sp = V["BATR"]; R, Pc, kind, Rpl, pair, Wv = run(b0, ent, S, T, ib, at, sp)
touch = bk.l[b0] > ent - 0.05 * at
print("BATR touch-only share (low within 0.05 ATR of the fill):", round(touch[pair].mean() * 100, 1), "%")
line("BATR touch-only", R, Rpl, pair, Wv, None, touch); line("BATR trade-through", R, Rpl, pair, Wv, None, ~touch)
cup = bk.c[b0] > ent
print("BATR fill bar closes above the fill:", round(cup[pair].mean() * 100, 1), "%")
# 3. entry at the next open after the touch (same entry mechanics as the placebo)
for nm, mk in (("B", mB), ("Bp", mBp)):
    j = jB[mk]; okn = j + 1 < bk.ends_of[j]; j = j[okn]; e = bk.o[j + 1]; a = atr[mk][okn]; Tn = TB[mk][okn]
    for s in (3, 5, 7, None):
        Sx = e * (1 - s / 100) if s else e - a
        R_, Pc_, k_, Rpl_, pair_, Wv_ = run(j + 1, e, Sx, Tn, np.zeros(len(j), bool), a, s / 100 if s else None)
        line(f"{nm}{s or 'ATR'} NEXT-OPEN (target<3×)", R_, Rpl_, pair_, Wv_, Pc_, Tn / e < 3)
