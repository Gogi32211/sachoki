"""OB_LOOKAHEAD_V1 — measurement of a found defect (not a hypothesis test): edge_replay.refresh_ob_days marks an order-
block bar j as a 'retest' day ON bar j and on j+1, j+2, but the OB itself is defined by close[j+3]/close[j] > 4 % —
future information. Compare the six 🧱OB setups on the production 60-month frame with (a) the production ob_days.json
and (b) a causal rebuild where an OB enters the 'recent' list only at j+3 (when it is confirmed). Book.adj
(common.py), VERIFY 2024-01..2026-07 and MINE."""
import os, sys, json
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1")); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from common import Book, window, MINE, VERIFY, ci_mean
import edge_replay as er


def ob_days(grp, causal, W=8):
    out = {}
    for tk, k in grp.groupby("ticker", sort=False):
        o = k["open"].to_numpy(float); cl = k["close"].to_numpy(float); lo = k["low"].to_numpy(float)
        ds = k["date"].astype(str).str[:10].to_numpy(); n = len(k)
        ob = np.zeros(n, bool)
        for j in range(1, n - 3):
            if cl[j] < o[j] and (cl[j + 3] / cl[j] - 1) > 0.04: ob[j] = True
        recent, days = [], []
        for i in range(n):
            recent = [(hh, ll, a + 1) for (hh, ll, a) in recent if a + 1 <= W]
            j = i - 3 if causal else i
            if j >= 0 and ob[j]:
                recent.append((max(o[j], cl[j]), min(o[j], cl[j]), 3 if causal else 0))
            for (hh, ll, a) in recent:
                if lo[i] <= hh and cl[i] >= ll:
                    days.append(ds[i]); break
        if days: out[tk] = days
    return frozenset(f"{tk}|{d}" for tk, dd in out.items() for d in dd)


raw = er._pull(60, 3_000_000); raw = raw[0] if isinstance(raw, tuple) else raw
look = ob_days(raw, False); caus = ob_days(raw, True)
print("ob days lookahead", len(look), "causal", len(caus), "overlap", len(look & caus))
SETS = ["E_qzcapit_ob", "E_confluence_ob", "E_dl1_ob", "E_rtb_base_ob", "E_failbear_ob", "E_g3g3rl_ob"]
names = dict((c, n) for n, c in er.SETUPS)
Bk = Book(seed=20261026); R = {"ob_days_lookahead": len(look), "ob_days_causal": len(caus), "setups": {}}
for tag, S in (("lookahead", look), ("causal", caus)):
    er._load_ob_days = (lambda s: (lambda: s))(S)
    F = er._prep(raw.copy())
    for c in SETS + ["E_qzcapit", "E_confluence", "E_dl1", "E_rtb_base", "E_failbear", "E_g3g3rl"]:
        m = F[c].fillna(False).astype(bool).to_numpy()
        i = Bk.index_of(F.ticker.to_numpy()[m], F.date.astype(str).str[:10].to_numpy()[m]); i = i[~np.isnan(i)].astype(np.int64)
        i = i[Bk.ok[i]]; a = Bk.adj(i); d = Bk.D[i]
        rec = R["setups"].setdefault(names.get(c, c), {})
        for wn, w in (("MINE", MINE), ("VERIFY", VERIFY)):
            mw = window(d, w); rec[f"{tag}_{wn}"] = ci_mean(Bk.rng, a[mw], d[mw]) + [int(mw.sum())]
    print(tag, "done", flush=True)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k, v in R["setups"].items(): print(k, v)
