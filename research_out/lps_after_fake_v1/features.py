"""LPS_AFTER_FAKE_V1 — features (NO outcomes). User 2026-12-11 ("am dros wyckoff unda gamoviyenot da lps tu gveqna viyidot";
plan approved "ki, daბeჭde da gaushvi").
Events: every 🏛 TR LPS (lake atom 'T|🏛 TR|LPS', backend/tr_range.py: a swing low k = t − CONF that is higher than the previous swing
low and below the box middle, emitted on its confirmation bar t — causal) on the Book21 frame 2004-01-02 … 2026-10-28.
Context known at t: a FAKE ▭ box exit (research_out/fake_break_v1/data/exits_real.parquet, liquid-500 days, k ≤ 5) whose re-entry bar
(exit row + k) lies in t−40 … t−1 of the same series — UP (an upthrust back into the box) and / or DOWN (a spring back into the box);
any HELD exit (k > 5) in the same window is recorded too.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/lps_after_fake_v1/features.py"""
import os, sys, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/p89_ladder_v1")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = 40


def main():
    from book2 import Book21
    from analytics.engine import Store
    from features import lake_to_book
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
    l2b, cov, dup = lake_to_book(bk); st = Store.get()
    lr = st.atom_rows("T|🏛 TR|LPS"); br = l2b[lr]; LPS = np.zeros(n, bool); LPS[br[br >= 0]] = True
    log("LPS atom rows", len(lr), "| mapped to Book21", int((br >= 0).sum()))
    X = pd.read_parquet(f"{RO}/fake_break_v1/data/exits_real.parquet")
    r = X.row.to_numpy(np.int64); assert (D[r] == X.d.to_numpy()).all() and (tk[r] == X.tk.to_numpy()).all()
    k = X.k.to_numpy(); up = X.up.to_numpy(bool)
    conf = np.where(k <= 5, r + k, r + 5)                                   # the bar on which the label is known
    ok_series = conf < bk.ends_of[r]
    flags = {}
    for name, m in (("FU", (k <= 5) & up), ("FD", (k <= 5) & ~up), ("HU", (k > 5) & up), ("HD", (k > 5) & ~up)):
        f = np.zeros(n, bool); f[conf[m & ok_series]] = True; flags[name] = f
    pos_in = np.arange(n) - np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
    def win_any(f):                                                         # any flag on rows t−WIN … t−1 of the same series
        cs = np.r_[0, np.cumsum(f)]; j = np.arange(n); lo = np.maximum(j - WIN, j - pos_in); hi = j
        return (cs[np.maximum(hi, lo)] - cs[lo]) > 0
    W = {k_: win_any(v) for k_, v in flags.items()}
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
    ev = np.flatnonzero(LPS & bk.ok)
    E = pd.DataFrame({"row": ev, "d": D[ev], "tk": tk[ev], "sym": bk.B["sym"].to_numpy()[ev], "close": bk.c[ev], "L500": L500[ev],
                      "fake_up": W["FU"][ev], "fake_down": W["FD"][ev], "held_up": W["HU"][ev], "held_down": W["HD"][ev],
                      "band": bk.band[ev], "aq": bk.aq(ev)})
    os.makedirs(f"{H}/data", exist_ok=True)
    E.to_parquet(f"{H}/data/lps_events.parquet", index=False)
    np.savez_compressed(f"{H}/data/fake_conf_rows.npz", FU=np.flatnonzero(flags["FU"]), FD=np.flatnonzero(flags["FD"]), L500=np.flatnonzero(L500))
    Lq = E[E.L500]
    log("LPS ok events", len(E), "| liquid-500", len(Lq), "| with fake UP in 40", int(Lq.fake_up.sum()), "| fake DOWN", int(Lq.fake_down.sum()),
        "| both", int((Lq.fake_up & Lq.fake_down).sum()), "| neither fake", int((~Lq.fake_up & ~Lq.fake_down).sum()))
    log("liquid-500 by year (fake_up / fake_down)", Lq.groupby(Lq.d.str[:4])[["fake_up", "fake_down"]].sum().astype(int).to_dict("index"))
    a = E[(E.sym == "AMD") & (E.d >= "2025-11-01") & (E.d <= "2026-05-01")]
    log("AMD LPS 2025-11 … 2026-04\n" + a[["d", "close", "L500", "fake_up", "fake_down", "held_up", "held_down"]].to_string(index=False))


if __name__ == "__main__":
    main()
