"""CONTRA_SETUP_V1 — features (NO outcomes). User 2026-12-10 ("ki, daiwye"), plan in the chat.
Every 2004-21 Edge fire (research_out/edge_hist_v1/fires.parquet: 76 setups, 4.19 M fires, causal — 🧱OB joins at j+3) joined to Book21
on (series, d), with its setup FAMILY (map below, from the names only). The monthly ON/OFF state is built in test.py (it needs outcomes).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/contra_setup_v1/features.py"""
import os, sys, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)

FAMILY = {
    "Zone-Retest": ["Zone-Retest", "Zone-Retest-DiT", "ZRT🟢L46", "ZRT🟢L46🔵dw"],
    "Parabola": ["Parabola"],
    "RTB-Base": ["RTB-Base 🟡watch", "RTB-Base🧊CONSO", "RTB-Base🏆RS", "RTB-Base🧱OB"],
    "Atomic": ["Atomic", "Atomic🏆RS💎", "Atomic🌀SC", "Atomic-R"],
    "G3": ["G3→L46 🕐", "G3→G3", "G3-gap", "⚡G3-Abs", "G3+RL", "G3-Abs🕯️mid", "⚡G3-Abs🏆RS", "G3→G3→RL", "G3-Abs🎋TLS", "G3→G3→RL🧱OB"],
    "LEAD-in-LAG": ["🥇G3·LEAD-in-LAG", "🥇G3A·LEAD-in-LAG", "🥇L43·LEAD-in-LAG"],
    "Washout": ["Washout", "Washout🧊CONSO", "Washout🌀SC", "Washout🏆RS"],
    "P55": ["P55"], "Coil-Floor": ["🧊Coil-Floor"], "ppr×NS": ["ppr×NS 🕐24-26 🟡watch"],
    "RS-Dip": ["🎯T3-RS-Dip", "🎯T1-RS-Dip"],
    "D+L1": ["D+L1", "D+L1🔑", "D+L1🌀SC", "D+L1🔵dwell", "D+L1🏆RS", "D+L1🧱OB"],
    "StopVol": ["🎬StopVol-Confirm", "🎬StopVol-Deep"], "DualReclaim": ["🔄DualReclaim🏆RS", "🔄DualReclaim deep"],
    "Spring": ["Spring", "Spring🔑", "Spring🌀SC", "Spring🏆RS"],
    "L43": ["L43-TRIPLE", "L43🔵dwell", "L43-TRIPLE🏆RS", "L43-TRIPLE🕯️mid"],
    "RSI-Div": ["📐RSI-Div🏆RS", "📐RSI-Div🏆RS deep"], "FailedBear": ["FailedBear-Turn", "FailedBear🧱OB"],
    "NS→SC": ["NS→SC"], "ND→SC→L46": ["ND→SC→L46 🕐"], "T1G-NB": ["🪨T1G-NB🏆RS", "🪨+ T1G-NB·L34pre"],
    "Z1G-CROWN": ["👑Z1G-CROWN 🟡watch"], "L34camp→REV": ["L34camp→REV"], "L34→L34": ["🏆L34→L34", "🏆L34→L34+RS"],
    "Z11-T11": ["Z11-T11", "Z11-T11🏆RS"], "SEQ-20": ["🧺SEQ-20 🟡watch"], "T1-CapBounce": ["T1-CapBounce", "T1-CapBounce🌀SC"],
    "T2G-Sandwich": ["🥪T2G-Sandwich🏆RS"], "Z-Absorb": ["Z-Absorb-Turn", "Z-Absorb💎$21-89"], "Z9-HL": ["🧲Z9-HL 🟡watch"],
    "Z1G-bridge": ["🌉Z1G→T4 🟡watch", "🌉v2 Z1G→T3/T6 🟡watch"],
}


def main():
    from book2 import Book21
    F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F["d"] = F.d.astype(str)
    fam = {s: f for f, ss in FAMILY.items() for s in ss}
    miss = sorted(set(F.setup) - set(fam)); extra = sorted(set(fam) - set(F.setup))
    assert not miss and not extra, f"family map mismatch: missing {miss} extra {extra}"
    F["family"] = F.setup.map(fam)
    assert not F.duplicated(["setup", "ticker", "d"]).any()
    bk = Book21(first="2004-01-02", last="2026-10-28")
    F["row"] = bk.rows_of("series", F.ticker.to_numpy(), F.d.to_numpy())
    yr = F.d.str[:4]
    log("fires", len(F), "| setups", F.setup.nunique(), "| families", F.family.nunique(), "| Book21 match", round(float((F.row >= 0).mean()), 5))
    log("match by year", (F.row >= 0).groupby(yr).mean().round(4).to_dict())
    F = F[F.row >= 0].copy(); r = F.row.to_numpy(np.int64)
    F["ok"] = bk.ok[r]
    assert (bk.D[r] == F.d.to_numpy()).all()
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy() <= 500)
    F["L500"] = L500[r]; F["close"] = bk.c[r]; F["tk"] = bk.tk[r]
    log("ok share", round(float(F.ok.mean()), 4), "| ok by year", F.ok.groupby(F.d.str[:4]).mean().round(3).to_dict())
    log("liquid-500 share of ok fires", round(float(F.L500[F.ok].mean()), 4))
    log("ok fires per setup (min / median / max)", F[F.ok].setup.value_counts().agg(["min", "median", "max"]).to_dict())
    log("ok fires per family", F[F.ok].family.value_counts().to_dict())
    os.makedirs(f"{H}/data", exist_ok=True)
    F.to_parquet(f"{H}/data/fires_book21.parquet", index=False)
    log("done")


if __name__ == "__main__":
    main()
