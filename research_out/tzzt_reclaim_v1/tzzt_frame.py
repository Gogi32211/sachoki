"""Shared frame + masks for contract.py and test.py (no outcome read here)."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{RO}/protocol_v2", f"{ROOT}/backend"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
LAST = "2026-12-18"


def build():
    META = json.load(open(f"{H}/data/features_meta.json"))
    assert hashlib.sha256(open(f"{H}/data/feat.parquet", "rb").read()).hexdigest()[:16] == META["feat_sha16"], "feat.parquet changed"
    F = pd.read_parquet(f"{H}/data/feat.parquet")
    bk = Book21(first="2004-01-02", last=LAST)
    n = len(bk.tk); D = bk.D.astype(str); tk = bk.tk; idx = np.arange(n)
    ri = bk.rows_of("sym", F.sym.to_numpy(), F.d.to_numpy())
    TZ = np.full(n, "", object); TZ[ri[ri >= 0]] = F.tz.to_numpy()[ri >= 0]; TZ = TZ.astype(str)
    isT = np.char.startswith(TZ, "T"); isZ = np.char.startswith(TZ, "Z")
    def lag(a, k, fill):
        out = np.full(n, fill, a.dtype); out[k:] = a[:-k]; return out
    same3 = np.zeros(n, bool); same3[3:] = (tk[3:] == tk[:-3]) & (tk[3:] == tk[2:-1])  # t−3 … t one chain (contiguous rows)
    T3 = lag(isT, 3, False); Z2 = lag(isZ, 2, False); Z1 = lag(isZ, 1, False)
    c3 = lag(bk.c.astype(float), 3, np.nan)
    tzzt = same3 & T3 & Z2 & Z1 & isT
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; age = idx - np.repeat(starts, np.diff(np.r_[starts, n]))
    ok = bk.ok; dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    E = pd.DataFrame({"d": D[ok], "dv": dv[ok]}, index=np.flatnonzero(ok))
    L500 = np.zeros(n, bool); L500[E.index[E.groupby("d").dv.rank(ascending=False, method="first").to_numpy() <= 500]] = True
    U = L500 & (age >= 120)
    M = {"arm": U & tzzt & (bk.c > c3), "noreclaim": U & tzzt & ~(bk.c > c3), "otherT": U & isT & ~(tzzt & (bk.c > c3)),
         "arm_full": ok & (age >= 120) & tzzt & (bk.c > c3), "otherT_full": ok & (age >= 120) & isT & ~(tzzt & (bk.c > c3))}
    return dict(bk=bk, n=n, D=D, tk=tk, idx=idx, TZ=TZ, isT=isT, isZ=isZ, L500=L500, U=U, M=M, F=F, ri=ri, age=age, c3=c3, tzzt=tzzt)
