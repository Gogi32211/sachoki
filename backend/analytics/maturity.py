"""N1.2 — the ONLY way a learning node reads outcomes: values that were not yet known on `as_of` come back as NaN.
Technical impossibility of lookahead instead of discipline (architecture rule 1)."""
import numpy as np, pandas as pd
from . import paths

KINDS = ("h1", "h5", "h10", "h20", "book60")


def outcomes(as_of: str, kinds=KINDS, cols=("ticker", "sym", "d", "band", "atr_q", "eligible")) -> pd.DataFrame:
    want = list(cols) + [f"{p}_{k}" for k in kinds for p in ("R", "A")] + [f"matured_{k}" for k in kinds]
    O = pd.read_parquet(paths.OUTCOMES, columns=want)
    for k in kinds:
        late = (O[f"matured_{k}"] == "") | (O[f"matured_{k}"] > as_of)
        O.loc[late, [f"R_{k}", f"A_{k}"]] = np.nan
    return O
