"""One-off 1d repair from the 2026-10-11 lookahead/staleness audit — staging copy + atomic replace.

1. ULTRA history: the score used to add a Williams-pivot swing bonus (HL +8 …) that only exists 3 bars after
   the bar. Only rows that carry a swing label can change, so only those (~1.9M of 9M) are recomputed, through
   the same studio.ultra_db_scan._row_to_dict the screener and backfill_scores use (live RS/cluster/TLS axes
   stubbed exactly as backfill_scores does). ultra_score_v3 / buy_score have no swing term and are untouched.
2. CISD history: plus/minus-struct, seq and mpm were never serialised by the nightly writer (NULL since
   2026-08-14) — recomputed with studio.cisd_backfill on the staging copy.

  python -m studio.audit_fix_1d
"""
from __future__ import annotations
import os, sys, time, shutil

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd


def fix_ultra(conn, log_fn=print) -> dict:
    from backfill_scores import _stub_axes
    from studio.ultra_db_scan import _row_to_dict, _Row
    t0 = time.time()
    tks = [r[0] for r in conn.execute(
        "SELECT DISTINCT ticker FROM bars WHERE coalesce(swing_type_3,'') <> '' ORDER BY ticker").fetchall()]
    total = conn.execute("SELECT count(*) FROM bars WHERE coalesce(swing_type_3,'') <> ''").fetchone()[0]
    recs, done = [], 0
    with _stub_axes():
        for ci in range(0, len(tks), 150):
            chunk = tks[ci:ci + 150]
            ph = ",".join("?" * len(chunk))
            df = conn.execute(f"SELECT * FROM bars WHERE coalesce(swing_type_3,'') <> '' AND ticker IN ({ph})",
                              chunk).fetchdf()
            cols = list(df.columns); ix_id = cols.index("id")
            for vals in df.itertuples(index=False, name=None):
                try:
                    out = _row_to_dict(_Row(zip(cols, vals)))
                    recs.append((vals[ix_id], out.get("ultra_score")))
                except Exception:
                    pass
            done += len(df)
            if (ci // 150) % 4 == 0:
                el = time.time() - t0
                log_fn(f"  ultra {done:,}/{total:,} · {done/max(el,1):.0f} rows/s · eta {(total-done)/max(done/max(el,1),1)/60:.0f} min")
    out = pd.DataFrame(recs, columns=["id", "ultra_score"])
    before = conn.execute("SELECT avg(ultra_score) FROM bars WHERE swing_type_3 = 'HL'").fetchone()[0]
    conn.register("us_tmp", out)
    conn.execute("UPDATE bars SET ultra_score = us_tmp.ultra_score FROM us_tmp WHERE bars.id = us_tmp.id")
    conn.unregister("us_tmp")
    after = conn.execute("SELECT avg(ultra_score) FROM bars WHERE swing_type_3 = 'HL'").fetchone()[0]
    res = {"rows": len(out), "HL_avg_before": round(before, 2), "HL_avg_after": round(after, 2),
           "seconds": round(time.time() - t0, 1)}
    log_fn(f"[audit_fix_1d ultra] {res}")
    return res


def main():
    import duckdb
    from studio.paths import ANALYTICS_DB, DATA_DIR
    from studio.cisd_backfill import backfill_tf
    live = ANALYTICS_DB
    name = "studio_auditfix_staging.duckdb"
    staging = os.path.join(DATA_DIR, name)
    for p in (staging, staging + ".wal"):
        if os.path.exists(p):
            os.remove(p)
    m0 = os.path.getmtime(live)
    shutil.copy2(live, staging)
    conn = duckdb.connect(staging)
    try:
        r1 = fix_ultra(conn)
        conn.execute("CHECKPOINT")
    finally:
        conn.close()
    r2 = backfill_tf(name)
    if os.path.exists(staging + ".wal"):
        os.remove(staging)
        raise RuntimeError("staging left a .wal — live DB untouched")
    if os.path.getmtime(live) != m0:
        os.remove(staging)
        raise RuntimeError("live DB changed during the repair — not swapped, rerun")
    os.replace(staging, live)
    print({"ultra": r1, "cisd_rows": r2.get("rows_written"), "cisd_after": r2.get("after")})


if __name__ == "__main__":
    main()
