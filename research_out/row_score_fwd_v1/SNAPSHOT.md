# ROW_SCORE_FWD_V1 — nightly snapshot (addendum 2026-11-30, after the seal; descriptive only)

The sealed read recomputes the forward scores at read time (`spec.json` discloses "no per-night snapshot exists").
From the first forward night (2026-12-01) node **N6.3** (`backend/analytics/n63_rowsnap.py`) also freezes each day's scores
as published that night:

- `snap/YYYY-MM.parquet` — sym, d, A, B, C. Append-only, so a day is never rewritten. Stored on the internal disk, not on the `data/` SSD symlink.
- `snap/MANIFEST.jsonl` — day, bars, sha256 of the day's rows, chain = sha256(previous chain + sha), written_at.
- The chain is verified every night. A broken chain or a failed read-back makes the node exit non-zero, so the run is logged as an error, never as ok.

`snap_check.py` reports:
- chain and content integrity;
- days that were never snapshotted, and how late each snapshot was written;
- the share of bars whose recomputed score equals the live one.

Run it beside `read.py` at the interim and final reads. It does **not** change the verdict rule, the windows or the bar. If the agreement is below 100 %, say so and report the delta both ways.
The snapshot files are committed at each monthly reminder.
