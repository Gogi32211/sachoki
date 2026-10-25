# PEN_WVF_CONFIRM_V1 (seal 6518be8e0afa4985, k=4) — 0/4 CONFIRMED, closed

The CHIP_CENSUS_V2 descriptive hints were found on VERIFY (2024-26), so they were re-tested on MINE (2021-10..2023),
where the within-Edge and per-band numbers had never been computed. Edge comparison is within-setup (codes exploded,
setups with >= 10 chip / >= 10 non-chip fires), day-clustered bootstrap, one-sided alpha 0.05/4.

| test | VERIFY hint | MINE estimate | lower bound | 2022 / 2023 | verdict |
|---|---|---|---|---|---|
| PEN onset inside Edge (within-setup) | +0.67 | **−0.17** | −0.73 | −0.70 / +0.14 | NOT_CONFIRMED |
| PEN onset, $8-21 | +1.06 | **−0.18** | −1.30 | −0.76 / +0.09 | NOT_CONFIRMED |
| WVF onset inside Edge (within-setup) | +0.10 | **−0.37** | −0.90 | −0.55 / −0.22 | NOT_CONFIRMED |
| WVF onset, $8-21 | +0.26 | **−0.05** | −1.28 | +0.34 / −0.46 | NOT_CONFIRMED |

The VERIFY hints were window-specific noise (2026 alone carried PEN). PEN and WVF are neutral chips; no forward seal,
no Brain or Superchart change. Pooled raw (not within-setup) MINE diff inside Edge: PEN +0.05, WVF −0.22.
