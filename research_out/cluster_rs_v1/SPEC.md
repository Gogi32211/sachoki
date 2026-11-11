# CLUSTER_RS_V1 — sealed 2026-11-12 (Protocol v3, k = 2)

RS against data-driven peers: each month every stock's 20 most-correlated liquid stocks over the last 250 days form its peer index;
rs_peer = stock / peer index above its EWM200 (the lake C:rs rule with peers instead of the sector ETF).
- **H1** Fama-MacBeth (fm.py): rs_peer coefficient with sector RS + 8 controls ≥ +0.19, NW t ≥ 1.96, all three windows > 0.
- **H2** inside sector-RS-intact names: peer-RS intact − broken ≥ +0.19 (cell year × band × ATR q), block bound > 0, all windows > 0.
- Redundancy: agreement with sector RS 0.831 (< 0.9, passed). First tests MINE < +0.19 → STOP. α 0.025.
- Descriptive: K = 10 / 40, 60-day correlation window.
