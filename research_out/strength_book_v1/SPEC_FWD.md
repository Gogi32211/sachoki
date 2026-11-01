# CREST_FWD_V1 — forward seal (2026-11-01)

From FOURIER_CYCLES_V1 (post-hoc, d94d085): the user's Pine 260522_Fourier Cycles works backwards.
Frozen definitions (default params C1 200 / C2 55 / C3 18, thr 0.70, C1 strong 0.50; code = fourier_cycles_v1/run.py `sigs`):
- **F1 crest buy:** STRONG_DOWN (C2+C3 crest sync & C1 > 0.5) → buy next open, Book21 trail_v2.
- **F2 trough avoid:** STRONG_UP (C2+C3 trough sync & C1 < −0.5) → expected under-performance.
Outcome = RSI-matched same-day excess (as FOURIER_CYCLES_V1). Sample = signal dates 2026-11-02 onward whose 60-bar horizon has
closed by the read date. **Read 2027-04-01.**
Pass: F1 mean > 0 and day-bootstrap 95 % lower bound > 0; F2 mean < 0 and upper bound < 0. In-sample priors: F1 +0.31, F2 −0.59.
No other cuts, parameters or subgroups at the read.
