# SECTOR_STYLE_V1 — sector states (own sector ETF) vs style, sector break-outs · SEALED 2026-10-31

User 2026-10-31 after REGIME_STYLE_V1 (02790ab): "seqtorebis mixedvit unda ganvixilot, radgan xshirad gvaqvs romelime seqtoris vardna an breiqauti" → plan → "ki, daamtkice da daiwye". Committed before any outcome.

**Frame.** Protocol v2.1 Book21 2004-01-02..2026-10-28, trail_v2, entry open t+1 + 15 bp, A2 = excess vs date × price band × ATR quintile (A2 is NOT sector-matched — a sector tilt shows up in A2).
**Sector of a stock.** Book21 sym → ref_tickers (delist_v1) CIK → current SIC in SEC submissions.zip → SPDR label by the E1_SECTOR_HEDGE_V1 table (sic_label); COMM → XLK and REIT → XLF for the whole period (XLC / XLRE are too young); "SPY" (no / unmapped SIC) and symbols with conflicting CIK labels are excluded. 9 sectors: XLK XLF XLE XLV XLI XLY XLP XLB XLU. ETF closes: hist DB ≤ 2021 chained to prod DB by returns. Caveat: current SIC, not point-in-time.
**Sector state of day t** (ETF data up to t−1): TREND = ETF > EWM200 (bull) else bear; VOL = 20-day realised vol vs median of the previous 252 sessions (HI / LO).
**Styles (as REGIME_STYLE_V1):** OS = RSI(14) < 30 or app CCI(20) < −200 · MOM = SPY-RS ✅ and RSI ≥ 60.
**Sector episode** = maximal run of ≥ 10 sessions of one sector in the hypothesis state; spread s_e = mean A2[OS] − mean A2[MOM] over that sector's stocks in the run; ≥ 30 events per style. Window by episode start: MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive, once).

**Hypotheses** (k = 4, α = 0.05/4):
- H1: sector BEAR & HI-vol episodes → s_e > 0.
- H2: sector BULL & LO-vol episodes → s_e < 0.
- H3 (sector beyond SPY): on SPY-bull days (REGIME_STYLE_V1 state, t−1), Δ3 = [A2(OS) − A2(MOM)] among stocks whose sector is BEAR − the same among stocks whose sector is BULL; claim Δ3 > 0. Inference: day-level paired bootstrap (stationary blocks, mean 20) of the daily difference-of-differences over days where all four cells have ≥ 5 events.
- H4 (sector break-out): break-out day = the first session the ETF closes above its EWM200 after ≥ 20 consecutive sessions below. Events = all eligible stocks of that sector on sessions 1-10 after the break-out (entry next open). Claim mean A2 > 0. Inference: block bootstrap over break-out episodes (each episode = one unit, mean of its events).
**First tests (MINE):** H1/H2 expected sign in < 50 % of episodes → STOP; H3 Δ3 < 0 → STOP; H4 mean ≤ 0 → STOP.
**SUPPORTED:** H1/H2 — MINE ∪ VERIFY ≥ 65 % of episodes right sign · mean |s| ≥ 0.5 right direction · episode-bootstrap bound on the right side · right sign in MINE and VERIFY separately. H3/H4 — effect ≥ +0.5 pp · bound > 0 · > 0 in MINE and VERIFY. WEAK = right direction ≥ 0.3 with ≥ 60 % (H1/H2) or the plain bound > 0 (H3/H4). Else NULL.
**Descriptive:** coverage (share of eligible bars with a sector), per-sector results, the SPY-state version of H1/H2 on the same mapped stocks, sector break-DOWN mirror (first close below EWM200 after ≥ 20 above; sessions 1-10), price bands, HOLDOUT.
**Consequence:** none automatic.
