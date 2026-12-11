# TradingView Elliott-wave scripts: review (2026-12-11, user "sheiswavle tradingviewis yvela indikatori … da davxvewot")

**Scope.**
- 153 public scripts matched 18 searches: 78 open-source, 44 protected, 31 invite-only.
- 4 agents read all 78 open sources (31 k lines). The sources themselves are kept privately at
  /Volumes/QUANT_RESEARCH/source_data/tv_pine_export/elliott/ (not in this public repo; per-script reviews in review/group1-4.md).

**What they are.**
- About a third are real wave counters; the rest are EWO oscillators (SMA5 − SMA35), strategies, MA ribbons and zigzag tools.
- **38 of 78 draw labels back on the pivot bar.**
- 1 has true lookahead: [RS]Neo Wave V0, v1 `security`.
- At least 4 delete failed counts, so their "success" is inflated: Willy EIE, LunqFX, BigBeluga, Pattern Analyzer.
- **None uses lower-timeframe data (`request.security_lower_tf`). None has calibrated probabilities**; the "Bayesian" and "probability" scores are hand-set.

## Ideas worth taking

1. **3-vs-5 subdivision.** Sources: Rule Checker, Geometrics, GoodBadBitcoin; this is the user's 1H idea.
   - Count the finer-degree pivots strictly inside each main leg: n = internal + 1. 3 = corrective, 5 = motive, 7 = double three, 9+ = extension.
   - Gate: legs 1/3/5 should read 5, legs 2/4/B should read 3.
   - A "wave 1" that reads 3 turns the pair into A-B and the running leg into C, giving A-B-C without a counted impulse.
   - Finer degree: a 1H ATR zigzag between the 1D pivot times, or a daily zigzag at about K/3.3.
2. **Corrections without a counted impulse.**
   - Templates (GoodBadBitcoin, Wave Atlas, Rule Checker):
     - zigzag: B 0.30-0.80, C beyond A;
     - flat: B 0.80-1.38/1.45 (> 1.05 = expanded);
     - triangle: 5 alternating legs that shrink, inside the A-B range.
   - Context to break the "every 3 legs look like a zigzag" ambiguity — the protected-swing trend state (MQLSoftware):
     - in an uptrend the low before each new HH is "protected";
     - counter-trend legs are corrections until that low breaks.
3. **Count lock instead of a rebuild every bar** (Willy EIE, LunqFX, SMC Fusion, cmdqwe1).
   - Keep the accepted count until one of:
     - a close beyond the invalidation;
     - a rule failure;
     - completion;
     - a timeout (≈ 100-600 bars).
   - A new count needs a qualifying event: a break of structure, a new extreme, or a direction change.
4. **Diagonal / triangle / W-X-Y instead of a restart** (Pattern Analyzer, Geometrics, Rule Checker, Smart EW).
   - Diagonal: wave 4 may overlap wave 1 if 3 ≤ 1.15·1, 5 ≤ 1.15·3 and the 1-3 and 2-4 lines converge.
   - Wave Atlas: a finished A-B-C followed by a new extreme (still below B) becomes the larger-degree A.
5. **Several degrees at once.**
   - FEELS: zigzags at 1.5-6 × ATR; show the largest K that holds a count.
   - AHgpeu: nested 1/3/8/21 × ATR; a correction ends when the next-lower degree flips.
   - TradingFinder: "major" pivots only after a break of structure.
   - Divergences-EW-Filtered: agreement score across sizes.
6. **Tie-breakers** (EWO 5/35 lobe, from Wave-3 Finder and XoRonX).
   - Wave 3 holds the largest EWO swing; waves 5 and C do not.
   - Impulse quality score = wave-3 speed + 0-4/1-3 channel parallelism + 2/4 alternation.

## Our standing check
The phase alone added nothing beyond ATR-distance to the previous swing (EW_DISTANCE). Every idea above therefore has to pass
the same distance-matched test before it is called better. Labelling improvements are allowed as display.
