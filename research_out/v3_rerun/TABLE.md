# v2 → v3 re-run of the sealed studies (descriptive; seen data — a flip is a forward candidate, not a finding)

studies run: 113 · ok 107 · v3 better than v2: 6 · same: 99 · worse: 8

| study | state | v2 best | v3 best | v3 bar applied | switch | v3 verdicts |
|---|---|---|---|---|---|---|
| TRIANGLE_V1 | ok | NULL | SUPPORTED | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_UP_BREAK.MINE+VERIFY.: SUPPORTED; H1_UP_BREAK.: STOP; H2_FORM.MINE+VERIFY.: SUPPORTED; H2_FORM.: STOP; H3_COIL_IN_TRI.: STOP |
| HL_EARLY_ENTRY_V1 | ok | NULL | WEAK | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1_PATTERN_AT_CANDIDATE_HL.pooled.: NULL; tests.H1_PATTERN_AT_CANDIDATE_HL.: NULL (STOP); tests.H2_PATTERN_ANYWHERE.pooled.: WEAK; tests.H2_PATTERN_ANYWHERE.: NULL (STOP); tests.H3_PATTERN_OVER_CANDIDATE_HL.pooled.: NULL; tests.H3_PATTERN_OVER_CANDIDATE_HL.: NULL (STOP) |
| LEADER_BASE_V1 | ok | WEAK | SUPPORTED | yes | Store.Akind = R − same-day mean of eligible bars | H1.MINE+VERIFY.: SUPPORTED; H1.: STOP; H2.MINE+VERIFY.: WEAK; H2.: STOP; H3.: NULL |
| PHYS_VOL7_LADDERS_V1 | ok | WEAK | SUPPORTED | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | ladders.V1_mr_top.: WEAK; ladders.V2_mr_bottom.: WEAK; ladders.V3_sigma.: NULL; ladders.V4_consensus.: WEAK; ladders.P1_R.: NULL; ladders.P2_C.: NULL |
| TR_SPRING_V1 | ok | NULL | WEAK | yes | Store.Akind = R − same-day mean of eligible bars | H1.verdict_v2.: WEAK; H2.verdict_v2.: WEAK; H3.verdict_v2.: NULL |
| Z7_SLIDE_VETO_V1 | ok | NULL | WEAK | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1_LL_CONFIRM.pooled.: WEAK; tests.H1_LL_CONFIRM.: WEAK; tests.H2_REALTIME.pooled.: NULL; tests.H2_REALTIME.: NULL |
| CHIP_CENSUS_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | chips.beta_zone=ELITE.: NEUTRAL; chips.beta_zone=OPTIMAL.: NEUTRAL; chips.beta_zone=BUY.: NEUTRAL; chips.beta_zone=WATCH.: NEUTRAL; chips.beta_zone=BUILDING.: NEUTRAL; chips.beta_zone=SHORT_WATCH.: NEUTRAL |
| CHIP_CENSUS_V2 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | chips.pb_wvf_confirm.: NEUTRAL; chips.pb_macro_penalty.: NEUTRAL |
| curve_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| DECAY_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_IC.: STOP; H2_DECAY_TERCILE.: STOP |
| EDGE_HL_CONTEXT_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1_HL_CONTEXT_BOOST.pooled.: NULL; tests.H1_HL_CONTEXT_BOOST.: NULL (STOP); tests.H2_LL_CONTEXT_VETO.pooled.: NULL; tests.H2_LL_CONTEXT_VETO.: NULL (STOP) |
| EDGE_PROBABLE_HL_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1_EDGE_AT_CANDIDATE_HL.: NULL (STOP); tests.H2_EDGE_AT_PROBABLE_HL.: NULL (STOP); tests.H3_EDGE_AT_IMPROBABLE_HL.: NULL (STOP) |
| EDGE_RITA_SEQ_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | verdict: NULL |
| EDGE_SEQ_COND_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| EMA50_DIST_GATE_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | verdict: NULL |
| EMA89_GATE_V1 | ok | NULL | NULL | no (bar inline) | Store.Akind = R − same-day mean of eligible bars | H1.: NULL; H2.: NULL |
| evidence_edge_v1 | ok | SUPPORTED | SUPPORTED | no (bar inline) | Book.adj = ret − same-day mean | verdict: PASS |
| EXIT_WIDE_V1 | ok | WEAK | WEAK | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | cells.COIL|V1_trail15.: FAIL; cells.COIL|V2_trail18.: FAIL; cells.COIL|V3_h90.: WEAK; cells.COIL|V4_h120.: WEAK; cells.COIL|V5_trail15_h90.: WEAK; cells.DR|V1_trail15.: FAIL |
| fly_bd_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| fly_combo_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| fly_hb15_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| fly_zrt_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| FURIE_ALIGN4_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_TR.MINE+VERIFY.: NULL; H1_TR.: STOP; H2_TURN64.MINE+VERIFY.: NULL; H2_TURN64.: STOP |
| FURIE_EMA_X_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_X32_UP.MINE+VERIFY.: NULL; H1_X32_UP.MINE+VERIFY_PC_verdict.: NULL; H1_X32_UP.: STOP; H2_X32_DN.MINE+VERIFY.: NULL; H2_X32_DN.MINE+VERIFY_PC_verdict.: NULL; H2_X32_DN.: STOP |
| FURIE_PARABOLA_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_PARA2.MINE+VERIFY.: NULL; H1_PARA2.: STOP; H2_BEND_OVER_UU.MINE+VERIFY.: NULL; H2_BEND_OVER_UU.: STOP |
| FURIE_QUIET_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_QUIET.MINE+VERIFY.: NULL; H1_QUIET.: STOP; H2_ORDER.MINE+VERIFY.: NULL; H2_ORDER.: STOP |
| FURIE_U64_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_U64.MINE+VERIFY.: NULL; H1_U64.: STOP; H2_BEND_OVER_DOWN.MINE+VERIFY.: NULL; H2_BEND_OVER_DOWN.: STOP |
| FURIE_X4_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_X3_UP.MINE+VERIFY.: NULL; H1_X3_UP.MINE+VERIFY_TA_verdict.: NULL; H1_X3_UP.: STOP; H2_UUDD.MINE+VERIFY.: NULL; H2_UUDD.MINE+VERIFY_TA_verdict.: NULL; H2_UUDD.: STOP |
| GATE_STACK_V1 | ok | NULL | NULL | no (bar inline) | Store.Akind = R − same-day mean of eligible bars | A.gates.gate_sub200.: REDUNDANT; A.gates.gate_vol_adjacency.: REDUNDANT; A.gates.gate_hurst_rough.: REDUNDANT; A.gates.gate_pinned.: REDUNDANT; A.gates.gate_h1dr.: REDUNDANT; A.gates.gate_sector_lag.: REDUNDANT |
| GATES_HIST_V1b | ok | WEAK | WEAK | no (bar inline) | HBook.adj = ret − same-day mean | gates.G13_evidence_le1.: NOT_SUPPORTED; gates.G14_no_mtf_echo.: NOT_SUPPORTED; gates.G15_post_report.: NOT_SUPPORTED; gates.G16_evidence_ge5.: WEAK |
| HB15_HIST_V1 | ok | SUPPORTED | SUPPORTED | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | contract.: PASS; tests.H1_HB15.pooled.: SUPPORTED; tests.H1_HB15.: STOP; tests.H2_HB15_ATRQ5.pooled.: NULL; tests.H2_HB15_ATRQ5.: STOP |
| ACCUM_HJW_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean; HBook.adj = ret − same-day mean | T1_signature_lift: FAIL; T2_beats_one_bar: FAIL |
| HLRS_HIST_V1 | ok | SUPPORTED | SUPPORTED | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | contract.: PASS; tests.H1_HL10_LAG.pooled.: NULL; tests.H1_HL10_LAG.: STOP; tests.H2_HL10_TODAY.pooled.: WEAK; tests.H2_HL10_TODAY.: STOP |
| hump_dn_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| hump_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| LAWS_20Y_V1 | ok | NULL | NULL | no (bar inline) | HBook.adj = ret − same-day mean | L1_SEASON.: FAIL; L2_PRICE_ZONE.: FAIL; L3_ATR_EXIT.: FAIL; L4_DIP_VS_STRENGTH.I1.: FAIL |
| LL_DEPTH_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.T1.: FAIL; tests.T2.: NULL (no MINE threshold reaches +0.5) |
| LL_EARLY_ENTRY_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1_PATTERN_AT_CANDIDATE_LL.pooled.: NULL; tests.H1_PATTERN_AT_CANDIDATE_LL.: NULL (STOP); tests.H2_PATTERN_ANYWHERE.pooled.: NULL; tests.H2_PATTERN_ANYWHERE.: NULL (STOP); tests.H3_PATTERN_OVER_CANDIDATE_LL.pooled.: NULL; tests.H3_PATTERN_OVER_CANDIDATE_LL.: NULL (STOP) |
| LL_HL_WAVE2_V1 | ok | WEAK | WEAK | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1.: FAIL; tests.H2.: FAIL; tests.H3.: FAIL; tests.H4.: FAIL; tests.H5.: WEAK |
| LL_UNDERCUT_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.S1.: FAIL; tests.S2.: FAIL; tests.S3.: FAIL |
| LS_VETO_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1.: FORWARD_CANDIDATE; tests.H2.: FORWARD_CANDIDATE |
| MASSDAY_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | verdict: WATCH |
| MTF_CONF0_PERSIST_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1.: STOP; tests.H2.: STOP |
| OPTIONS_FLOW_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1_PCR_fear.: NULL; tests.H2_CALL_SURGE.: NULL; tests.H3_SKEW_STEEP.: NULL |
| PEN_WVF_CONFIRM_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | tests.PEN_in_edge.: NOT_CONFIRMED; tests.PEN_8_21.: NOT_CONFIRMED; tests.WVF_in_edge.: NOT_CONFIRMED; tests.WVF_8_21.: NOT_CONFIRMED |
| PHASE2_HIST_V1 | ok | SUPPORTED | SUPPORTED | no (bar inline) | HBook.adj = ret − same-day mean | P2_1.: FAIL; P2_3.: PASS; P2_5_EXTENDED.: NOT_SUPPORTED; P2_5_KNIFE.: WEAK |
| PHYS_SEQ15_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | verdict: NO_SEQUENCE_PASSES |
| postrun_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| RARE_SEQ_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H_F1.: NULL (STOP: first test); tests.H_F2.: NULL (STOP: first test); tests.H_F3.: NULL (STOP: first test) |
| RARE_SEQ_V1B | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H_F1.: NULL (STOP: first test); tests.H_F2.: NULL (STOP: first test); tests.H_F3.: NULL (STOP: first test) |
| REGIME_ALL_V1 | error rc=1 | NULL | NULL | no (bar inline) | Store.Akind = R − same-day mean of eligible bars |  |
| REGIME_ANALOG_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | S1_HB15.: STOP; S2_G3_GAP.: NULL; S3_WASHOUT.: NULL; S4_T1_CAPBOUNCE.: NULL; S5_DL1.: STOP; S6_ATOMIC.: NULL |
| REGIME_TIMING_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | indicators.I1.: FAIL; indicators.I2.: FAIL; indicators.I3.: FAIL |
| REGIME_VETO_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_BOOK_VETO.: STOP; H2_BREADTH.: STOP |
| RESET_ZONE_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean; HBook.adj = ret − same-day mean | hist.Z1_reset_bar.: FAIL; hist.Z2_dip_reclaim.: FAIL; hist.Z3_ema20_reclaim.: FAIL; Z1_reset_bar: FAIL; Z2_dip_reclaim: FAIL; Z3_ema20_reclaim: FAIL |
| RITA_CONFIRM_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | verdict: NULL |
| RITA_EMA50_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | verdict: NULL |
| RITA_PAIR_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | verdict: NULL |
| RITA_STACK_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | verdict: NULL |
| RITA_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | entry.LBR.: NULL; entry.BRK.: NULL; entry.BCONT.: NULL; entry.TCE.: NULL; entry.TCBR.: NULL; entry.PCONT.: NULL |
| RR21_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | cells.COIL_k1.: FAIL; cells.COIL_k2.: FAIL; cells.DR_k1.: FAIL; cells.DR_k2.: FAIL; cells.RS_k1.: FAIL; cells.RS_k2.: FAIL |
| RR31_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | cells.COIL_k1.: FAIL; cells.COIL_k2.: FAIL; cells.DR_k1.: FAIL; cells.DR_k2.: FAIL; cells.RS_k1.: FAIL; cells.RS_k2.: FAIL |
| RS60_VETO_V1 | ok | NULL | NULL | yes | Store.Akind = R − same-day mean of eligible bars | pooled.: NULL; verdict: STOP |
| RS_AGE_V1 | ok | SUPPORTED | SUPPORTED | yes | Store.Akind = R − same-day mean of eligible bars | H1.: NULL; H2.MINE+VERIFY.: SUPPORTED; H2.: SUPPORTED; H3.MINE+VERIFY.: SUPPORTED; H3.: STOP |
| RS_OTHER_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_POOLED.: STOP; H2_BREADTH.: STOP |
| RS_ROWS_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean |  |
| RSI55_RECOVERY_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.T1.: NULL; tests.T2.: NULL; tests.T3.: NULL |
| RSI_CYCLE_SEQ_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| SAME_BAR_CONFLUENCE_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.T1_ladder_A2.: FAIL; tests.T2_within_family_A2.: FAIL; tests.T3_ladder_BAR.: FAIL |
| SEQ_DSR14_HIST_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_DSR14.: NULL; H2_DSR14_vs_CTRL.: NULL (first test STOP); verdict: 0/2 |
| SEQ_ENS_HIST_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1_SEQ.: NULL; tests.H2_ENS.: NULL |
| SEQ_GROUPS_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| SEQ_HIST_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean; HBook.adj = ret − same-day mean |  |
| SEQ_LONG_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| SEQ_RSI_ZONE_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | test_1.: INTERACTION_NULL |
| SEQ_TARGET_MINE_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| SEQ_V4U_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | selected.UP.: FORWARD_CANDIDATE; selected.DN.: FORWARD_CANDIDATE |
| SEQ_V4U_V2 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | selected.UP.: FORWARD_CANDIDATE; selected.DN.: FORWARD_CANDIDATE |
| SHELF_BREAK_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H_A_ATTACK.pooled.: NULL; tests.H_A_ATTACK.: NULL; tests.H_B_BREAK.pooled.: NULL; tests.H_B_BREAK.: NULL; tests.H_C_RETEST.pooled.: NULL; tests.H_C_RETEST.: NULL |
| SHOCK_ACCEPT_V1 | ok | SUPPORTED | SUPPORTED | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.A.: FAIL; tests.B.: PASS; tests.C.: FAIL; tests.D.: WEAK |
| SHOCK_FAILURE_REPLICATION_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean | tests.H1.: FAIL; tests.H2.: FAIL; tests.H3.: FAIL |
| SOS_VETO_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1.: NULL; tests.H2.: NULL |
| SPIKE_RETEST_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1_RETEST_RANGE.pooled.: NULL; tests.H1_RETEST_RANGE.: NULL; tests.H2_RETEST_BODY.pooled.: NULL; tests.H2_RETEST_BODY.: NULL; tests.H3_RETEST_MINUS_ABOVE.pooled.: NULL; tests.H3_RETEST_MINUS_ABOVE.: NULL |
| STOP_MAP_V1 | ok | WEAK | WEAK | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean; Store.Akind = R − same-day mean of eligible bars | H1.: WEAK; H2.: STOP |
| STRUCTURAL_KNN_V1 | timeout 60 min | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| trim_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| TZ9_RSI_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.T1.: FAIL; tests.T2.: FAIL |
| udn_confirm_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| V2_REAUDIT_V1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean; Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | items.H1_coil_floor.: V2-WEAK; items.H2_rs_family.: V2-WEAK; items.H3_dr_family.: V2-SURVIVES; items.H4_hurst_veto.: V2-WEAK; items.H5_lead_in_lag.: V2-SURVIVES; items.H6_pullback_price.: V2-WEAK |
| V4U_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1.: NO_WORSE; tests.H2.: NO_WORSE; tests.H3.: NO_WORSE |
| VABS_BOTTOM_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_NS_BOTTOM.MINE+VERIFY.: NULL; H1_NS_BOTTOM.: STOP; H2_ND_BOTTOM.MINE+VERIFY.: NULL; H2_ND_BOTTOM.: STOP; H3_NS_WP.MINE+VERIFY.: NULL; H3_NS_WP.: NULL |
| VARIANT_SWITCH_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_ALWAYS_BEST.: STOP; H2_SWITCH_WHEN_BAD.: STOP |
| VETO_HOLDOUT_V1 | ok | SUPPORTED | SUPPORTED | no (bar inline) | Store.Akind = R − same-day mean of eligible bars | tests.H1_G3G3.: STOP; tests.H2_S2D_RET20Q5.: SUPPORTED; tests.H3_MKDN_RET20Q5.: SUPPORTED; tests.H4_G3N_GAP.: STOP; tests.H5_DISTTR_ATRQ1.: WEAK |
| VOL7_SEQ15_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | verdict: NO_SEQUENCE_PASSES |
| VOL7_SPIKE_VETO_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1.: STOP; tests.H2.: HIT_ONLY |
| weekly_ctx_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| WICK_SEQ3_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_UDU.MINE+VERIFY.: NULL; H1_UDU.MINE+VERIFY_PC_verdict.: NULL; H1_UDU.: STOP; H2_DUD.MINE+VERIFY.: NULL; H2_DUD.MINE+VERIFY_PC_verdict.: NULL; H2_DUD.: STOP |
| WICK_TRAP_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_TRAP.MINE+VERIFY.: NULL; H1_TRAP.: STOP; H2_TRAP_WRC.MINE+VERIFY.: NULL; H2_TRAP_WRC.: STOP |
| WICK_WP_CTX_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_COIL_WP.MINE+VERIFY.: NULL; H1_COIL_WP.: STOP; H2_ZRT_WP.MINE+VERIFY.: NULL; H2_ZRT_WP.: STOP; H3_WASH_WP.MINE+VERIFY.: NULL; H3_WASH_WP.: STOP |
| WICK_WP_WC_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1_WP_UP.MINE+VERIFY.: NULL; H1_WP_UP.: STOP; H2_WC_UP.MINE+VERIFY.: NULL; H2_WC_UP.: STOP; H3_WP_DN.MINE+VERIFY.: NULL; H3_WP_DN.: STOP |
| WIDE_BOX_VOL_V1 | ok | NULL | NULL | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | H1.verdict_v2.: NULL; H1.: NULL (first-test STOP); H2.verdict_v2.: NULL; H2.: NULL (first-test STOP) |
| within_setup_v1 | ok | NULL | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
| Z2G_T5_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.A.: FAIL; tests.B.: FAIL; tests.C.: FAIL |
| ZZTT_PIVOT_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.T1_V1.: FAIL; tests.T2_V2.: FAIL |
| ZZZ_FIRST_T_V1 | ok | NULL | NULL | no (bar inline) | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.T1.: FAIL; tests.T2.: FAIL; tests.T3.: FAIL |
| BOX_LOWER_V1 | ok | SUPPORTED | WEAK | yes | Store.Akind = R − same-day mean of eligible bars | H1.verdict_v2.: WEAK; H3.verdict_v2.: NULL |
| EDGE_DIST_V1 | ok | SUPPORTED | WEAK | yes | Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | tests.H1.: WEAK; tests.H2.: WEAK |
| EDGE_HIST_V1 | error rc=1 | WEAK | NULL | no (bar inline) | — |  |
| EDGE_HIST_V2 | error rc=1 | WEAK | NULL | no (bar inline) | — |  |
| PB_EXHAUST_RECLAIM_V1 | ok | WEAK | NULL | no (bar inline) | Book.adj = ret − same-day mean; Book2.A2 = R2 − same-day mean (market-excess); HBook.adj = ret − same-day mean | variants.H1.: FAIL; variants.H2.: FAIL; variants.H3.: FAIL |
| REGIME_SPLIT_V1 | error rc=1 | WEAK | NULL | no (bar inline) | — |  |
| ZRT_BOX_V1 | ok | WEAK | NULL | yes | Store.Akind = R − same-day mean of eligible bars | H1.verdict_v2.: NULL |
| GATES_HIST_V1 | timeout 60 min | SUPPORTED | NULL | no (bar inline) | Book.adj = ret − same-day mean |  |
