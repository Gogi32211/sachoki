const BASE = import.meta.env.VITE_API_URL || ''

async function get(path) {
  const res = await fetch(BASE + path)
  if (!res.ok) throw new Error(`${res.status} ${await res.text()}`)
  return res.json()
}

async function post(path, body) {
  const res = await fetch(BASE + path, {
    method: 'POST',
    headers: body ? { 'Content-Type': 'application/json' } : {},
    body: body ? JSON.stringify(body) : undefined,
  })
  if (!res.ok) throw new Error(`${res.status} ${await res.text()}`)
  return res.json()
}

export const api = {
  // Signals + chart (now includes WLNBB columns + per-bar scores)
  signals: (ticker, tf = '1d', bars = 150) =>
    get(`/api/signals/${ticker}?tf=${tf}&bars=${bars}`),

  // per-day GEX/VRP from the forward-accumulated log — sparse by construction, see
  // /api/gex-history: a day exists only if the ticker fired an edge that day
  gexHistory: (ticker, days = 400) =>
    get(`/api/gex-history/${ticker}?days=${days}`),

  tickerInfo: (ticker) =>
    get(`/api/ticker-info/${ticker}`),

  tickerInfoBatch: (tickers) =>
    post('/api/ticker-info-batch', { tickers }),

  wlnbb: (ticker, tf = '1d', bars = 150) =>
    get(`/api/wlnbb/${ticker}?tf=${tf}&bars=${bars}`),

  // Watchlist
  watchlist: (tickers, tf = '1d') =>
    get(`/api/watchlist?tickers=${tickers.join(',')}&tf=${tf}`),
  watchlistSaved: () =>
    get('/api/watchlist/saved'),
  watchlistSave: (tickers) =>
    post('/api/watchlist/save', { tickers }),

  // Predictor (T/Z + L-combo, 4 tables)
  predict: (ticker, tf = '1d') =>
    get(`/api/predict/${ticker}?tf=${tf}`),
  pooledPredict: (ticker, tf = '1d', universe = 'sp500') =>
    get(`/api/pooled-predict/${ticker}?tf=${tf}&universe=${universe}`),
  pooledStatsBuild: (universe = 'sp500', interval = '1d', max_tickers = 2000) =>
    post(`/api/pooled-stats/build?universe=${universe}&interval=${interval}&max_tickers=${max_tickers}`),
  pooledStatsStatus: (universe = 'sp500', interval = '1d') =>
    get(`/api/pooled-stats/status?universe=${universe}&interval=${interval}`),

  // L-combo predictor (dedicated)
  lPredict: (ticker, tf = '1d') =>
    get(`/api/l-predict/${ticker}?tf=${tf}`),

  // T/Z × L stats matrix
  tzLStats: (ticker, tf = '1d') =>
    get(`/api/tz-l-stats/${ticker}?tf=${tf}`),

  // Scanner
  scanResults: (tf = '1d', limit = 100, tab = 'all', min_score = 0) =>
    get(`/api/scan/results?tf=${tf}&limit=${limit}&tab=${tab}&min_score=${min_score}`),
  scanTrigger: (tf = '1d') =>
    post(`/api/scan/trigger?tf=${tf}`),
  scanStatus: () =>
    get('/api/scan/status'),

  // Combined
  combinedScan: (tf = '1d', min_score = 4, tab = 'bull', limit = 100) =>
    get(`/api/combined-scan?tf=${tf}&min_score=${min_score}&tab=${tab}&limit=${limit}`),

  // Pump combos
  pumpCombos: (threshold = 2.0, window = 20, combo_len = 3, limit = 50) =>
    get(`/api/pump-combos?threshold=${threshold}&window=${window}&combo_len=${combo_len}&limit=${limit}`),
  pumpTrigger: (threshold = 2.0, window = 20, combo_len = 3) =>
    post(`/api/pump-combos/trigger?threshold=${threshold}&window=${window}&combo_len=${combo_len}`),

  // 260323 Combo scan
  comboScan: (signal = 'all', limit = 200) =>
    get(`/api/combo-scan?signal=${signal}&limit=${limit}`),
  comboScanTrigger: (tf = '1d', n_bars = 3) =>
    post(`/api/combo-scan/trigger?tf=${tf}&n_bars=${n_bars}`),
  comboScanStatus: () =>
    get('/api/combo-scan/status'),
  comboScanDebug: (ticker, tf = '1d', rows = 7, n_bars = 3) =>
    get(`/api/combo-scan/debug/${ticker}?tf=${tf}&rows=${rows}&n_bars=${n_bars}`),

  // Power Scan (260323 + T/Z + WLNBB confluence)
  powerScan: (limit = 200) =>
    get(`/api/power-scan?limit=${limit}`),
  powerScanTrigger: (tf = '1d', n_bars = 3) =>
    post(`/api/power-scan/trigger?tf=${tf}&n_bars=${n_bars}`),
  powerScanStatus: () =>
    get('/api/power-scan/status'),

  // BR Scan (260328 Break Readiness)
  brScan: (limit = 300, min_br = 0, entry = 'all', tf = '1d') =>
    get(`/api/br-scan?limit=${limit}&min_br=${min_br}&entry=${entry}&tf=${tf}`),
  brScanTrigger: (tf = '1d') =>
    post(`/api/br-scan/trigger?tf=${tf}`),
  brScanStatus: () =>
    get('/api/br-scan/status'),

  // Turbo Scan (unified all-engine)
  turboScan: (limit = 2000, min_score = 0, direction = 'bull', tf = '1d', universe = 'sp500', filters = {}) => {
    const p = new URLSearchParams({ limit, min_score, direction, tf, universe })
    if (filters.price_min > 0)    p.set('price_min', filters.price_min)
    if (filters.price_max < 1e9)  p.set('price_max', filters.price_max)
    if (filters.rsi_min > 0)      p.set('rsi_min',   filters.rsi_min)
    if (filters.rsi_max < 100)    p.set('rsi_max',   filters.rsi_max)
    if (filters.cci_min > -9999)  p.set('cci_min',   filters.cci_min)
    if (filters.cci_max < 9999)   p.set('cci_max',   filters.cci_max)
    if (filters.vol_min > 0)      p.set('vol_min',   filters.vol_min)
    if (filters.vol_max > 0)      p.set('vol_max',   filters.vol_max)
    return get(`/api/turbo-scan?${p}`)
  },
  turboScanTrigger: (tf = '1d', universe = 'sp500', lookback_n = 5, partialDay = false, minVolume = 0, minStoreScore = 5) =>
    post(`/api/turbo-scan/trigger?tf=${tf}&universe=${universe}&lookback_n=${lookback_n}&partial_day=${partialDay}&min_volume=${minVolume}&min_store_score=${minStoreScore}`),
  turboScanStatus: () =>
    get('/api/turbo-scan/status'),
  turboScanReset: () =>
    post('/api/turbo-scan/reset'),

  // Signal correlation
  signalCorrelation: (tf = '1d', universe = 'sp500', min_pct = 15) =>
    get(`/api/signal-correlation?tf=${tf}&universe=${universe}&min_pct=${min_pct}`),

  // Single-ticker Turbo analysis
  turboAnalyze: (ticker, tf = '1d') =>
    get(`/api/turbo-analyze/${ticker}?tf=${tf}`),

  // Signal stats — per-ticker signal performance analyzer
  signalStats: (ticker, tf = '1d', signals = [], combo = false, minN = 5) => {
    const p = new URLSearchParams({ tf, signals: signals.join(','), combo, min_n: minN })
    return get(`/api/signal-stats/${ticker}?${p}`)
  },

  // Signal stats — pooled SP500 aggregate
  signalStatsPooledBuild: (tf = '1d', universe = 'sp500', signals = [], maxTickers = 500) =>
    post(`/api/signal-stats/pooled/build?tf=${tf}&universe=${universe}&signals=${signals.join(',')}&max_tickers=${maxTickers}`),
  signalStatsPooledStatus: (tf = '1d', universe = 'sp500') =>
    get(`/api/signal-stats/pooled/status?tf=${tf}&universe=${universe}`),

  // Superchart — per-bar signal matrix
  barSignals: (ticker, tf = '1d', bars = 80) =>
    get(`/api/bar_signals/${ticker}?tf=${tf}&bars=${bars}`),

  // 1D←1H decomposition: each day broken into its 1H bars (TZ token + L + vol class)
  anatomyHistory: (ticker, limit = 5000) => get(`/api/anatomy-history/${ticker}?limit=${limit}`),
  v4Marks:  (ticker, limit = 400) => get(`/api/studio/v4-marks/${ticker}?limit=${limit}`),
  v4Latest: () => get('/api/studio/v4-latest'),
  day1h: (ticker, days = 45) =>
    get(`/api/day1h/${ticker}?days=${days}`),

  // 🧠 Decision brain: today's risk-budgeted BUY plans + regime
  brainDecisions: (critique = false) =>
    get(`/api/brain/decisions?critique=${critique}`),
  brainRegime: () => get('/api/brain/regime'),
  brainJournal: () => get('/api/brain/journal'),
  brainOpen: (pos) => post('/api/brain/journal/open', pos),
  brainClose: (ticker, exitPrice, reason = '') =>
    post('/api/brain/journal/close', { ticker, exit_price: exitPrice, reason }),
  brainClosed: () => get('/api/brain/closed'),
  brainPostmortem: (ticker) => get(`/api/brain/postmortem?ticker=${encodeURIComponent(ticker)}`),
  brainLearningLog: () => get('/api/brain/learning-log'),
  brainLearn: (apply = false) => get(`/api/brain/learn?apply=${apply}`),
  brainRevalidate: (apply = false) => get(`/api/brain/revalidate?apply=${apply}`),
  brainMap: () => get('/api/brain/map'),
  brainDiscoveries: () => get('/api/brain/discoveries'),
  brainMine: (apply = false) => get(`/api/brain/mine?apply=${apply}`),
  brainRequests: (status = '') => get(`/api/brain/requests${status ? `?status=${status}` : ''}`),
  brainAnswer: (id, answer) => post('/api/brain/requests/answer', { id, answer }),
  brainPending: () => get('/api/brain/pending'),
  brainAutoTake: (apply = false, maxAge = 1) =>
    get(`/api/brain/auto-take?apply=${apply}&max_age=${maxAge}`),
  brainAnswerRequests: (apply = false) => get(`/api/brain/answer-requests?apply=${apply}`),
  brainAutoAnswer: (apply = false) => get(`/api/brain/auto-answer?apply=${apply}`),
  brainOverview: () => get('/api/brain/overview'),
  analyticsAtoms: (q, limit = 60) => get(`/api/analytics/atoms?q=${encodeURIComponent(q)}&limit=${limit}`),
  analyticsEval: (expr) => post('/api/analytics/eval', expr),
  analyticsLedger: (limit = 40) => get(`/api/analytics/ledger?limit=${limit}`),
  analyticsStatus: () => get('/api/analytics/status'),
  analyticsBeliefs: (p = {}) => get(`/api/analytics/beliefs?${new URLSearchParams(p)}`),
  analyticsBelief: (signal) => get(`/api/analytics/belief?signal=${encodeURIComponent(signal)}`),
  analyticsDateDiff: (a, b) => get(`/api/analytics/datediff?a=${a}&b=${b}`),
  analyticsTournament: (signal = '') => get(`/api/analytics/tournament${signal ? '?signal=' + encodeURIComponent(signal) : ''}`),
  analyticsDiscovery: (batch = '') => get(`/api/analytics/discovery${batch ? '?batch=' + encodeURIComponent(batch) : ''}`),
  analyticsBarAtoms: (ticker, d) => get(`/api/analytics/bar-atoms?ticker=${encodeURIComponent(ticker)}&d=${d}`),
  analyticsBarMine: (ticker, d, mode) => get(`/api/analytics/bar-mine?ticker=${encodeURIComponent(ticker)}&d=${d}&mode=${mode}`),
  analyticsRangeAtoms: (ticker, d0, d1) => get(`/api/analytics/range-atoms?ticker=${encodeURIComponent(ticker)}&d0=${d0}&d1=${d1}`),
  analyticsMineStart: (ticker, d, mode, d0 = null, horizon = 'book60', tol = 1) => post('/api/analytics/bar-mine/start', { ticker, d, mode, d0, horizon, tol }),
  analyticsSituationStart: (situation, terms, mode) => post('/api/analytics/situation-search/start', { situation, terms, mode }),
  analyticsWordStart: (words, terms, mode) => post('/api/analytics/word-search/start', { words, terms, mode }),
  analyticsSitMineStart: (sids, window, mode, horizon) => post('/api/analytics/sit-mine/start', { sids, window, mode, horizon }),
  analyticsQuickColumns: () => get('/api/analytics/quick-check/columns'),
  analyticsQuickCatalogue: () => get('/api/analytics/quick-check/catalogue'),
  analyticsQuickTermsStart: (terms, h, from, to) => post('/api/analytics/quick-check/terms/start', { terms, h, from, to }),
  analyticsQuickStart: (where, h, from, to, liquid) => post('/api/analytics/quick-check/start', { where, h, from, to, liquid }),
  analyticsSaved: () => get('/api/analytics/saved'),
  analyticsStudies: () => get('/api/analytics/studies'),
  analyticsStudy: (dir) => get(`/api/analytics/studies/${encodeURIComponent(dir)}`),
  analyticsSituationZones: (ticker, words, terms) => post('/api/analytics/situation-zones', { ticker, words, terms }),
  analyticsSituationToday: (words, terms) => post('/api/analytics/situation-today', { words, terms }),
  analyticsSituationSummary: (ticker, favs) => post('/api/analytics/situation-summary', { ticker, favs }),
  analyticsFavAdd: (item) => post('/api/analytics/saved/favourites', item),
  analyticsFavUpdate: (id, patch) => post(`/api/analytics/saved/favourites/${id}`, patch),
  analyticsAnalysisSave: (result, name) => post('/api/analytics/saved/analyses', { result, name }),
  analyticsAnalysis: (id) => get(`/api/analytics/saved/analyses/${id}`),
  analyticsAnalysisUpdate: (id, patch) => post(`/api/analytics/saved/analyses/${id}`, patch),
  analyticsFmStart: (expr) => post('/api/analytics/fm/start', expr),
  analyticsJob: (id, tail = 60) => get(`/api/analytics/jobs/${id}?tail=${tail}`),
  analyticsJobCancel: (id) => post(`/api/analytics/jobs/${id}/cancel`),
  analyticsMotion: () => get('/api/analytics/motion'),
  analyticsNodes: () => get('/api/analytics/nodes'),
  analyticsHome: (rebuild = false) => get(`/api/analytics/home${rebuild ? '?rebuild=true' : ''}`),
  analyticsWhy: (signal = '') => get(`/api/analytics/why${signal ? '?signal=' + encodeURIComponent(signal) : ''}`),
  analyticsWhyExplain: (signal, ticker, d) => get(`/api/analytics/why/explain?signal=${encodeURIComponent(signal)}&ticker=${encodeURIComponent(ticker)}&d=${d}`),
  analyticsFactors: (kind = 'book60', window = 60) => get(`/api/analytics/factors?kind=${kind}&window=${window}`),
  brainAsk: (ticker) => get(`/api/brain/ask?ticker=${encodeURIComponent(ticker)}`),
  brainDecideProposal: (id, approve) => post('/api/brain/proposals/decide', { id, approve }),
  brainDayTrace: (rebuild = false) => get(`/api/brain/day-trace${rebuild ? '?rebuild=true' : ''}`),
  brainRebuildReport: () => get('/api/brain/rebuild-report'),

  // DB-sourced bars (stored OHLC + 6-line chart codes, matches Sequence Builder)
  studioBars: (ticker, limit = 300, tf = '1d') =>
    get(`/api/studio/bars/${ticker}?limit=${limit}&tf=${tf}`),
  studioWeeklyBars: (ticker, limit = 300) =>
    get(`/api/studio/bars/${ticker}?limit=${limit}&tf=1w`),

  // L-BAL — 15m L-label balance of each 1D session (UDN / UDN+) + ★ ★★ ★★★ ○○○ XXX marks.
  // Descriptive only (research family closed NULL); chart overlay line + Superchart row.
  lbalMarks: (ticker, limit = 400) =>
    get(`/api/studio/lbal-marks/${ticker}?limit=${limit}`),
  // L-VX — daily L34 / L46 graded V · VL · VH · VX (volume > SMA20, 15m / 60m echo). Descriptive only.
  lvxMarks: (ticker, limit = 400) =>
    get(`/api/studio/lvx-marks/${ticker}?limit=${limit}`),
  // OVD daily map — OB/RC/CD/HO ·30/·60 + NM? tokens (opening-volume logics). Descriptive only.
  ovdmapMarks: (ticker, limit = 400) =>
    get(`/api/studio/ovdmap-marks/${ticker}?limit=${limit}`),
  // VOL7 — 7-level volume regime (MR primary, σ comparison), jumps, VB2, SHIFT. Descriptive only.
  vol7Marks: (ticker, limit = 400) =>
    get(`/api/studio/vol7-marks/${ticker}?limit=${limit}`),
  // SHAPE × CONTEXT — the seven body-nest shapes (display priority MTH>CL4>MID>EXP>CON>LST>WRP),
  // the ↑↓ arrow on the swallow shapes, EFFORT 0-2, 📍🧱🏆 legs, ⛔KNIFE and the two cluster axes
  // 🎯 diversity / 🔁 density. DESCRIPTIVE ONLY — four sealed families, k=21, 0 BUILD; clustering
  // measured monotonically WORSE. The one two-window cell is LST↑ and it is a VETO.
  shapectxMarks: (ticker, limit = 400) =>
    get(`/api/studio/shapectx-marks/${ticker}?limit=${limit}`),

  // PRICE × VOLUME — the nine ordinal shapes of "260921_PV_MULTI", on BOTH price sources
  // (pv_c close, pv_o ohlc4). Descriptive only: PV_MULTI_V1 sealed k=9 → 0 BUILD / 4 VETO / 5 NULL.
  pvMultiMarks: (ticker, limit = 400) =>
    get(`/api/studio/pv-multi-marks/${ticker}?limit=${limit}`),

  // VOL ECHO — "260925_VOL_ECHO" at its defaults: SPIKE · SPK · VE · Q · R · ▲/▼ · BO▲ BD▼ BOV▲ BDV▼.
  // Descriptive only: long studies NULL; QR_REL_V1 veto (Q∧R → first ▲) recorded, not applied.
  volEchoMarks: (ticker, limit = 400) =>
    get(`/api/studio/vol-echo-marks/${ticker}?limit=${limit}`),

  // Today's LIVE forming 1d bar(s) + signals (Massive, 15-min delayed) to append
  // onto the DB chart. Returns {bars:[...]} with date > `after`; [] when closed.
  studioLiveTail: (ticker, after = '') =>
    get(`/api/studio/live-tail/${ticker}?after=${encodeURIComponent(after)}`),

  // TZ Sequence Lab — rank N-bar T/Z sequences by forward outcome
  studioSeqLab: (params = {}) => {
    const q = new URLSearchParams(
      Object.entries(params).filter(([, v]) => v !== null && v !== undefined && v !== '')
    )
    return get(`/api/studio/seq-lab?${q.toString()}`)
  },

  // Realized backtest of an entry condition (entry next open, target/stop/time exit)
  studioSeqBacktest: (params = {}) => {
    const q = new URLSearchParams(
      Object.entries(params).filter(([, v]) => v !== null && v !== undefined && v !== '')
    )
    return get(`/api/studio/seq-backtest?${q.toString()}`)
  },

  // Playbook — predefined setups run through the backtest gate + today's live matches
  studioPlaybook: (params = {}) => {
    const q = new URLSearchParams(
      Object.entries(params).filter(([, v]) => v !== null && v !== undefined && v !== '')
    )
    return get(`/api/studio/playbook?${q.toString()}`)
  },

  // Settings
  getSettings: () => get('/api/settings'),
  saveSettings: (s) => post('/api/settings', s),

  getConfig: () => get('/api/config'),

  // Admin
  adminScanHistory: () => get('/api/admin/scan-history'),
  adminScanStart:   (tf, universe, minStoreScore = 5) => post(`/api/admin/scan-start?tf=${tf}&universe=${universe}&min_store_score=${minStoreScore}`),

  // Stock Stat — bulk per-bar signal CSV
  stockStatTrigger: (tf = '1d', universe = 'sp500', bars = 60) =>
    post(`/api/stock-stat/trigger?tf=${tf}&universe=${universe}&bars=${bars}`),
  stockStatStatus: () =>
    get('/api/stock-stat/status'),
  stockStatDownloadUrl: () => BASE + '/api/stock-stat/download',

  // ULTRA — read-only signal aggregation orchestrator (no new score)
  // Trigger an orchestrated ULTRA scan (Turbo + TZ/WLNBB stock_stat + enrichments)
  ultraScanTrigger: (tf = '1d', universe = 'sp500', opts = {}) => {
    const p = new URLSearchParams({ tf, universe })
    if (opts.lookbackN     != null) p.set('lookback_n',      opts.lookbackN)
    if (opts.partialDay    != null) p.set('partial_day',     opts.partialDay)
    if (opts.minVolume     != null) p.set('min_volume',      opts.minVolume)
    if (opts.minStoreScore != null) p.set('min_store_score', opts.minStoreScore)
    if (opts.nasdaqBatch)           p.set('nasdaq_batch',    opts.nasdaqBatch)
    if (opts.stockStatBars != null) p.set('stock_stat_bars', opts.stockStatBars)
    if (opts.minPrice      != null) p.set('min_price',       opts.minPrice)
    if (opts.maxPrice      != null) p.set('max_price',       opts.maxPrice)
    if (opts.maxWorkers    != null) p.set('max_workers',     opts.maxWorkers)
    return post(`/api/ultra-scan/trigger?${p}`)
  },
  ultraScanStatus: () => get('/api/ultra-scan/status'),
  ultraScanResults: (universe = 'sp500', tf = '1d', nasdaq_batch = '') => {
    const p = new URLSearchParams({ universe, tf })
    if (nasdaq_batch) p.set('nasdaq_batch', nasdaq_batch)
    return get(`/api/ultra-scan/results?${p}`)
  },
  // DB-backed scan — instant (~1-2 sec) read from enriched Studio DB
  ultraScanFromDB:  (universes = ['sp500', 'nasdaq'], opts = {}) =>
    post('/api/studio/ultra-from-db', { universes, ...opts }),
  // Hybrid Preview scan — DB history + today's LIVE forming bar (Massive),
  // full signal suite recomputed. Falls back to DB scan off-hours.
  ultraPreview:     (universes = ['sp500', 'nasdaq'], opts = {}) =>
    post('/api/studio/ultra-preview', { universes, ...opts }),
  // Stage 2 — enrich a chosen subset of tickers. POSTs JSON body.
  ultraScanEnrich: ({ universe = 'sp500', tf = '1d', nasdaq_batch = '',
                       tickers = [], direction = 'all',
                       minPrice, maxPrice, minVolume,
                       stockStatBars, maxWorkers } = {}) => {
    const body = { universe, tf, nasdaq_batch, tickers, direction }
    if (minPrice      != null) body.min_price        = minPrice
    if (maxPrice      != null) body.max_price        = maxPrice
    if (minVolume     != null) body.min_volume       = minVolume
    if (stockStatBars != null) body.stock_stat_bars  = stockStatBars
    if (maxWorkers    != null) body.max_workers      = maxWorkers
    return post('/api/ultra-scan/enrich', body)
  },
  // Backwards-compat: same payload as /results
  ultraScan: (params) => get(`/api/ultra-scan?${new URLSearchParams(params)}`),

  // Sequence Scan — universe-wide N-bar T/Z sequence analyzer
  sequenceScanTrigger: (params = {}) => {
    const p = new URLSearchParams()
    for (const [k, v] of Object.entries(params)) {
      if (v != null && v !== '') p.set(k, v)
    }
    return post(`/api/sequence-scan/trigger?${p}`)
  },
  sequenceScanStatus:  (params = {}) => {
    const p = new URLSearchParams()
    for (const [k, v] of Object.entries(params)) {
      if (v != null && v !== '') p.set(k, v)
    }
    return get(`/api/sequence-scan/status?${p}`)
  },
  sequenceScanResults: (params = {}) => {
    const p = new URLSearchParams()
    for (const [k, v] of Object.entries(params)) {
      if (v != null && v !== '') p.set(k, v)
    }
    return get(`/api/sequence-scan/results?${p}`)
  },

  // Sector Analysis
  sectorOverview: ()               => get('/api/sectors/overview'),
  globalMarkets:  ()               => get('/api/global-markets'),   // 🌍 FX · metals · crypto
  sectorDetail:   (etf)            => get(`/api/sectors/${etf}`),
  sectorRRG:      (trail = 12)     => get(`/api/sectors/rrg?trail=${trail}`),
  sectorHeatmap:  (metric = 'return_1d') => get(`/api/sectors/heatmap?metric=${metric}`),
  sectorMacro:    ()               => get('/api/sectors/macro'),

  // Paper Portfolio
  portfolioOpen:       ()           => get('/portfolio/open'),
  portfolioStats:      (days = 90)  => get(`/portfolio/stats?days=${days}`),
  portfolioList:       (params = {}) => {
    const p = new URLSearchParams()
    Object.entries(params).forEach(([k, v]) => v != null && p.set(k, v))
    return get(`/portfolio/?${p}`)
  },
  portfolioDailyCheck: ()           => post('/portfolio/daily-check'),
  portfolioScanAndAdd: (universe = 'sp500', tf = '1d') =>
    post(`/portfolio/scan-and-add?universe=${universe}&tf=${tf}`),
  portfolioSetEntryPrice: (prices) =>
    post('/portfolio/entry-price', prices),

  // ── Analytic Studio ─────────────────────────────────────────────────────────
  studioStats:         (tf = '1d')             => get(`/api/studio/stats?tf=${tf}`),
  studioImport:        (universes)             => post('/api/studio/import', { universes }),
  studioImportStatus:  ()                      => get('/api/studio/import/status'),
  studioEnrich:        (universe = 'sp500', max_workers = 1) =>
    post('/api/studio/enrich', { universe, max_workers }),
  studioEnrichStatus:  ()                      => get('/api/studio/enrich/status'),
  studioIncremental:   (universes = ['sp500','nasdaq']) =>
    post('/api/studio/incremental-update', { universes }),
  studioIncrementalStatus: ()                  => get('/api/studio/incremental-update/status'),
  studioEdgeTrigger:   (body = {})             => post('/api/studio/edge-scan/trigger', body),
  studioEdgeStatus:    ()                      => get('/api/studio/edge-scan/status'),
  studioEdgeResults:   (params = {})           => {
    const p = new URLSearchParams()
    Object.entries(params).forEach(([k, v]) => v != null && v !== '' && p.set(k, v))
    return get(`/api/studio/edge-scan/results?${p}`)
  },
  // ACC Exit (Breakout Hunter)
  studioAccMine:       ()                      => post('/api/studio/acc-exit/mine-lifts', {}),
  studioAccStatus:     ()                      => get('/api/studio/acc-exit/status'),
  studioAccLifts:      ()                      => get('/api/studio/acc-exit/lifts'),
  studioAccHunter:     (params = {})           => {
    const p = new URLSearchParams()
    Object.entries(params).forEach(([k, v]) => v != null && v !== '' && p.set(k, v))
    return get(`/api/studio/acc-exit/hunter?${p}`)
  },
  // Per-ticker calibration
  studioCalibTrigger:  ()           => post('/api/studio/acc-exit/calibrate-per-ticker', {}),
  studioCalibStatus:   ()           => get('/api/studio/acc-exit/calibrate-status'),
  studioTickerLifts:   (ticker, universe) => {
    const p = new URLSearchParams()
    if (universe) p.set('universe', universe)
    return get(`/api/studio/acc-exit/ticker-lifts/${ticker}?${p}`)
  },
  studioPresets:       ()                      => get('/api/studio/presets'),

  studioEventsDetect:  (body)                  => post('/api/studio/events/detect', body),
  studioEventsSummary: (tf = '1d')             => get(`/api/studio/events/summary?tf=${tf}`),
  studioEventsList:    (params = {})           => {
    const p = new URLSearchParams()
    Object.entries(params).forEach(([k, v]) => v != null && v !== '' && p.set(k, v))
    return get(`/api/studio/events/list?${p}`)
  },

  studioPatternsMine:  (body)                  => post('/api/studio/patterns/mine', body),

  studioMiss:          (body)                  => post('/api/studio/analysis/miss', body),
  studioFP:            (body)                  => post('/api/studio/analysis/false-pos', body),

  studioScoreDefine:   (body)                  => post('/api/studio/scoring-lab/define', body),
  studioScoreList:     ()                      => get('/api/studio/scoring-lab/list'),
  studioScoreBacktest: (body)                  => post('/api/studio/scoring-lab/backtest', body),

  studioTickerBars:    (ticker, limit = 120)   => get(`/api/studio/bars/${ticker}?limit=${limit}`),
  studioBarsSearch:    (body)                  => post('/api/studio/bars/search', body),

  studioSigFilters:    (tf = '1d')             => get(`/api/studio/signal-stats/filters?tf=${tf}`),
  studioSigQuery:      (body)                  => post('/api/studio/signal-stats/query', body),
  studioSigRank:       (body)                  => post('/api/studio/signal-stats/rank', body),
  studioSigSequence:   (body)                  => post('/api/studio/signal-stats/sequence', body),
  studioConfluence:    (body)                  => post('/api/studio/confluence-sequence', body),
  studioExactSequence: (body)                  => post('/api/studio/exact-sequence', body),
  studioQSequence:     (body)                  => post('/api/studio/q-sequence', body),
  studioQSequenceBars: (ticker, n = 6, tf = '1d') => get(`/api/studio/q-sequence/bars?ticker=${encodeURIComponent(ticker)}&n=${n}&tf=${tf}`),
  studioIntradayConfirmScore: (trigger)        => get(`/api/studio/intraday-confirm-score?trigger=${encodeURIComponent(trigger || '')}`),
  studioExactSeq1hFilter: (body)               => post('/api/studio/exact-sequence-1h-filter', body),

  // Column breakdowns — descriptive counts only. The column list is SERVED, never hardcoded
  // here, so the allowlist has one home (sources.py) instead of a copy that drifts.
  studioDescribeColumns: ()                    => get('/api/studio/describe/columns'),
  studioDescribe:        (body)                => post('/api/studio/describe', body),

  // Measurement console — matched-control measurement of one expression; charges k on delivery
  studioMeasureColumns:  ()                    => get('/api/studio/measure/columns'),
  studioMeasure:         (body)                => post('/api/studio/measure', body),
  studioReplay2:         (body)                => post('/api/studio/replay2', body),

  predictSequence:     (ticker, body)          => post(`/api/predict-sequence/${ticker}`, body),

  // Pre-market price + % change (TTL 15 min, Massive snapshot)
  premarket: (tickers) => get(`/api/premarket?tickers=${tickers.join(',')}`),

  // ── QLIB lab (LightGBM factor research over DuckDB) ───────────────────────
  qlibColumns: (universe = 'sp500') => get(`/api/qlib/columns?universe=${universe}`),
  qlibModels:  ()                   => get('/api/qlib/models'),
  qlibBuild:   (body)               => post('/api/qlib/build', body),
  qlibTrain:   (body)               => post('/api/qlib/train', body),
  qlibSearch:  (body)               => post('/api/qlib/search', body),
  qlibJob:     (jobId)              => get(`/api/qlib/job/${jobId}`),
  qlibComboDiscover:      (body)    => post('/api/qlib/combo/discover', body || {}),
  qlibComboOptimizeExits: (limit=30) => post(`/api/qlib/combo/optimize-exits?limit=${limit}`, {}),
  qlibComboCatalog:       (status)  => get(`/api/qlib/combo/catalog${status?`?status=${status}`:''}`),
  qlibComboDiscoverPnl:   (body)    => post('/api/qlib/combo/discover-pnl', body || {}),
  qlibComboDiscoverV2:    (body)    => post('/api/qlib/combo/discover-v2', body || {}),
  qlibComboCatalogV2:     (horizon=10, status) => get(`/api/qlib/combo/catalog-v2?horizon=${horizon}${status?`&status=${status}`:''}`),
  qlibComboCatalogPnl:    (horizon=10, status) => get(`/api/qlib/combo/catalog-pnl?horizon=${horizon}${status?`&status=${status}`:''}`),
  qlibComboPnlSummary:    ()        => get('/api/qlib/combo/pnl-summary'),
  qlibComboActive: (predicates, asOf) => get(`/api/qlib/combo/active?predicates=${encodeURIComponent(predicates)}${asOf?`&as_of=${asOf}`:''}`),
}
