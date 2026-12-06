import { useState, useEffect, useMemo } from 'react'
import { lazy, Suspense } from 'react'
// 2026-11-10 (user "am ganyofilebebs minda rom supercharti qondet zustad"): the full Superchart replaces the tab's own chart;
// the tab's overlays go in through chartExtra. Lazy — SuperchartPanel is the app's heaviest chunk.
const SuperchartPanel = lazy(() => import('./SuperchartPanel'))
const SC_FALLBACK = <div className="text-[11px] text-md-on-surface-var p-2">Superchart იტვირთება…</div>

// △ Triangles — two converging pivot trendlines (user, 2026-11-04: Gold 1D 2025, OKLO 1D 2025). Watchlist / reading
// layer: breakouts over pivot trendlines were measured NULL (trendlines.py validation, Zanger flag/pennant); the
// compression edge that holds on 20 years is 🧱 Coil-Floor. Backend: ai_journal/triangles.py.
const TF = {
  '1d': { label: '1D', recent: [1, 3, 5, 10, 20], recentDef: 5, limit: 1000, hist: [1000, 2500] },
  '4h': { label: '4H', recent: [1, 2, 4, 10], recentDef: 4, limit: 1000, hist: [1000, 2500] },
  '1h': { label: '1H', recent: [1, 7, 14, 35], recentDef: 7, limit: 1200, hist: [1200, 2500] },
  '1w': { label: '1W', recent: [1, 2, 4, 8], recentDef: 2, limit: 500, hist: [500, 1500] },
}
const TYPES = {
  symmetric:     { label: '◆ sym',  text: 'symmetric — upper line falls, lower line rises' },
  ascending:     { label: '◢ asc',  text: 'ascending — flat upper line, rising lower line' },
  descending:    { label: '◥ desc', text: 'descending — falling upper line, flat lower line' },
  falling_wedge: { label: '↘ f-wedge', text: 'falling wedge — both lines fall, converging' },
  rising_wedge:  { label: '↗ r-wedge', text: 'rising wedge — both lines rise, converging' },
}
const STATUS = {
  forming: { color: '#fbbf24', shape: '⏳', label: 'forming', text: 'price still inside the triangle' },
  up:      { color: '#34d399', shape: '↑', label: 'broke up', text: 'first close above the upper line' },
  down:    { color: '#fb7185', shape: '↓', label: 'broke down', text: 'first close below the lower line' },
}
const LINE = { forming: 'rgba(251,191,36,0.95)', up: 'rgba(52,211,153,0.95)', down: 'rgba(251,113,133,0.95)' }
const SORTS = {
  score:  { label: 'quality', fn: (a, b) => b.score - a.score },
  recent: { label: 'newest break', fn: (a, b) => (a.bars_since_break ?? 999) - (b.bars_since_break ?? 999) || b.score - a.score },
  apex:   { label: 'nearest apex', fn: (a, b) => (b.progress ?? 0) - (a.progress ?? 0) },
  tight:  { label: 'tightest', fn: (a, b) => a.conv - b.conv },
  long:   { label: 'longest', fn: (a, b) => b.len_bars - a.len_bars },
  vol:    { label: 'break vol×', fn: (a, b) => (b.break_vol_mult ?? 0) - (a.break_vol_mult ?? 0) },
  absorb: { label: '🔊 most lower-line absorption', fn: (a, b) => (b.absorb_eps ?? 0) - (a.absorb_eps ?? 0) || (a.supply_eps ?? 0) - (b.supply_eps ?? 0) || b.score - a.score },
  supply: { label: '🔊 most upper-line supply', fn: (a, b) => (b.supply_eps ?? 0) - (a.supply_eps ?? 0) || b.score - a.score },
}
// 🔊 volume map (2026-11-09, user "triangle-shic, davinaxavdit romel xazze ufro aqtiuria"): ≥ 3× volume episodes inside the
// pattern before the break (spikes ≤ 5 bars apart = one; its biggest bar votes) → which line's quarter the bar reached
// (lower / middle / upper) and who won it (close upper half ↑ / lower half ↓). Display only, untested.
const VZ = { lower: '↓ხაზი', middle: 'შუა', upper: '↑ხაზი' }
const vmapTxt = (m) => !m ? '' : Object.entries(VZ).flatMap(([z, lab]) => {
  const [u, d] = m[z] || [0, 0]
  return u + d ? [`${lab} ${u ? u + '↑' : ''}${u && d ? ' ' : ''}${d ? d + '↓' : ''}`] : []
}).join(' · ')
const VTITLE = 'ფიგურის შიგნით (გარღვევამდე) ≥ 3× მოცულობის ეპიზოდები (≤ 5 ბარის დაშორებით = ერთი): რომელი ხაზის მეოთხედს შეეხო ბარი — ' +
  'ქვედა ხაზი / შუა / ზედა ხაზი; ↑ = დახურვა ბარის ზედა ნახევარში (მყიდველმა აჯობა), ↓ = ქვედა ნახევარში. ↓ხაზი ↑ = შთანთქმა ქვედა ხაზზე, ' +
  '↑ხაზი ↓ = მიწოდება ზედა ხაზზე. სადამკვირვებლოა, არა სიგნალი — გაუზომავი; სამკუთხედის გარღვევა 20 წელზე NULL იყო (TRIANGLE_V1 0/3).'
const sel = 'px-1.5 py-0.5 text-[11px] rounded bg-md-surface-high border border-white/10 text-md-on-surface'
const fmtPct = (v) => v == null ? '—' : `${v > 0 ? '+' : ''}${Number(v).toFixed(1)}%`
const load = (k, d) => { try { return localStorage.getItem(k) || d } catch { return d } }
const save = (k, v) => { try { localStorage.setItem(k, v) } catch {} }

export default function TrianglesPanel() {
  const [tf, setTfRaw] = useState(() => { const v = load('triangles.tf', '1d'); return TF[v] ? v : '1d' })
  const setTf = (v) => { save('triangles.tf', v); setTfRaw(v) }
  return <TrianglesView key={tf} tf={tf} switcher={
    <div className="flex gap-1">
      {Object.entries(TF).map(([k, v]) => (
        <button key={k} onClick={() => setTf(k)}
          className={`px-2 py-0.5 text-[11px] rounded border ${tf === k ? 'bg-violet-700/50 border-violet-400 text-white' : 'bg-md-surface-high border-white/10 text-md-on-surface-var'}`}>{v.label}</button>
      ))}
    </div>} />
}

function TrianglesView({ tf, switcher }) {
  const cfg = TF[tf]
  const [recent, setRecent] = useState(cfg.recentDef)
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [loading, setLoading] = useState(false)
  const [selected, setSelected] = useState(null)
  const [statusF, setStatusF] = useState({ forming: true, up: true, down: false })
  const [typeF, setTypeF] = useState({ symmetric: true, ascending: true, descending: true, falling_wedge: false, rising_wedge: false })
  const [minTouch, setMinTouch] = useState(7)
  const [minProg, setMinProg] = useState(0.5)
  const [maxHeight, setMaxHeight] = useState(60)
  const [minPrice, setMinPrice] = useState(5)
  const [minDv, setMinDv] = useState(5)
  const [hideSeam, setHideSeam] = useState(true)
  const [volF, setVolF] = useState('all')      // 🔊 all · absorb (lower-line ↑ ≥ 2) · supply (upper-line ↓ ≥ 2)
  const [sortKey, setSortKey] = useState('score')
  const [search, setSearch] = useState('')
  const [copied, setCopied] = useState(false)
  const [hist, setHist] = useState(null)       // /api/triangles/{ticker} — every pattern on the chart
  const [pinned, setPinned] = useState(null)   // a ticker typed into "any ticker" — shown even when the scan does not list it
  const [anyTk, setAnyTk] = useState('')
  const [histLim, setHistLim] = useState(cfg.hist[1])   // bars searched for the ticker's past patterns (2500 = the chart endpoint's cap; ≥ all the 1D DB has)
  // chart layers on / off (2026-11-10, user "chartze es xazebi saidan gavtisho xolme rom momindes?") — remembered in this browser
  const [showLines, setShowLines] = useState(() => { try { return localStorage.getItem('triangles_lines') !== '0' } catch (_) { return true } })
  const [showSpikes, setShowSpikes] = useState(() => { try { return localStorage.getItem('triangles_spikes') !== '0' } catch (_) { return true } })
  const flip = (k, set) => set(v => { try { localStorage.setItem(k, v ? '0' : '1') } catch (_) {} return !v })
  const [focus, setFocus] = useState(null)     // start of the pattern clicked in the history list

  useEffect(() => {
    let dead = false
    setLoading(true); setErr(null)
    fetch(`/api/triangles/scan?tf=${tf}&recent=${recent}`).then(r => r.json())
      .then(d => { if (!dead) { d.error ? setErr(d.error) : setData(d) } })
      .catch(e => !dead && setErr(String(e)))
      .finally(() => !dead && setLoading(false))
    return () => { dead = true }
  }, [tf, recent])

  const rows = useMemo(() => {
    const arr = (data?.rows || []).filter(r =>
      statusF[r.status] && typeF[r.type]
      && r.touches_up + r.touches_dn >= minTouch
      && (r.status !== 'forming' || (r.progress ?? 0) >= minProg)
      && r.height_pct <= maxHeight
      && r.close >= minPrice && (r.dollar_vol_m ?? 0) >= minDv
      && (!hideSeam || !r.seam)
      && (volF === 'all' || (volF === 'absorb' ? (r.absorb_eps ?? 0) >= 2 : (r.supply_eps ?? 0) >= 2))
      && (!search || r.ticker.includes(search.toUpperCase())))
    return arr.sort(SORTS[sortKey].fn)
  }, [data, statusF, typeF, minTouch, minProg, maxHeight, minPrice, minDv, hideSeam, volF, sortKey, search])

  useEffect(() => {
    if (pinned) return
    if (rows.length && !rows.some(r => r.ticker === selected)) setSelected(rows[0].ticker)
  }, [rows, selected, pinned])
  const openAny = () => {
    const t = anyTk.trim().toUpperCase()
    if (!t) return
    setPinned(t); setSelected(t); setFocus(null)
  }
  const pickRow = (t) => { setPinned(null); setSelected(t); setFocus(null) }

  useEffect(() => {
    setHist(null)
    if (!selected) return
    let dead = false
    fetch(`/api/triangles/${selected}?tf=${tf}&lookback=${histLim}`).then(r => r.json())
      .then(d => { if (!dead) setHist(d) }).catch(() => {})
    return () => { dead = true }
  }, [selected, tf, histLim])

  const cur = pinned ? null : rows.find(r => r.ticker === selected)
  const pats = hist?.patterns || []
  // the bright pattern: the one clicked in the history list, else the scan's, else (typed ticker) the newest
  const mainStart = focus ?? cur?.start ?? pats[0]?.start
  const focusPat = pats.find(p => p.start === focus)
  const overlay = useMemo(() => {
    const ps = pats.length ? pats : (cur ? [cur] : [])
    return ps.flatMap(p => {
      const main = p.start === mainStart
      return p.lines.map(l => ({ points: l.points, color: LINE[p.status], width: main ? 3 : 1, style: main ? 0 : 2 }))
    })
  }, [pats, cur, mainStart])

  // 🔊 the bright pattern's volume episodes on the chart: lower-line ↑ sky below the bar, upper-line ↓ orange above, others grey
  const spikeMarks = useMemo(() => {
    const p = pats.find(x => x.start === mainStart)
    return (p?.spikes || []).map(x => {
      const abs = x.zone === 'lower' && x.dir === 'up', sup = x.zone === 'upper' && x.dir === 'down'
      return { time: x.date, position: sup ? 'aboveBar' : 'belowBar', shape: 'circle',
               color: abs ? '#7dd3fc' : sup ? '#fdba74' : '#94a3b8', text: `🔊${x.x}×` }
    })
  }, [pats, mainStart])

  const tickers = [...new Set(rows.map(r => r.ticker))]
  const copy = () => {
    navigator.clipboard?.writeText(tickers.join(',')).then(() => { setCopied(true); setTimeout(() => setCopied(false), 1500) })
  }
  const toggle = (set) => (k) => set(s => ({ ...s, [k]: !s[k] }))

  return (
    <div className="flex h-[calc(100vh-118px)] min-h-[500px] overflow-hidden">
      <div className="w-[420px] shrink-0 border-r border-white/10 flex flex-col">
        <div className="p-3 border-b border-white/10 space-y-2">
          {switcher}
          <div className="text-xs text-md-on-surface-var">
            {loading ? 'scanning…' : data ? `as-of ${data.as_of} · ${tickers.length} tickers (of ${data.count} patterns) · ${data.secs}s` : ''}
          </div>
          <div className="text-[10px] text-md-on-surface-var leading-snug">
            ორი შემხვედრი trendline (pivot high-ებზე და low-ებზე, თითოს ≥ 3 შეხება). სადამკვირვებლო სიაა, არა სიგნალი:
            ხაზის გარღვევა 20 წელზე ფულს არ იძლეოდა (trendline validation, Zanger flag/pennant = NULL); შეკუმშვის რეალური edge = 🧱 Coil-Floor.
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            {Object.entries(STATUS).map(([k, v]) => (
              <button key={k} title={v.text} onClick={() => toggle(setStatusF)(k)}
                className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${statusF[k] ? 'bg-md-surface-high border-white/30' : 'opacity-40 bg-md-surface border-white/10'}`}
                style={statusF[k] ? { color: v.color } : {}}>{v.shape} {v.label}</button>
            ))}
            <label title="broken patterns: the break bar is among the last N bars">break in last <select className={sel} value={recent} onChange={e => setRecent(Number(e.target.value))}>
              {cfg.recent.map(v => <option key={v} value={v}>{v}</option>)}</select></label>
          </div>
          <div className="flex flex-wrap gap-1 items-center">
            {Object.entries(TYPES).map(([k, v]) => (
              <button key={k} title={v.text} onClick={() => toggle(setTypeF)(k)}
                className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${typeF[k] ? 'bg-md-surface-high border-white/30 text-amber-200' : 'opacity-40 bg-md-surface border-white/10 text-md-on-surface-var'}`}>{v.label}</button>
            ))}
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            <label title="touches of both lines together">touches ≥ <select className={sel} value={minTouch} onChange={e => setMinTouch(Number(e.target.value))}>
              {[6, 7, 8, 10].map(v => <option key={v} value={v}>{v}</option>)}</select></label>
            <label title="forming only: how far from the start to the apex the price already is (classic breakout zone 0.5-0.8)">apex ≥ <select className={sel} value={minProg} onChange={e => setMinProg(Number(e.target.value))}>
              {[0, 0.5, 0.65, 0.8].map(v => <option key={v} value={v}>{Math.round(v * 100)}%</option>)}</select></label>
            <label title="height of the triangle (upper ÷ lower − 1 where both lines are anchored)">height ≤ <select className={sel} value={maxHeight} onChange={e => setMaxHeight(Number(e.target.value))}>
              {[20, 40, 60, 100].map(v => <option key={v} value={v}>{v}%</option>)}</select></label>
            <label title={VTITLE}>🔊 <select className={sel} value={volF} onChange={e => setVolF(e.target.value)}>
              <option value="all">ყველა</option>
              <option value="absorb">შთანთქმა ↓ხაზზე (≥ 2)</option>
              <option value="supply">მიწოდება ↑ხაზზე (≥ 2)</option></select></label>
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            <label>$ ≥ <select className={sel} value={minPrice} onChange={e => setMinPrice(Number(e.target.value))}>
              {[0, 1, 5, 10, 21].map(v => <option key={v} value={v}>{v}</option>)}</select></label>
            <label>$vol ≥ <select className={sel} value={minDv} onChange={e => setMinDv(Number(e.target.value))}>
              {[0, 1, 5, 20, 100].map(v => <option key={v} value={v}>{v}M</option>)}</select></label>
            <label className="flex items-center gap-1" title="an open ≥ 3× or ≤ ⅓ of the prior close in the window — an unadjusted split suspect">
              <input type="checkbox" checked={hideSeam} onChange={e => setHideSeam(e.target.checked)} />hide split?</label>
            <label>sort <select className={sel} value={sortKey} onChange={e => setSortKey(e.target.value)}>
              {Object.entries(SORTS).map(([k, v]) => <option key={k} value={k}>{v.label}</option>)}</select></label>
          </div>
          <div className="flex gap-1.5">
            <input value={anyTk} onChange={e => setAnyTk(e.target.value)} onKeyDown={e => { if (e.key === 'Enter') openAny() }}
              placeholder="ნებისმიერი ticker → Enter (ახლა და წარსულში)"
              title="any ticker, even one the scan does not list: its current triangle (if any) and every past one in the DB"
              className="flex-1 px-2 py-1 text-xs rounded bg-md-surface-high border border-violet-400/40 text-md-on-surface placeholder-md-on-surface-var/50" />
            <button onClick={openAny} className="px-2 py-1 text-[11px] rounded border border-violet-400/40 bg-md-surface-high hover:bg-white/10">△ show</button>
          </div>
          <div className="flex gap-1.5">
            <input value={search} onChange={e => setSearch(e.target.value)} placeholder="Search ticker…"
              className="flex-1 px-2 py-1 text-xs rounded bg-md-surface-high border border-white/10 text-md-on-surface placeholder-md-on-surface-var/50" />
            <button onClick={copy} disabled={!tickers.length} title="copy the filtered tickers (comma-separated) for a TradingView watchlist"
              className="px-2 py-1 text-[11px] rounded border border-white/15 bg-md-surface-high hover:bg-white/10">
              {copied ? '✓ copied' : `📋 ${tickers.length}`}</button>
          </div>
        </div>

        <div className="flex-1 overflow-y-auto">
          {err && <div className="p-3 text-rose-300 text-xs font-mono">{err}</div>}
          {rows.map(r => {
            const st = STATUS[r.status]
            const isSel = !pinned && r.ticker === selected
            return (
              <div key={`${r.ticker}-${r.start}`} onClick={() => pickRow(r.ticker)}
                className={`px-3 py-1.5 cursor-pointer border-b border-white/5 hover:bg-white/5 ${isSel ? 'bg-violet-900/30 border-l-2 border-l-violet-500' : ''}`}>
                <div className="flex items-baseline gap-2">
                  <span className="font-bold text-emerald-300">{r.ticker}</span>
                  <span className="text-[10px] font-mono text-amber-200" title={TYPES[r.type]?.text}>{TYPES[r.type]?.label}</span>
                  <span style={{ color: st.color }} className="text-[10px] font-mono" title={st.text}>
                    {st.shape} {r.status === 'forming' ? `apex ${Math.round((r.progress ?? 0) * 100)}%` : r.bars_since_break === 0 ? 'today' : `${r.bars_since_break}b ago`}
                  </span>
                  <span className="text-[10px] text-md-on-surface-var ml-auto">${r.close}</span>
                </div>
                <div className="mt-0.5 text-[10px] text-md-on-surface-var font-mono">
                  {r.start} → {r.last_touch} ({r.len_bars}b) · touches {r.touches_up}+{r.touches_dn} · h {r.height_pct}% · width→{Math.round(r.conv * 100)}%
                </div>
                <div className="text-[10px] text-md-on-surface-var/70 truncate">
                  {r.status === 'forming'
                    ? `↑line ${fmtPct(r.dist_upper_pct)} · ↓line ${fmtPct(r.dist_lower_pct)} · apex in ${r.apex_in_bars}b`
                    : `break ${r.break_date} · vol× ${r.break_vol_mult ?? '—'} · close ${fmtPct(r.break_close_pct)} past line${r.break_gap ? ' · gap' : ''} · now ${fmtPct(r.now_vs_line_pct)}`}
                  {` · prior ${fmtPct(r.prior_pct)} · 25b range ${r.range25_pct ?? '—'}% · $${r.dollar_vol_m}M/d`}{r.sector ? ` · ${r.sector}` : ''}{r.seam ? ' · ⚠ split?' : ''}
                </div>
                {r.spike_eps > 0 && <div className="text-[10px] font-mono text-md-on-surface-var/80" title={VTITLE}>
                  🔊 {vmapTxt(r.vmap)}
                </div>}
              </div>
            )
          })}
          {data && !rows.length && !loading && <div className="p-4 text-xs text-md-on-surface-var italic">No tickers match filters.</div>}
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-3">
        {selected ? (
          <>
            <div className="mb-2 flex items-baseline gap-3 flex-wrap">
              <span className="text-lg font-bold text-emerald-300">{selected}</span>
              <span className="text-xs text-md-on-surface-var">{cur?.name}</span>
              {pinned && hist && <span className="text-[11px] font-mono text-violet-200">
                {pats.length ? `${pats.length} ფიგურა ${hist.first_bar} → დღემდე · ${pats.some(p => p.status === 'forming') ? '⏳ ახლა ფორმირდება' : 'ახლა ფორმირებადი არ აქვს'}` : `${hist.bars ?? 0} ბარში სამკუთხედი ვერ მოიძებნა`}
              </span>}
              {pinned && !hist && <span className="text-[11px] text-md-on-surface-var">ვეძებ…</span>}
              {cur && <span className="text-[11px] font-mono" style={{ color: STATUS[cur.status].color }}>
                {TYPES[cur.type]?.text} · {cur.start} → {cur.end} · {STATUS[cur.status].label}
              </span>}
            </div>
            <div className="mb-1 flex items-center gap-2 text-[11px] text-md-on-surface-var">
              <label title="how far back the ticker's past patterns are searched (the larger = all bars the DB has)">ისტორია <select className={sel} value={histLim} onChange={e => { setHistLim(Number(e.target.value)); setFocus(null) }}>
                {cfg.hist.map((v, i) => <option key={v} value={v}>{i === cfg.hist.length - 1 ? 'ყველა' : `ბოლო ${v} ბარი`}</option>)}</select></label>
              <button onClick={() => flip('triangles_lines', setShowLines)} title="სამკუთხედების ხაზები ჩარტზე (ჩართვა / გამორთვა; ბრაუზერი დაიმახსოვრებს)"
                className={`px-1.5 py-0.5 rounded border ${showLines ? 'border-emerald-700 text-emerald-200' : 'border-white/15 text-md-on-surface-var opacity-60'}`}>
                △ ხაზები {showLines ? 'ჩართ.' : 'გამორთ.'}</button>
              <button onClick={() => flip('triangles_spikes', setShowSpikes)} title="🔊 მოცულობის სპაიკ-ნიშნები ჩარტზე (ჩართვა / გამორთვა)"
                className={`px-1.5 py-0.5 rounded border ${showSpikes ? 'border-sky-700 text-sky-200' : 'border-white/15 text-md-on-surface-var opacity-60'}`}>
                🔊 {showSpikes ? 'ჩართ.' : 'გამორთ.'}</button>
              {focus && <button onClick={() => setFocus(null)} className="px-1.5 py-0.5 rounded border border-white/15 hover:bg-white/10">✕ მონიშვნა</button>}
            </div>
            <div className="rounded-lg overflow-hidden border border-white/10 mb-3">
              <Suspense fallback={SC_FALLBACK}>
                <SuperchartPanel key={`${selected}|${tf}`} initialTicker={selected} initialTf={tf}
                  chartExtra={{ dbIntraday: true, initialLimit: Math.max(histLim, 2000), overlayLines: showLines ? overlay : null, noteMarks: showSpikes ? spikeMarks : null,
                    highlightTime: focusPat ? (focusPat.break_date || focusPat.last_touch) : null }} />
              </Suspense>
            </div>
            {pats.length > 0 && (
              <div className="mb-3 text-[11px] font-mono text-md-on-surface-var space-y-0.5">
                <div className="text-md-on-surface">ამ აქციის ყველა სამკუთხედი ({tf.toUpperCase()}, {hist.first_bar} → დღემდე, {pats.length}) — დააჭირე, chart იქ გადავა:</div>
                <div title="2026-12-06: ძველი სია ფიგურებს უკანა რიცხვით არჩევდა (საუკეთესო ქულა 800-ბარიან ფანჯარაში, tolerance მთელი ჩატვირთვის ბოლო 120 ბარიდან) — ზევით გარღვევა 20 ბარში +4.2 % vs მიზეზობრივი +1.4 %. ახლა იგივე ძებნაა, რაც 🧩 Struct-სა და TradingView-ში." className="text-[10px] text-md-on-surface-var">მიზეზობრივი ისტორია: ფიგურა ჩანს მხოლოდ თუ გარღვევამდე რომელიმე დღეს ცოცხალი სამკუთხედი იყო, იმ დღის tolerance-ით; apex-ს გადაცდენილი გარღვევის გარეშე არ ჩანს</div>
                {pats.map(p => (
                  <div key={p.start} onClick={() => setFocus(p.start)}
                    className={`cursor-pointer hover:bg-white/5 rounded px-1 ${p.start === mainStart ? 'bg-white/10' : ''}`}
                    style={{ color: STATUS[p.status].color }}>
                    {STATUS[p.status].shape} {TYPES[p.type]?.label} · {p.start} → {p.last_touch} ({p.len_bars}b) · touches {p.touches_up}+{p.touches_dn} · h {p.height_pct}%
                    {p.status !== 'forming' ? ` · break ${p.break_date} · next ${p.run_bars}b ${fmtPct(p.run_pct)}` : ` · apex ${Math.round((p.progress ?? 0) * 100)}%`}
                    {p.spike_eps > 0 ? ` · 🔊 ${vmapTxt(p.vmap)}` : ''}
                  </div>
                ))}
              </div>
            )}
            <div className="text-[11px] text-md-on-surface-var leading-relaxed">
              pivot = {tf === '1h' ? 4 : tf === '1w' ? 2 : 3}-ბარიანი fractal · ზედა ხაზი = ორ pivot high-ზე, მის ზემოთ ანკერებს შორის ≤ 1 close, არცერთი pivot high 2×tol-ზე მეტად ზემოთ ·
              ქვედა = სარკე pivot low-ებზე · სამკუთხედი = ხაზები ერთმანეთს უახლოვდება (ბოლო შეხებისას სიგანე ≤ 75 %, apex წინ არის), ანკერები ერთმანეთში ჩაწნულია, ≥ 6 შეხება (თითო ≥ 3) ·
              გარღვევა = პირველი close ხაზის მიღმა ბოლო შეხების შემდეგ და apex-მდე · ხაზი, რომელიც ≤ 3 %-ით მოძრაობს = ბრტყელი (ascending / descending) ·
              ფერი: ყვითელი = ფორმირდება, მწვანე = ზემოთ გაარღვია, წითელი = ქვემოთ · სქელი = სიიდან არჩეული, წყვეტილი = ძველი.
            </div>
          </>
        ) : (
          <div className="text-sm text-md-on-surface-var italic">{loading ? 'Scanning…' : 'Pick a ticker on the left.'}</div>
        )}
      </div>
    </div>
  )
}
