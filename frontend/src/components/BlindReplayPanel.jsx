// 🙈 Blind Replay — the user's own chart reading on hidden-future historical charts (user 2026-12-10).
// A random liquid-500 bar from 2004-21 (half any bar, half an Edge-fire bar); ticker, dates and price level hidden; view arm
// A = clean chart (candles, volume, EMA 9/20/50/89/200) or B = + Superchart marks, 50/50 at random. The future stays on the
// server until LONG / SHORT / SKIP is locked; then the next 20 sessions are drawn and the outcome (next open → close of the
// 20th session) is shown. Stats compare the calls with the base rate of the SAME charts, by arm, stratum and confidence.
import { useCallback, useEffect, useRef, useState } from 'react'
import { createChart } from 'lightweight-charts'

const BASE = import.meta.env.VITE_API_URL || ''
const T0 = 1_000_000_000, DAY = 86400
const tOf = (i) => T0 + (i + 1000) * DAY                       // fake, evenly spaced times — no real dates reach the browser
const EMA_COL = { 9: '#7dd3fc', 20: '#a5b4fc', 50: '#fcd34d', 89: '#f9a8d4', 200: '#cbd5e1' }
const ROWS = [['0', 'T/Z', 26], ['1', 'P/D', 28], ['2', 'L', 30], ['3', 'VABS', 36], ['4', 'U/DN', 26], ['5', 'GOG·combo', 40],
              ['6', 'B/F', 26], ['7', '▽△·wyc', 40], ['8', 'RITA', 40], ['9', 'Edge', 40]]
const CONF_KEYS = { 1: 55, 2: 65, 3: 75, 4: 85, 5: 95 }
const fmt = (x, d = 2) => (x === null || x === undefined ? '—' : `${x > 0 ? '+' : ''}${Number(x).toFixed(d)}`)

export default function BlindReplayPanel() {
  const box = useRef(null), chartRef = useRef(null), candleRef = useRef(null), futRef = useRef(null)
  const [sample, setSample] = useState(null)
  const [reveal, setReveal] = useState(null)
  const [conf, setConf] = useState(null)
  const [reasons, setReasons] = useState([])
  const [stats, setStats] = useState(null)
  const [err, setErr] = useState('')
  const [busy, setBusy] = useState(false)
  const [xs, setXs] = useState({})                           // bar index → x pixel, for the marks rows
  const shownAt = useRef(0)
  const [mode, setMode] = useState(() => localStorage.getItem('br_mode') || 'general')   // 'general' | 'zone' (▭ box exit)
  const Z = mode === 'zone'

  const loadStats = useCallback(() => {
    fetch(BASE + `/api/blind_replay/stats?mode=${mode}`).then(r => r.json()).then(setStats).catch(() => {})
  }, [mode])

  const next = useCallback(async () => {
    setBusy(true); setErr(''); setReveal(null); setReasons([]); setConf(null)
    try {
      const r = await fetch(BASE + `/api/blind_replay/next?mode=${mode}`)
      if (!r.ok) throw new Error(await r.text())
      setSample(await r.json()); shownAt.current = Date.now()
    } catch (e) { setErr(String(e.message || e)) }
    setBusy(false)
  }, [mode])

  useEffect(() => { localStorage.setItem('br_mode', mode); next(); loadStats() }, [mode, next, loadStats])

  // chart
  useEffect(() => {
    if (!sample || !box.current) return
    const ch = createChart(box.current, {
      height: 420, layout: { background: { color: 'transparent' }, textColor: '#b9b9cb', fontSize: 12 },
      grid: { vertLines: { color: 'rgba(148,163,184,0.06)' }, horzLines: { color: 'rgba(148,163,184,0.06)' } },
      rightPriceScale: { borderColor: 'rgba(148,163,184,0.2)' },
      timeScale: { borderColor: 'rgba(148,163,184,0.2)', rightOffset: 24, barSpacing: 12,
                   tickMarkFormatter: (t) => String(Math.round((t - T0) / DAY) - 1000) },
      localization: { timeFormatter: (t) => `bar ${Math.round((t - T0) / DAY) - 1000}` },
      crosshair: { mode: 0 },
    })
    const cs = ch.addCandlestickSeries({ upColor: '#34d399', downColor: '#f87171', borderVisible: false, wickUpColor: '#34d399', wickDownColor: '#f87171' })
    cs.setData(sample.bars.map(b => ({ time: tOf(b.i), open: b.o, high: b.h, low: b.l, close: b.c })))
    const vs = ch.addHistogramSeries({ priceScaleId: 'vol', priceFormat: { type: 'volume' } })
    ch.priceScale('vol').applyOptions({ scaleMargins: { top: 0.82, bottom: 0 } })
    vs.setData(sample.bars.map(b => ({ time: tOf(b.i), value: b.v, color: b.c >= b.o ? 'rgba(52,211,153,0.35)' : 'rgba(248,113,113,0.35)' })))
    for (const [sp, arr] of Object.entries(sample.ema)) {
      const ls = ch.addLineSeries({ color: EMA_COL[sp], lineWidth: sp === '200' ? 2 : 1, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false })
      ls.setData(arr.map((v, k) => ({ time: tOf(sample.bars[k].i), value: v })))
    }
    if (sample.arm === 'B') {
      cs.setMarkers(sample.marks.filter(m => m.rows['9']).map(m => ({ time: tOf(m.i), position: 'belowBar', shape: 'arrowUp', color: '#fcd34d',
        text: m.rows['9'].length > 1 ? `${m.rows['9'][0].slice(2)}+` : m.rows['9'][0].slice(2) })))
    }
    if (sample.box) {
      const bx = sample.box, col = 'rgba(253,224,71,0.75)'
      for (const lv of [bx.lo, bx.hi]) {
        const ln = ch.addLineSeries({ color: col, lineWidth: 2, lineStyle: 0, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false })
        ln.setData([{ time: tOf(bx.from), value: lv }, { time: tOf(0), value: lv }])
      }
    }
    chartRef.current = ch; candleRef.current = cs; futRef.current = null
    const upd = () => {
      const m = {}
      for (const b of sample.bars) { const x = ch.timeScale().timeToCoordinate(tOf(b.i)); if (x !== null) m[b.i] = x }
      setXs(m)
    }
    ch.timeScale().subscribeVisibleLogicalRangeChange(upd)
    const ro = new ResizeObserver(() => { ch.applyOptions({ width: box.current.clientWidth }); upd() })
    ro.observe(box.current); ch.applyOptions({ width: box.current.clientWidth })
    ch.timeScale().scrollToPosition(24, false); setTimeout(upd, 0)
    return () => { ro.disconnect(); ch.remove(); chartRef.current = null }
  }, [sample])

  const decide = useCallback(async (decision) => {
    if (!sample || reveal || busy) return
    if (decision !== 'SKIP' && conf === null) { setErr('ჯერ დარწმუნებულობა აირჩიე (1-5)'); return }
    setBusy(true); setErr('')
    try {
      const r = await fetch(BASE + '/api/blind_replay/decide', { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ id: sample.id, decision, confidence: decision === 'SKIP' ? null : conf, reasons, ms: Date.now() - shownAt.current }) })
      if (!r.ok) throw new Error(await r.text())
      const j = await r.json(); setReveal({ ...j, decision })
      const ch = chartRef.current
      if (ch) {
        const fs = ch.addCandlestickSeries({ upColor: 'rgba(52,211,153,0.45)', downColor: 'rgba(248,113,113,0.45)', borderVisible: false,
                                             wickUpColor: 'rgba(52,211,153,0.45)', wickDownColor: 'rgba(248,113,113,0.45)' })
        fs.setData(j.future.map(b => ({ time: tOf(b.i), open: b.o, high: b.h, low: b.l, close: b.c })))
        fs.createPriceLine({ price: j.entry, color: '#94a3b8', lineWidth: 1, lineStyle: 2, title: 'entry' })
        futRef.current = fs
      }
      loadStats()
    } catch (e) { setErr(String(e.message || e)) }
    setBusy(false)
  }, [sample, reveal, busy, conf, reasons, loadStats])

  // keyboard: ↑ / L long · ↓ / S short · K / space skip · Enter next
  useEffect(() => {
    const h = (e) => {
      if (e.target && ['INPUT', 'TEXTAREA'].includes(e.target.tagName) && e.target.type !== 'range') return
      if (!reveal && CONF_KEYS[e.key]) { e.preventDefault(); setConf(CONF_KEYS[e.key]); setErr('') }
      else if (!reveal && !Z && (e.key === 'ArrowUp' || e.key === 'l')) { e.preventDefault(); decide('LONG') }
      else if (!reveal && !Z && (e.key === 'ArrowDown' || e.key === 's')) { e.preventDefault(); decide('SHORT') }
      else if (!reveal && Z && e.key === 'r') { e.preventDefault(); decide('REAL') }
      else if (!reveal && Z && e.key === 'f') { e.preventDefault(); decide('FAKE') }
      else if (!reveal && (e.key === 'k' || e.key === ' ')) { e.preventDefault(); decide('SKIP') }
      else if (reveal && e.key === 'Enter') { e.preventDefault(); next() }
    }
    window.addEventListener('keydown', h); return () => window.removeEventListener('keydown', h)
  }, [reveal, decide, next, Z])

  const toggle = (r) => setReasons(v => v.includes(r) ? v.filter(x => x !== r) : [...v, r])
  const S = stats || {}
  const row = (lab, b) => b ? (
    <tr key={lab} className="border-t border-slate-800">
      <td className="py-1 pr-3 text-slate-400">{lab}</td>
      <td className="py-1 pr-3 font-mono">{b.shown}</td>
      <td className="py-1 pr-3 font-mono">{b['coverage_%'] ?? '—'}</td>
      <td className="py-1 pr-3 font-mono">{b.long} / {b.short} / {b.skip}</td>
      <td className="py-1 pr-3 font-mono">{b['long_win_%'] ?? '—'}</td>
      <td className="py-1 pr-3 font-mono">{b['base_up_%'] ?? '—'}</td>
      <td className="py-1 pr-3 font-mono">{b.long_lift_pp !== undefined ? fmt(b.long_lift_pp, 1) : '—'}</td>
      <td className="py-1 pr-3 font-mono">{b['short_win_%'] ?? '—'}</td>
      <td className="py-1 pr-3 font-mono">{fmt(b.long_h20)} / {fmt(b.all_h20)}</td>
    </tr>) : null

  return (
    <div className="ads p-3" style={{ maxWidth: 1400 }}>
      <div className="flex items-baseline gap-3 mb-2">
        <h2>🙈 Blind Replay</h2>
        {[['general', 'ზოგადი'], ['zone', '▭ ზონის გასვლა']].map(([m, lab]) => (
          <button key={m} onClick={() => !busy && setMode(m)} className={mode === m ? 'text-slate-100' : 'text-slate-500'}
                  style={{ borderBottom: mode === m ? '2px solid #93c5fd' : '2px solid transparent', paddingBottom: 2 }}>{lab}</button>))}
        <span className="text-slate-500">
          {Z ? 'ბოლო ბარი ყუთიდან გასვლაა · ცრუ = close 5 სესიაში ყუთში ბრუნდება · ' : ''}ისტორიული გრაფიკი 2004-21 · ტიკერი, თარიღი და ფასი დამალულია
        </span>
      </div>
      {err && <div className="text-red-300 mb-2">{err}</div>}
      {sample && (
        <div className="text-slate-500 mb-1">
          ხედი {sample.arm === 'A' ? 'A — სუფთა გრაფიკი' : 'B — გრაფიკი + Superchart-ის ნიშნები'} · გადაწყვეტილებები: {S.n || 0}
          {sample.box && <> · გასვლა <b className="text-slate-300">{sample.box.dir === 'up' ? 'ზემოთ ↑' : 'ქვემოთ ↓'}</b></>}
        </div>
      )}
      {!reveal && sample && (
        <div className="mb-3 flex flex-wrap items-start gap-6">
          <div className="flex gap-2">
            {Z ? <>
              <button disabled={busy || conf === null} onClick={() => decide('REAL')} className="px-4 py-2 rounded border border-emerald-700 text-emerald-300">ნამდვილი ✓</button>
              <button disabled={busy || conf === null} onClick={() => decide('FAKE')} className="px-4 py-2 rounded border border-red-800 text-red-300">ცრუ ✗</button>
            </> : <>
              <button disabled={busy || conf === null} onClick={() => decide('LONG')} className="px-4 py-2 rounded border border-emerald-700 text-emerald-300">LONG ↑</button>
              <button disabled={busy || conf === null} onClick={() => decide('SHORT')} className="px-4 py-2 rounded border border-red-800 text-red-300">SHORT ↓</button>
            </>}
            <button disabled={busy} onClick={() => decide('SKIP')} className="px-4 py-2 rounded border border-slate-600 text-slate-300">SKIP</button>
          </div>
          <div style={{ minWidth: 220 }}>
            <div className="text-slate-400">დარწმუნებულობა: {conf === null
              ? <span className="text-amber-300">აირჩიე — კლავიშები 1-5</span>
              : <span className="font-mono text-slate-100">{conf} %</span>}</div>
            <input type="range" min={50} max={100} step={5} value={conf ?? 50} onChange={e => { setConf(Number(e.target.value)); setErr('') }}
                   style={{ width: 220, opacity: conf === null ? 0.4 : 1 }} />
            <div className="text-slate-500" style={{ fontSize: 12 }}>1 = 55 · 2 = 65 · 3 = 75 · 4 = 85 · 5 = 95</div>
          </div>
          <div>
            <div className="text-slate-400 mb-1">მიზეზი (რამდენიც გინდა)</div>
            <div style={{ display: 'grid', gridTemplateColumns: 'repeat(3, auto)', columnGap: 18, rowGap: 2 }}>
              {(sample.reasons || []).map(r => (
                <label key={r} style={{ cursor: 'pointer' }} className={reasons.includes(r) ? 'text-slate-100' : 'text-slate-500'}>
                  <input type="checkbox" checked={reasons.includes(r)} onChange={() => toggle(r)} style={{ marginRight: 6 }} />{r}
                </label>))}
            </div>
          </div>
          <div className="text-slate-500" style={{ fontSize: 12 }}>კლავიშები: 1-5 დარწმუნებულობა · {Z ? 'R — ნამდვილი · F — ცრუ' : '↑ / L — LONG · ↓ / S — SHORT'} · K / space — SKIP · Enter — შემდეგი</div>
        </div>
      )}

      {reveal && (
        <div className="mb-3 flex flex-wrap items-center gap-6">
          <div>
            <span className="text-slate-400">შენი არჩევანი: </span><b>{reveal.decision}</b>
            {reveal.correct === true && <span className="text-emerald-300"> — სწორი</span>}
            {reveal.correct === false && <span className="text-red-300"> — არასწორი</span>}
          </div>
          {reveal.mode === 'zone' ? <>
            <div>{reveal.fake ? <span className="text-red-300">ცრუ — close ყუთში დაბრუნდა {reveal.k} სესიაში</span>
                              : <span className="text-emerald-300">ნამდვილი — 5 სესიაში ყუთში არ დაბრუნებულა{reveal.k < 99 ? ` (დაბრუნდა ${reveal.k}-ე სესიაზე)` : ''}</span>}</div>
            <div className="font-mono">გასვლის მიმართულებით: 5 {fmt(reveal.outcome.h5_dir)} · 20 {fmt(reveal.outcome.h20_dir)} %</div>
          </> : (
            <div className="font-mono">20 სესია {fmt(reveal.outcome.h20)} % · 5 {fmt(reveal.outcome.h5)} · 10 {fmt(reveal.outcome.h10)} ·
              MFE {fmt(reveal.outcome.mfe)} · MAE {fmt(reveal.outcome.mae)} · ბაზართან {fmt(reveal.outcome.a20)}</div>)}
          <div className="text-slate-400">{reveal.ticker} · {reveal.date}{reveal.mode !== 'zone' ? (reveal.stratum === 'fire' ? ' · Edge fire-ის ნიმუში' : ' · შემთხვევითი ნიმუში') : ''}{reveal.edge_fire_t ? ' · ამ ბარზე Edge ანთია' : ''}</div>
          <button onClick={next} className="px-4 py-2 rounded border border-sky-700 text-slate-100">შემდეგი →</button>
        </div>
      )}

      <div ref={box} style={{ width: '100%', position: 'relative' }} />
      {sample && sample.arm === 'B' && (() => {
        const xv = Object.values(xs).sort((a, b) => a - b); const gaps = xv.slice(1).map((x, k) => x - xv[k]).sort((a, b) => a - b)
        const sp = gaps.length ? gaps[Math.floor(gaps.length / 2)] : 0, tight = sp < 10
        const H = Object.fromEntries(ROWS.map(([k, , h]) => [k, h]))
        let top = 0
        return (
          <div style={{ position: 'relative', height: ROWS.reduce((a, [k]) => a + H[k], 0) + 4, overflow: 'hidden', borderTop: '1px solid rgba(148,163,184,0.15)' }}>
            {ROWS.map(([key, name]) => { const y = top; top += H[key]; return (
              <div key={key} style={{ position: 'absolute', top: y, left: 0, right: 0, height: H[key], borderBottom: '1px solid rgba(148,163,184,0.06)' }}>
                <span className="text-slate-500" style={{ position: 'absolute', right: 6, top: 4, fontSize: 11 }}>{name}</span>
                {sample.marks.filter(m => m.rows[key] && xs[m.i] !== undefined).map(m => (
                  <span key={m.i} title={m.rows[key].join(' ')} style={{ position: 'absolute', left: xs[m.i], top: 2, transform: 'translateX(-50%)',
                    fontSize: 10, lineHeight: 1, writingMode: tight ? 'horizontal-tb' : 'vertical-rl', whiteSpace: 'nowrap',
                    color: key === '9' ? '#fcd34d' : key === '0' ? '#c7d2fe' : '#b9b9cb' }}>
                    {tight ? '•' : key === '0' ? m.rows[key][0] : m.rows[key].length > 1 ? `${m.rows[key][0]}+` : m.rows[key][0]}
                  </span>))}
              </div>) })}
          </div>)
      })()}


      {Z && S.n > 0 && (
        <div className="mt-5">
          <h3 className="mb-1">შედეგები — ზონის გასვლა (ცრუ = 5 სესიაში ყუთში დაბრუნება)</h3>
          <table className="text-sm">
            <thead><tr className="text-slate-500">
              <th className="text-left pr-3">ჯგუფი</th><th className="text-left pr-3">ნანახი</th><th className="text-left pr-3">ნამდვ. / ცრუ / skip</th>
              <th className="text-left pr-3">ბაზა: ცრუ %</th><th className="text-left pr-3">„ნამდვილი“ → შენარჩუნდა %</th><th className="text-left pr-3">„ცრუ“ → მართლა ცრუ %</th>
              <th className="text-left pr-3">სიზუსტე % / შემთხვევით %</th><th className="text-left pr-3">20 სესია (გასვლის მხარეს): ნამდვ. / ცრუ</th>
            </tr></thead>
            <tbody>
              {[['ყველა', S.all], ['A — სუფთა', S.by_arm?.A], ['B — ნიშნებით', S.by_arm?.B], ['ზემოთ გასვლა', S.by_dir?.up], ['ქვემოთ გასვლა', S.by_dir?.down]].map(([lab, b]) => b ? (
                <tr key={lab} className="border-t border-slate-800">
                  <td className="py-1 pr-3 text-slate-400">{lab}</td><td className="py-1 pr-3 font-mono">{b.shown}</td>
                  <td className="py-1 pr-3 font-mono">{b.real} / {b.fake_calls} / {b.skip}</td><td className="py-1 pr-3 font-mono">{b['base_fake_%']}</td>
                  <td className="py-1 pr-3 font-mono">{b['real_held_%'] ?? '—'}</td><td className="py-1 pr-3 font-mono">{b['fake_right_%'] ?? '—'}</td>
                  <td className="py-1 pr-3 font-mono">{b['accuracy_%'] ?? '—'} / {b['null_%'] ?? '—'}</td>
                  <td className="py-1 pr-3 font-mono">{fmt(b.real_h20_dir)} / {fmt(b.fake_h20_dir)}</td>
                </tr>) : null)}
            </tbody>
          </table>
          {S.calibration && (
            <div className="mt-2 text-slate-400">კალიბრაცია: {Object.entries(S.calibration).map(([b, v]) => `${b} % → ${v['win_%']} % (${v.n})`).join(' · ')}</div>
          )}
          <div className="text-slate-500 mt-1">ისტორიული ბაზა (FAKE_BREAK_V1): ზემოთ გასვლის ~29 % ცრუა, ქვემოთ ~37 %. „ნამდვილი“ ამ ბაზაზე უკეთ უნდა შენარჩუნდეს.</div>
        </div>
      )}
      {!Z && S.n > 0 && (
        <div className="mt-5">
          <h3 className="mb-1">შედეგები (h20 &gt; 0 = მოგება LONG-ზე)</h3>
          <table className="text-sm">
            <thead><tr className="text-slate-500">
              <th className="text-left pr-3">ჯგუფი</th><th className="text-left pr-3">ნანახი</th><th className="text-left pr-3">დაფარვა %</th>
              <th className="text-left pr-3">L / S / skip</th><th className="text-left pr-3">LONG win %</th><th className="text-left pr-3">იგივე გრაფიკების ბაზა %</th>
              <th className="text-left pr-3">lift pp</th><th className="text-left pr-3">SHORT win %</th><th className="text-left pr-3">h20: LONG / ყველა</th>
            </tr></thead>
            <tbody>
              {row('ყველა', S.all)}
              {row('A — სუფთა', S.by_arm?.A)}
              {row('B — ნიშნებით', S.by_arm?.B)}
              {row('შემთხვევითი ნიმუში', S.by_stratum?.random)}
              {row('Edge-fire ნიმუში', S.by_stratum?.fire)}
            </tbody>
          </table>
          {S.signal_only?.n > 0 && <div className="text-slate-500 mt-1">მხოლოდ სიგნალი (Edge ანთია ბარზე): {S.signal_only.n} გრაფიკი, აღმავალი {S.signal_only['up_%']} %, h20 {fmt(S.signal_only.h20)} %</div>}
          {S.calibration && (
            <div className="mt-2 text-slate-400">კალიბრაცია: {Object.entries(S.calibration).map(([b, v]) => `${b} % → ${v['win_%']} % (${v.n})`).join(' · ')}</div>
          )}
          {S.n < 400 && <div className="text-slate-500 mt-1">55 %-სა და 60 %-ს შორის სხვაობის დასამტკიცებლად ~400-600 LONG გადაწყვეტილებაა საჭირო; მანამდე ეს ციფრები ხმაურია.</div>}
        </div>
      )}
    </div>
  )
}
