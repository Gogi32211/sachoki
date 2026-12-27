import { useState, useEffect, useMemo } from 'react'
import { lazy, Suspense } from 'react'
// 2026-11-10 (user "am ganyofilebebs minda rom supercharti qondet zustad"): the full Superchart replaces the tab's own chart;
// the tab's overlays go in through chartExtra. Lazy — SuperchartPanel is the app's heaviest chunk.
const SuperchartPanel = lazy(() => import('./SuperchartPanel'))
import WeekBoxView from './WeekBoxView'
const SC_FALLBACK = <div className="text-[11px] text-md-on-surface-var p-2">Superchart იტვირთება…</div>

// 📦 Bases — long accumulation ranges (user, 2026-11-09, AMD 1D: "first a wider range, then it narrowed — or narrow all along
// with a jump out in the middle that came back"). Watchlist / reading layer: chasing the break of a box was NULL on 20 years
// (SHELF_BREAK, WIDE_BOX, TRIANGLE, TR SOS); what holds is buying weakness at a floor tested many times (🧊 Coil-Floor,
// Zone-Retest) — so every row says where in the base the price is now. Backend: ai_journal/bases.py.
const TF = {
  '1d': { label: '1D', recent: [1, 3, 5, 10, 20, 40, 60], recentDef: 5, hist: [1000, 2500] },
  '1w': { label: '1W', recent: [1, 2, 4, 8, 13], recentDef: 2, hist: [500, 1500] },
}
const STATUS = {
  inside: { color: '#fbbf24', shape: '▭', label: 'inside', text: 'the base is alive at the last bar' },
  up:     { color: '#34d399', shape: '↑', label: 'left up', text: 'first close above ceiling + ½ATR in the last N bars' },
  down:   { color: '#fb7185', shape: '↓', label: 'left down', text: 'first close below floor − ½ATR in the last N bars' },
  ended:  { color: '#94a3b8', shape: '◌', label: 'ended', text: 'history only: the detector moved to a different box before any exit' },
}
const ZONES = {
  floor:   { label: 'at floor', text: 'price in the lower quarter of the base' },
  middle:  { label: 'middle', text: 'price in the middle half' },
  ceiling: { label: 'at ceiling', text: 'price in the upper quarter' },
}
// ↓ shakeout → ↑ exit → retest (user 2026-11-09, ENLT 2024-25: long base, runs below the floor that came back, then out up and back
// to the old ceiling). Backend bases._seq_stage. A watchlist: the shakeout part is the validated one (Spring / Coil-Floor); the
// break-and-retest part alone was NULL on 20 years (SHELF_BREAK_V1 0/3, SPIKE_RETEST 0/3).
const SEQ = {
  ready:  { label: '⏳ ready', text: 'had ≥ 1 run below the floor that came back; still inside, price in the upper quarter' },
  out:    { label: '↑ out', text: 'after the shakeout it closed above ceiling + ½ATR; no retest of the old ceiling yet' },
  retest: { label: '🔁 retest', text: 'out up, moved ≥ 1.5 ATR away, then a low came back within 3 % of the old ceiling with the close still above it' },
  failed: { label: '✕ back in', text: 'out up, then closed back under ceiling − ½ATR (the break failed)' },
}
const LINE = { inside: 'rgba(251,191,36,0.9)', up: 'rgba(52,211,153,0.9)', down: 'rgba(251,113,133,0.9)', ended: 'rgba(148,163,184,0.7)' }
// 🔁 retest quality on the LAST retest bar (user 2026-12-03 'ki, 1 da 2 gaakete'; backend bases._retest_quality). Display only:
// BASE_RETEST_HIST_V1 0/3 — quality − other retests 2013-21 +0.85 (WEAK, block bound not clear), bad −0.67 (NULL); forward BASE_RETEST_FWD_V1.
const RQ = { ok: { g: '✓', cls: 'text-emerald-300' }, bad: { g: '✕', cls: 'text-rose-300/90' }, mid: { g: '·', cls: 'text-slate-300' } }
const yn = (v) => (v ? '✓' : '✗')
const rqTitle = (q) => `რეტესტის ხარისხი (ბოლო რეტესტის ბარზე): CONSO ${yn(q.conso)} · ფასი < $89 ${yn(q.lt89)} · EMA200 იზრდება ${yn(q.ema200_up)} · 20 დღის ზრდა ${q.ret20 ?? '—'} % (≤ 9.5 % ${yn(q.ret20 != null && q.ret20 <= 9.5)})
✓ = ოთხივე · ✕ = CONSO არა ∨ ≥ $89 ∨ EMA200 არ იზრდება · · = შუალედი
მხოლოდ საჩვენებლად — დამტკიცებული არაა: 2013-21 ✓ სხვა რეტესტებს +0.85-ით სჯობდა (WEAK), ✕ −0.67 (NULL); forward-ტესტი 2028-12.
✕ ≠ "არ იყიდო": დიდი შემობრუნებები (VEEV 2026-07, NTAP 2026-04 — EMA200 ჯერ ეცემოდა) ✕ ჯგუფის კუდშია.`
const SORTS = {
  age:    { label: 'longest', fn: (a, b) => b.age - a.age },
  touch:  { label: 'most touches', fn: (a, b) => (b.floor_touches + b.ceil_touches) - (a.floor_touches + a.ceil_touches) || b.age - a.age },
  tight:  { label: 'tightest now', fn: (a, b) => (a.inner?.ratio ?? a.recent_ratio) - (b.inner?.ratio ?? b.recent_ratio) },
  floor:  { label: 'nearest floor', fn: (a, b) => a.pos - b.pos },
  dry:    { label: 'driest volume', fn: (a, b) => (a.vol_dry ?? 9) - (b.vol_dry ?? 9) },
  absorb: { label: '🔊 most floor absorption', fn: (a, b) => (b.absorb_eps ?? 0) - (a.absorb_eps ?? 0) || (a.supply_eps ?? 0) - (b.supply_eps ?? 0) || b.age - a.age },
  recent: { label: 'newest exit', fn: (a, b) => (a.bars_since_break ?? 999) - (b.bars_since_break ?? 999) || b.age - a.age },
  amd1:   { label: 'AMD-like ① long narrowing', fn: null },
  amd2:   { label: 'AMD-like ② floor shakeouts', fn: null },
}
// 🔊 volume map (2026-11-09, user "Base + Spike Zones gavaertianot — volumis spaikebi erT diapazonSi = akumulacia?"):
// each ≥ 3× volume episode inside the base (biggest bar of spikes ≤ 5 bars apart) → where it hit (floor / middle / ceiling quarter)
// and who won the bar (close in the upper half ↑ / lower half ↓). Floor ↑ = absorption (Coil-Floor-like, the validated part);
// ceiling ↓ = supply. Heavy volume at the ceiling as such was NULL on 20 y (SHELF_BREAK_V1 0/3). Display only.
const VZ = { floor: 'ფსკ', middle: 'შუა', ceiling: 'ჭერ' }
const vmapTxt = (m) => !m ? '' : Object.entries(VZ).flatMap(([z, lab]) => {
  const [u, d] = m[z] || [0, 0]
  return u + d ? [`${lab} ${u ? u + '↑' : ''}${u && d ? ' ' : ''}${d ? d + '↓' : ''}`] : []
}).join(' · ')
const VTITLE = 'ბაზის შიგნით ≥ 3× მოცულობის ეპიზოდები (≤ 5 ბარის დაშორებით = ერთი): სად მოხვდა — ფსკერის / შუის / ჭერის მეოთხედი; ' +
  '↑ = დახურვა ბარის ზედა ნახევარში (მყიდველმა აჯობა), ↓ = ქვედა ნახევარში. ფსკ ↑ = შთანთქმა (Coil-Floor-ის მსგავსი — 20 წელზე დადასტურებული ნაწილი); ' +
  'ჭერ ↓ = მიწოდება. ძლიერი მოცულობა ჭერთან თავისთავად NULL იყო (SHELF_BREAK_V1 0/3). სადამკვირვებლოა, არა სიგნალი.'
// AMD-similarity sort (2026-11-09, user "AMD-s msgavsebis dalageba daamate Bases-shi"): distance of each shown base to one of AMD's two
// daily bases, every feature divided by its spread across the rows shown (z-units), so the ranking adapts to the filters.
// ① 2023-11-22 → 2024-12-06: 262 b, 31.5 %, 8+6 touches, narrowed to 26 %, dry volume 0.6×, A+B (it broke DOWN −10 %).
// ② 2024-11-14 → 2025-07-09: 160 b, 44 %, 6+2 touches, three down shakeouts −21/−12/−13 % back inside — AMD's run started here.
// Shape only, not a forecast: base exit direction was NULL on 20 years.
const nDown = (b) => (b.excursions || []).filter(e => e.dir === 'down').length
const AMD_REF = {
  amd1: { ref: { age: 262, height_pct: 31.5, height_atr: 6.6, floor_touches: 8, ceil_touches: 6, inside_pct: 89, drift: -0.26, recent_ratio: 0.26, vol_dry: 0.6, excursions: [{}], typeA: true, typeB: true },
          feats: [b => Math.log(b.age), b => b.height_pct, b => b.height_atr, b => Math.log1p(b.floor_touches), b => Math.log1p(b.ceil_touches),
                  b => b.inside_pct, b => b.drift, b => b.recent_ratio ?? 1, b => b.vol_dry ?? 1, b => (b.excursions || []).length],
          typePenalty: true },
  amd2: { ref: { age: 160, height_pct: 44.1, height_atr: 9.1, floor_touches: 6, ceil_touches: 2, drift: -0.32, recent_ratio: 0.52, vol_dry: 1.35,
                 excursions: [{ dir: 'down' }, { dir: 'down' }, { dir: 'down' }] },
          feats: [b => Math.log(b.age), b => b.height_pct, b => b.height_atr, b => Math.log1p(b.floor_touches), b => Math.log1p(b.ceil_touches),
                  b => b.drift, b => b.recent_ratio ?? 1, b => b.vol_dry ?? 1, nDown],
          typePenalty: false },
}
const amdDist = (arr, key) => {
  const { ref, feats, typePenalty } = AMD_REF[key]
  const sd = feats.map(f => {
    const v = arr.map(f); const m = v.reduce((a, x) => a + x, 0) / (v.length || 1)
    return Math.sqrt(v.reduce((a, x) => a + (x - m) ** 2, 0) / (v.length || 1)) || 1
  })
  const d = new Map()
  for (const b of arr) {
    let s = feats.reduce((a, f, i) => a + ((f(b) - f(ref)) / sd[i]) ** 2, 0)
    if (typePenalty && (!!b.typeA !== ref.typeA || !!b.typeB !== ref.typeB)) s += 1
    d.set(`${b.ticker}-${b.start}`, Math.sqrt(s))
  }
  return d
}
const sel = 'px-1.5 py-0.5 text-[11px] rounded bg-md-surface-high border border-white/10 text-md-on-surface'
const fmtPct = (v) => v == null ? '—' : `${v > 0 ? '+' : ''}${Number(v).toFixed(1)}%`
const load = (k, d) => { try { return localStorage.getItem(k) || d } catch { return d } }
const save = (k, v) => { try { localStorage.setItem(k, v) } catch {} }
const excTxt = (e) => `${e.dir === 'up' ? '↑' : '↓'} ${e.start} ${e.bars}b ${fmtPct(e.pct)}`

export default function BasesPanel() {
  const [tf, setTfRaw] = useState(() => { const v = load('bases.tf', '1d'); return TF[v] || v === 'box7' ? v : '1d' })
  const setTf = (v) => { save('bases.tf', v); setTfRaw(v) }
  const switcher = (
    <div className="flex gap-1">
      {[...Object.entries(TF), ['box7', { label: 'BOX7 · ვიწრო ზონა 1W' }]].map(([k, v]) => (
        <button key={k} onClick={() => setTf(k)}
          className={`px-2 py-0.5 text-[11px] rounded border ${tf === k ? 'bg-violet-700/50 border-violet-400 text-white' : 'bg-md-surface-high border-white/10 text-md-on-surface-var'}`}>{v.label}</button>
      ))}
    </div>)
  return tf === 'box7' ? <WeekBoxView switcher={switcher} /> : <BasesView key={tf} tf={tf} switcher={switcher} />
}

function boxLines(b, main) {
  const end = b.break_date || b.end
  const col = LINE[b.status] || LINE.inside
  const out = [
    { points: [{ time: b.start, value: b.floor }, { time: end, value: b.floor }], color: col, width: main ? 2 : 1, style: main ? 0 : 2 },
    { points: [{ time: b.start, value: b.ceil }, { time: end, value: b.ceil }], color: col, width: main ? 2 : 1, style: main ? 0 : 2 },
  ]
  if (main && b.inner) {
    out.push({ points: [{ time: b.inner.start, value: b.inner.lo }, { time: b.end, value: b.inner.lo }], color: 'rgba(196,181,253,0.95)', width: 2, style: 1 })
    out.push({ points: [{ time: b.inner.start, value: b.inner.hi }, { time: b.end, value: b.inner.hi }], color: 'rgba(196,181,253,0.95)', width: 2, style: 1 })
  }
  if (main && b.narrowed_to) {
    out.push({ points: [{ time: b.narrowed_to.start, value: b.narrowed_to.floor }, { time: b.end, value: b.narrowed_to.floor }], color: 'rgba(196,181,253,0.8)', width: 1, style: 1 })
    out.push({ points: [{ time: b.narrowed_to.start, value: b.narrowed_to.ceil }, { time: b.end, value: b.narrowed_to.ceil }], color: 'rgba(196,181,253,0.8)', width: 1, style: 1 })
  }
  if (main) for (const e of b.excursions || []) {
    if (e.start !== e.end) out.push({ points: [{ time: e.start, value: e.peak }, { time: e.end, value: e.peak }], color: 'rgba(148,163,184,0.9)', width: 2, style: 0 })
  }
  return out
}

function BasesView({ tf, switcher }) {
  const cfg = TF[tf]
  const [recent, setRecent] = useState(cfg.recentDef)
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [loading, setLoading] = useState(false)
  const [selected, setSelected] = useState(null)
  const [statusF, setStatusF] = useState({ inside: true, up: true, down: false })
  const [typeA, setTypeA] = useState(true)
  const [typeB, setTypeB] = useState(true)
  const [typeNone, setTypeNone] = useState(false)
  const [seqOn, setSeqOn] = useState(false)
  const [absorbOn, setAbsorbOn] = useState(false)
  const [seqF, setSeqF] = useState({ ready: true, out: true, retest: true, failed: false })
  const [zoneF, setZoneF] = useState({ floor: true, middle: true, ceiling: true })
  const [minAge, setMinAge] = useState(tf === '1w' ? 26 : 100)
  const [minTouch, setMinTouch] = useState(3)
  const [maxHeight, setMaxHeight] = useState(tf === '1w' ? 70 : 45)
  const [minPrice, setMinPrice] = useState(5)
  const [minDv, setMinDv] = useState(5)
  const [hideSeam, setHideSeam] = useState(true)
  const [sortKey, setSortKey] = useState('age')
  const [search, setSearch] = useState('')
  const [copied, setCopied] = useState(false)
  const [hist, setHist] = useState(null)
  const [pinned, setPinned] = useState(null)
  const [anyTk, setAnyTk] = useState('')
  const [histLim, setHistLim] = useState(cfg.hist[1])
  // chart layers on / off (2026-11-10, user "chartze es xazebi saidan gavtisho xolme rom momindes?") — remembered in this browser
  const [showLines, setShowLines] = useState(() => { try { return localStorage.getItem('bases_lines') !== '0' } catch (_) { return true } })
  const [showSpikes, setShowSpikes] = useState(() => { try { return localStorage.getItem('bases_spikes') !== '0' } catch (_) { return true } })
  const flip = (k, set) => set(v => { try { localStorage.setItem(k, v ? '0' : '1') } catch (_) {} return !v })
  const [focus, setFocus] = useState(null)

  useEffect(() => {
    let dead = false
    setLoading(true); setErr(null)
    fetch(`/api/bases/scan?tf=${tf}&recent=${recent}`).then(r => r.json())
      .then(d => { if (!dead) { d.error ? setErr(d.error) : setData(d) } })
      .catch(e => !dead && setErr(String(e)))
      .finally(() => !dead && setLoading(false))
    return () => { dead = true }
  }, [tf, recent])

  const rows = useMemo(() => {
    const arr = (data?.rows || []).filter(r =>
      statusF[r.status]
      && ((typeA && r.typeA) || (typeB && r.typeB) || (typeNone && !r.typeA && !r.typeB))
      && (r.status !== 'inside' || zoneF[r.pos_zone])
      && r.age >= minAge && r.floor_touches >= minTouch && r.ceil_touches >= minTouch && r.height_pct <= maxHeight
      && r.close >= minPrice && (r.dollar_vol_m ?? 0) >= minDv
      && (!hideSeam || !r.seam)
      && (!seqOn || (r.seq && seqF[r.seq]))
      && (!absorbOn || (r.absorb_eps ?? 0) >= 2)
      && (!search || r.ticker.includes(search.toUpperCase())))
    if (AMD_REF[sortKey]) {
      const d = amdDist(arr, sortKey)
      return arr.map(r => ({ ...r, _amd: d.get(`${r.ticker}-${r.start}`) })).sort((a, b) => a._amd - b._amd)
    }
    return arr.sort(SORTS[sortKey].fn)
  }, [data, statusF, typeA, typeB, typeNone, zoneF, minAge, minTouch, maxHeight, minPrice, minDv, hideSeam, sortKey, search, seqOn, seqF, absorbOn])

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
    fetch(`/api/bases/${selected}?tf=${tf}&lookback=${histLim}`).then(r => r.json())
      .then(d => { if (!dead) setHist(d) }).catch(() => {})
    return () => { dead = true }
  }, [selected, tf, histLim])

  const cur = pinned ? null : rows.find(r => r.ticker === selected)
  const bases = hist?.bases || []
  const mainStart = focus ?? bases[0]?.start ?? cur?.start
  const focusB = bases.find(b => b.start === focus)
  const overlay = useMemo(() => {
    const bs = bases.length ? bases : (cur ? [cur] : [])
    return bs.flatMap(b => boxLines(b, b.start === mainStart))
  }, [bases, cur, mainStart])

  // 🔊 spike episodes of the base on the chart: floor ↑ sky below the bar, ceiling ↓ orange above, others grey
  const spikeMarks = useMemo(() => {
    const b = bases.find(x => x.start === mainStart)
    return (b?.spikes || []).map(x => {
      const abs = x.zone === 'floor' && x.dir === 'up', sup = x.zone === 'ceiling' && x.dir === 'down'
      return { time: x.date, position: sup ? 'aboveBar' : 'belowBar', shape: 'circle',
               color: abs ? '#7dd3fc' : sup ? '#fdba74' : '#94a3b8', text: `🔊${x.x}×` }
    })
  }, [bases, mainStart])

  const tickers = [...new Set(rows.map(r => r.ticker))]
  const copy = () => {
    navigator.clipboard?.writeText(tickers.join(',')).then(() => { setCopied(true); setTimeout(() => setCopied(false), 1500) })
  }
  const toggle = (set) => (k) => set(s => ({ ...s, [k]: !s[k] }))
  const chip = (on) => `px-1.5 py-0.5 rounded text-[10px] font-mono border ${on ? 'bg-md-surface-high border-white/30 text-amber-200' : 'opacity-40 bg-md-surface border-white/10 text-md-on-surface-var'}`

  return (
    <div className="flex h-[calc(100vh-118px)] min-h-[500px] overflow-hidden">
      <div className="w-[440px] shrink-0 border-r border-white/10 flex flex-col">
        <div className="p-3 border-b border-white/10 space-y-2">
          {switcher}
          <div className="text-xs text-md-on-surface-var">
            {loading ? 'scanning…' : data ? `as-of ${data.as_of} · ${tickers.length} shown (of ${data.count} bases) · ${data.secs}s` : ''}
          </div>
          <div className="text-[10px] text-md-on-surface-var leading-snug">
            გრძელი ბაზა (ფსკერი და ჭერი თითო ≥ 2-ჯერ ნატესტი, closes-ის ≥ 88 % შიგნით, დახრა მცირე). <b>A</b> = ბოლო ნაწილი ბაზის ≤ ½-მდე დავიწროვდა ·
            <b> B</b> = შუაში გავარდა (≥ 2 ATR) და დაბრუნდა. სადამკვირვებლო სიაა, არა სიგნალი: ბაზის გარღვევის დადევნება 20 წელზე NULL იყო;
            რაც მუშაობს = ყიდვა სისუსტისას ბევრჯერ ნატესტ ფსკერთან (🧊 Coil-Floor).
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            {Object.entries(STATUS).filter(([k]) => k !== 'ended').map(([k, v]) => (
              <button key={k} title={v.text} onClick={() => toggle(setStatusF)(k)}
                className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${statusF[k] ? 'bg-md-surface-high border-white/30' : 'opacity-40 bg-md-surface border-white/10'}`}
                style={statusF[k] ? { color: v.color } : {}}>{v.shape} {v.label}</button>
            ))}
            <label title="left the base: the exit bar is among the last N bars">exit in last <select className={sel} value={recent} onChange={e => setRecent(Number(e.target.value))}>
              {cfg.recent.map(v => <option key={v} value={v}>{v}</option>)}</select></label>
          </div>
          <div className="flex flex-wrap gap-1 items-center text-[11px]">
            <button className={chip(seqOn)} onClick={() => setSeqOn(!seqOn)}
              title="only bases with a shakeout below the floor that came back (B↓), by stage: ready → out → retest. For retests pick 'exit in last' 20-60. Shake = the validated part (Spring / Coil-Floor); break + retest alone was NULL (SHELF_BREAK_V1, SPIKE_RETEST)">↓→↑→🔁</button>
            {seqOn && Object.entries(SEQ).map(([k, v]) => (
              <button key={k} className={chip(seqF[k])} title={v.text} onClick={() => toggle(setSeqF)(k)}>{v.label}</button>
            ))}
            <span className="text-white/20">|</span>
            <button className={chip(absorbOn)} onClick={() => setAbsorbOn(!absorbOn)} title={'მხოლოდ ბაზები, სადაც ფსკერთან ≥ 2 მოცულობის ეპიზოდი მყიდველის დახურვით (შთანთქმა). ' + VTITLE}>🔊 შთანთქმა ფსკერთან</button>
          </div>
          <div className="flex flex-wrap gap-1 items-center">
            <button className={chip(typeA)} onClick={() => setTypeA(!typeA)} title="the last part of the base is ≤ half its height (or a narrower box formed inside it)">A დავიწროება</button>
            <button className={chip(typeB)} onClick={() => setTypeB(!typeB)} title="a run of ≤ 15 closes outside the box that reached ≥ 2 ATR past it and came back">B გავარდა-დაბრუნდა</button>
            <button className={chip(typeNone)} onClick={() => setTypeNone(!typeNone)} title="plain base, neither A nor B">უბრალო</button>
            <span className="mx-1 text-white/20">|</span>
            {Object.entries(ZONES).map(([k, v]) => (
              <button key={k} title={`${v.text} (inside bases only)`} onClick={() => toggle(setZoneF)(k)} className={chip(zoneF[k])}>{v.label}</button>
            ))}
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            <label title="bars in the base">age ≥ <select className={sel} value={minAge} onChange={e => setMinAge(Number(e.target.value))}>
              {(tf === '1w' ? [15, 26, 52, 104] : [40, 60, 100, 150, 200, 250]).map(v => <option key={v} value={v}>{v}</option>)}</select></label>
            <label title="touches of the floor AND of the ceiling, each">touches ≥ <select className={sel} value={minTouch} onChange={e => setMinTouch(Number(e.target.value))}>
              {[2, 3, 4, 5].map(v => <option key={v} value={v}>{v}+{v}</option>)}</select></label>
            <label title="height of the box (ceiling ÷ floor − 1)">height ≤ <select className={sel} value={maxHeight} onChange={e => setMaxHeight(Number(e.target.value))}>
              {(tf === '1w' ? [30, 50, 70] : [15, 25, 35, 45]).map(v => <option key={v} value={v}>{v}%</option>)}</select></label>
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            <label>$ ≥ <select className={sel} value={minPrice} onChange={e => setMinPrice(Number(e.target.value))}>
              {[0, 1, 5, 10, 21].map(v => <option key={v} value={v}>{v}</option>)}</select></label>
            <label>$vol ≥ <select className={sel} value={minDv} onChange={e => setMinDv(Number(e.target.value))}>
              {[0, 1, 5, 20, 100].map(v => <option key={v} value={v}>{v}M</option>)}</select></label>
            <label className="flex items-center gap-1" title="an open ≥ 3× or ≤ ⅓ of the prior close inside the base — an unadjusted split suspect">
              <input type="checkbox" checked={hideSeam} onChange={e => setHideSeam(e.target.checked)} />hide split?</label>
            <label>sort <select className={sel} value={sortKey} onChange={e => setSortKey(e.target.value)}>
              {Object.entries(SORTS).map(([k, v]) => <option key={k} value={k}>{v.label}</option>)}</select></label>
          </div>
          <div className="flex gap-1.5">
            <input value={anyTk} onChange={e => setAnyTk(e.target.value)} onKeyDown={e => { if (e.key === 'Enter') openAny() }}
              placeholder="ნებისმიერი ticker → Enter (ყველა ბაზა წარსულში)"
              title="any ticker, even one the scan does not list: every base it had in the DB and how each ended"
              className="flex-1 px-2 py-1 text-xs rounded bg-md-surface-high border border-violet-400/40 text-md-on-surface placeholder-md-on-surface-var/50" />
            <button onClick={openAny} className="px-2 py-1 text-[11px] rounded border border-violet-400/40 bg-md-surface-high hover:bg-white/10">📦 show</button>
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
            const lastExc = (r.excursions || []).at(-1)
            return (
              <div key={`${r.ticker}-${r.start}`} onClick={() => pickRow(r.ticker)}
                className={`px-3 py-1.5 cursor-pointer border-b border-white/5 hover:bg-white/5 ${isSel ? 'bg-violet-900/30 border-l-2 border-l-violet-500' : ''}`}>
                <div className="flex items-baseline gap-2">
                  <span className="font-bold text-emerald-300">{r.ticker}</span>
                  {r.typeA && <span className="text-[10px] font-mono text-violet-300" title="narrowing">A</span>}
                  {r.typeB && <span className="text-[10px] font-mono text-slate-300" title="excursion + return">B</span>}
                  <span style={{ color: st.color }} className="text-[10px] font-mono" title={st.text}>
                    {st.shape} {r.status === 'inside' ? ZONES[r.pos_zone]?.label : r.bars_since_break === 0 ? 'today' : `${r.bars_since_break}b ago`}
                  </span>
                  {r.seq && seqOn && <span className="text-[10px] font-mono text-sky-200/90" title={SEQ[r.seq]?.text}>
                    {SEQ[r.seq]?.label}{r.seq === 'retest' && r.retest_bars_ago != null ? ` ${r.retest_bars_ago}b ago` : ''}{r.seq === 'failed' && r.back_inside_date ? ` ${r.back_inside_date}` : ''}</span>}
                  {r.retest_q?.q && <span className={`text-[10px] font-mono ${RQ[r.retest_q.q].cls}`} title={rqTitle(r.retest_q)}>
                    🔁{RQ[r.retest_q.q].g}{r.retest_bars_ago != null ? ` ${r.retest_bars_ago}b` : ''}</span>}
                  {r._amd != null && <span className="text-[10px] font-mono text-amber-200/80"
                    title={`distance to AMD base ${sortKey === 'amd1' ? '① 2023-11 → 2024-12 (long, narrowed, broke down)' : '② 2024-11 → 2025-07 (three floor shakeouts, the run started here)'} in z-units — lower = more alike. Shape only; base exit direction was NULL on 20 years.`}>
                    ≈AMD{sortKey === 'amd1' ? '①' : '②'} {r._amd.toFixed(1)}</span>}
                  <span className="text-[10px] text-md-on-surface-var ml-auto">${r.close}</span>
                </div>
                <div className="mt-0.5 text-[10px] text-md-on-surface-var font-mono">
                  {r.start} → {r.end} ({r.age}{r.age >= (tf === '1w' ? 156 : 300) ? '+' : ''}b) · h {r.height_pct}% ({r.height_atr} ATR) · touches {r.floor_touches}+{r.ceil_touches}
                </div>
                <div className="text-[10px] text-md-on-surface-var/70 truncate">
                  {r.inner ? `A: last ${r.inner.bars}b = ${Math.round(r.inner.ratio * 100)}% of height (${r.inner.pos}) · ` : ''}
                  {lastExc ? `B: ${excTxt(lastExc)}${r.excursions.length > 1 ? ` (+${r.excursions.length - 1})` : ''} · ` : ''}
                  {r.status === 'inside' ? `to ceiling ${fmtPct(r.dist_ceil_pct)} · to floor ${fmtPct(r.dist_floor_pct)}` : `exit ${r.break_date} · now ${fmtPct(r.now_vs_box_pct)} vs box`}
                  {` · vol ${r.vol_dry ?? '—'}× · $${r.dollar_vol_m}M/d`}{r.sector ? ` · ${r.sector}` : ''}{r.seam ? ' · ⚠ split?' : ''}
                </div>
                {r.spike_eps > 0 && <div className="text-[10px] font-mono text-md-on-surface-var/80" title={VTITLE}>
                  🔊 {vmapTxt(r.vmap)}
                </div>}
              </div>
            )
          })}
          {data && !rows.length && !loading && <div className="p-4 text-xs text-md-on-surface-var italic">
            {seqOn && !Object.values(seqF).some(Boolean)
              ? 'ეტაპი არ არის არჩეული — ჩართე ⏳ ready / ↑ out / 🔁 retest / ✕ back in (↓→↑→🔁-ის გვერდით)'
              : 'No tickers match filters.'}</div>}
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-3">
        {selected ? (
          <>
            <div className="mb-2 flex items-baseline gap-3 flex-wrap">
              <span className="text-lg font-bold text-emerald-300">{selected}</span>
              <span className="text-xs text-md-on-surface-var">{cur?.name}</span>
              {hist && <span className="text-[11px] font-mono text-violet-200">
                {bases.length ? `${bases.length} ბაზა ${hist.first_bar} → დღემდე · ${bases[0]?.status === 'inside' ? '▭ ახლა ბაზაშია' : 'ახლა ბაზაში არ არის'}` : `${hist.bars ?? 0} ბარში ბაზა ვერ მოიძებნა`}
              </span>}
              {!hist && <span className="text-[11px] text-md-on-surface-var">ვეძებ…</span>}
            </div>
            <div className="mb-1 flex items-center gap-2 text-[11px] text-md-on-surface-var">
              <label title="how far back the ticker's past bases are searched">ისტორია <select className={sel} value={histLim} onChange={e => { setHistLim(Number(e.target.value)); setFocus(null) }}>
                {cfg.hist.map((v, i) => <option key={v} value={v}>{i === cfg.hist.length - 1 ? 'ყველა' : `ბოლო ${v} ბარი`}</option>)}</select></label>
              <button onClick={() => flip('bases_lines', setShowLines)} title="ბაზების ხაზები ჩარტზე (ჩართვა / გამორთვა; ბრაუზერი დაიმახსოვრებს)"
                className={`px-1.5 py-0.5 rounded border ${showLines ? 'border-emerald-700 text-emerald-200' : 'border-white/15 text-md-on-surface-var opacity-60'}`}>
                📦 ხაზები {showLines ? 'ჩართ.' : 'გამორთ.'}</button>
              <button onClick={() => flip('bases_spikes', setShowSpikes)} title="🔊 მოცულობის სპაიკ-ნიშნები ჩარტზე (ჩართვა / გამორთვა)"
                className={`px-1.5 py-0.5 rounded border ${showSpikes ? 'border-sky-700 text-sky-200' : 'border-white/15 text-md-on-surface-var opacity-60'}`}>
                🔊 {showSpikes ? 'ჩართ.' : 'გამორთ.'}</button>
              {focus && <button onClick={() => setFocus(null)} className="px-1.5 py-0.5 rounded border border-white/15 hover:bg-white/10">✕ მონიშვნა</button>}
            </div>
            <div className="rounded-lg overflow-hidden border border-white/10 mb-3">
              <Suspense fallback={SC_FALLBACK}>
                <SuperchartPanel key={`${selected}|${tf}`} initialTicker={selected} initialTf={tf}
                  chartExtra={{ dbIntraday: true, initialLimit: Math.max(histLim, 2000), overlayLines: showLines ? overlay : null, noteMarks: showSpikes ? spikeMarks : null,
                    highlightTime: focusB ? (focusB.break_date || focusB.end) : null }} />
              </Suspense>
            </div>
            {bases.length > 0 && (
              <div className="mb-3 text-[11px] font-mono text-md-on-surface-var space-y-0.5">
                <div className="text-md-on-surface">ამ აქციის ყველა ბაზა ({tf.toUpperCase()}, {hist.first_bar} → დღემდე, {bases.length}) — დააჭირე, chart იქ გადავა:</div>
                <div title="2026-12-06: ძველი სია გასვლებს უკანა რიცხვით არჩევდა — ჩავარდნილი გარღვევა ბაზაში ქრებოდა და რჩებოდა მხოლოდ წარმატებული (20 ბარი შემდეგ +8.3 % vs მიზეზობრივი +1.6 %). ახლა იგივე ალგორითმია, რაც 🧩 Struct-სა და TradingView-ის 261206 Structure Confluence-ში." className="text-[10px] text-md-on-surface-var">მიზეზობრივი ისტორია: ყოველი ბაზა და გასვლა ისე, როგორც იმ დღეს ჩანდა — ჩავარდნილი გარღვევაც გასვლაა, ფასის დაბრუნება ახალ ბაზას იწყებს · ◌ ended = დეტექტორი სხვა ყუთზე გადავიდა გასვლის გარეშე</div>
                {bases.map(b => (
                  <div key={b.start} onClick={() => setFocus(b.start)}
                    className={`cursor-pointer hover:bg-white/5 rounded px-1 ${b.start === mainStart ? 'bg-white/10' : ''}`}
                    style={{ color: STATUS[b.status].color }}>
                    {STATUS[b.status].shape} {b.start} → {b.end} ({b.age}b) · h {b.height_pct}% · touches {b.floor_touches}+{b.ceil_touches}
                    {b.typeA ? ' · A' : ''}{b.typeB ? ` · B ${b.excursions.map(excTxt).join(', ')}` : ''}
                    {b.status !== 'inside' ? ` · exit ${b.break_date} · next ${tf === '1w' ? 8 : 20}b ${fmtPct(b.run_pct)}` : ` · ${ZONES[b.pos_zone]?.label}`}
                    {b.status === 'up' && b.retest_date ? ` · 🔁 retest ${b.retest_date}${b.retest_n > 1 ? ` (×${b.retest_n})` : ''}` : ''}
                    {b.status === 'up' && b.back_inside_date ? ` · ✕ back in ${b.back_inside_date}` : ''}
                    {b.spike_eps > 0 ? ` · 🔊 ${vmapTxt(b.vmap)}` : ''}
                  </div>
                ))}
              </div>
            )}
            <div className="text-[11px] text-md-on-surface-var leading-relaxed">
              ბაზა = ყველაზე გრძელი ფანჯარა ({tf === '1w' ? '15-156' : '40-300'} ბარი), სადაც: ყუთი = closes-ის 10-90 % ბირთვის ბარების low-ების 5 % და high-ების 95 % (მოკლე ნახტომი ყუთს არ ცვლის) ·
              closes-ის ≥ 88 % ყუთში ± ½ATR · სიმაღლე {tf === '1w' ? '10-70' : '6-45'} % და 2.5-12 ATR · სწორი ხაზის დახრა ≤ ½ სიმაღლე · ფსკერზე და ჭერზე ≥ 2 pivot შეხება ·
              A = ბოლო {tf === '1w' ? '6-26' : '15-60'} ბარი ≤ ½ სიმაღლე (იისფერი წყვეტილი) · B = ≤ 15 close ყუთის გარეთ, ≥ 2 ATR, მერე დაბრუნება (ნაცრისფერი ხაზი პიკზე) ·
              ფერი: ყვითელი = ახლა ბაზაშია, მწვანე = ზემოთ გავიდა, წითელი = ქვემოთ · სქელი = არჩეული.
            </div>
          </>
        ) : (
          <div className="text-sm text-md-on-surface-var italic">{loading ? 'Scanning…' : 'Pick a ticker on the left.'}</div>
        )}
      </div>
    </div>
  )
}
