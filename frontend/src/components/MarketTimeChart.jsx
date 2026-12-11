// ⏱ MARKET TIME (2026-12-12, user "ki, chaatare Clark-is shemowmeba da orive gaakete"): the same bars drawn on the market's
// own clock — each candle is as wide as its volume relative to the previous 50 bars (dτ = V / V̄ on 1D / 1W; dτ = √(V / V̄)
// intraday, where the volume clock is weaker). Clark check (research_out/volume_clock_v1): on 1D the fat tails of returns fall
// from excess kurtosis 14.1 (calendar) to 2.0-2.4 (volume clock); 1H best at α ≈ 0.25.
// The cone: from the anchor bar (click a candle), ±1σ / ±2σ √Δτ — the noise band in market time; σ from the 100 bars BEFORE the
// anchor (causal). Colours = VSA effort vs result (amber absorption · blue easy move · white climax). Description only.
import { useMemo, useState } from 'react'

const W = 1000, H = 300, PL = 6, PR = 62, PT = 12, PB = 22
const UP = '#34d399', DN = '#fb7185'
const CLS = {
  absorb: { stroke: '#f59e0b', name: 'შთანთქმა — დიდი მოცულობა, ფასი თითქმის დგას' },
  easy: { stroke: '#60a5fa', name: 'მსუბუქი სვლა — პატარა მოცულობა, დიდი მოძრაობა' },
  climax: { stroke: '#e5e7eb', name: 'იმპულსი / კულმინაცია — დიდი მოცულობა, დიდი მოძრაობა' },
}

const rms = (arr) => Math.sqrt(arr.reduce((s, v) => s + v * v, 0) / arr.length)
const fmtT = (t) => (typeof t === 'number' ? new Date(t * 1000).toISOString().slice(5, 16).replace('T', ' ') : String(t))

export default function MarketTimeChart({ candles, volumes, tf = '1d', tick = 0, highlightTime = null }) {
  const [n, setN] = useState(250)
  const [anchorT, setAnchorT] = useState(null)
  const [hover, setHover] = useState(null)
  const intra = !['1d', '1w', '1wk', '1mo', '1M'].includes(tf)
  const pw = intra ? 0.5 : 1                      // dτ = q^pw

  // per-bar causal quantities over the WHOLE loaded series
  const all = useMemo(() => {
    const vmap = new Map((volumes || []).map(v => [v.time, +v.value || 0]))
    const rows = (candles || []).filter(c => c && c.close > 0 && c.low > 0)
    const out = []
    const vq = [], rq = [], yq = []
    for (let i = 0; i < rows.length; i++) {
      const c = rows[i], v = vmap.get(c.time)
      const r = i > 0 ? Math.log(c.close / rows[i - 1].close) : null
      const vbar = vq.length >= 20 ? vq.reduce((s, x) => s + x, 0) / vq.length : null
      const sc = rq.length >= 30 ? rms(rq) : null
      const st = yq.length >= 30 ? rms(yq) : null
      const q = v != null && vbar ? Math.min(Math.max(v / vbar, 0.05), 20) : null
      const dt = q != null ? Math.pow(q, pw) : null
      out.push({ ...c, v, q, dt, r, sc, st })
      if (v != null) { vq.push(v); if (vq.length > 50) vq.shift() }
      if (r != null && Math.abs(r) < 0.4) {
        rq.push(r); if (rq.length > 60) rq.shift()
        if (dt) { yq.push(r / Math.sqrt(dt)); if (yq.length > 100) yq.shift() }
      }
    }
    return out
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [candles, volumes, tick, pw])

  const view = useMemo(() => {
    const ok = all.filter(b => b.dt != null)
    const bars = ok.slice(-n)
    if (bars.length < 10) return null
    let tau = 0
    const B = bars.map(b => {
      const t0 = tau; tau += b.dt
      let cls = null
      if (b.r != null && b.sc) {
        const ar = Math.abs(b.r)
        if (b.q >= 1.8 && ar >= 1.5 * b.sc) cls = 'climax'
        else if (b.q >= 1.8 && ar <= 0.5 * b.sc) cls = 'absorb'
        else if (b.q <= 0.8 && ar >= 1.2 * b.sc) cls = 'easy'
      }
      return { ...b, t0, t1: tau, cls }
    })
    const T = tau
    let ai = anchorT != null ? B.findIndex(b => b.time === anchorT) : -1
    if (ai < 0) ai = Math.max(0, B.length - 61)
    const A = B[ai]
    let lo = Infinity, hi = -Infinity
    for (const b of B) { lo = Math.min(lo, b.low); hi = Math.max(hi, b.high) }
    const L0 = Math.log(lo) - 0.03 * (Math.log(hi) - Math.log(lo)), L1 = Math.log(hi) + 0.03 * (Math.log(hi) - Math.log(lo))
    const X = t => PL + t / T * (W - PL - PR)
    const Y = p => PT + (L1 - Math.log(p)) / (L1 - L0) * (H - PT - PB)
    const x0 = Math.log(A.close), sA = A.st, tA = A.t1
    const cone = z => {
      if (!sA) return ''
      const pts = []
      for (let k = 0; k <= 60; k++) {
        const t = tA + (T - tA) * k / 60
        pts.push(`${k ? 'L' : 'M'}${X(t).toFixed(1)} ${Y(Math.exp(x0 + z * sA * Math.sqrt(Math.max(t - tA, 0)))).toFixed(1)}`)
      }
      return pts.join('')
    }
    const last = B[B.length - 1]
    const zTau = sA && last.t1 > tA ? (Math.log(last.close) - x0) / (sA * Math.sqrt(last.t1 - tA)) : null
    const nb = B.length - 1 - ai
    const zCal = A.sc && nb > 0 ? (Math.log(last.close) - x0) / (A.sc * Math.sqrt(nb)) : null
    const ticks = []
    const lstep = (L1 - L0) / 5
    for (let k = 1; k < 5; k++) ticks.push(Math.exp(L0 + k * lstep))
    const dates = []
    for (let k = 0; k < 6; k++) {
      const t = T * (k + 0.5) / 6
      const b = B.find(x => x.t1 >= t) || last
      dates.push({ x: X((b.t0 + b.t1) / 2), label: fmtT(b.time).slice(0, intra ? 11 : 10) })
    }
    return { B, T, X, Y, A, ai, cone, zTau, zCal, ticks, dates, tA }
  }, [all, n, anchorT, intra])

  if (!view) return <div className="px-3 py-2 text-[11px] text-md-on-surface-var">⏱ ბაზრის დრო: მოცულობის მონაცემი არასაკმარისია.</div>
  const { B, T, X, Y, A, cone, zTau, zCal, ticks, dates, tA } = view

  const pick = (e) => {
    const rect = e.currentTarget.getBoundingClientRect()
    const xs = (e.clientX - rect.left) / rect.width * W
    const t = (xs - PL) / (W - PL - PR) * T
    let lo = 0, hi = B.length - 1
    while (lo < hi) { const m = (lo + hi) >> 1; if (B[m].t1 < t) lo = m + 1; else hi = m }
    return { i: lo, px: e.clientX - rect.left, py: e.clientY - rect.top, w: rect.width }
  }
  const hb = hover ? B[hover.i] : null
  const hz = hb && hb.r != null && hb.st ? hb.r / (hb.st * Math.sqrt(hb.dt)) : null
  const hc = hb && A.st && hb.t1 > tA ? (Math.log(hb.close) - Math.log(A.close)) / (A.st * Math.sqrt(hb.t1 - tA)) : null

  return (
    <div className="border-t border-white/5 px-2 pt-1.5 pb-1 select-none">
      <div className="flex flex-wrap items-baseline gap-x-3 gap-y-0.5 text-[11px] text-md-on-surface-var">
        <span className="text-md-on-surface font-medium">⏱ ბაზრის დრო</span>
        <span>სანთლის სიგანე = {intra ? '√(V / V̄)' : 'V / V̄'} · ბოლო {B.length} ბარი = {T.toFixed(0)} „ბაზრის ბარი“</span>
        <span>კონუსი ანკერიდან {fmtT(A.time).slice(0, intra ? 11 : 10)}:
          {zTau != null && <> z ბაზრის დროში <b className="text-md-on-surface">{zTau >= 0 ? '+' : ''}{zTau.toFixed(2)}</b></>}
          {zCal != null && <> · კალენდარში {zCal >= 0 ? '+' : ''}{zCal.toFixed(2)}</>}
        </span>
        <span className="ml-auto flex gap-1">
          {[120, 250, 500].map(k => (
            <button key={k} onClick={() => setN(k)}
              className={`px-1 rounded ${n === k ? 'text-md-on-surface underline' : 'hover:text-md-on-surface'}`}>{k}</button>
          ))}
        </span>
      </div>
      <div className="relative">
        <svg viewBox={`0 0 ${W} ${H}`} className="w-full block cursor-crosshair" style={{ height: 'auto' }}
             onMouseMove={e => setHover(pick(e))} onMouseLeave={() => setHover(null)}
             onClick={e => { const p = pick(e); setAnchorT(B[p.i].time) }}>
          <defs><clipPath id="mt-plot"><rect x={PL} y={PT} width={W - PL - PR} height={H - PT - PB} /></clipPath></defs>
          {ticks.map(p => (
            <g key={p}>
              <line x1={PL} x2={W - PR} y1={Y(p)} y2={Y(p)} stroke="#ffffff" strokeOpacity="0.05" />
              <text x={W - PR + 6} y={Y(p) + 4} fontSize="11" fill="#9ca3af">{p >= 100 ? p.toFixed(0) : p.toFixed(2)}</text>
            </g>
          ))}
          <g clipPath="url(#mt-plot)">
            <path d={`${cone(2)}${''}`} fill="none" stroke="#a78bfa" strokeOpacity="0.55" strokeWidth="1.2" />
            <path d={cone(-2)} fill="none" stroke="#a78bfa" strokeOpacity="0.55" strokeWidth="1.2" />
            <path d={cone(1)} fill="none" stroke="#a78bfa" strokeOpacity="0.28" strokeDasharray="3 3" />
            <path d={cone(-1)} fill="none" stroke="#a78bfa" strokeOpacity="0.28" strokeDasharray="3 3" />
            {B.map(b => {
              const x0 = X(b.t0), x1 = X(b.t1), cx = (x0 + x1) / 2, w = Math.max(x1 - x0 - 0.6, 0.4)
              const up = b.close >= b.open, c = CLS[b.cls]
              const yo = Y(b.open), yc = Y(b.close)
              return (
                <g key={b.time}>
                  <line x1={cx} x2={cx} y1={Y(b.high)} y2={Y(b.low)} stroke={up ? UP : DN} strokeOpacity="0.7" strokeWidth="0.8" />
                  <rect x={x0 + 0.3} y={Math.min(yo, yc)} width={w} height={Math.max(Math.abs(yo - yc), 0.8)}
                        fill={up ? UP : DN} fillOpacity="0.45" stroke={c ? c.stroke : 'none'} strokeWidth={c ? 1.3 : 0} />
                  {b.time === highlightTime && <rect x={x0} y={PT} width={Math.max(x1 - x0, 1)} height={H - PT - PB} fill="#facc15" fillOpacity="0.12" />}
                </g>
              )
            })}
            {B.filter(b => b.t1 > tA && A.st).map(b => {
              const z = (Math.log(b.close) - Math.log(A.close)) / (A.st * Math.sqrt(b.t1 - tA))
              if (Math.abs(z) <= 2) return null
              return <circle key={`o${b.time}`} cx={(X(b.t0) + X(b.t1)) / 2} cy={z > 0 ? Y(b.high) - 5 : Y(b.low) + 5} r="1.8" fill="#f59e0b" />
            })}
            <line x1={X(A.t1)} x2={X(A.t1)} y1={PT} y2={H - PB} stroke="#a78bfa" strokeOpacity="0.5" strokeDasharray="2 3" />
            {hb && <line x1={(X(hb.t0) + X(hb.t1)) / 2} x2={(X(hb.t0) + X(hb.t1)) / 2} y1={PT} y2={H - PB} stroke="#ffffff" strokeOpacity="0.25" />}
          </g>
          {dates.map(d => <text key={d.x} x={d.x} y={H - 6} fontSize="11" fill="#9ca3af" textAnchor="middle">{d.label}</text>)}
        </svg>
        {hb && (
          <div className="absolute pointer-events-none z-10 rounded bg-md-surface-high/95 border border-white/10 px-2 py-1 text-[11px] leading-4 text-md-on-surface whitespace-nowrap"
               style={{ left: Math.min(hover.px + 12, hover.w - 230), top: 6 }}>
            <div className="font-medium">{fmtT(hb.time)}</div>
            <div>მოცულობა {hb.q.toFixed(2)}× საშუალოსი → dτ {hb.dt.toFixed(2)} ბაზრის ბარი</div>
            {hb.r != null && <div>ცვლილება {(100 * (Math.exp(hb.r) - 1)).toFixed(2)} %{hz != null && <> · z ბაზრის დროში {hz.toFixed(2)}</>}</div>}
            {hc != null && <div>ანკერიდან: z {hc >= 0 ? '+' : ''}{hc.toFixed(2)}{Math.abs(hc) > 2 ? ' — კონუსის გარეთ' : ''}</div>}
            {hb.cls && <div style={{ color: CLS[hb.cls].stroke }}>{CLS[hb.cls].name}</div>}
            <div className="text-md-on-surface-var">დააჭირე → ანკერი აქ</div>
          </div>
        )}
      </div>
      <div className="flex flex-wrap gap-x-3 text-[10.5px] text-md-on-surface-var pb-0.5">
        <span><span style={{ color: CLS.absorb.stroke }}>▢</span> შთანთქმა</span>
        <span><span style={{ color: CLS.easy.stroke }}>▢</span> მსუბუქი სვლა</span>
        <span><span style={{ color: CLS.climax.stroke }}>▢</span> იმპულსი / კულმინაცია</span>
        <span><span style={{ color: '#a78bfa' }}>⌒</span> ±1σ / ±2σ კონუსი ბაზრის დროში</span>
        <span><span style={{ color: '#f59e0b' }}>•</span> კონუსის გარეთ</span>
        <span>აღწერაა, არა სიგნალი</span>
      </div>
    </div>
  )
}
