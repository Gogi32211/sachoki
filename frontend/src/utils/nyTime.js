import { defaultHorzScaleBehavior } from 'lightweight-charts'

// Intraday bars are shown in New York time on the chart and in the Superchart table (2026-12-27, user "orivegan niu-iorkis dro daawere": the axis was UTC,
// the table the computer's clock). Labels only: a bar's own time stays epoch seconds everywhere.
const FMT = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric' })
const OFFSET = new Map()                                   // hour → seconds to add to UTC (−5 h winter, −4 h summer)
const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
const two = n => String(n).padStart(2, '0')

export function nyShift(sec) {
  const h = Math.floor(sec / 3600)
  if (!OFFSET.has(h)) {
    const p = Object.fromEntries(FMT.formatToParts(new Date(h * 3600000)).map(x => [x.type, +x.value]))
    OFFSET.set(h, Date.UTC(p.year, p.month - 1, p.day, p.hour) / 1000 - h * 3600)
  }
  return sec + OFFSET.get(h)
}
const parts = sec => {
  const d = new Date(nyShift(sec) * 1000)
  return { y: d.getUTCFullYear(), m: d.getUTCMonth(), d: d.getUTCDate(), hm: `${two(d.getUTCHours())}:${two(d.getUTCMinutes())}` }
}
export const nyLabel = sec => { const p = parts(sec); return `${p.m + 1}/${p.d} ${p.hm}` }

// axis label: type 0 year · 1 month · 2 day · 3 time; null = the library's own label (daily and weekly bars carry a date text)
export const nyTick = (t, type) => {
  if (typeof t !== 'number') return null
  const p = parts(t)
  return type === 0 ? String(p.y) : type === 1 ? MON[p.m] : type === 2 ? String(p.d) : p.hm
}
// label under the cursor
export const crosshairTime = t => {
  if (typeof t === 'number') { const p = parts(t); return `${p.d} ${MON[p.m]} '${two(p.y % 100)}   ${p.hm} NY` }
  const [y, m, d] = typeof t === 'string' ? t.split('-').map(Number) : [t.year, t.month, t.day]
  return `${two(d)} ${MON[m - 1]} '${two(y % 100)}`
}

// the library starts a new day on the axis at UTC midnight (19:00 / 20:00 in New York); here a day starts at New York midnight
export class NyTimeScale extends defaultHorzScaleBehavior() {
  fillWeightsForPoints(points, start) {
    // daily / weekly bars, and the moment of a timeframe switch when old and new bars are on the chart together
    if (!points.every(p => typeof p.originalTime === 'number')) return super.fillWeightsForPoints(points, start)
    const ny = points.map(p => ({ timeWeight: p.timeWeight, time: this.convertHorzItemToInternal(nyShift(p.originalTime)) }))
    super.fillWeightsForPoints(ny, start)
    for (let i = start || 0; i < points.length; i++) points[i].timeWeight = ny[i].timeWeight
  }
}
