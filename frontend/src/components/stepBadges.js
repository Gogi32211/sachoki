// Numbered circles on the candles (2026-12-27, user "es cifrebic wreshi odnav didi zomit dawero rom gamochndes, cudad vxedav"): the library's own
// marker text has one small size for the whole chart, so the digits are drawn here: a filled circle with a dark bold digit, or only the
// ring (hollow) for a weak step. Circles that would touch each other are moved further from the candle.
// A text of two signs (P1 P2 P3) gets a wider, pill-shaped badge.
// marks: [{ time, price, below, n, color, hollow, skip }] — price = the bar's low / high, skip = other markers already on that side of the bar
export class StepBadges {
  constructor(zoom = 1) { this.z = zoom; this.marks = [] }
  attached({ chart, series, requestUpdate }) { this.chart = chart; this.series = series; this.update = requestUpdate }
  detached() { this.chart = this.series = this.update = null }
  set(marks) { this.marks = marks; this.update?.() }
  updateAllViews() {}
  paneViews() {
    return [{ zOrder: () => 'top', renderer: () => ({ draw: target => target.useMediaCoordinateSpace(({ context, mediaSize }) => this.draw(context, mediaSize.width)) }) }]
  }
  draw(ctx, width) {
    if (!this.chart || !this.series) return
    const R = 10 * this.z, half = m => (String(m.n).length > 1 ? 15 * this.z : R), placed = []
    ctx.save()
    ctx.font = `bold ${Math.round(15 * this.z)}px ui-sans-serif, system-ui, sans-serif`
    ctx.textAlign = 'center'; ctx.textBaseline = 'middle'
    for (const m of this.marks) {
      const x = this.chart.timeScale().timeToCoordinate(m.time), y0 = this.series.priceToCoordinate(m.price)
      const w = half(m)                                        // half the width of this badge
      if (x == null || y0 == null || x < -w || x > width + w) continue
      const dir = m.below ? 1 : -1
      let y = y0 + dir * (R + 7 * this.z + m.skip * 34 * this.z)
      for (let hit = true, k = 0; hit && k < 6; k++) {
        hit = placed.find(p => (p.w === R && w === R ? Math.hypot(p.x - x, p.y - y) < 2 * R + 2 : Math.abs(p.x - x) < p.w + w + 2 && Math.abs(p.y - y) < 2 * R + 2))
        if (hit) y = hit.y + dir * (2 * R + 3)
      }
      placed.push({ x, y, w })
      ctx.beginPath(); ctx.roundRect(x - w, y - R, 2 * w, 2 * R, R)
      ctx.fillStyle = m.hollow ? '#030712' : m.color; ctx.fill()
      ctx.lineWidth = 2 * this.z; ctx.strokeStyle = m.hollow ? m.color : '#030712'; ctx.stroke()
      ctx.fillStyle = m.hollow ? m.color : '#030712'
      ctx.fillText(String(m.n), x, y + this.z)
    }
    ctx.restore()
  }
}
