import type { Outcome } from './types.js'

export type Window = {
  width: number
  successes: number
  until_ms: number
  epoch: number
  probing: number
}
export const initialWindow = (width: number): Window => ({
  width,
  successes: 0,
  until_ms: 0,
  epoch: 0,
  probing: 0,
})
export function feedback(
  w: Window,
  result: Outcome,
  epoch: number,
  now = Date.now(),
  ceiling = 1000,
  admittedWidth?: number,
): Window {
  const limited = result.fault === 'limit' || result.fault === 'overload'
  // All requests in one burst share an epoch. Late replies cannot repeatedly
  // halve or reopen the window, but a longer Retry-After is binding.
  if (epoch !== w.epoch) {
    if (!limited) return w
    // Concurrent sibling 429 from the immediately-preceding burst (`epoch === w.epoch - 1` while
    // still probing/cooling) applies the same default cooldown floor as the first 429 so mixed
    // explicit-delay / default-delay 429s produce identical `until_ms` in both completion orders.
    if (epoch === w.epoch - 1 && w.probing) {
      const cooldown = Math.max(1000, result.delay ?? 3000)
      const until = Math.max(w.until_ms, now + cooldown)
      return until !== w.until_ms ? { ...w, until_ms: until } : w
    }
    return result.delay
      ? { ...w, until_ms: Math.max(w.until_ms, now + result.delay), probing: 1 }
      : w
  }
  if (limited) {
    const base = Math.min(ceiling, w.width, admittedWidth ?? w.width)
    return {
      width: Math.max(1, Math.floor(base / 2)),
      successes: 0,
      until_ms: Math.max(w.until_ms, now + Math.max(1000, result.delay ?? 3000)),
      probing: 1,
      epoch: w.epoch + 1,
    }
  }
  if (result.fault || !result.verified || result.uncertain || now < w.until_ms) return w
  if (w.probing) return { ...w, probing: 0, until_ms: 0, successes: 0 }
  const grow = w.successes + 1 >= w.width
  // Before any throttling (epoch === 0), use bounded slow-start so high-capacity providers
  // ramp smoothly toward 100-way concurrency; once throttled (epoch > 0), keep strict AIMD +1.
  const step = w.epoch === 0 ? Math.max(1, Math.min(8, Math.floor(w.width / 2))) : 1
  return {
    ...w,
    width: grow ? Math.min(ceiling, w.width + step) : w.width,
    successes: grow ? 0 : w.successes + 1,
  }
}
