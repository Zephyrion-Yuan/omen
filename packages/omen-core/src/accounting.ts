import type { Endpoint, Outcome, Quota } from './types.js'
import { check } from './paths.js'
export function units(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : undefined
}
function timestamp(value: unknown) {
  const n = Number(value)
  const at = Number.isFinite(n) ? (n < 1e11 ? n * 1000 : n) : Date.parse(String(value))
  return Number.isSafeInteger(at) && at > 0 ? at : undefined
}
export function quotaFor(e: Endpoint, raw: any, now = Date.now()): Quota {
  const options: { remaining: number; resetAt?: number }[] = []
  if (e.engine === 'codex') {
    const v = raw?.result ?? raw
    const rates = e.quotaBucket ? v?.rateLimitsByLimitId?.[e.quotaBucket] : v?.rateLimits
    for (const band of [rates?.primary, rates?.secondary]) {
      if (typeof band?.usedPercent === 'number')
        options.push({ remaining: 100 - band.usedPercent, resetAt: timestamp(band.resetsAt) })
    }
  }
  if (e.engine === 'agy') {
    const groups = raw?.command?.data?.groups ?? raw?.groups ?? []
    const family = e.model.startsWith('gemini-')
      ? 'gemini'
      : e.model.startsWith('claude-')
        ? 'claude'
        : null
    for (const g of groups) {
      if (!e.quotaBucket && (!family || !String(g.name).toLowerCase().includes(family))) continue
      for (const b of Object.values(g.buckets ?? {}) as any[]) {
        if (e.quotaBucket && b?.id !== e.quotaBucket) continue
        if (typeof b?.remaining_fraction === 'number')
          options.push({ remaining: b.remaining_fraction * 100, resetAt: timestamp(b.reset_time) })
      }
    }
  }
  const selected = options
    .filter((w) => Number.isFinite(w.remaining) && w.remaining >= 0 && w.remaining <= 100)
    .sort((a, b) => a.remaining - b.remaining || (b.resetAt ?? 0) - (a.resetAt ?? 0))[0]
  return {
    origin: e.engine === 'opencode' || e.engine === 'gemini' ? 'passive' : e.engine,
    observedAt: now,
    remaining: selected?.remaining ?? null,
    resetAt: selected?.resetAt,
  }
}
export function charge(e: Endpoint, out: Outcome) {
  const rate = e.pricing
  if (!rate) return { amount: 0, method: 'units' }
  const actual = units(out.measuredMicroUsd)
  if (actual !== undefined) return { amount: actual, method: 'provider' }
  if (out.usageReliable === false) return { amount: rate.reserve, method: 'unconfirmed' }
  const u = out.usage ?? {}
  const input = units(u.input_tokens ?? u.inputTokens)
  const output = units(u.output_tokens ?? u.outputTokens)
  const cached = units(u.cache_read_tokens ?? u.cachedInputTokens ?? u.cached_input_tokens ?? 0)
  // Agy 1.6 includes thinking in output_tokens. Count the itemized field only when
  // the provider explicitly excludes it in the total.
  const thinking = units(u.thinking_tokens ?? 0)
  if (
    input === undefined ||
    output === undefined ||
    cached === undefined ||
    thinking === undefined ||
    input + output + cached + thinking === 0 ||
    (e.engine === 'codex' && input < cached)
  )
    return { amount: rate.reserve, method: 'unconfirmed' }
  const uncached = e.engine === 'codex' ? input - cached : input
  const total =
    BigInt(uncached) * BigInt(rate.input) +
    BigInt(cached) * BigInt(rate.cached ?? rate.input) +
    (BigInt(output) +
      BigInt(e.engine === 'agy' && u.total_tokens !== input + output + thinking ? 0 : thinking)) *
      BigInt(rate.output)
  const amount = Number((total + 999999n) / 1000000n)
  check(Number.isSafeInteger(amount), 'Charge overflow')
  return { amount, method: 'metered' }
}
export function quotaUsable(q: Quota | undefined, now: number, margin: number) {
  if (!q || q.remaining === null || !Number.isFinite(q.remaining)) return false
  if (q.resetAt && q.resetAt <= now) return false
  return (
    q.observedAt <= now &&
    now - q.observedAt <= (q.origin === 'manual' ? 300000 : 120000) &&
    q.remaining > margin
  )
}
