import { test } from 'node:test'
import assert from 'node:assert/strict'
import { Store } from '../dist/storage/store.js'
import { Router, initial } from '../dist/registry.js'
import { endpoint, requests } from '../dist/types.js'
import { charge, quotaFor, quotaUsable } from '../dist/accounting.js'
import { classify } from '../dist/adapters/engines.js'
const ep = endpoint.parse({
  engine: 'opencode',
  model: 'gemini-4-neon',
  provider: 'google-ai-plan',
  pool: 'neon',
  caps: ['read'],
  enabled: true,
  tier: 3,
  groups: ['google'],
})
function setup() {
  const c = initial()
  c.repos.demo = {
    path: '/test',
    sources: ['google', 'agy'],
    network: false,
    write: false,
    verify: [],
  }
  c.sources = {
    google: { ...ep },
    agy: { ...ep, provider: 'agy', engine: 'agy', groups: ['separate'], priority: 20 },
  }
  const db = new Store(':memory:'),
    r = new Router(c)
  const add = (key) => db.submit(requests.run.parse({ key, repo: 'demo', goal: 'read' }), r)
  const start = (t) =>
    db.admit([{ task: t.task, work: { writer: false, path: '/test', identity: 'r' } }], r)[0]
  return { c, db, add, start }
}
test('Google AI Plan stays registered through auth failure, only its own account pauses', () => {
  const { c, db, add, start } = setup()
  const x = add('x'),
    first = start(x)
  assert.equal(first.source, 'google')
  const fault = classify({ type: 'provider.auth', message: 'sign-in expired' })
  assert.equal(fault.fault, 'auth')
  db.finish(first, { answer: '', ...fault }, c)
  assert.equal(c.sources.google.enabled, true)
  assert.equal(start(x).source, 'agy')
  db.reauthorized(c.repos.demo, c.sources.google)
  assert.equal(start(add('other')).source, 'google')
  assert.equal(start(add('parallel')).source, 'agy')
})
test('quota windows, unknown, expired observations and explicit reserve', () => {
  const a = quotaFor(
    { ...ep, engine: 'codex' },
    { rateLimits: { primary: { usedPercent: 63 }, secondary: { usedPercent: 92 } } },
    1,
  )
  assert.equal(a.remaining, 8)
  assert.equal(quotaUsable(a, 2, 10), false)
  const b = quotaFor(
    { ...ep, engine: 'agy' },
    {
      command: {
        data: { groups: [{ name: 'Gemini Models', buckets: [{ remaining_fraction: 0.41 }] }] },
      },
    },
    1,
  )
  assert.equal(b.remaining, 41)
  assert.equal(quotaUsable(b, 220000, 0), false)
  assert.equal(quotaFor(ep, {}).remaining, null)
  const { c, db, start, add } = setup()
  c.sources.google.quota = 'manual'
  db.updateQuota(c.repos.demo, c.sources.google, {
    origin: 'manual',
    observedAt: Date.now(),
    remaining: 0,
  })
  assert.equal(start(add('x')).source, 'agy')
})
test('integer pricing accounts for cached tokens and does not duplicate Agy thinking', () => {
  const e = { ...ep, pricing: { input: 1000000, output: 2000000, cached: 100000, reserve: 100 } }
  assert.equal(
    charge(
      { ...e, engine: 'codex' },
      { usage: { inputTokens: 150, cachedInputTokens: 100, outputTokens: 20 } },
    ).amount,
    100,
  )
  assert.equal(
    charge(
      { ...e, engine: 'agy' },
      { usage: { input_tokens: 30, output_tokens: 20, thinking_tokens: 10, total_tokens: 50 } },
    ).amount,
    70,
  )
  assert.equal(charge(e, {}).method, 'unconfirmed')
})
test('reservation, exact refund, unreported charge freeze and duplicate finalization', () => {
  const { c, db, start, add } = setup()
  c.money = { daily: 150, perTask: 100, perRun: 100, maxUpgradeRatio: 2 }
  c.sources.google.pricing = { reserve: 100, version: 'v1', input: 1000000, output: 1000000 }
  c.repos.demo.sources = ['google']
  const j = start(add('x'))
  assert.equal(start(add('other')), undefined)
  assert.equal(
    db.finish(
      j,
      { answer: 'ok', verified: true, usage: { input_tokens: 30, output_tokens: 10 } },
      c,
    ),
    true,
  )
  assert.equal(db.finish(j, { answer: 'ok' }, c), false)
  const row = db.balances().daily.find((x) => x.k.startsWith('usd:'))
  assert.equal(row.spent, 40)
  assert.equal(row.held, 0)
  const k = start(add('z'))
  db.finish(k, { answer: 'ok', verified: true }, c)
  assert.equal(db.task(k.task).phase, 'blocked')
  assert.equal(db.health()[0].fault, 'cost_review')
  assert.equal(db.balances().unsettled.length, 1)
  db.receipt(k.attempt, 3)
  db.receipt(k.attempt, 3)
  assert.throws(() => db.receipt(k.attempt, 4))
  assert.equal(db.balances().daily.find((x) => x.k.startsWith('usd:')).spent, 43)
  assert.equal(db.health().length, 0)
})
