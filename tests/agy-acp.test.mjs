import { test } from 'node:test'
import assert from 'node:assert/strict'
import { PassThrough } from 'node:stream'
import { setImmediate as tick } from 'node:timers/promises'
import { AgyMux } from '../dist/adapters/agy-mux.js'
import { initial } from '../dist/registry.js'
import { config } from '../dist/types.js'
import { layout, eligible } from '../dist/pool.js'

const job = {
  goal: 'inspect',
  attempt: 'a',
  source: 'agy/m',
  repoKey: 'test',
  repo: { path: '/repo', network: true, web: false, accountScope: 'shared' },
  workspace: { path: '/repo', identity: 'tree', writer: false, kind: 'reader' },
  endpoint: { engine: 'agy', account: 'default', model: 'm-high', provider: 'agy' },
}
const hello = {
  protocolVersion: 1,
  agentCapabilities: { sessionCapabilities: { close: {}, resume: {} } },
}
const session = (sessionId) => ({ sessionId, models: { availableModels: [{ modelId: 'm-high' }] } })

function fixture(t, { init = hello, create } = {}) {
  const stdin = new PassThrough(),
    stdout = new PassThrough()
  const sent = [],
    drains = []
  const send = (frame) => stdout.write(JSON.stringify({ jsonrpc: '2.0', ...frame }) + '\n')
  const reply = (x, result = {}) => send({ id: x.id, result })
  const update = (sessionId, update) =>
    send({ method: 'session/update', params: { sessionId, update } })
  const text = (sid, text) =>
    update(sid, { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } })
  let n = 0
  stdin.on('data', (b) => {
    const x = JSON.parse(b)
    sent.push(x)
    const p = x.params
    switch (x.method) {
      case 'initialize':
        return reply(x, init)
      case 'session/new':
      case 'session/resume':
        if (create) return create(x, reply)
        return reply(x, session(p.sessionId ?? 'session' + ++n))
      case 'session/set_mode':
      case 'session/set_model':
      case 'session/set_config_option':
      case 'session/close':
        return reply(x)
    }
  })
  const mux = new AgyMux({ stdin, stdout }, '/work', (s) => drains.push(s))
  t.after(() => stdout.end())
  const frames = (method) => sent.filter((x) => x.method === method)
  return { mux, send, reply, update, text, frames, sent, stdout, drains }
}

test('Agy uses the same admission domain and accounting rules as other multiplexed readers', () => {
  const defaults = initial().admission
  const first = layout(job, defaults)
  assert.equal(first.width, 8)
  assert.equal(first.extra, 64)
  assert.equal(layout({ ...job, attempt: 'other' }, defaults).key, first.key)
  for (const patch of [
    { generation: 'next' },
    { repoKey: 'other' },
    { repo: { ...job.repo, web: true } },
    { endpoint: { ...job.endpoint, account: 'other' } },
    { endpoint: { ...job.endpoint, model: 'other' } },
    { facts: { envFingerprint: 'changed' } },
  ])
    assert.notEqual(layout({ ...job, ...patch }, defaults).key, first.key)
  for (const patch of [
    { session: 'resume' },
    { resumeFrom: 'earlier' },
    { workspace: { ...job.workspace, writer: true } },
    { workspace: { ...job.workspace, path: '/frozen' } },
    { facts: { unverifiable: true } },
  ])
    assert.equal(eligible({ ...job, ...patch }), false)
  const custom = (width) =>
    config.parse({ ...initial(), admission: { maxMux: { agy: width }, agySessionMiB: 96 } })
  assert.equal(layout(job, custom(1).admission).extra, 0)
  assert.equal(layout(job, custom(64).admission).extra, 96)
  assert.throws(() => custom(65))
})

test('one ACP handshake, 64 reordered lanes, fresh IDs, isolated answers and usage', async (t) => {
  const opens = []
  const f = fixture(t, {
    create(x, reply) {
      opens.push(x)
      if (opens.length === 64) for (let i = 63; i >= 0; i--) reply(opens[i], session('s' + i))
    },
  })
  const seen = Array.from({ length: 64 }, () => [])
  const jobs = seen.map((events, i) =>
    f.mux.run({ ...job, attempt: 'a' + i, goal: 'lane' + i }, (e) => events.push(e)),
  )
  await tick()
  assert.equal(f.frames('initialize').length, 1)
  assert.equal(f.frames('session/prompt').length, 64)
  assert.ok(f.frames('session/set_mode').every((x) => x.params.modeId === 'plan'))
  assert.ok(f.frames('session/set_model').every((x) => x.params.modelId === 'm-high'))
  for (let i = 0; i < 64; i++) f.text('s' + i, 'prefix-')
  for (const prompt of f.frames('session/prompt').reverse()) {
    const { sessionId: sid, prompt: parts } = prompt.params
    const i = Number(sid.slice(1))
    assert.equal(parts[0].text, 'lane' + i)
    f.update(sid, {
      sessionUpdate: 'agent_thought_chunk',
      content: { type: 'text', text: 'hidden' },
    })
    f.text(sid, String(i))
    f.reply(prompt, { stopReason: 'end_turn', usage: { inputTokens: i, outputTokens: 3 } })
    f.text(sid, 'late')
  }
  const results = await Promise.all(jobs)
  for (const [i, r] of results.entries()) {
    assert.equal(r.session, 's' + i)
    assert.equal(r.answer, 'prefix-' + i)
    assert.equal(r.usage.input_tokens, i)
    assert.ok(seen[i].every((e) => e.sessionID === r.session))
  }
  assert.equal(new Set(f.frames('session/close').map((x) => x.params.sessionId)).size, 64)
  assert.deepEqual(f.drains, [])
})

test('cancel only one running session and reject an unapproved permission on a different lane', async (t) => {
  const f = fixture(t)
  const ctrl = new AbortController()
  const jobs = ['a', 'b', 'c'].map((attempt) =>
    f.mux.run({ ...job, attempt }, () => {}, undefined, attempt === 'a' ? ctrl.signal : undefined),
  )
  await tick()
  const [a, b, c] = f.frames('session/prompt')
  ctrl.abort()
  assert.deepEqual(
    f.frames('session/cancel').map((x) => x.params.sessionId),
    ['session1'],
  )
  f.send({ method: 'session/request_permission', id: 100, params: { sessionId: 'session2' } })
  f.text('session3', 'survivor')
  f.reply(c, { stopReason: 'end_turn' })
  f.reply(a, { stopReason: 'cancelled' })
  f.reply(b, { stopReason: 'end_turn' })
  const [x, y, z] = await Promise.all(jobs)
  assert.equal(x.fault, 'task')
  assert.equal(y.fault, 'policy')
  assert.equal(y.deniedOps, 1)
  assert.equal(f.sent.find((v) => v.id === 100).result.outcome.outcome, 'cancelled')
  assert.equal(z.answer, 'survivor')
  assert.equal(z.fault, undefined)
  assert.deepEqual(f.drains, [])
})

test('an aborted session/new is refunded immediately and any late session is closed', async (t) => {
  const f = fixture(t, { create() {} })
  const ctrl = new AbortController()
  const r = f.mux.run(
    job,
    () => {},
    () => assert.fail('unexpected submission'),
    ctrl.signal,
  )
  await tick()
  ctrl.abort()
  assert.equal((await r).prepareFailed, true)
  f.reply(f.frames('session/new')[0], session('late'))
  await tick()
  assert.equal(f.frames('session/prompt').length, 0)
  assert.equal(f.frames('session/close')[0].params.sessionId, 'late')
})

test('old ACP servers fail before dispatch with an explicit upgrade instruction', async (t) => {
  const f = fixture(t, { init: { protocolVersion: 1, agentCapabilities: {} } })
  const r = await f.mux.run(job, () => {})
  assert.equal(r.prepareFailed, true)
  assert.match(r.reason, /agy update/)
  assert.equal(f.frames('session/new').length, 0)
  assert.equal(f.drains.length, 1)
})

test('resume checks the returned ID and a duplicate cannot bind a sibling', async (t) => {
  const f = fixture(t, {
    create(x, reply) {
      reply(x, session('wrong'))
    },
  })
  const r = await f.mux.run({ ...job, session: 'original' }, () => {})
  assert.equal(r.prepareFailed, true)
  assert.equal(f.frames('session/resume')[0].params.sessionId, 'original')
  assert.equal(f.frames('session/prompt').length, 0)
  const dup = fixture(t, {
    create(x, reply) {
      reply(x, session('dup'))
    },
  })
  const first = dup.mux.run(job, () => {})
  await tick()
  const other = await dup.mux.run({ ...job, attempt: 'b' }, () => {})
  assert.equal(other.prepareFailed, true)
  assert.equal(dup.frames('session/prompt').length, 1)
  assert.equal((await first).uncertain, true)
  assert.equal(dup.drains.length, 1)
})

test('loss after submission is uncertain and cannot be retried as an unstarted job', async (t) => {
  const f = fixture(t)
  const result = f.mux.run(job, () => {})
  await tick()
  f.stdout.end()
  const r = await result
  assert.equal(r.fault, 'host_lost')
  assert.equal(r.uncertain, true)
  assert.equal(f.drains.length, 1)
})

test('a session authentication error is distinguishable from a billable prompt failure', async (t) => {
  const f = fixture(t, {
    create(x) {
      f.send({ id: x.id, error: { code: -32000, message: 'Authentication required' } })
    },
  })
  const result = await f.mux.run(job, () => {})
  assert.equal(result.fault, 'auth')
  assert.equal(result.prepareFailed, true)
  assert.equal(f.frames('session/prompt').length, 0)
})

test('a denied tool stays a policy failure even with a final answer', async (t) => {
  const f = fixture(t)
  const result = f.mux.run(job, () => {})
  await tick()
  f.update('session1', {
    sessionUpdate: 'tool_call_update',
    toolCallId: 'denied',
    status: 'failed',
    content: [
      { type: 'content', content: { type: 'text', text: 'Permission check failed for command' } },
    ],
  })
  f.text('session1', 'narration')
  f.reply(f.frames('session/prompt')[0], { stopReason: 'end_turn' })
  assert.equal((await result).fault, 'policy')
})

test('R2-09: an oversized ACP answer fails only its own lane without terminating healthy sibling lanes', async (t) => {
  const f = fixture(t)
  const laneA = f.mux.run({ ...job, attempt: 'oversize-a' }, () => {})
  const laneB = f.mux.run({ ...job, attempt: 'healthy-b' }, () => {})
  await tick()
  const prompts = f.frames('session/prompt')
  assert.equal(prompts.length, 2)
  const chunk1M = 'A'.repeat(1024 * 1024)
  for (let i = 0; i < 5; i++) f.text('session1', chunk1M)
  f.text('session2', 'healthy sibling answer')
  f.reply(prompts.find((p) => p.params.sessionId === 'session2'), { stopReason: 'end_turn' })
  const [resA, resB] = await Promise.all([laneA, laneB])
  assert.equal(resA.fault, 'task')
  assert.match(resA.reason ?? '', /Oversized Agy answer/)
  assert.equal(resB.fault, undefined)
  assert.equal(resB.answer, 'healthy sibling answer')
  assert.equal(f.drains.length, 0, 'oversized lane must not drain shared ACP host')
})
