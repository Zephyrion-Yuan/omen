import { test } from 'node:test'
import assert from 'node:assert/strict'
import { rmSync } from 'node:fs'
import { PassThrough } from 'node:stream'
import { setImmediate as tick } from 'node:timers/promises'
import { AgyMux, MAX_RECORD } from '../dist/adapters/agy-mux.js'
import {
  MAX_ENGINE_FRAME_CHARS,
  MAX_ENGINE_FRAME_UTF8_BYTES,
  serializeEngineFrame,
} from '../dist/engine-frame.js'
import { Router, initial } from '../dist/registry.js'
import { Store } from '../dist/storage/store.js'
import { config, endpoint, requests } from '../dist/types.js'
import { layout, eligible } from '../dist/pool.js'
import { dir, id, privateDir } from '../dist/paths.js'
import { journal } from '../dist/sandbox.js'
import { children } from '../dist/workflow.js'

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
  return { mux, send, reply, update, text, frames, sent, stdin, stdout, drains }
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
  assert.equal(x.stopReason, undefined)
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

test('only post-submission ACP transport errors are uncertain', async (t) => {
  const disconnect = { message: 'read ECONNRESET' }
  const setup = fixture(t, { create: ({ id }) => setup.send({ id, error: disconnect }) })
  const early = await setup.mux.run(job, () => {})
  assert.ok(early.prepareFailed && !early.uncertain)
  const f = fixture(t)
  for (const [error, fault] of [[disconnect, 'transport'], [{ message: 'unexpected EOF' }, 'transport'],
    [{ status: 502 }, 'transport'], [{ status: 429 }, 'limit'], [{ status: 503 }, 'overload'],
    [{ status: 401 }, 'auth'], [{ message: 'billing' }, 'billing']]) {
    const result = f.mux.run(job, () => {})
    await tick()
    f.send({ id: f.frames('session/prompt').at(-1).id, error })
    const out = await result
    assert.equal(out.fault, fault)
    assert.equal(!!out.uncertain, fault === 'transport')
  }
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

test('sparse ACP tool updates inherit identity only within their lane and call', async (t) => {
  const f = fixture(t)
  const lanes = Array.from({ length: 4 }, () => {
    const j = { ...job, attempt: id() }
    const folder = privateDir(dir(j.attempt))
    t.after(() => rmSync(folder, { recursive: true, force: true }))
    const record = journal(j), events = []
    const result = f.mux.run(j, (event) => {
      events.push(event)
      record(event)
    })
    return { result, record, events }
  })
  await tick()
  const start = {
    sessionUpdate: 'tool_call', toolCallId: 'read-1', kind: 'read', title: 'read_file', status: 'in_progress',
  }
  const done = { sessionUpdate: 'tool_call_update', toolCallId: 'read-1', status: 'completed' }
  f.update('session1', start)
  f.update('session2', { ...start, toolCallId: 'other' })
  f.update('session2', done)
  f.update('session3', { ...start, title: 'send_email' })
  f.update('session3', { ...done, title: 'read_file' })
  f.update('session4', { ...done, toolCallId: 'unknown-1', kind: 'search' })
  f.update('session1', done)
  for (const prompt of f.frames('session/prompt')) f.reply(prompt, { stopReason: 'end_turn' })
  const outcomes = await Promise.all(lanes.map(async ({ record, result }) => record.outcome(await result)))
  assert.deepEqual(outcomes.map((o) => o.possiblyExternal), [false, true, true, true])
  assert.deepEqual(lanes[0].events.at(-1).data,
    { tool: 'read_file', toolCallID: 'read-1', kind: 'read', status: 'completed' })
  assert.equal(lanes[2].events.at(-1).data.tool, 'send_email')
  assert.equal(lanes[3].events.at(-1).data.tool, undefined)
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

async function overflow(f, sid) {
  // Each ACP record fits on its own. Only the last character exceeds the answer budget.
  const chunk = 'A'.repeat(1024 * 1024)
  for (let sent = 0; sent < MAX_RECORD; sent += chunk.length) f.text(sid, chunk)
  await tick()
  assert.equal(f.frames('session/cancel').length, 0)
  f.text(sid, '!')
}

test('R2-09 / R5-01: an oversized ACP answer times out without a cancel reply or impact on healthy siblings', { timeout: 10_000 }, async (t) => {
  const f = fixture(t)
  const laneA = f.mux.run({ ...job, attempt: 'oversize-a' }, () => {})
  const laneB = f.mux.run({ ...job, attempt: 'healthy-b' }, () => {})
  await tick()
  const prompts = f.frames('session/prompt')
  assert.equal(prompts.length, 2)
  await overflow(f, 'session1')
  f.text('session2', 'healthy sibling answer')
  f.reply(prompts.find((p) => p.params.sessionId === 'session2'), { stopReason: 'end_turn' })
  const resB = await laneB
  assert.equal(resB.fault, undefined)
  assert.equal(resB.answer, 'healthy sibling answer')
  assert.deepEqual(f.frames('session/cancel').map((x) => x.params.sessionId), ['session1'])
  assert.deepEqual(f.frames('session/close').map((x) => x.params.sessionId), ['session2'])
  const resA = await laneA
  assert.equal(resA.fault, 'task')
  assert.match(resA.reason ?? '', /Oversized Agy answer/)
  assert.equal(resA.usage, undefined)
  assert.deepEqual(f.frames('session/close').map((x) => x.params.sessionId), ['session2', 'session1'])
  assert.equal(f.drains.length, 0, 'oversized lane must not drain shared ACP host')
})

test('R5-01: a failed overflow cancel write leaves in-flight replies and siblings intact', async (t) => {
  const f = fixture(t)
  const first = f.mux.run(job, () => {})
  const sibling = f.mux.run({ ...job, attempt: 'sibling' }, () => {})
  await tick()
  const [a, b] = f.frames('session/prompt')
  const write = f.stdin.write.bind(f.stdin)
  let failedWrites = 0
  f.stdin.write = (data) => {
    if (JSON.parse(data).method === 'session/cancel') {
      failedWrites++
      throw Error('cancel write failed')
    }
    return write(data)
  }
  await overflow(f, a.params.sessionId)
  f.reply(a, { stopReason: 'end_turn', usage: { inputTokens: 5000, outputTokens: 1000 } })
  f.text(b.params.sessionId, 'still healthy')
  f.reply(b, { stopReason: 'end_turn' })
  const [oversized, healthy] = await Promise.all([first, sibling])
  assert.equal(failedWrites, 1)
  assert.equal(oversized.fault, 'task')
  assert.deepEqual(oversized.usage, { input_tokens: 5000, output_tokens: 1000 })
  assert.equal(healthy.answer, 'still healthy')
  assert.equal(healthy.fault, undefined)
  assert.deepEqual(f.drains, [])
})

async function checkPricedAgyFailure(t, sendAnswer, stopReason, expectedReason) {
  const cfg = initial()
  cfg.money = { daily: 1_000_000, perRun: 1_000_000, perTask: 1_000_000, maxUpgradeRatio: 2 }
  cfg.repos.demo = {
    path: '/repo',
    sources: ['agy/m'],
    network: true,
    write: false,
    web: false,
    verify: [],
    accountScope: 'shared',
  }
  cfg.sources = {
    'agy/m': endpoint.parse({
      engine: 'agy',
      provider: 'agy',
      model: 'm-high',
      pool: 'neon',
      caps: ['read'],
      enabled: true,
      tier: 3,
      groups: ['agy'],
      pricing: {
        reserve: 100_000,
        input: 1_000_000,
        output: 2_000_000,
        cached: 100_000,
        version: 'v1',
      },
    }),
  }
  const db = new Store(':memory:')
  t.after(() => db.db.close())
  const router = new Router(cfg)
  const first = db.submit(requests.run.parse({ key: 'max-tok', repo: 'demo', goal: 'inspect' }), router)
  const admitted = db.admit(
    [{ task: first.task, work: { writer: false, path: '/repo', identity: 'tree', kind: 'reader' } }],
    router,
  )[0]
  assert.ok(admitted)

  const f = fixture(t)
  const runPromise = f.mux.run(admitted, () => {})
  await tick()
  await sendAnswer(f, 'session1')
  f.reply(f.frames('session/prompt')[0], {
    stopReason,
    usage: { inputTokens: 5000, outputTokens: 1000 },
  })
  const outcome = await runPromise

  assert.equal(outcome.fault, 'task')
  assert.match(outcome.reason ?? '', expectedReason)
  assert.equal(outcome.session, 'session1')
  assert.deepEqual(outcome.usage, { input_tokens: 5000, output_tokens: 1000 })

  assert.equal(db.finish(admitted, outcome, cfg), true)
  const usdRow = db.balances().daily.find((x) => x.k.startsWith('usd:'))
  assert.equal(usdRow.spent, 7000)
  assert.equal(usdRow.held, 0)
  assert.equal(usdRow.provisional, 0)
  assert.equal(db.balances().unsettled.length, 0)
  assert.equal(
    db.health().some((h) => h.fault === 'cost_review'),
    false,
    'metered response must not freeze source in cost_review',
  )

  const second = db.submit(
    requests.run.parse({ key: 'after-max-tok', repo: 'demo', goal: 'inspect next' }),
    router,
  )
  const nextAdmitted = db.admit(
    [{ task: second.task, work: { writer: false, path: '/repo', identity: 'tree', kind: 'reader' } }],
    router,
  )[0]
  assert.ok(nextAdmitted, 'next task must still have an eligible Agy candidate')
  assert.equal(nextAdmitted.source, 'agy/m')
  assert.deepEqual(f.drains, [])
  return { f, outcome, task: db.task(admitted.task) }
}

test('Agy engine interruptions persist a recovery hint and a distinct failure reason', async (t) => {
  for (const stop of ['cancelled', 'interrupted']) {
    const { outcome, task } = await checkPricedAgyFailure(t, () => {}, stop, /Agy stopped/)
    assert.equal(outcome.stopReason, 'engine_interrupted')
    assert.equal(task.stopReason, 'engine_interrupted')
    assert.equal(task.reason, 'engine_interrupted')
    assert.ok(task.recoveryHint)
  }
})

test('R4-01: priced Agy ACP preserves usage on max_tokens and avoids cost_review', async (t) => {
  await checkPricedAgyFailure(
    t,
    (f, sid) => f.text(sid, 'partial output before token limit'),
    'max_tokens',
    /max_tokens/,
  )
})

test('R5-01: a priced Agy answer one byte over 16 MiB settles the cancelled prompt at metered cost', async (t) => {
  assert.equal(MAX_RECORD, 16 * 1024 * 1024)
  const { f, outcome } = await checkPricedAgyFailure(t, overflow, 'cancelled', /Oversized Agy answer/)
  assert.equal(outcome.answer, '')
  assert.deepEqual(f.frames('session/cancel').map((x) => x.params.sessionId), ['session1'])
})

test('R5-02: a 15 MiB final answer after narration survives ACP and engine framing', async (t) => {
  assert.equal(MAX_ENGINE_FRAME_CHARS, 30_000_000)
  const f = fixture(t)
  const narration = 'Checking.'
  const answer = 'x'.repeat(15 * 1024 * 1024)
  const deltas = []
  const result = f.mux.run(job, (event) => {
    if (event.type === 'agy.text.delta') deltas.push(event.data.delta)
  })
  await tick()
  f.text('session1', narration)
  f.update('session1', { sessionUpdate: 'tool_call', toolCallId: 'read-1', kind: 'read' })
  f.text('session1', answer)
  f.reply(f.frames('session/prompt')[0], {
    stopReason: 'end_turn',
    usage: { inputTokens: 5000, outputTokens: 1000 },
  })
  const outcome = await result
  assert.deepEqual(deltas, [narration, answer])
  assert.equal(outcome.transcript, undefined)
  const line = serializeEngineFrame({ attempt: job.attempt, outcome })
  assert.ok(line.length <= MAX_ENGINE_FRAME_CHARS)
  const frame = JSON.parse(line)
  assert.equal(frame.attempt, job.attempt)
  assert.equal(frame.outcome.fault, undefined)
  assert.equal(frame.outcome.answer, answer)
  assert.equal(frame.outcome.transcript, undefined)
  assert.equal(frame.outcome.session, 'session1')
  assert.deepEqual(frame.outcome.usage, { input_tokens: 5000, output_tokens: 1000 })
})

test('R5-02: engine framing drops only the transcript one character past the limit', () => {
  const outcome = { answer: 'done', session: 'session1', usage: { output_tokens: 3 } }
  const frame = { attempt: job.attempt, outcome: { ...outcome, transcript: 'Checking.\ndone' } }
  const maxChars = JSON.stringify(frame).length
  assert.deepEqual(JSON.parse(serializeEngineFrame(frame, maxChars)), frame)
  assert.deepEqual(JSON.parse(serializeEngineFrame(frame, maxChars - 1)), {
    attempt: job.attempt,
    outcome,
  })
})

test('R7b-P1-01: UTF-8 overflow drops the transcript first and preserves billing and identity on failure', () => {
  assert.equal(MAX_ENGINE_FRAME_UTF8_BYTES, 60 * 1024 * 1024)
  assert.ok(MAX_ENGINE_FRAME_UTF8_BYTES < 64 * 1024 * 1024)
  const metadata = {
    measuredMicroUsd: 7000,
    usage: { input_tokens: 5000, output_tokens: 1000 },
    session: 'session1',
    model: 'm-high',
  }
  const outcome = { ...metadata, answer: '答'.repeat(128) }
  const frame = { attempt: job.attempt, outcome: { ...outcome, transcript: '話'.repeat(128) } }
  const maxChars = 1024
  const maxBytes = Buffer.byteLength(JSON.stringify({ attempt: job.attempt, outcome }), 'utf8')
  assert.ok(JSON.stringify(frame).length <= maxChars)
  assert.ok(Buffer.byteLength(JSON.stringify(frame), 'utf8') > maxBytes)
  assert.deepEqual(JSON.parse(serializeEngineFrame(frame, maxChars, maxBytes)), {
    attempt: job.attempt,
    outcome,
  })

  // One byte less rules out the answer even after removing the transcript.
  const line = serializeEngineFrame(frame, maxChars, maxBytes - 1)
  assert.ok(Buffer.byteLength(line, 'utf8') <= maxBytes - 1)
  const { attempt, outcome: failed } = JSON.parse(line)
  const { answer, fault, reason, ...preserved } = failed
  assert.equal(attempt, job.attempt)
  assert.equal(answer, '')
  assert.equal(fault, 'task')
  assert.match(reason, /OUTPUT_TOO_LARGE/)
  assert.deepEqual(preserved, metadata)

  const oversizedMetadata = serializeEngineFrame(
    { attempt: job.attempt, outcome: { ...outcome, webUrl: '界'.repeat(256) } },
    maxChars,
    maxBytes,
  )
  assert.ok(Buffer.byteLength(oversizedMetadata, 'utf8') <= maxBytes)
  assert.deepEqual(JSON.parse(oversizedMetadata).outcome, failed)
})

test('R5-02: an answer too large after JSON escaping retains billing and identity on failure', () => {
  const maxChars = 1024
  const metadata = {
    session: 'session1',
    model: 'm-high',
    usage: { input_tokens: 5000, output_tokens: 1000 },
    usageCumulative: { input_tokens: 6000, output_tokens: 2000 },
    measuredMicroUsd: 7000,
    deniedOps: 0,
    uncertain: false,
    webUrl: 'https://example.org/session1',
    contextEvidence: { files: [], totalBytes: 0, gitDiffBytes: 42, truncated: false },
  }
  const line = serializeEngineFrame(
    { attempt: job.attempt, outcome: { ...metadata, answer: '\n'.repeat(maxChars / 2) } },
    maxChars,
  )
  assert.ok(line.length <= maxChars)
  const { answer, fault, reason, ...preserved } = JSON.parse(line).outcome
  assert.equal(answer, '')
  assert.equal(fault, 'task')
  assert.match(reason, /OUTPUT_TOO_LARGE/)
  assert.deepEqual(preserved, metadata)

  const oversizedMetadata = serializeEngineFrame(
    { attempt: job.attempt, outcome: { ...metadata, answer: 'done', webUrl: 'x'.repeat(maxChars) } },
    maxChars,
  )
  assert.ok(oversizedMetadata.length <= maxChars)
  const fallback = JSON.parse(oversizedMetadata).outcome
  assert.equal(fallback.fault, 'task')
  assert.equal(fallback.webUrl, undefined)
  assert.equal(fallback.session, metadata.session)
  assert.deepEqual(fallback.usage, metadata.usage)
  assert.deepEqual(fallback.contextEvidence, metadata.contextEvidence)
})

test('R4-01: Agy ACP preserves usage on denied-tool, cancelled, and unsupported requests and ignores malformed usage', async (t) => {
  const f = fixture(t)
  const ctrl = new AbortController()
  const deniedJob = f.mux.run({ ...job, attempt: 'denied-usage' }, () => {})
  const cancelledJob = f.mux.run({ ...job, attempt: 'cancel-usage' }, () => {}, undefined, ctrl.signal)
  const unsupportedJob = f.mux.run({ ...job, attempt: 'unsup-usage' }, () => {})
  const malformedJob = f.mux.run({ ...job, attempt: 'malformed-usage' }, () => {})
  await tick()

  const [pDenied, pCancel, pUnsup, pMalformed] = f.frames('session/prompt')
  f.send({ method: 'session/request_permission', id: 201, params: { sessionId: pDenied.params.sessionId } })
  ctrl.abort()
  f.send({ method: 'fs/read_text_file', id: 202, params: { sessionId: pUnsup.params.sessionId } })

  f.reply(pDenied, {
    stopReason: 'end_turn',
    usage: { inputTokens: 1200, outputTokens: 250, cachedReadTokens: 400 },
  })
  f.reply(pCancel, {
    stopReason: 'cancelled',
    usage: { inputTokens: 800, outputTokens: 150 },
  })
  f.reply(pUnsup, {
    stopReason: 'end_turn',
    usage: { inputTokens: 600, outputTokens: 50 },
  })
  f.reply(pMalformed, {
    stopReason: 'max_tokens',
    usage: { inputTokens: -10, outputTokens: 'bad', cachedReadTokens: -1 },
  })

  const [rDenied, rCancel, rUnsup, rMalformed] = await Promise.all([
    deniedJob,
    cancelledJob,
    unsupportedJob,
    malformedJob,
  ])
  assert.equal(rDenied.fault, 'policy')
  assert.equal(rDenied.deniedOps, 1)
  assert.deepEqual(rDenied.usage, { input_tokens: 1200, output_tokens: 250, cache_read_tokens: 400 })

  assert.equal(rCancel.fault, 'task')
  assert.deepEqual(rCancel.usage, { input_tokens: 800, output_tokens: 150 })

  assert.equal(rUnsup.fault, 'unsupported_tool')
  assert.deepEqual(rUnsup.usage, { input_tokens: 600, output_tokens: 50 })

  assert.equal(rMalformed.fault, 'task')
  assert.equal(rMalformed.usage, undefined)
})

test('R4-05: Agy ACP isolates final structured answer after tool calls while preserving narration and fallback', async (t) => {
  const f = fixture(t)
  const events = []
  const finalJson =
    '{"nodes":[{"id":"inspect","role":"scout","goal":"Inspect files","access":"ro","deps":[]}]}'

  const plannerRun = f.mux.run({ ...job, attempt: 'planner-clean' }, (e) => events.push(e))
  await tick()
  f.text('session1', 'Let me inspect the repository structure first.')
  f.update('session1', {
    sessionUpdate: 'tool_call',
    toolCallId: 'read-1',
    kind: 'read',
    title: 'read_file',
    status: 'in_progress',
  })
  f.update('session1', {
    sessionUpdate: 'tool_call_update',
    toolCallId: 'read-1',
    kind: 'read',
    status: 'completed',
  })
  f.update('session1', {
    sessionUpdate: 'agent_thought_chunk',
    content: { type: 'text', text: 'Ready to emit plan JSON' },
  })
  f.text('session1', '\n' + finalJson.slice(0, 20))
  f.text('session1', finalJson.slice(20))
  f.reply(f.frames('session/prompt')[0], {
    stopReason: 'end_turn',
    usage: { inputTokens: 300, outputTokens: 80 },
  })
  const plannerOutcome = await plannerRun

  assert.equal(plannerOutcome.fault, undefined)
  assert.equal(plannerOutcome.answer, finalJson)
  assert.deepEqual(JSON.parse(plannerOutcome.answer), JSON.parse(finalJson))
  const parsedNodes = children(
    plannerOutcome.answer,
    requests.run.parse({ key: 'plan-1', repo: 'demo', goal: 'plan work', workflow: 'plan' }),
  )
  assert.equal(parsedNodes.length, 1)
  assert.equal(parsedNodes[0].id, 'inspect')
  assert.match(plannerOutcome.transcript ?? '', /Let me inspect the repository structure first\./)
  assert.ok(plannerOutcome.transcript?.includes(finalJson))
  assert.deepEqual(
    events.filter((e) => e.type === 'agy.text.delta').map((e) => e.data.delta),
    ['Let me inspect the repository structure first.', '\n' + finalJson.slice(0, 20), finalJson.slice(20)],
  )

  // Fallback when no assistant text arrives after a tool call
  const fallbackRun = f.mux.run({ ...job, attempt: 'fallback-empty' }, () => {})
  await tick()
  const pFallback = f.frames('session/prompt')[1]
  f.text('session2', 'Checked status before running verification read.')
  f.update('session2', {
    sessionUpdate: 'tool_call',
    toolCallId: 'read-2',
    kind: 'read',
    title: 'read_file',
    status: 'in_progress',
  })
  f.update('session2', {
    sessionUpdate: 'tool_call_update',
    toolCallId: 'read-2',
    kind: 'read',
    status: 'completed',
  })
  f.reply(pFallback, { stopReason: 'end_turn', usage: { inputTokens: 100, outputTokens: 20 } })
  const fallbackOutcome = await fallbackRun
  assert.equal(fallbackOutcome.fault, undefined)
  assert.equal(fallbackOutcome.answer, 'Checked status before running verification read.')

  // Fallback when only whitespace arrives after a tool call
  const wsFallbackRun = f.mux.run({ ...job, attempt: 'fallback-whitespace' }, () => {})
  await tick()
  const pWsFallback = f.frames('session/prompt')[2]
  f.text('session3', 'Summary before final tool check.')
  f.update('session3', {
    sessionUpdate: 'tool_call',
    toolCallId: 'read-3',
    kind: 'read',
    title: 'read_file',
    status: 'completed',
  })
  f.text('session3', '   \n  ')
  f.reply(pWsFallback, { stopReason: 'end_turn', usage: { inputTokens: 100, outputTokens: 20 } })
  const wsFallbackOutcome = await wsFallbackRun
  assert.equal(wsFallbackOutcome.fault, undefined)
  assert.equal(wsFallbackOutcome.answer, 'Summary before final tool check.')
})
