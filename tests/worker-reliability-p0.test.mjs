import { after, test } from 'node:test'
import assert from 'node:assert/strict'
import { PassThrough } from 'node:stream'
import { setImmediate as tick } from 'node:timers/promises'
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const root = mkdtempSync(join(tmpdir(), 'omen-p0-'))
process.env.XDG_STATE_HOME = root
after(() => rmSync(root, { recursive: true, force: true }))
const { CodexMux } = await import('../dist/adapters/codex-mux.js')
const { AgyMux } = await import('../dist/adapters/agy-mux.js')
const { GeminiMux } = await import('../dist/adapters/gemini-mux.js')
const { OpenCodeMux } = await import('../dist/adapters/opencode-mux.js')
const { agy, classify, disconnectSignal, openCode } = await import('../dist/adapters/engines.js')
const { verifyResult } = await import('../dist/supervisor.js')
const { Store } = await import('../dist/storage/store.js')
const { initial, Router } = await import('../dist/registry.js')
const { endpoint, requests } = await import('../dist/types.js')
const { dir, privateDir } = await import('../dist/paths.js')
const { SharedBox } = await import('../dist/shared-box.js')
const { applyHostAbort } = await import('../dist/pool.js')
const { queryBatch } = await import('../dist/wait.js')
const { journal } = await import('../dist/sandbox.js')
const { readPartial } = await import('../dist/partial.js')
const { toolEvent } = await import('../dist/tool-events.js')
const { charge } = await import('../dist/accounting.js')

function setup(t) {
  const file = join(root, t.name + '.db')
  const db = new Store(file), cfg = initial()
  t.after(() => { if (db.db.isOpen) db.db.close() })
  cfg.money = { daily: 5000, perRun: 1000, perTask: 1000, maxUpgradeRatio: 2 }
  cfg.repos.r = { path: root, network: true, write: true, sources: ['x'], verify: ['true'] }
  cfg.sources.x = endpoint.parse({
    engine: 'codex', provider: 'p', model: 'm', enabled: true, groups: ['g'],
    tier: 3, caps: ['read', 'code'], pool: 'sol',
    pricing: { reserve: 500, input: 1000000, output: 1000000, version: 'v1' },
  })
  return { db, cfg, file }
}

function fixture(t, writer = false, priced = true) {
  const { db, cfg, file } = setup(t)
  if (!priced) delete cfg.sources.x.pricing
  const router = new Router(cfg)
  const batch = (writer ? ['a'] : ['a', 'b']).map((key) => ({
    task: db.submit(requests.run.parse({
      repo: 'r', key, goal: 'inspect', model: 'x', access: writer ? 'rw' : 'ro',
    }), router).task,
    work: { writer, path: root, identity: 'a', ...(writer ? { branch: 'b', common: 'c' } : { kind: 'reader' }) },
  }))
  const [a, b] = db.admit(batch, router)
  privateDir(dir(a.attempt))
  return { db, cfg, a, b, file }
}

// One real mux and SharedBox, connected in memory instead of launching a provider.
async function lanes(t, jobs, early = {}, priorTurns = {}) {
  const stdin = new PassThrough(), stdout = new PassThrough()
  const mux = new CodexMux({ stdin, stdout }), interrupts = []
  t.after(() => stdout.end())
  const send = (x) => stdout.write(JSON.stringify(x) + '\n')
  let n = 0
  stdin.on('data', (buf) => {
    const { id, method, params } = JSON.parse(buf)
    if (method === 'initialized') return
    if (method === 'turn/interrupt') interrupts.push(params.threadId)
    if (method.startsWith('thread/')) return send({ id, result: {
      thread: { id: params.threadId ?? 's' + n++, turns: priorTurns[params.threadId] },
      cwd: '/work', model: 'm', approvalPolicy: 'never',
      activePermissionProfile: { id: 'omen-reader', extends: ':read-only' },
      sandbox: { type: 'workspaceWrite', networkAccess: false, excludeSlashTmp: true,
        excludeTmpdirEnvVar: true, writableRoots: ['/tmp/target', '/tmp/pip-cache', '/tmp/omen-cache'] },
    } })
    if (method === 'turn/start' && early[params.threadId]) {
      const { method: event = 'thread/tokenUsage/updated', ...data } = early[params.threadId]
      send({ method: event, params: { threadId: params.threadId, ...data } })
    }
    send({ id, result: { turn: { id: 'turn' } } })
  })
  const box = new SharedBox({ process: { stdin: { write(line) {
    const j = JSON.parse(line)
    if (j.cancel) return mux.cancel(j.cancel)
    const sink = box.sinks.get(j.attempt)
    mux.run(j, (event) => sink.receive({ event }), () => sink.receive({ started: true }))
      .then((outcome) => sink.receive({ outcome }))
  } } } }, () => {})
  const all = jobs.map((j, i) => {
    privateDir(dir(j.attempt))
    const ctrl = new AbortController()
    const result = box.run(j, ctrl.signal, () => {}, () => {})
    const emit = (method, params, eventId) => send({
      method, eventId, params: { threadId: j.session ?? 's' + i, turnId: 'turn', ...params },
    })
    const end = (status, error, items) => emit('turn/completed', { turn: { id: 'turn', status, error, items } })
    const usage = (inputTokens, outputTokens, eventId) =>
      emit('thread/tokenUsage/updated', { eventId, tokenUsage: { total: { inputTokens, outputTokens } } })
    return { emit, end, usage, result, ctrl, interrupts, stdout }
  })
  await tick()
  return all
}

test('a streaming deadline interrupts one lane, bills once and wakes both wait forms', async (t) => {
  const { db, cfg, a, b, file } = fixture(t)
  assert.equal(a.hostId, b.hostId)
  const [x, y] = await lanes(t, [a, b])
  for (const method of ['mcpServer/startupStatus/updated', 'mcpServer/listChanged', 'mcp/listTools'])
    x.emit(method, { status: 'ready' })
  x.emit('item/completed', { item: { type: 'commandExecution', command: 'git status' } })
  x.usage(70, 11)
  x.emit('item/started', { item: { type: 'agentMessage', phase: 'final_answer', id: 'f' } })
  for (let i = 0; i < 13349; i++)
    x.emit('item/agentMessage/delta', { itemId: 'f', delta: i < 34 ? 'ab' : 'abc' })
  x.usage(130, 211)
  await tick()
  await new Promise((resolve) => setTimeout(() => {
    x.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
    resolve()
  }, 1))
  x.end('interrupted')
  const out = await x.result
  assert.deepEqual(x.interrupts, ['s0'])
  assert.equal(out.usageReliable, true)
  assert.equal(out.possiblyExternal, false)
  assert.ok(!out.uncertain && !out.answer)
  assert.equal(out.activity.stage, 'drafting_final')
  assert.equal(out.activity.finalAnswerChars, 40013)
  assert.ok(out.activity.lastCommandAt <= out.activity.lastTextDeltaAt)
  assert.ok(out.activity.lastHeartbeatAt >= out.activity.lastTextDeltaAt)
  assert.equal(out.activity.finalMessageCompletedAt, undefined)
  assert.equal(db.finish(a, out, cfg), true)
  assert.equal(db.finish(a, out, cfg), false)
  assert.equal(db.task(a.task).activity.finalAnswerChars, 40013)
  assert.equal(db.row('SELECT count(*) n FROM attempts WHERE task=?', a.task).n, 1)
  assert.equal(db.row('SELECT spent FROM funds WHERE k=?', 'usd:task:' + a.task).spent, 341)
  for (const wait of [db.query({ run: a.run, after: 0 }), queryBatch(db, { runs: [a.run] })]) {
    const [row] = wait.ready
    assert.equal(row.state, 'failed')
    assert.equal(row.stopReason, 'deadline_exceeded')
    assert.equal(row.ref, a.attempt)
    assert.match(row.recoveryHint, /part: "partial"/)
  }
  y.emit('item/completed', { item: { type: 'agentMessage', text: 'ok' } })
  y.end('completed')
  const other = await y.result
  assert.ok(other.activity.finalMessageCompletedAt)
  assert.equal(other.activity.stage, 'completed')
  db.finish(b, { ...other, measuredMicroUsd: 9, verified: true }, cfg)
  assert.equal(db.task(b.task).phase, 'succeeded')
  db.db.close()
  const reopened = new Store(file)
  assert.equal(reopened.finish(a, out, cfg), false)
  assert.equal(reopened.task(a.task).stopReason, 'deadline_exceeded')
  assert.deepEqual(reopened.outstanding(), [])
  reopened.db.close()
})

for (const priced of [true, false]) {
  test((priced ? 'priced' : 'unpriced') + ' stream hits a deadline after the last usage report', async (t) => {
    const { db, cfg, a } = fixture(t, false, priced)
    const [x] = await lanes(t, [a])
    x.usage(70, 11)
    x.emit('item/completed', { item: { type: 'commandExecution', command: 'git status' } })
    x.emit('item/started', { item: { type: 'agentMessage', phase: 'final_answer', id: 'f' } })
    x.emit('item/agentMessage/delta', { itemId: 'f', delta: 'x'.repeat(1100) })
    x.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
    x.end('interrupted')
    const out = await x.result
    assert.equal(out.usageReliable, false)
    assert.deepEqual(out.usage, { inputTokens: 70, outputTokens: 11 })
    assert.deepEqual(out.usageCumulative, out.usage)
    db.finish(a, out, cfg)
    const task = db.task(a.task)
    assert.equal(task.stopReason, 'deadline_exceeded')
    assert.equal(task.phase, priced ? 'reconcile' : 'failed')
    if (priced) assert.match(task.reason, /Unconfirmed billing/)
  })
}

test('replayed totals cannot cover new output on a failed turn', async (t) => {
  const { a } = fixture(t)
  for (const [method, params] of [
    ['item/agentMessage/delta', { itemId: 'f', delta: 'draft' }],
    ['item/reasoning/textDelta', { itemId: 'r', delta: 'thinking' }],
    ['item/reasoning/summaryTextDelta', { itemId: 'r', delta: 'summary' }],
    ['item/plan/delta', { itemId: 'p', delta: 'step' }],
    ['item/started', { item: { type: 'plan', id: 'p' } }],
    ['item/started', { item: { type: 'reasoning', id: 'r' } }],
    ['item/completed', { item: { type: 'agentMessage', id: 'f', text: 'done' } }],
  ]) {
    const [x] = await lanes(t, [a])
    x.usage(70, 11)
    x.emit(method, params)
    x.usage(70, 11)
    x.end('failed', { status: 503 })
    assert.equal((await x.result).usageReliable, false, method)
  }
})

test('Codex metadata changes without output growth cannot cover a new stream', async (t) => {
  const { db, cfg, a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  for (const [lane, job] of [[x, a], [y, b]]) {
    lane.usage(70, 11)
    lane.emit('item/started', { item: { type: 'agentMessage', phase: 'final_answer', id: 'f' } })
    lane.emit('item/agentMessage/delta', { itemId: 'f', delta: 'draft' })
    if (lane === x) {
      lane.emit('thread/tokenUsage/updated', { tokenUsage: {
        total: { inputTokens: 70, outputTokens: 11, totalTokens: 81 },
      } })
      lane.end('failed', { status: 503 })
    } else {
      lane.usage(70, 11, 'new')
      lane.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
      lane.end('interrupted')
    }
    const out = await lane.result
    assert.equal(out.usageReliable, false)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('Codex cache corrections cover earlier output only until the next delta', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  for (const [lane, job] of [[x, a], [y, b]]) {
    const delta = () => lane.emit('item/agentMessage/delta', { itemId: 'f', phase: 'final_answer', delta: 'draft' })
    const report = (total) => lane.emit('thread/tokenUsage/updated', { tokenUsage: { total } })
    report({ inputTokens: 100, outputTokens: 20, cachedInputTokens: 30 })
    delta()
    lane.usage(150, 30)
    if (lane === y) delta()
    report({ inputTokens: 150, outputTokens: 30, cachedInputTokens: 45 })
    lane.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
    lane.end('interrupted')
    const out = await lane.result
    assert.equal(out.usageReliable, lane === x)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).stopReason, 'deadline_exceeded')
    assert.equal(db.task(job.task).phase, lane === x ? 'failed' : 'reconcile')
  }
  assert.equal(db.row('SELECT spent FROM funds WHERE k=?', 'usd:task:' + a.task).spent, 180)
})

test('Codex meters repeated last counters once on a cache correction at the deadline', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const [lane] = await lanes(t, [a])
  const before = { total: { inputTokens: 100, outputTokens: 20, cachedInputTokens: 30 } }
  const total = { inputTokens: 150, outputTokens: 30 }
  const last = { inputTokens: 50, outputTokens: 10, cachedInputTokens: 15 }
  const corrected = { ...total, cachedInputTokens: 45 }
  lane.emit('thread/tokenUsage/updated', { tokenUsage: before })
  lane.emit('item/agentMessage/delta', { itemId: 'f', phase: 'final_answer', delta: 'draft' })
  lane.emit('thread/tokenUsage/updated', { tokenUsage: { total, last } })
  lane.emit('thread/tokenUsage/updated', { tokenUsage: { total: corrected, last } })
  lane.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
  lane.end('interrupted')
  const out = await lane.result
  assert.equal(out.usageReliable, true)
  assert.deepEqual(out.usage, corrected)
  assert.deepEqual(out.usageCumulative, corrected)
  assert.deepEqual(charge(a.endpoint, out), { amount: 180, method: 'metered' })
  db.finish(a, out, cfg)
  assert.equal(db.task(a.task).phase, 'failed')
  assert.equal(db.task(a.task).stopReason, 'deadline_exceeded')
  for (const invalid of [
    { total: { ...total, cachedInputTokens: 44 }, last },
    { total: corrected, last: { ...last, outputTokens: 1 } },
  ]) assert.equal(await reliable(t, b, before, { total, last }, invalid), false)
})

test('Codex meters newly supplied last cache counts once on fresh and resumed turns', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const previousUsage = { inputTokens: 0, outputTokens: 0, cachedInputTokens: 0 }
  const [fresh, resumed] = await lanes(t, [a, { ...b, session: 'resume', previousUsage }])
  const before = { total: { inputTokens: 100, outputTokens: 20, cachedInputTokens: 30 } }
  const total = { inputTokens: 150, outputTokens: 30 }, last = { inputTokens: 50, outputTokens: 10 }
  const corrected = { total: { ...total, cachedInputTokens: 45 }, last: { ...last, cachedInputTokens: 15 } }
  for (const [lane, job] of [[fresh, a], [resumed, b]]) {
    lane.emit('thread/tokenUsage/updated', { tokenUsage: before })
    lane.emit('item/agentMessage/delta', { itemId: 'f', phase: 'final_answer', delta: 'draft' })
    for (const tokenUsage of [{ total, last }, corrected])
      lane.emit('thread/tokenUsage/updated', { tokenUsage })
    lane.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
    lane.end('interrupted')
    const out = await lane.result
    assert.equal(out.usageReliable, true)
    assert.deepEqual(out.usage, corrected.total)
    assert.deepEqual(charge(job.endpoint, out), { amount: 180, method: 'metered' })
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'failed')
    assert.equal(db.task(job.task).stopReason, 'deadline_exceeded')
  }
  assert.equal(await reliable(t, a, before, { total, last },
    { ...corrected, last: { ...last, cachedInputTokens: 16 } }), false)
  assert.equal(await reliable(t, { ...b, session: 'resume' }, { total, last }, corrected), true)
})

test('Codex meters explicit totals and late resume cache counts once at the deadline', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const previousUsage = { inputTokens: 100, outputTokens: 20 }
  const [fresh, resumed] = await lanes(t, [a, { ...b, session: 'resume', previousUsage }])
  fresh.usage(100, 20)
  const total = { inputTokens: 150, outputTokens: 30 }
  const delta = { inputTokens: 50, outputTokens: 10 }
  for (const [lane, job, last, corrected, amount] of [
    [fresh, a, delta, { ...total, totalTokens: 180 }, 180],
    [resumed, b, { ...delta, cachedInputTokens: 15 }, { ...total, cachedInputTokens: 45 }, 60],
  ]) {
    lane.emit('thread/tokenUsage/updated', { tokenUsage: { total, last } }, 'u1')
    lane.emit('thread/tokenUsage/updated', { tokenUsage: { total: corrected, last } }, 'u2')
    lane.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
    lane.end('interrupted')
    const out = await lane.result
    assert.equal(out.usageReliable, true)
    assert.deepEqual(out.usage, lane === fresh ? corrected : last)
    assert.deepEqual(out.usageCumulative, corrected)
    assert.deepEqual(charge(job.endpoint, out), { amount, method: 'metered' })
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'failed')
    assert.equal(db.task(job.task).stopReason, 'deadline_exceeded')
  }
})

test('Codex checks late last cache counts against the pre-generation resume total', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const previousUsage = { inputTokens: 100, outputTokens: 20, cachedInputTokens: 30 }
  const [lane] = await lanes(t, [{ ...a, session: 'resume', previousUsage }])
  const total = { inputTokens: 150, outputTokens: 30, cachedInputTokens: 45 }
  const last = { inputTokens: 50, outputTokens: 10 }
  const correction = (cachedInputTokens) => ({
    total: { ...total, totalTokens: 180 }, last: { ...last, cachedInputTokens },
  })
  for (const tokenUsage of [{ total, last }, correction(15)])
    lane.emit('thread/tokenUsage/updated', { tokenUsage })
  lane.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
  lane.end('interrupted')
  const out = await lane.result
  assert.equal(out.usageReliable, true)
  assert.deepEqual(out.usage, { ...last, cachedInputTokens: 15, totalTokens: 60 })
  assert.deepEqual(charge(a.endpoint, out), { amount: 60, method: 'metered' })
  db.finish(a, out, cfg)
  assert.equal(db.task(a.task).phase, 'failed')
  assert.equal(db.task(a.task).stopReason, 'deadline_exceeded')
  assert.equal(await reliable(t, { ...b, session: 'resume', previousUsage }, { total, last }, correction(16)), false)
})

test('unseen generation in failed or interrupted Codex turns requires reconciliation', async (t) => {
  const { db, cfg, a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  x.usage(70, 11)
  x.end('failed', { codexErrorInfo: 'serverOverloaded' }, [{ type: 'agentMessage', id: 'f', text: 'draft' }])
  y.usage(70, 11)
  y.end('interrupted', undefined, [{ type: 'plan', id: 'p' }])
  for (const [lane, job] of [[x, a], [y, b]]) {
    const out = await lane.result
    assert.equal(out.usageReliable, false)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('Codex lifecycle replays and covered completions settle once at the deadline', async (t) => {
  const { db, cfg, a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const item = { type: 'agentMessage', id: 'A', text: 'done' }
  const replay = () => {
    x.emit('item/completed', { item }, 'done')
    y.emit('item/started', { item })
    y.emit('item/completed', { item: { type: 'reasoning' } }, 'reasoning')
    y.emit('item/plan/delta', { itemId: 'p', delta: 'step' }, 0)
  }
  replay()
  x.usage(70, 11)
  y.usage(70, 11)
  replay()
  y.emit('item/completed', { item })
  for (const [lane, job] of [[x, a], [y, b]]) {
    lane.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
    lane.end('interrupted', undefined, [item])
    const out = await lane.result
    assert.equal(out.usageReliable, true)
    assert.equal(out.stopReason, 'deadline_exceeded')
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'failed')
    assert.equal(db.row('SELECT spent FROM funds WHERE k=?', 'usd:task:' + job.task).spent, 81)
  }
})

test('completed Codex streams retain the answer and need covering usage to succeed', async (t) => {
  const { db, cfg, a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const item = { type: 'agentMessage', phase: 'final_answer', id: 'f' }, text = 'x'.repeat(1100)
  for (const [lane, job, covered] of [[x, a, true], [y, b, false]]) {
    lane.usage(70, 11)
    lane.emit('item/started', { item })
    lane.emit('item/agentMessage/delta', { itemId: item.id, delta: text })
    if (covered) lane.usage(130, 211)
    lane.emit('item/completed', { item: { ...item, text } })
    lane.end('completed')
    const out = await lane.result
    assert.equal(out.answer, text)
    assert.equal(out.usageReliable, covered)
    db.finish(job, { ...out, verified: true }, cfg)
    assert.equal(db.task(job.task).phase, covered ? 'succeeded' : 'blocked')
  }
  assert.equal(db.row('SELECT spent FROM funds WHERE k=?', 'usd:task:' + a.task).spent, 341)
  assert.equal(db.health()[0].fault, 'cost_review')
})

for (const risk of ['mcpToolCall', 'log', 'host_lost', 'snapshot', 'billing', 'missing turn']) {
  test('reconcile preserves evidence for ' + risk, async (t) => {
    const { db, cfg, a } = fixture(t, risk === 'snapshot')
    if (risk === 'log') mkdirSync(join(dir(a.attempt), 'events'))
    const [x] = await lanes(t, [a])
    if (risk === 'mcpToolCall') {
      for (const id of ['first', 'second'])
        x.emit('item/started', { item: { type: risk, id, tool: 'send' } })
    }
    if (risk === 'host_lost') x.stdout.end()
    else x.end('interrupted')
    const out = await x.result
    if (risk !== 'billing') out.measuredMicroUsd = 12
    if (risk === 'missing turn') delete out.turnCompleted
    if (risk === 'log') {
      db.persist(db.task(a.task), 'cancelled')
      assert.ok(db.settleInactiveAttempt(a, out, cfg))
    } else db.finish(a, out, cfg)
    const task = db.task(a.task)
    assert.equal(task.phase, 'reconcile')
    assert.match(task.reason, new RegExp(risk, 'i'))
    if (risk === 'billing' || risk === 'snapshot') {
      const cause = risk === 'billing' ? 'Unconfirmed billing' : 'Missing writer snapshot'
      assert.equal(task.externalEvidence, undefined)
      // Wait clients can also read tasks persisted before the evidence fix.
      db.exec("UPDATE tasks SET data=json_set(data,'$.externalEvidence',?) WHERE id=?", cause, a.task)
      for (const row of [db.query({ run: a.run, after: 0 }).ready[0],
        queryBatch(db, { runs: [a.run] }).ready[0]]) {
        assert.ok(row.reason.includes(cause))
        assert.equal(row.externalEvidence, undefined)
      }
    } else assert.match(task.externalEvidence, new RegExp(risk === 'mcpToolCall' ? 'first' : risk, 'i'))
    assert.equal(db.row('SELECT amount FROM charges').amount, risk === 'billing' ? 500 : 12)
  })
}

test('unknown remote tools and corrupt events are conservative, status alone is safe', (t) => {
  const { a } = fixture(t)
  for (const event of [null, {}, { method: 'item/started', params: {} },
    { type: 'session.tool.called', data: { tool: 'send_email' } },
    { method: 'plugin/status/updated', params: { item: { type: 'toolCall', name: 'send_email' } } },
    { method: 'item/started', params: { item: { type: 'customCall', name: 'shell' } } },
    { method: 'item/started', params: { item: { type: 'shell', tool: 'remote' } } },
    { type: 'session.tool.called', data: { tool: 'plugin_custom' } },
    { method: 'item/started', params: { item: { type: 'toolCall', name: 'web_fetch' } } }]) {
    const record = journal(a)
    record({ method: 'mcpServer/startupStatus/updated' })
    assert.equal(record.possiblyExternal, false)
    record(event)
    assert.ok(record.possiblyExternal && record.firstExternalEvidence)
  }
})

test('a local name cannot override remote metadata or unknown invocation types', () => {
  const shell = { type: 'tool', name: 'shell' }
  const external = (item, extra, method = 'item/started') => toolEvent(method, { item, ...extra }).external
  assert.equal(external(shell), false)
  assert.equal(external({ tool: 'shell' }, {}, 'session.tool.called'), false)
  for (const field of ['tool', 'toolCall', 'action', 'function']) {
    for (const meta of [{ remote: true }, { plugin: 'p' }, { type: 'dynamicToolCall' }, { type: 'tool_call' }])
      assert.equal(external({ ...shell, [field]: { name: 'shell', ...meta } }), true)
  }
  for (const meta of [{ remote: true }, { plugin: 'p' }]) assert.equal(external(shell, meta), true)
  for (const method of ['dynamicToolCall', 'item/tool_call/started', 'custom/shell'])
    assert.equal(external({ tool: 'shell' }, {}, method), true)
})

test('Codex terminal polling stays local unless tool metadata says otherwise', () => {
  const poll = (extra) => toolEvent('item/commandExecution/terminalInteraction',
    { itemId: 'cmd', processId: '1', stdin: '', ...extra })
  assert.equal(poll().external, false)
  for (const extra of [{ remote: true }, { plugin: 'p' }, { tool: 'send_email' }])
    assert.equal(poll(extra).external, true)
})

test('tool lifecycle states preserve local identities and remote evidence', (t) => {
  const { a } = fixture(t)
  const record = journal(a)
  for (const type of ['session.tool.called', 'session.tool.failed'])
    record({ type, data: { tool: 'shell' } })
  for (const state of ['ACTIVE', 'ERROR', 'DONE'])
    record({ event: 'step_update', step_update: { state, tool_info: { name: 'run_command' } } })
  assert.equal(record.possiblyExternal, false)
  assert.equal(toolEvent('item/commandExecution/failed', {}).external, false)
  for (const meta of [{ remote: true }, { plugin: 'p' }, { name: 'read_url_content' }, { name: 'mcp_send' }]) {
    const tool = { name: 'shell', ...meta }
    assert.equal(toolEvent('session.tool.failed', { tool }).external, true)
    assert.equal(toolEvent('step_update', { tool_info: tool }).external, true)
  }
})

test('sparse Agy writer steps distinguish local commands from web searches', (t) => {
  const { a, db, cfg } = fixture(t, true)
  const job = { ...a, endpoint: { ...a.endpoint, engine: 'agy' } }
  const record = journal(job)
  assert.equal(toolEvent('DONE', { tool_info: { name: 'run_command' }, tool_name: 'search_web' }).external, true)
  for (const [step_index, tool_name, external] of [[1, 'run_command', false], [2, 'search_web', true]]) {
    const event = { event: 'step_update', step_update: { state: 'DONE', step_index, tool_name } }
    assert.equal(toolEvent(event.event, event).external, external)
    record(event)
    assert.equal(record.possiblyExternal, external)
  }
  const out = record.outcome({ answer: '', fault: 'overload', measuredMicroUsd: 12 })
  assert.match(out.externalEvidence, /search_web/)
  db.finish(job, out, cfg)
  assert.equal(db.task(job.task).phase, 'reconcile')
})

test('Agy ACP lifecycle envelopes preserve local tools and explicit external identities', () => {
  const data = { tool: 'read_file', toolCallID: 'read-1', kind: 'read', status: 'completed' }
  assert.equal(toolEvent('agy.tool.completed', data).external, false)
  for (const status of ['pending', 'in_progress', 'failed', 'denied', 'cancelled', 'update', 'started', 'updated'])
    assert.equal(toolEvent('agy.tool.' + status, { ...data, status }).external, false)
  for (const meta of [{ tool: 'read_url_content' }, { tool: 'mcp_foo' }, { tool: 'unknown' },
    { remote: true }, { plugin: 'p' }, { kind: 'remote' }, { kind: 'unknown' }])
    assert.equal(toolEvent('agy.tool.completed', { ...data, ...meta }).external, true)
  assert.equal(toolEvent('agy.tool.unknown', data).external, true)
  const external = (kind, tool) => toolEvent('agy.tool.update', { kind, tool }).external
  for (const kind of ['read', 'edit', 'delete', 'move', 'search', 'execute', 'think']) {
    assert.equal(external(kind, 'run_command'), false)
    assert.equal(external(kind), true)
  }
  for (const kind of ['fetch', 'other', 'shell']) assert.equal(external(kind, 'run_command'), true)
  assert.equal(external('search', 'search_web'), true)
})

const resetError = { message: 'connection reset by peer' }
const unavailable = { status: 'UNAVAILABLE', message: 'read ECONNRESET' }
const socketFailure = { error: 'fetch failed', cause: { code: 'UND_ERR_SOCKET', message: 'other side closed' } }
const marker = { type: 'omen/unattributedEvent' }

test('Agy writer transport failures preserve usage and survive a policy denial', async () => {
  for (const diagnostic of ['reset by peer', 'closed', 'aborted', 'terminated', 'refused'])
    assert.equal(classify({ message: 'Connection ' + diagnostic }).fault, 'transport')
  for (const [error, denied, fault, uncertain] of [
    [resetError, false, 'transport', true], [resetError, true, 'policy', true],
    [unavailable, false, 'overload', true], [unavailable, true, 'policy', true],
    [{ status: 429 }, false, 'limit', false], [{ status: 503, message: 'busy' }, false, 'overload', false],
  ]) {
    const stdout = new PassThrough(), stdin = new PassThrough()
    const result = { status: 'ERROR', error, conversation_id: 's', response: 'draft',
      usage: { input: 7 }, denied_actions: denied ? ['write'] : [] }
    stdout.end(JSON.stringify({ event: 'result', result }) + '\n')
    const out = await agy({ stdin, stdout }, { goal: 'write', previousUsage: { input: 3 } }, () => {})
    assert.equal(out.fault, fault)
    assert.equal(!!out.uncertain, uncertain)
    if (uncertain) assert.ok(out.reason.includes(error.message))
    assert.deepEqual([out.session, out.answer, out.usage, out.usageCumulative], ['s', 'draft', { input: 4 }, result.usage])
  }
})

function rpcChild(t, respond) {
  const stdin = new PassThrough(), stdout = new PassThrough()
  t.after(() => stdout.end())
  const send = (...frames) => stdout.write(frames.map((frame) =>
    JSON.stringify({ jsonrpc: '2.0', ...frame }) + '\n').join(''))
  stdin.on('data', (line) => {
    const req = JSON.parse(line)
    if (req.id !== undefined) respond(req, send)
  })
  return { stdin, stdout }
}

function agyReader(t, prompt) {
  const child = rpcChild(t, ({ id, method, params }, send) => {
    if (method === 'initialize') return send({ id, result: { protocolVersion: 1,
      agentCapabilities: { sessionCapabilities: { close: {}, resume: {} } } } })
    if (method === 'session/resume') return send({ id, result: {
      sessionId: params.sessionId, models: { availableModels: [{ modelId: 'm' }] },
    } })
    if (method !== 'session/prompt') return send({ id, result: {} })
    prompt(id, send, child.stdout)
  })
  return new AgyMux(child)
}

test('Agy keeps scoped disconnects through unsuccessful prompt replies only', async (t) => {
  const params = { sessionId: 's' }
  const error = { method: 'session/update', params: { ...params,
    update: { sessionUpdate: 'error', error: { message: 'premature close' } } } }
  for (const [end, fault] of [
    ['cancelled', 'task'], ['denied', 'policy'], ['oversized', 'task'], ['unsupported', 'unsupported_tool'],
    ['rpc', 'overload'], ['missing method', 'unknown'], ['channel', 'host_lost'], ['end_turn', undefined],
  ]) {
    const mux = agyReader(t, (id, send, stdout) => {
      if (end === 'oversized') mux.sessions.get('s').oversized = true
      send(error)
      if (end === 'denied') send({ id: 99, method: 'session/request_permission', params })
      if (end === 'unsupported') send({ id: 99, method: 'unknown', params })
      if (end === 'rpc') return send({ id, error: { status: 503 } })
      if (end === 'missing method') return send({ id, error: { code: -32601 } })
      if (end === 'channel') return stdout.end()
      send({ id, result: { stopReason: end === 'cancelled' ? end : 'end_turn' } })
    })
    const out = await mux.run({ session: 's', attempt: 'a', workspace: {}, endpoint: { model: 'm' } }, () => {})
    assert.equal(out.fault, fault)
    assert.equal(!!out.uncertain, !!fault)
    if (fault) assert.match(out.reason, /premature close/)
  }
})

test('Agy keeps a socket cause beside a scoped string error', async (t) => {
  const mux = agyReader(t, (id, send) => send(
    { method: 'session/update', params: { sessionId: 's', update: { sessionUpdate: 'error', ...socketFailure } } },
    { id, error: { status: 503 } },
  ))
  const out = await mux.run({ session: 's', attempt: 'a', workspace: {}, endpoint: { model: 'm' } }, () => {})
  assert.ok(out.uncertain && out.fault === 'overload')
  assert.match(out.reason, /UND_ERR_SOCKET/)
})

test('Agy preserves ACP channel loss after a permission denial', async (t) => {
  const mux = agyReader(t, (_id, send, stdout) => {
    send({ method: 'session/update', params: { sessionId: 's',
      update: { sessionUpdate: 'tool_call', status: 'denied' } } })
    stdout.end()
  })
  const out = await mux.run({ session: 's', attempt: 'a', workspace: {}, repo: { network: true },
    endpoint: { model: 'm' } }, () => {})
  assert.equal(out.fault, 'policy')
  assert.ok(out.uncertain)
  assert.match(out.reason, /Agy ACP stream closed/)
})

test('Agy routes explicit tool identities and preserves transport loss across denial and overflow', async (t) => {
  const prompts = [], events = { a: [], b: [] }
  const mux = agyReader(t, (id, send) => {
    prompts.push(id)
    if (prompts.length < 2) return
    const update = (sessionId, sessionUpdate, fields) =>
      send({ method: 'session/update', params: { sessionId, update: { sessionUpdate, ...fields } } })
    update('a', 'tool_call', { toolCallId: '1', name: 'search_web', title: 'Search', kind: 'search' })
    update('a', 'tool_call', { toolCallId: '2', name: 'read_file', kind: 'read' })
    update('a', 'tool_call_update', { toolCallId: '2', name: 'read_url_content', title: 'Read' })
    update('a', 'tool_call_update', { toolCallId: '2', name: 'read_file', status: 'denied' })
    update('foreign', 'tool_call', { name: 'private' })
    update(undefined, 'tool_call', { name: 'private' })
    update(42, 'tool_call_update', { name: 'private' })
    update('', 'error', { message: 'private' })
    mux.sessions.get('b').oversized = true // Exercise the failure path without a large frame.
    // A marker in the same chunk as the replies belongs to neither completed lane.
    send(...prompts.map((id) => ({ id, error: { status: 503, code: 'EPIPE', message: 'busy' } })),
      { method: 'session/update', params: { update: { sessionUpdate: 'tool_call' } } })
  })
  const run = (session) => mux.run({ session, attempt: session, workspace: {}, endpoint: { model: 'm' } },
    (event) => events[session].push(event))
  const [a, b] = await Promise.all([run('a'), run('b')])
  assert.deepEqual(events.a.slice(1, 5).map((x) => x.data.tool),
    ['search_web', 'read_file', 'read_url_content', 'read_url_content'])
  assert.deepEqual(events.a.slice(5), [marker, marker, marker])
  assert.deepEqual(events.b.slice(1), [marker, marker, marker])
  assert.deepEqual([a.fault, a.uncertain, b.fault, b.uncertain], ['policy', true, 'task', true])
  for (const out of [a, b]) assert.match(out.reason, /EPIPE/)
})

test('Agy keeps remote and plugin evidence on later local tool updates', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  for (const [j, meta] of [[a, { remote: true }], [b, { plugin: 'remote-reader' }]]) {
    const job = { ...j, session: 's', endpoint: { ...j.endpoint, engine: 'agy' } }
    privateDir(dir(job.attempt))
    const record = journal(job), tools = []
    const mux = agyReader(t, (id, send) => {
      const notify = (update) => send({ method: 'session/update', params: { sessionId: 's', update } })
      const call = { sessionUpdate: 'tool_call', toolCallId: '1', name: 'read_file', kind: 'read', status: 'completed' }
      notify({ ...call, ...meta })
      notify({ ...call, sessionUpdate: 'tool_call_update', remote: false, rawOutput: 'private' })
      notify({ ...call, toolCallId: '2', _meta: meta, rawInput: 'private' })
      send({ id, error: { status: 503, message: 'busy' } })
    })
    const out = record.outcome(await mux.run(job, (event) => {
      if (event.type === 'agy.tool.completed') tools.push(event.data)
      record(event)
    }))
    assert.deepEqual(tools, ['1', '1', '2'].map(toolCallID =>
      ({ tool: 'read_file', toolCallID, kind: 'read', status: 'completed', remote: true })))
    assert.ok(out.possiblyExternal && out.uncertain && !out.logFailed)
    db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('OpenCode routes nested parts and flags conflicting or missing sessions without leaking content', async () => {
  const mux = new OpenCodeMux('', {}), a = [], b = []
  mux.sessions.set('a', (x) => a.push(x))
  mux.sessions.set('b', (x) => b.push(x))
  const part = { type: 'tool', tool: 'private', sessionID: 'a' }
  const routed = { type: 'message.part.updated', properties: { part } }
  const frames = [routed, { type: 'session.tool.called', sessionID: 'foreign' },
    { type: 'session.tool.called', data: { tool: 'private' } },
    { ...routed, sessionID: 'b' }, { ...routed, durable: { aggregateID: null } },
    { type: 'session.execution.failed', data: { sessionID: '' } }, { type: 'error' }]
  const body = new Response(frames.map((x) => 'data: ' + JSON.stringify(x) + '\n').join('')).body
  await assert.rejects(mux.read(body), /SSE closed/)
  assert.deepEqual(a, [routed, ...Array(5).fill(marker)])
  assert.deepEqual(b, Array(5).fill(marker))
  for (const event of [marker, { method: marker.type }]) {
    const record = journal({ endpoint: { engine: 'opencode' }, repo: { network: true } })
    record(event)
    const out = record.outcome({ answer: '', fault: 'task' })
    assert.ok(out.possiblyExternal && out.uncertain)
    assert.equal(out.externalEvidence, 'Unattributed event')
  }
})

const permission = { type: 'permission.rejected' }
const interrupted = { type: 'session.execution.interrupted' }
const closed = { type: 'omen.stream.closed' }
const executionFailed = (error) => ({ type: 'session.execution.failed', data: { error } })

function openCodeFixture(t, job = { endpoint: { model: 'm', provider: 'p' }, workspace: {}, repo: { network: true } }) {
  let session, notify, scenario, submitted
  const mux = {
    subscribe(_attempt, _sid, handler) {
      notify = handler
      scenario.before?.(notify)
    },
    release() {}, cancel() {},
  }
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    if (url.endsWith('/session')) session = { id: 's', ...JSON.parse(options.body) }
    if (url.endsWith('/message')) {
      if (!submitted) return Response.json(scenario.prior ?? [])
      scenario.after?.(notify)
      return Response.json(scenario.messages ?? [])
    }
    if (url.endsWith('/prompt')) {
      submitted = true
      for (const event of scenario.events ?? []) notify(event)
      if (scenario.status) return new Response(scenario.body, { status: scenario.status, headers: scenario.headers })
    }
    return Response.json(session)
  })
  return (input, emit = () => {}) => {
    submitted = false
    scenario = input
    return openCode(job, emit, '', '', '/work', mux)
  }
}

test('OpenCode keeps stream and idle transport failures through policy and interruption', async (t) => {
  const run = openCodeFixture(t)
  const failed = executionFailed(unavailable)
  const idle = { id: 'i', type: 'idle', error: { status: 503, message: 'read ECONNRESET' } }
  const tool = { id: 't', type: 'assistant', content: [{ type: 'tool', error: { type: 'permission_denied' } }] }
  const succeeded = { type: 'session.execution.succeeded' }
  for (const source of ['stream', 'idle']) {
    for (const terminal of [permission, interrupted, succeeded]) {
      const events = source === 'stream' ? [failed, terminal] : [terminal]
      const messages = source === 'stream' ? [] : [idle]
      if (terminal === succeeded) messages.push(tool)
      const out = await run({ events, messages })
      assert.ok(out.uncertain)
      assert.match(out.reason, /read ECONNRESET/)
      assert.equal(out.fault, terminal === interrupted ? 'task' : 'policy')
      if (terminal === interrupted) assert.equal(out.stopReason, 'engine_interrupted')
    }
  }
})

test('OpenCode journals only new durable tool identities before failed, denied and interrupted returns', async (t) => {
  const { a } = fixture(t)
  const job = { ...a, endpoint: { ...a.endpoint, engine: 'opencode' } }
  const run = openCodeFixture(t, job)
  const old = { id: 'old', type: 'assistant', content: [{ type: 'tool', tool: 'send_email' }] }
  const messages = [old, { id: 'm', type: 'assistant', content: [
    { type: 'tool', tool: 'read', callID: '1', input: 'private' },
    { type: 'tool', name: 'browser_open', id: '2', state: { status: 'completed', output: 'private' } },
    { type: 'tool', tool: { name: 'read', plugin: 'p', input: 'private', output: 'private' },
      callID: { input: 'private' }, id: '3', state: { status: { output: 'private' } }, status: 'failed' },
  ] }]
  for (const [event, fault] of [
    [executionFailed({ status: 503 }), 'overload'], [permission, 'policy'], [interrupted, 'task'],
  ]) {
    const record = journal(job), tools = []
    const out = await run({ events: [event], prior: [old], messages }, (x) => {
      record(x)
      if (x.type === 'session.tool.called') tools.push(x)
    })
    assert.equal(out.fault, fault)
    assert.deepEqual(tools, [
      { type: 'session.tool.called', sessionID: 's', data: { tool: 'read', callID: '1' } },
      { type: 'session.tool.called', sessionID: 's', data: { tool: 'browser_open', callID: '2', status: 'completed', remote: true } },
      { type: 'session.tool.called', sessionID: 's', data: { tool: 'read', callID: '3', status: 'failed', remote: true } },
    ])
    const result = record.outcome(out)
    assert.ok(result.possiblyExternal && result.uncertain)
    assert.match(result.externalEvidence, /browser_open/)
  }
})

test('OpenCode preserves remote risk on a durable shell without exposing its arguments', async (t) => {
  const { a, db, cfg } = fixture(t)
  const job = { ...a, endpoint: { ...a.endpoint, engine: 'opencode' } }
  const run = openCodeFixture(t, job), record = journal(job)
  const part = { type: 'tool', name: 'shell', remote: true, id: 'c', input: 'private' }
  const out = record.outcome(await run({
    events: [executionFailed({ status: 503 })],
    messages: [{ id: 'm', type: 'assistant', content: [part] }],
  }, (event) => {
    if (event.type === 'session.tool.called')
      assert.deepEqual(event.data, { tool: 'shell', callID: 'c', remote: true })
    record(event)
  }))
  assert.ok(out.possiblyExternal && out.uncertain)
  db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
  assert.equal(db.task(job.task).phase, 'reconcile')
})

test('OpenCode prompt rejections preserve prior stream loss and stay retryable without it', async (t) => {
  const run = openCodeFixture(t)
  for (const [status, fault] of [[429, 'limit'], [503, 'overload']]) {
    const out = await run({ status })
    assert.equal(out.fault, fault)
    assert.ok(!out.uncertain)
  }
  const { a, b, db, cfg } = fixture(t)
  for (const [job, event, reason] of [
    [a, executionFailed(unavailable), /read ECONNRESET/], [b, closed, /Lost OpenCode stream/],
  ]) {
    const out = await run({ events: [event], status: 503 })
    assert.ok(out.uncertain)
    db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
    assert.match(db.task(job.task).reason, reason)
  }
})

test('OpenCode and Agy reconcile a scoped fetch failure followed by a 503', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const error = { message: 'fetch failed' }
  const run = openCodeFixture(t)
  const mux = agyReader(t, (id, send) => send(
    { method: 'session/update', params: { sessionId: 's', update: { sessionUpdate: 'error', error } } },
    { id, error: { status: 503 } },
  ))
  for (const [job, out] of [
    [a, await run({ events: [{ type: 'error', data: { sessionID: 's', error } }], status: 503 })],
    [b, await mux.run({ ...b, session: 's' }, () => {})],
  ]) {
    assert.ok(out.uncertain && out.fault === 'overload')
    assert.match(out.reason, /fetch failed/)
    db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('OpenCode inspects bounded rejection bodies and preserves Retry-After', async (t) => {
  const run = openCodeFixture(t)
  const { a, b, db, cfg } = fixture(t)
  const headers = { 'Retry-After': '7' }
  const body = JSON.stringify({ error: { message: 'read ECONNRESET' } })
  const lost = await run({ status: 503, body, headers })
  assert.equal(lost.fault, 'overload')
  assert.equal(lost.delay, 7000)
  assert.ok(lost.uncertain)
  assert.match(lost.reason, /read ECONNRESET/)
  let cancelled = false
  const oversized = new ReadableStream({
    start(c) { c.enqueue(Buffer.from('busy'.padEnd(4096) + ' ECONNRESET')) },
    cancel() { cancelled = true },
  })
  const busy = await run({ status: 503, body: oversized })
  assert.ok(cancelled && !busy.uncertain)
  assert.equal(busy.reason, 'busy')
  for (const [job, out, phase] of [[a, lost, 'reconcile'], [b, busy, 'queued']]) {
    db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
    assert.equal(db.task(job.task).phase, phase)
  }
})

function assertNoRetry(db, cfg, job, out) {
  assert.equal(out.uncertain, true)
  assert.equal(db.finish(job, out, cfg), true)
  assert.equal(db.task(job.task).phase, 'reconcile')
  assert.deepEqual(db.admit([{ task: job.task, work: job.workspace }], new Router(cfg)), [])
}

test('Codex and OpenCode refuse readmission after an Envoy disconnect behind a 503', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const message = 'upstream connect error or disconnect/reset before headers. reset reason: connection termination'
  const [lane] = await lanes(t, [a])
  lane.usage(10, 2)
  lane.end('failed', { status: 503, message })
  const run = openCodeFixture(t)
  assertNoRetry(db, cfg, a, await lane.result)
  assertNoRetry(db, cfg, b, { ...(await run({ status: 503, body: message })), measuredMicroUsd: 12 })
  for (const body of ['upstream connect error', 'disconnect/reset', 'connection termination'])
    assert.equal((await run({ status: 503, body })).uncertain, true, body)
})

test('OpenCode detects an Envoy reset in both execution and durable idle API errors', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const run = openCodeFixture(t)
  const error = { name: 'APIError', data: {
    statusCode: 503, message: 'Service unavailable',
    responseBody: 'upstream connect error or disconnect/reset before headers. reset reason: connection termination',
  } }
  for (const [job, scenario] of [
    [a, { events: [executionFailed(error)] }],
    [b, { events: [{ type: 'session.execution.succeeded' }], messages: [{ id: 'i', type: 'idle', error }] }],
  ]) {
    const out = await run(scenario)
    assert.equal(out.fault, 'overload')
    assert.match(out.reason, /upstream connect error/)
    assertNoRetry(db, cfg, job, { ...out, measuredMicroUsd: 12 })
  }
})

test('OpenCode reconciles nested disconnects hidden behind a 503 message', async (t) => {
  const run = openCodeFixture(t)
  const { a, b, db, cfg } = fixture(t)
  for (const [job, body, signal] of [
    [a, '{"message":"Service unavailable","cause":{"code":"ECONNRESET"}}', 'ECONNRESET'],
    [b, '{"error":{"code":503,"message":"Service unavailable","data":{"message":"connection terminated"}}}', 'connection terminated'],
  ]) {
    const out = await run({ status: 503, body, headers: { 'Retry-After': '7' } })
    assert.deepEqual([out.fault, out.delay, out.uncertain], ['overload', 7000, true])
    assert.ok(out.reason.includes(signal))
    db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('OpenCode reconciles code-only premature close and sibling socket causes behind 503', async (t) => {
  const run = openCodeFixture(t)
  const { a, b, db, cfg } = fixture(t)
  const body = JSON.stringify({ message: 'Service unavailable', cause: { code: 'ERR_STREAM_PREMATURE_CLOSE' } })
  const events = [{ type: 'error', data: { sessionID: 's', ...socketFailure } }]
  for (const [job, scenario, signal] of [
    [a, { body }, /ERR_STREAM_PREMATURE_CLOSE/], [b, { events }, /UND_ERR_SOCKET/],
  ]) {
    const out = await run({ status: 503, ...scenario })
    assert.ok(out.uncertain && out.fault === 'overload')
    assert.match(out.reason, signal)
    db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('OpenCode reconciles socket loss from an HTTP body or an active session error', async (t) => {
  const run = openCodeFixture(t)
  const { a, b, db, cfg } = fixture(t)
  const body = '{"message":"fetch failed","cause":{"code":"UND_ERR_SOCKET","message":"other side closed"}}'
  const error = { type: 'error', data: { sessionID: 's', error: { message: 'other side closed' } } }
  for (const [job, scenario, reason] of [
    [a, { body }, /UND_ERR_SOCKET/], [b, { events: [error] }, /other side closed/],
  ]) {
    const out = await run({ status: 503, ...scenario })
    assert.ok(out.uncertain && out.fault === 'overload')
    assert.match(out.reason, reason)
    db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
  const failed = executionFailed({ status: 429 })
  for (const terminal of [failed, permission, interrupted]) {
    const out = await run({ events: [error, terminal] })
    assert.ok(out.uncertain)
    assert.match(out.reason, /other side closed/)
  }
  const clean = await run({ before: (send) => send(error), events: [failed, error] })
  assert.ok(!clean.uncertain)
  const reply = { id: 'm', type: 'assistant', model: { id: 'm', providerID: 'p' }, finish: 'stop',
    content: [{ type: 'text', text: 'ok' }] }
  const recovered = await run({ events: [error, { type: 'session.execution.succeeded' }], messages: [reply] })
  assert.ok(!recovered.uncertain && !recovered.fault && recovered.answer === 'ok')
})

test('OpenCode failed executions reconcile on missing durable evidence or stream loss', async (t) => {
  const run = openCodeFixture(t)
  const { a, b, db, cfg } = fixture(t)
  const failed = executionFailed({ status: 503 })
  let reads = 0
  const missing = await run({ events: [failed], after() { throw Error('read ECONNRESET') } })
  const lost = await run({ events: [failed, closed], after: () => reads++ })
  assert.equal(reads, 1)
  assert.match(missing.reason, /Durable message inspection failed: read ECONNRESET/)
  assert.match(lost.reason, /Lost OpenCode stream/)
  for (const [job, out] of [[a, missing], [b, lost]]) {
    assert.equal(out.fault, 'overload')
    assert.ok(out.uncertain)
    db.finish(job, { ...out, measuredMicroUsd: 12 }, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('OpenCode distinguishes a denied prompt losing its stream from closure after completion', async (t) => {
  const run = openCodeFixture(t)
  let reads = 0
  const out = await run({ events: [permission, closed], after: () => reads++ })
  assert.equal(reads, 1)
  assert.equal(out.fault, 'policy')
  assert.ok(out.uncertain)
  assert.match(out.reason, /Lost OpenCode stream/)
  const done = await run({ events: [permission, { type: 'session.execution.succeeded' }, closed] })
  assert.ok(!done.uncertain)
})

test('OpenCode keeps unattributed events after HTTP success until the terminal event', async (t) => {
  const run = openCodeFixture(t), seen = []
  let notify
  const pending = run({ before(send) { notify = send } }, (event) => seen.push(event))
  await tick()
  const failed = executionFailed({ status: 503 })
  notify(marker)
  notify(failed)
  notify(marker)
  assert.equal((await pending).fault, 'overload')
  assert.deepEqual(seen, [marker, failed])
})

test('OpenCode accepts unattributed markers only during the submitted prompt', async (t) => {
  const run = openCodeFixture(t)
  const mark = (notify) => notify(marker)
  for (const event of [interrupted, permission]) {
    const seen = []
    await run({ before: mark, events: [marker, event, marker], after: mark }, (x) => seen.push(x))
    assert.deepEqual(seen, event === interrupted ? [marker, event] : [marker, event, marker])
  }
})

test('only confirmed Gemini provider stops signal engine interruption and host abort wins', async (t) => {
  const job = { endpoint: { engine: 'gemini', model: 'm' }, workspace: {}, repo: { network: true } }
  const pair = { sessionId: 's', runId: 'r' }
  let item
  const mux = new GeminiMux(rpcChild(t, ({ id, params }, send) => {
    const payload = params.name === 'gemini_wait' ? { items: [item] } : pair
    send({ id, result: { content: [{ type: 'text', text: JSON.stringify(payload) }] } })
  }), root, root)
  for (const status of ['timeout', 'cancelled']) {
    for (const cloudStopped of [true, false]) {
      item = { ...pair, status, cloudStopped }
      const out = await mux.run({ ...job, attempt: status + cloudStopped }, () => {})
      assert.equal(out.stopReason, cloudStopped ? 'engine_interrupted' : undefined)
      assert.equal(out.uncertain, !cloudStopped)
      assert.equal(applyHostAbort(job, out, AbortSignal.abort()).stopReason, 'user_cancelled')
    }
  }
})

test('an interrupted plan writer keeps its checkpoint and blocks coordinator revision', (t) => {
  const { db, cfg } = setup(t)
  cfg.sources.x.caps.push('plan')
  const router = new Router(cfg)
  const { task, run } = db.submit(requests.run.parse({
    key: 'plan', repo: 'r', goal: 'write', access: 'rw', model: 'x', workflow: 'plan',
  }), router)
  const reader = { path: root, identity: 'a', writer: false, kind: 'reader' }
  const admit = (task, work = reader) => db.admit([{ task, work }], router)[0]
  const nodes = [{ id: 'w', goal: 'write', role: 'core_coder', access: 'rw' }]
  db.finish(admit(task), { answer: JSON.stringify({ nodes }), verified: true, measuredMicroUsd: 1 }, cfg)
  const node = (id) => db.all(run).find((t) => t.node.id === id)
  const writer = admit(node('w').id, { path: root, identity: 'a', writer: true, branch: 'b', common: 'c' })
  const checkpoint = 'a'.repeat(64)
  db.finish(writer, { answer: '', stopReason: 'engine_interrupted', fault: 'task',
    checkpoint, turnCompleted: true, measuredMicroUsd: 1 }, cfg)
  assert.equal(node('w').phase, 'failed')
  assert.equal(node('w').reason, 'engine_interrupted')
  assert.equal(node('w').expected, checkpoint)
  assert.equal(admit(node('coordinator_review').id), undefined)
  assert.equal(node('coordinator_review').phase, 'blocked')
})

test('a failed turn cannot replay dynamic calls or calls reported only in turn items', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  x.emit('item/started', { item: { type: 'dynamicToolCall', tool: 'send_email' } })
  x.usage(10, 2)
  x.end('failed', { status: 429 })
  y.usage(10, 2)
  y.end('failed', { status: 429 }, [
    { type: 'commandExecution' }, { type: 'mcpToolCall', status: 'completed', id: 'missed' },
  ])
  for (const [lane, job, evidence] of [[x, a, /send_email/], [y, b, /missed/]]) {
    const out = await lane.result
    assert.equal(out.fault, 'limit')
    assert.ok(out.possiblyExternal && out.uncertain)
    assert.match(out.externalEvidence, evidence)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('Codex image generation is external even when only the terminal turn reports it', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const item = { type: 'imageGeneration', status: 'completed', generationId: 'g', fileId: 'f' }
  assert.equal(toolEvent('item/completed', { item }).external, true)
  x.emit('item/started', { item })
  for (const [lane, job] of [[x, a], [y, b]]) {
    lane.usage(10, 2)
    lane.end('failed', { status: 503 }, lane === y ? [item] : undefined)
    const out = await lane.result
    assert.ok(out.possiblyExternal && out.usageReliable)
    assert.match(out.externalEvidence, /imageGeneration/)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('Codex MCP hooks reconcile on overload and deadline even with reliable usage', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const run = { id: 'h', handlerType: 'mcpTool', eventName: 'preToolUse' }
  for (const [lane, job, method] of [[x, a, 'hook/started'], [y, b, 'hook/completed']]) {
    lane.emit(method, { run })
    lane.usage(10, 2)
    if (lane === x) lane.end('failed', { codexErrorInfo: 'serverOverloaded' })
    else {
      lane.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
      lane.end('interrupted')
    }
    const out = await lane.result
    assert.ok(out.usageReliable && out.possiblyExternal)
    if (lane === x) assert.equal(out.fault, 'overload')
    else assert.equal(out.stopReason, 'deadline_exceeded')
    const evidence = JSON.parse(out.externalEvidence)
    assert.equal(evidence.id, run.id)
    assert.equal(evidence.kind, 'mcpTool preToolUse ' + method)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('Codex hooks fail closed for unknown handlers and missing scope', async (t) => {
  const { a } = fixture(t)
  const [lane] = await lanes(t, [a])
  assert.equal(toolEvent('hook/started', { run: { handlerType: 'unknown' } }).external, true)
  assert.equal(toolEvent('run/started', { run: { handlerType: 'command', tool: 'mcp' } }).external, true)
  lane.emit('hook/completed', { threadId: undefined, turnId: undefined })
  lane.end('interrupted')
  assert.equal((await lane.result).externalEvidence, 'Unattributed event')
})

test('status and discovery alone allow retry without tool activity', async (t) => {
  const { a, db, cfg } = fixture(t)
  const [x] = await lanes(t, [a])
  for (const method of ['plugin/status/updated', 'mcpServer/startupStatus/updated', 'plugin/startupStatus/ready',
    'mcpServer/listChanged', 'mcp/listResources', 'mcp/listPrompts', 'mcp/listTools', 'imageGeneration/list'])
    x.emit(method, { tools: [{ name: 'send_email' }] })
  x.usage(10, 2)
  x.end('failed', { status: 429 })
  const out = await x.result
  assert.equal(out.possiblyExternal, false)
  assert.equal(out.activity.lastCommandAt, undefined)
  assert.equal(out.activity.stage, 'reasoning')
  db.finish(a, out, cfg)
  assert.equal(db.task(a.task).phase, 'queued')
})

test('a provider disconnect after submission reconciles even with reliable usage', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  x.usage(10, 2)
  x.end('failed', { message: 'stream closed: ECONNRESET' })
  y.usage(10, 2)
  y.emit('error', { error: { code: 'EPIPE', message: 'write failed' } })
  y.end('failed', { status: 429 })
  for (const [lane, job, reason] of [[x, a, /stream closed: ECONNRESET/], [y, b, /EPIPE/]]) {
    const out = await lane.result
    assert.equal(out.fault, 'transport')
    assert.ok(out.usageReliable && out.uncertain)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
    assert.match(db.task(job.task).reason, reason)
    assert.equal(db.row('SELECT spent FROM funds WHERE k=?', 'usd:task:' + job.task).spent, 12)
  }
})

test('transport failures reconcile across EOF, engine interruption and cancellation', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  x.usage(10, 2)
  x.end('failed', { message: 'connection terminated: unexpected EOF' })
  y.usage(10, 2)
  y.emit('error', { error: { code: 'ECONNRESET', message: 'read failed' } })
  y.end('interrupted')
  for (const [lane, job, reason] of [[x, a, /unexpected EOF/], [y, b, /ECONNRESET/]]) {
    const out = await lane.result
    assert.ok(out.uncertain && out.usageReliable)
    assert.equal(out.fault, 'transport')
    assert.match(out.reason, reason)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
  assert.equal((await y.result).stopReason, 'engine_interrupted')
  const [z] = await lanes(t, [a])
  z.ctrl.abort()
  z.end('interrupted', { status: 502 })
  const out = await z.result
  assert.ok(out.uncertain && out.fault === 'transport')
  assert.equal(out.stopReason, 'user_cancelled')
})

const reconnect = {
  message: 'Reconnecting... 1/5',
  codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
  additionalDetails: 'stream disconnected before completion',
}
for (const status of ['failed', 'interrupted', 'cancelled', 'completed']) {
  testRetryableDisconnect(status, 'EPIPE', { error: { code: 'EPIPE', message: 'write failed' } }, /EPIPE/)
  testRetryableDisconnect(status, 'Codex reconnect', { error: reconnect }, /disconnected/i)
}
testRetryableDisconnect('failed', 'sibling cause', socketFailure, /UND_ERR_SOCKET/)
testRetryableDisconnect('failed', 'sibling details',
  { error: { status: 503 }, additionalDetails: 'stream disconnected' }, /stream disconnected/)
function testRetryableDisconnect(status, label, params, reason) {
  test('retryable ' + label + ' followed by ' + status, async (t) => {
    const { a, db, cfg } = fixture(t)
    const [x] = await lanes(t, [a])
    x.usage(10, 2)
    x.emit('error', { willRetry: true, ...params })
    if (status === 'cancelled') x.ctrl.abort()
    if (status === 'completed') x.emit('item/completed', { item: { type: 'agentMessage', text: 'ok' } })
    x.end(status === 'cancelled' ? 'failed' : status, status === 'failed' ? { status: 429 } : undefined)
    const out = await x.result
    assert.equal(out.usageReliable, true)
    if (status === 'completed') {
      assert.ok(!out.uncertain && !out.fault)
      assert.equal(out.answer, 'ok')
      return
    }
    assert.ok(out.uncertain)
    assert.equal(out.fault, 'transport')
    assert.match(out.reason, reason)
    db.finish(a, out, cfg)
    assert.equal(db.task(a.task).phase, 'reconcile')
  })
}

test('Codex disconnect details and error variants independently signal transport loss', async (t) => {
  const { a } = fixture(t)
  for (const detail of [{ code: 'ECONNREFUSED' }, { additionalDetails: reconnect.additionalDetails },
    { message: 'error reading from server: EOF' }, { message: 'upstream: unexpected EOF' },
    { codexErrorInfo: JSON.stringify(reconnect.codexErrorInfo) },
    ...['responseStreamDisconnected', 'connectionFailed', 'httpConnectionFailed', 'streamDisconnected', 'networkError']
      .map(key => ({ codexErrorInfo: { [key]: {} } }))]) {
    const [x] = await lanes(t, [a])
    x.end('failed', { message: 'Retry failed', status: 429, ...detail })
    const out = await x.result
    assert.equal(out.fault, 'transport')
    assert.ok(out.uncertain)
  }
})

test('disconnect diagnostics are bounded and require transport evidence', () => {
  const error = { payload: 'EPIPE', details: [{ body: { responseText: 'ENETRESET' } }] }
  error.cause = error
  assert.equal(disconnectSignal(error), 'ENETRESET')
  assert.equal(disconnectSignal({ body: ' '.repeat(8192) + 'EPIPE' }), undefined)
  assert.equal(disconnectSignal({ data: { error: { cause: { details: error } } } }), undefined)
  for (const message of ['RST_STREAM', 'stream reset', 'stream terminated', 'stream aborted', 'stream broken',
    'broken pipe', 'connection lost', 'UND_ERR_CLOSED', 'UND_ERR_ABORTED', 'HTTP/2 GOAWAY',
    'ERR_HTTP2_SESSION_ERROR', 'ERR_HTTP2_GOAWAY_SESSION', 'received GOAWAY', 'GOAWAY frame',
    'Empty reply from server', 'Recv failure',
    'HTTP/2 stream 3 cancelled', 'HTTP/2 stream 4 was aborted', 'stream 5 closed', 'stream 6 was terminated',
    'http2: client connection lost', 'http2: server sent GOAWAY', 'http2: stream closed',
    'http2: transport received unsolicited DATA frame', 'http2: response body closed'])
    assert.ok(disconnectSignal({ message }), message)
  for (const message of ['GOAWAY', 'INTERNAL_ERROR', 'CANCEL', 'ENHANCE_YOUR_CALM'])
    assert.equal(disconnectSignal({ message }), undefined, message)
})

test('Codex refuses readmission after gRPC or HTTP2 stream termination', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  for (const [job, error] of [
    [a, { status: 'UNAVAILABLE', message: 'rpc error: code = Unavailable desc = transport is closing' }],
    [b, { status: 503, message: 'stream terminated by RST_STREAM with error code: INTERNAL_ERROR' }],
  ]) {
    const [lane] = await lanes(t, [job])
    lane.usage(10, 2)
    lane.end('failed', error)
    const out = await lane.result
    assert.equal(out.usageReliable, true)
    assert.equal(out.fault, 'transport')
    assertNoRetry(db, cfg, job, out)
  }
})

const http2Disconnects = [
  ['stream reset', { status: 503, message: 'HTTP/2 stream 1 was reset' }, 'UNAVAILABLE'],
  ['framing error', { message: 'Stream error in the HTTP/2 framing layer' }, 503],
  ['protocol error', { code: 'ERR_HTTP2_ERROR', message: 'Protocol error' }, 429],
]
for (const [kind, error] of http2Disconnects) {
  test('Codex willRetry followed by 429 and OpenCode HTTP 503 retain a ' + kind, async (t) => {
    const { a, b, db, cfg } = fixture(t)
    const [lane] = await lanes(t, [a])
    lane.usage(10, 2)
    lane.emit('error', { willRetry: true, error })
    lane.end('failed', { status: 429 })
    const out = await lane.result
    assert.equal(out.fault, 'transport')
    assert.equal(out.usageReliable, true)
    assertNoRetry(db, cfg, a, out)
    const run = openCodeFixture(t)
    const rejected = await run({ status: 503, body: JSON.stringify(error) })
    assertNoRetry(db, cfg, b, { ...rejected, measuredMicroUsd: 12 })
    const afterCooldown = Date.now() + 60_000
    t.mock.method(Date, 'now', () => afterCooldown)
    assert.deepEqual(db.admit([a, b].map(j => ({ task: j.task, work: j.workspace })), new Router(cfg)), [])
  })
}

for (const [kind, error, status] of [
  ...http2Disconnects,
  ['stream code', { status: 503, message: 'Service unavailable', cause: { code: 'ERR_HTTP2_STREAM_ERROR' } }, 503],
  ['unclean close', { status: 503, message: 'HTTP/2 stream 1 was not closed cleanly: INTERNAL_ERROR (err 2)' }, 429],
  ['gRPC stream error', { status: 'UNAVAILABLE',
    message: 'rpc error: code = Unavailable desc = stream error: stream ID 7; INTERNAL_ERROR; received from peer' }, 503],
]) {
  test('Codex refuses readmission after HTTP2 ' + kind + ' but retries bare ' + status, async (t) => {
    const { a, b, db, cfg } = fixture(t)
    const [x, y] = await lanes(t, [a, b])
    x.usage(10, 2)
    y.usage(10, 2)
    x.end('failed', error)
    y.end('failed', { status })
    const out = await x.result
    assert.equal(out.usageReliable, true)
    assert.equal(out.fault, 'transport')
    assert.equal(out.uncertain, true)
    db.finish(a, out, cfg)
    db.finish(b, await y.result, cfg)
    assert.equal(db.task(a.task).phase, 'reconcile')
    assert.equal(db.task(b.task).phase, 'queued')
    const afterCooldown = Date.now() + 60_000
    t.mock.method(Date, 'now', () => afterCooldown)
    const jobs = db.admit([a, b].map(j => ({ task: j.task, work: j.workspace })), new Router(cfg))
    assert.deepEqual(jobs.map(j => j.task), [b.task])
  })
}

test('Codex terminal disconnect signals override retryable statuses', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  for (const [job, error] of [
    [a, { status: 503, message: 'connection terminated' }],
    [b, { status: 'UNAVAILABLE', message: 'connection aborted' }],
  ]) {
    const [x] = await lanes(t, [job])
    x.usage(10, 2)
    x.end('failed', error)
    const out = await x.result
    assert.ok(out.uncertain && out.fault === 'transport')
    assert.equal(out.reason, error.message)
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

for (const [status, message] of [
  [503, 'fetch failed'], [503, 'UND_ERR_BODY_TIMEOUT'], [503, 'UND_ERR_HEADERS_TIMEOUT'],
  [503, 'UND_ERR_CONNECT_TIMEOUT'], [503], [429], ['UNAVAILABLE'],
]) {
  test('Codex ' + status + ' with ' + (message ?? 'no transport evidence'), async (t) => {
    const { a, db, cfg } = fixture(t)
    const [x] = await lanes(t, [a])
    x.usage(10, 2)
    x.end('failed', { status, message })
    const out = await x.result
    assert.equal(!!out.uncertain, !!message)
    db.finish(a, out, cfg)
    assert.equal(db.task(a.task).phase, message ? 'reconcile' : 'queued')
  })
}

test('Codex reconciles provider EOF even with a retryable terminal status', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  for (const [job, error] of [
    [a, { status: 503, message: 'Post "https://example.invalid/test": EOF' }],
    [b, { status: 'UNAVAILABLE', message: 'transport: EOF' }],
  ]) {
    const [lane] = await lanes(t, [job])
    lane.usage(10, 2)
    lane.end('failed', error)
    const out = await lane.result
    assert.deepEqual([out.fault, out.uncertain, out.reason], ['transport', true, error.message])
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('Codex reconciles server-read EOF behind numeric and symbolic overloads', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const message = 'rpc error: code = Unavailable desc = error reading from server: unexpected EOF'
  for (const [job, status] of [[a, 503], [b, 'UNAVAILABLE']]) {
    const [lane] = await lanes(t, [job])
    lane.usage(10, 2)
    lane.end('failed', { status, message })
    const out = await lane.result
    assert.deepEqual([out.fault, out.uncertain, out.reason], ['transport', true, message])
    db.finish(job, out, cfg)
    assert.equal(db.task(job.task).phase, 'reconcile')
  }
})

test('definitive provider rejections alone do not imply a disconnect', async (t) => {
  const { a } = fixture(t)
  for (const [error, fault] of [[{ status: 429 }, 'limit'], [{ status: 503 }, 'overload'],
    [{ message: 'command returned EOF' }, 'unknown'], [{ status: 503, message: 'parse file: unexpected EOF' }, 'overload'],
    [{ status: 429, message: 'command output: unexpected EOF' }, 'limit'],
    [{ status: 401 }, 'auth'], [{ message: 'billing' }, 'billing']]) {
    const [x] = await lanes(t, [a])
    x.end('failed', error)
    const out = await x.result
    assert.equal(out.fault, fault)
    assert.ok(!out.uncertain)
  }
})

test('a malformed delta prevents clean deadline settlement', async (t) => {
  const { a, db, cfg } = fixture(t)
  const [x] = await lanes(t, [a])
  x.usage(10, 2)
  x.emit('item/agentMessage/delta', { itemId: 'f', delta: 42 })
  x.ctrl.abort(new DOMException('deadline', 'TimeoutError'))
  x.end('interrupted')
  const out = await x.result
  assert.equal(out.stopReason, 'deadline_exceeded')
  assert.ok(out.uncertain)
  assert.match(out.externalEvidence, /delta/)
  db.finish(a, out, cfg)
  assert.equal(db.task(a.task).phase, 'reconcile')
})

test('late completion of an older final item leaves the latest draft unfinished', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const item = { type: 'agentMessage', phase: 'final_answer' }
  for (const lane of [x, y]) {
    lane.emit('item/started', { item: { ...item, id: 'A' } })
    if (lane === x) lane.emit('item/started', { item: { ...item, id: 'B' } })
    lane.emit('item/agentMessage/delta', { itemId: 'B', delta: 'draft', phase: item.phase })
    lane.emit('item/agentMessage/delta', { itemId: 'A', delta: 'late', phase: item.phase })
    lane.emit('item/completed', { item: { ...item, id: 'A', text: 'old' } })
    lane.end('interrupted')
    const out = await lane.result
    assert.equal(out.activity.finalMessageCompletedAt, undefined)
    assert.equal(out.activity.finalAnswerChars, 5)
    assert.equal(out.activity.stage, 'drafting_final')
    assert.equal(out.answer, '')
    assert.match(out.recoveryHint, /partial/)
  }
})

test('Codex never promotes known commentary through live or terminal phase changes', async (t) => {
  const { a } = fixture(t)
  const unphased = { type: 'agentMessage', id: 'A', text: 'Still working' }
  const legacy = { ...unphased, phase: null }
  const comment = { ...legacy, phase: 'commentary' }
  const final = { ...legacy, phase: 'final_answer' }
  for (const [start, completion, items, delta] of [
    [comment, legacy, undefined], [comment, final, [legacy]], [legacy, comment, [final]],
    [legacy, legacy, [comment]], [legacy, legacy, [legacy, comment]],
    [unphased, unphased, undefined, { phase: 'commentary' }], [legacy, legacy, [final], { item: comment }],
  ]) {
    const [lane] = await lanes(t, [a])
    lane.emit('item/started', { item: start })
    if (delta) lane.emit('item/agentMessage/delta', { itemId: start.id, delta: legacy.text, ...delta })
    lane.emit('item/completed', { item: completion })
    lane.end('completed', undefined, items)
    const out = await lane.result
    assert.equal(out.answer, '')
    assert.equal(out.activity.finalMessageCompletedAt, undefined)
  }
})

test('Codex excludes partial and unknown phases even when a later item claims finality', async (t) => {
  const { a } = fixture(t)
  const legacy = { type: 'agentMessage', id: 'f', text: 'draft' }
  const partial = { ...legacy, phase: 'partial_answer' }
  const final = { ...legacy, phase: 'final_answer' }
  for (const [start, delta, completion, items] of [
    [{ ...legacy, phase: '' }, undefined, final],
    [partial, undefined, legacy, [final]], [legacy, 'partial_answer', final, [legacy]],
    [legacy, undefined, partial], [legacy, undefined, legacy, [partial, final]],
    [legacy, undefined, legacy, [{ ...legacy, phase: 'future_phase' }]],
  ]) {
    const [lane] = await lanes(t, [a])
    lane.emit('item/started', { item: start })
    if (delta) lane.emit('item/agentMessage/delta', { itemId: 'f', delta: legacy.text, phase: delta })
    lane.emit('item/completed', { item: completion })
    lane.end('completed', undefined, items)
    const out = await lane.result
    assert.equal(out.answer, '')
    assert.equal(out.activity.finalMessageCompletedAt, undefined)
  }
})

test('Codex discards a retained completion when the terminal envelope is non-final', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const item = { type: 'agentMessage', id: 'm', text: 'work in progress' }
  for (const [job, phase] of [[a, 'partial_answer'], [b, '']]) {
    const [lane] = await lanes(t, [job])
    lane.emit('item/completed', { item })
    lane.usage(10, 2)
    lane.emit('turn/completed', { phase, turn: { id: 'turn', status: 'completed' } })
    const out = await lane.result
    assert.equal(out.usageReliable, true)
    assert.equal(out.answer, '')
    assert.equal(out.activity.finalMessageCompletedAt, undefined)
    const checked = await verifyResult(job, out, lane.ctrl)
    assert.ok(!checked.verified)
    db.finish(job, checked, cfg)
    assert.notEqual(db.task(job.task).phase, 'succeeded')
  }
})

test('Codex checks both phases on ID-less message completions', async (t) => {
  const { a } = fixture(t)
  for (const [phase, itemPhase] of [['partial_answer', undefined], ['', 'final_answer'], ['final_answer', '']]) {
    const [lane] = await lanes(t, [a])
    lane.emit('item/completed', { phase, item: { type: 'agentMessage', phase: itemPhase, text: 'draft' } })
    lane.end('completed')
    const out = await lane.result
    assert.equal(out.answer, '')
    assert.equal(out.activity.finalMessageCompletedAt, undefined)
  }
})

test('Codex ignores replayed deltas and late text while allowing a newer draft', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const item = { type: 'agentMessage', phase: 'final_answer', id: 'A' }
  for (const lane of [x, y]) {
    lane.emit('item/started', { item })
    lane.emit('item/agentMessage/delta', { itemId: 'A', delta: 'ok', eventId: 'd' })
    lane.emit('item/agentMessage/delta', { itemId: 'A', delta: 'ok', id: 'd' })
    lane.emit('item/completed', { item: { ...item, text: 'ok' } })
    lane.emit('item/started', { item: { type: 'reasoning' } })
    lane.emit('item/agentMessage/delta', { item, delta: 'late' })
  }
  for (let i = 0; i < 2; i++)
    y.emit('item/agentMessage/delta', { itemId: 'B', delta: 'new', phase: 'final_answer' }, 0)
  x.end('interrupted')
  y.end('interrupted')
  const done = await x.result, draft = await y.result
  assert.deepEqual([done.answer, done.activity.finalAnswerChars, done.activity.stage], ['ok', 2, 'reasoning'])
  assert.ok(done.activity.finalMessageCompletedAt && !done.recoveryHint)
  assert.deepEqual([draft.answer, draft.activity.finalAnswerChars, draft.activity.stage], ['', 3, 'drafting_final'])
  assert.equal(draft.activity.finalMessageCompletedAt, undefined)
})

test('Codex counts and recovers the same per-item deltas across ID aliases', async (t) => {
  const { a } = fixture(t)
  const [lane] = await lanes(t, [a])
  for (const id of ['old', 'new']) {
    lane.emit('item/started', { item: { type: 'agentMessage', id, phase: 'final_answer' } })
    for (const extra of [{ deltaId: 0 }, { deltaId: 0 }, { id: 'd' }, { eventId: 'd' }, {}, {}])
      lane.emit('item/agentMessage/delta', { itemId: id, delta: 'ok', ...extra })
  }
  lane.end('interrupted')
  const out = await lane.result
  const draft = await readPartial({ folder: dir(a.attempt), cursor: 0, tokens: 100 })
  assert.equal(draft.content, 'okokokok')
  assert.equal(out.activity.finalAnswerChars, draft.recoverableChars)
})

test('a newer legacy answer supersedes a completed legacy message', async (t) => {
  const { a } = fixture(t)
  const [x] = await lanes(t, [a])
  for (const [id, text] of [['A', 'working on it'], ['B', 'actual answer']]) {
    const item = { type: 'agentMessage', id, phase: null }
    x.emit('item/started', { item })
    x.emit('item/completed', { turnId: undefined, item: { ...item, text } })
  }
  x.end('completed')
  assert.equal((await x.result).answer, 'actual answer')
})

test('an older legacy message cannot complete a newer draft', async (t) => {
  const { a } = fixture(t)
  const [x] = await lanes(t, [a])
  const older = { type: 'agentMessage', id: 'A', phase: null }
  x.emit('item/started', { item: older })
  x.emit('item/started', { item: { type: 'agentMessage', id: 'B', phase: 'final_answer' } })
  x.emit('item/agentMessage/delta', { itemId: 'B', delta: 'unfinished' })
  x.emit('item/completed', { item: { ...older, text: 'older message' } })
  x.end('interrupted')
  const out = await x.result
  assert.equal(out.answer, '')
  assert.equal(out.activity.finalAnswerChars, 10)
  assert.equal(out.activity.finalMessageCompletedAt, undefined)
  assert.match(out.recoveryHint, /partial/)
  const draft = await readPartial({ folder: dir(a.attempt), cursor: 0, tokens: 100 })
  assert.equal(draft.itemId, 'B')
  assert.equal(draft.content, 'unfinished')
  assert.equal(draft.identityAmbiguous, undefined)
})

test('completion-only answers supersede prior items and terminal item order wins', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const item = { type: 'agentMessage', phase: 'final_answer', id: 'A', text: 'superseded' }
  for (const lane of [x, y]) {
    lane.emit('item/started', { item })
    lane.emit('item/completed', { item })
    lane.emit('item/completed', { item: { ...item, id: 'B', text: 'corrected' } })
    lane.emit('item/completed', { item })
  }
  x.end('completed')
  y.end('completed', undefined, [item, { ...item, id: 'C', text: 'terminal' },
    { ...item, phase: 'commentary', text: 'ignore' }])
  assert.equal((await x.result).answer, 'corrected')
  assert.ok((await x.result).activity.finalMessageCompletedAt)
  assert.equal((await y.result).answer, 'terminal')
})

test('Codex rejects live final answers with conflicting nested scope', async (t) => {
  const { a } = fixture(t)
  for (const scope of [{ thread: { id: 's1' } }, { turnId: 'turn', turn: { id: 'older' } }]) {
    const [lane] = await lanes(t, [a])
    lane.emit('item/completed', { item: {
      type: 'agentMessage', id: 'f', phase: 'final_answer', ...scope, text: 'other lane',
    } })
    lane.end('completed')
    const out = await lane.result
    assert.equal(out.answer, '')
    assert.equal(out.externalEvidence, 'Unattributed event')
    assert.ok(out.logFailed && out.uncertain)
  }
})

test('Codex rejects foreign and malformed terminal items only on the affected lane', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const item = { type: 'agentMessage', phase: 'final_answer', text: 'local' }
  for (const scope of [{ threadId: 's1' }, { thread: { id: 42 } }, { turnId: '' }, { turn: { id: 'other' } }]) {
    const [x, y] = await lanes(t, [a, b])
    x.usage(10, 2)
    x.emit('item/completed', { item })
    x.end('completed', undefined, [{ ...item, ...scope, text: 'foreign' }, { type: 'reasoning' }])
    y.end('completed', undefined, [{ ...item, thread: { id: 's1' }, turnId: 'turn', text: 'sibling' }])
    const out = await x.result, sibling = await y.result
    assert.equal(out.answer, 'local')
    assert.ok(out.uncertain && out.logFailed)
    assert.equal(out.externalEvidence, 'Unattributed event')
    assert.equal(sibling.answer, 'sibling')
    assert.ok(!sibling.uncertain)
    if (scope.threadId) {
      db.finish(a, out, cfg)
      assert.equal(db.task(a.task).phase, 'reconcile')
    }
  }
})

test('first abort wins, independent engine interruption and auth remain distinguishable', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  x.ctrl.abort()
  x.ctrl.abort(new DOMException('late', 'TimeoutError'))
  x.end('interrupted')
  y.end('interrupted')
  assert.equal((await x.result).stopReason, 'user_cancelled')
  assert.equal((await y.result).stopReason, 'engine_interrupted')
  assert.equal(applyHostAbort(a, { fault: 'auth', answer: '' }, y.ctrl.signal).stopReason, 'auth_failed')
})

test('Codex usage subtracts resume history, deduplicates snapshots and counts reset segments', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, { ...b, session: 'resume' }])
  for (const lane of [x, y]) {
    for (const [inputTokens, outputTokens] of [[100, 20], [150, 30], [150, 30], [5, 1], [9, 4]])
      lane.emit('thread/tokenUsage/updated', { tokenUsage: {
        total: { inputTokens, outputTokens }, last: { inputTokens: inputTokens === 5 ? 5 : 2, outputTokens: 1 },
      } })
    lane.end('completed')
  }
  const fresh = await x.result, resumed = await y.result
  assert.equal(fresh.usageReliable, true)
  assert.deepEqual(fresh.usage, { inputTokens: 159, outputTokens: 34 })
  assert.equal(resumed.usageReliable, true)
  assert.deepEqual(resumed.usage, { inputTokens: 61, outputTokens: 15 })
  const [empty, fallback] = await lanes(t, [a, b])
  for (const inputTokens of [4, 4, 6])
    fallback.emit('thread/tokenUsage/updated', { tokenUsage: { last: { inputTokens } } })
  for (const lane of [empty, fallback]) lane.end('completed')
  assert.equal((await empty.result).usageReliable, false)
  assert.equal((await fallback.result).usage.inputTokens, 14)
  const [mixed] = await lanes(t, [{ ...a, session: 'resume', previousUsage: { inputTokens: 80 } }])
  for (const tokenUsage of [{ total: { inputTokens: 100 } }, { last: { inputTokens: 7 } },
    { total: { inputTokens: 120 } }]) mixed.emit('thread/tokenUsage/updated', { tokenUsage })
  mixed.end('completed')
  assert.equal((await mixed.result).usage.inputTokens, 40)
})

test('only a stable ID deduplicates last-only usage after a newer total', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  for (const [lane, eventId] of [[x, undefined], [y, 'same']]) {
    const update = { eventId, tokenUsage: { last: { inputTokens: 10, outputTokens: 2 } } }
    lane.usage(100, 20)
    lane.emit('thread/tokenUsage/updated', update)
    lane.usage(110, 22)
    lane.emit('thread/tokenUsage/updated', update)
    lane.end('completed')
  }
  const fresh = await x.result, replay = await y.result
  assert.equal(fresh.usageReliable, false)
  assert.deepEqual(fresh.usage, { inputTokens: 120, outputTokens: 24 })
  assert.equal(charge(a.endpoint, fresh).method, 'unconfirmed')
  assert.equal(replay.usageReliable, true)
  assert.deepEqual(replay.usage, { inputTokens: 110, outputTokens: 22 })
})

test('an unpriced Codex turn ending with last-only usage cannot seed a stale resume baseline', async (t) => {
  const { db, cfg } = setup(t)
  delete cfg.sources.x.pricing
  const router = new Router(cfg)
  const work = { kind: 'reader', writer: false, path: root, identity: 'a' }
  function admit(key, resume) {
    const { task } = db.submit(requests.run.parse({ repo: 'r', key, goal: 'inspect', model: 'x', resume }), router)
    return db.admit([{ task, work }], router)[0]
  }
  const a = admit('first')
  const [x] = await lanes(t, [a])
  x.usage(100, 20)
  x.emit('thread/tokenUsage/updated', { tokenUsage: { last: { inputTokens: 10, outputTokens: 2 } } })
  x.end('completed', undefined, [{ type: 'agentMessage', text: 'ok' }])
  const out = await x.result
  assert.equal(out.usageReliable, false)
  assert.deepEqual(out.usageCumulative, { inputTokens: 100, outputTokens: 20 })
  writeFileSync(join(dir(a.attempt), 'native-session'), 'archive')
  db.finish(a, { ...out, verified: true }, cfg)
  assert.equal(db.task(a.task).usage, undefined)
  const b = admit('resume', a.task)
  assert.equal(b.session, out.session)
  assert.equal(db.task(b.task).resumeUsage, undefined)
  assert.equal(b.previousUsage, undefined)
  const [y] = await lanes(t, [b])
  const last = { inputTokens: 5, outputTokens: 1 }
  y.emit('thread/tokenUsage/updated', { tokenUsage: { total: { inputTokens: 115, outputTokens: 23 }, last } })
  y.end('completed')
  const resumed = await y.result
  assert.deepEqual(resumed.usage, last)
  assert.equal(resumed.usageReliable, true)
})

test('resume without a baseline stays unreliable after later totals', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [{ ...a, session: 'resume' }, { ...b, session: 'other' }])
  x.usage(100, 20)
  x.usage(120, 25)
  x.end('completed')
  assert.equal((await x.result).usageReliable, false)
  const last = { inputTokens: 10, outputTokens: 2 }
  y.emit('thread/tokenUsage/updated', { tokenUsage: { last } })
  y.emit('thread/tokenUsage/updated', { tokenUsage: { total: { inputTokens: 120, outputTokens: 25 }, last } })
  y.end('completed')
  assert.equal((await y.result).usageReliable, false)
})

for (const [kind, id, turnId, early] of [
  ['a turnless completion before binding', 'f', undefined, true],
  ['turnless history after binding', 'prev'],
  ['an unknown turnless item after binding', 'new'],
  ['history claiming the current turn', 'prev', 'turn'],
]) {
  test('Codex rejects ' + kind + ' on resume', async (t) => {
    const { a, db, cfg } = fixture(t)
    const previousUsage = { inputTokens: 100, outputTokens: 20 }
    const item = { type: 'agentMessage', id, phase: 'final_answer', text: 'stale answer' }
    const history = { s0: [{ id: 'old', items: [{ id: 'prev' }] }] }
    const [lane] = await lanes(t, [{ ...a, session: 's0', previousUsage }],
      early ? { s0: { method: 'item/completed', turnId, item } } : {}, history)
    if (!early) lane.emit('item/completed', { turnId, item })
    lane.usage(110, 22)
    lane.end('completed', undefined, [])
    const out = await lane.result
    assert.equal(out.usageReliable, true)
    assert.equal(out.answer, '')
    assert.equal(out.activity.finalMessageCompletedAt, undefined)
    assert.equal(out.possiblyExternal, true)
    assert.match(out.externalEvidence, /Unattributed/)
    assert.doesNotMatch(readFileSync(join(dir(a.attempt), 'events'), 'utf8'), /stale answer/)
    db.finish(a, { ...out, verified: true }, cfg)
    assert.equal(db.task(a.task).phase, 'reconcile')
  })
}

test('Codex excludes historical terminal items from resumed answers and journals', async (t) => {
  const { a, b } = fixture(t)
  const history = [{ id: 'old', items: [{ id: 'prev' }] }]
  const [x, y] = await lanes(t, [{ ...a, session: 'x' }, { ...b, session: 'y' }], {}, { x: history, y: history })
  const stale = { type: 'agentMessage', phase: 'final_answer', id: 'prev', text: 'stale answer' }
  x.end('completed', undefined, [stale])
  y.end('completed', undefined, [{ ...stale, id: 'new', text: 'fresh' }, { ...stale, turnId: 'turn' }])
  for (const [lane, job, answer] of [[x, a, ''], [y, b, 'fresh']]) {
    const out = await lane.result
    assert.equal(out.answer, answer)
    assert.equal(out.externalEvidence, 'Unattributed event')
    assert.doesNotMatch(readFileSync(join(dir(job.attempt), 'events'), 'utf8'), /stale answer/)
  }
})

test('pre-binding usage distinguishes lost turn updates from replayed resume history', async (t) => {
  const { a, b } = fixture(t)
  const last = { inputTokens: 10, outputTokens: 2 }
  const baseline = { eventId: 'A', tokenUsage: { total: { inputTokens: 100, outputTokens: 20 } } }
  const [x, y] = await lanes(t, [{ ...a, session: 'x' }, { ...b, session: 'y' }], {
    x: { turnId: 'turn', tokenUsage: { last } }, y: baseline,
  })
  for (const lane of [x, y])
    lane.emit('thread/tokenUsage/updated', { eventId: 'B', tokenUsage: { total: { inputTokens: 110, outputTokens: 22 }, last } })
  y.emit('thread/tokenUsage/updated', baseline)
  x.end('completed')
  y.end('completed')
  assert.match((await x.result).externalEvidence, /Unattributed/)
  assert.equal((await x.result).usageReliable, false)
  assert.deepEqual((await y.result).usage, last)
  assert.equal((await y.result).usageReliable, true)
})

test('turnless usage after resume binding cannot count as current turn growth', async (t) => {
  const { a, db, cfg } = fixture(t)
  const [lane] = await lanes(t, [{ ...a, session: 'resume' }])
  const last = { inputTokens: 10, outputTokens: 2 }
  lane.emit('thread/tokenUsage/updated', { turnId: undefined, tokenUsage: {
    total: { inputTokens: 100, outputTokens: 20 }, last,
  } })
  lane.emit('thread/tokenUsage/updated', { tokenUsage: { total: { inputTokens: 110, outputTokens: 22 }, last } })
  lane.end('failed', { status: 503 })
  const out = await lane.result
  assert.equal(out.usageReliable, false)
  assert.deepEqual(out.usage, last)
  db.finish(a, out, cfg)
  assert.equal(db.task(a.task).phase, 'reconcile')
})

test('older Codex history cannot seed or replace a resume baseline', async (t) => {
  const { a, b } = fixture(t)
  const turns = [{ id: 'first' }, { id: 'latest' }]
  const older = { turnId: 'first', tokenUsage: { total: { inputTokens: 100, outputTokens: 20 } } }
  const previousUsage = { inputTokens: 200, outputTokens: 40 }
  const [x, y] = await lanes(t, [{ ...a, session: 'x' }, { ...b, session: 'y', previousUsage }],
    { x: older, y: older }, { x: turns, y: turns })
  const last = { inputTokens: 10, outputTokens: 2 }
  x.emit('thread/tokenUsage/updated', { tokenUsage: { total: { inputTokens: 210, outputTokens: 42 }, last } })
  y.usage(210, 42)
  for (const lane of [x, y]) {
    lane.end('completed')
    const out = await lane.result
    assert.equal(out.possiblyExternal, false)
    assert.equal(out.usageReliable, true)
    assert.deepEqual(out.usage, last)
  }
})

test('Codex resume history sets the baseline without claiming the new turn or its draft', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const turns = [{ id: 'first' }, { id: 'old', items: [{ id: 'prev' }] }, { id: ' ' }]
  const history = { turnId: 'old', tokenUsage: { total: { inputTokens: 100, outputTokens: 20, totalTokens: 120 } } }
  const [x, y] = await lanes(t, [{ ...a, session: 's0' }, { ...b, session: 's1' }],
    { s0: history, s1: history }, { s0: turns, s1: turns })
  const item = { type: 'agentMessage', id: 'f', phase: 'final_answer' }
  for (const [lane, job] of [[x, a], [y, b]]) {
    lane.emit('item/started', { item })
    lane.emit('item/agentMessage/delta', { itemId: item.id, delta: 'answer' })
    lane.emit('item/completed', { turnId: 'old', item: { ...item, id: 'prev', text: 'stale answer' } })
    lane.emit('thread/tokenUsage/updated', { tokenUsage: {
      total: { inputTokens: 110, outputTokens: 22, totalTokens: 132 },
    } })
    if (lane === x) lane.emit('item/completed', { item: { ...item, text: 'answer' } })
    lane.end(lane === x ? 'completed' : 'interrupted')
    const out = await lane.result
    assert.equal(out.possiblyExternal, false)
    assert.equal(out.usageReliable, true)
    assert.deepEqual(out.usage, { inputTokens: 10, outputTokens: 2, totalTokens: 12 })
    assert.doesNotMatch(readFileSync(join(dir(job.attempt), 'events'), 'utf8'), /"turnId":"old"/)
  }
  const out = await x.result
  assert.equal(out.answer, 'answer')
  db.finish(a, { ...out, verified: true }, cfg)
  assert.equal(db.task(a.task).phase, 'succeeded')
  const draft = await readPartial({ folder: dir(b.attempt), cursor: 0, tokens: 100 })
  assert.equal(draft.content, 'answer')
  assert.equal(draft.identityAmbiguous, undefined)
})

test('only a distinct event ID can confirm a reset back to the resume baseline', async (t) => {
  const { a, b } = fixture(t)
  const total = { inputTokens: 100, outputTokens: 20 }
  const baseline = { eventId: 'history', tokenUsage: { total, last: total } }
  const [x, y] = await lanes(t, [{ ...a, session: 'x' }, { ...b, session: 'y' }], { x: baseline, y: baseline })
  for (const lane of [x, y]) {
    lane.emit('thread/tokenUsage/updated', baseline)
    lane.usage(110, 22)
    lane.emit('thread/tokenUsage/updated', { ...baseline, eventId: lane === y ? 'new' : undefined })
    lane.end('completed')
  }
  assert.equal((await x.result).usageReliable, false)
  assert.deepEqual((await x.result).usage, { inputTokens: 10, outputTokens: 2 })
  assert.equal((await y.result).usageReliable, true)
  assert.deepEqual((await y.result).usage, { inputTokens: 110, outputTokens: 22 })
})

test('stale pre-binding usage cannot lower a persisted watermark or replay as a reset', async (t) => {
  const { a, b } = fixture(t)
  const previousUsage = { inputTokens: 100, outputTokens: 20 }
  const total = { inputTokens: 80, outputTokens: 16 }
  const [x, y] = await lanes(t, [{ ...a, session: 'x', previousUsage }, { ...b, session: 'y', previousUsage }], {
    x: { tokenUsage: { total } }, y: { tokenUsage: { total: { ...total, outputTokens: 21 } } },
  })
  for (const lane of [x, y]) {
    lane.usage(110, 22)
    if (lane === x) lane.emit('thread/tokenUsage/updated', { tokenUsage: { total, last: total } })
    lane.end('completed')
    const out = await lane.result
    assert.equal(out.usageReliable, false)
    assert.deepEqual(out.usage, { inputTokens: 10, outputTokens: 2 })
    assert.deepEqual(out.usageCumulative, { inputTokens: 110, outputTokens: 22 })
  }
})

test('ID-less history stays ambiguous before growth and across resets with optional counters', async (t) => {
  const { a, b } = fixture(t)
  const total = { inputTokens: 100, outputTokens: 20 }
  const previousUsage = { ...total, reasoningOutputTokens: 7 }
  const reset = { inputTokens: 5, outputTokens: 1 }
  const last = { inputTokens: 10, outputTokens: 2 }
  assert.equal(await reliable(t, { ...a, session: 'z', previousUsage }, { total },
    { total: { inputTokens: 110, outputTokens: 22 } }), false)
  const [x, y] = await lanes(t, [{ ...a, session: 'x', previousUsage }, { ...b, session: 'y' }], {
    y: { tokenUsage: { total } },
  })
  for (const lane of [x, y]) {
    lane.usage(110, 22)
    lane.emit('thread/tokenUsage/updated', { tokenUsage: { total: reset, last: reset } })
    lane.emit('thread/tokenUsage/updated', { tokenUsage: { total, last } })
    lane.end('completed')
    const out = await lane.result
    assert.equal(out.usageReliable, false)
    assert.deepEqual(out.usage, { inputTokens: 15, outputTokens: 3 })
    assert.deepEqual(out.usageCumulative, reset)
  }
})

test('an ID-less reset to persisted resume usage cannot add history to the attempt', async (t) => {
  const { a } = fixture(t)
  const total = { inputTokens: 100, outputTokens: 20 }
  const [x] = await lanes(t, [{ ...a, session: 'resume', previousUsage: { extra: 1, ...total } }])
  x.usage(110, 22)
  x.emit('thread/tokenUsage/updated', { tokenUsage: { total, last: total } })
  x.end('completed')
  const out = await x.result
  assert.equal(out.usageReliable, false)
  assert.deepEqual(out.usage, { inputTokens: 10, outputTokens: 2 })
})

test('usage dedup restarts at resets and missing fields retain their watermarks', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  for (const pair of [[10, 2, 'first'], [20, 4], [5, 1], [10, 2, 'new']]) x.usage(...pair)
  for (const pair of [[100, 20], [110], [120, 25]]) y.usage(...pair)
  x.end('completed')
  y.end('completed')
  assert.deepEqual((await x.result).usage, { inputTokens: 30, outputTokens: 6 })
  assert.equal((await x.result).usageReliable, false)
  assert.deepEqual((await y.result).usage, { inputTokens: 120, outputTokens: 25 })
  assert.equal((await y.result).usageReliable, true)
})

test('a retired snapshot requires a distinct event ID to count as new growth', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const growth = { total: { inputTokens: 110, outputTokens: 22 }, last: { inputTokens: 10, outputTokens: 2 } }
  const reset = { inputTokens: 5, outputTokens: 1 }
  for (const lane of [x, y]) {
    lane.usage(100, 20)
    lane.emit('thread/tokenUsage/updated', { tokenUsage: growth })
    lane.emit('thread/tokenUsage/updated', { tokenUsage: { total: reset, last: reset } })
    lane.emit('thread/tokenUsage/updated', { tokenUsage: growth, eventId: lane === y ? 0 : undefined })
    lane.end('completed')
  }
  const replay = await x.result, fresh = await y.result
  assert.deepEqual(replay.usage, { inputTokens: 115, outputTokens: 23 })
  assert.equal(replay.usageReliable, false)
  assert.equal(charge(a.endpoint, replay).method, 'unconfirmed')
  assert.deepEqual(fresh.usage, { inputTokens: 220, outputTokens: 44 })
  assert.equal(fresh.usageReliable, true)
})

test('retired Codex totals match replays without optional counters but allow new growth', async (t) => {
  const { a, b } = fixture(t)
  const previousUsage = { inputTokens: 100, outputTokens: 20, reasoningOutputTokens: 0 }
  const [x, y] = await lanes(t, [{ ...a, session: 'x', previousUsage }, { ...b, session: 'y', previousUsage }])
  const total = { inputTokens: 110, outputTokens: 22 }, last = { inputTokens: 10, outputTokens: 2 }
  const reset = { inputTokens: 5, outputTokens: 1 }
  for (const lane of [x, y]) {
    lane.emit('thread/tokenUsage/updated', { tokenUsage: { total: { ...total, reasoningOutputTokens: 7 }, last } })
    lane.emit('thread/tokenUsage/updated', { tokenUsage: { total: reset, last: reset } })
    if (lane === x) lane.emit('thread/tokenUsage/updated', { tokenUsage: { total, last } })
    else lane.usage(111, 22)
    lane.end('completed')
  }
  const replay = await x.result, fresh = await y.result
  assert.equal(replay.usageReliable, false)
  assert.deepEqual(replay.usageCumulative, reset)
  assert.deepEqual(replay.usage, { inputTokens: 15, outputTokens: 3, reasoningOutputTokens: 7 })
  assert.equal(fresh.usageReliable, true)
  assert.deepEqual(fresh.usage, { inputTokens: 121, outputTokens: 24, reasoningOutputTokens: 7 })
})

test('only a distinct ID confirms a decrease matching an earlier active segment projection', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const total = { inputTokens: 100, outputTokens: 20 }
  const next = { inputTokens: 150, outputTokens: 30, reasoningOutputTokens: 8 }
  for (const lane of [x, y]) {
    const update = (id, total, last) =>
      lane.emit('thread/tokenUsage/updated', { eventId: lane === y ? id : undefined, tokenUsage: { total, last } })
    update(1, { ...total, reasoningOutputTokens: 7 })
    update(2, next)
    update(3, total, total)
    lane.end('completed')
  }
  const replay = await x.result, fresh = await y.result
  assert.equal(replay.usageReliable, false)
  assert.deepEqual(replay.usageCumulative, next)
  assert.deepEqual(replay.usage, next)
  assert.equal(fresh.usageReliable, true)
  assert.deepEqual(fresh.usage, { ...next, inputTokens: 250, outputTokens: 50 })
})

test('usage replays never double bill and event IDs survive resets', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const first = { inputTokens: 100, outputTokens: 20 }
  const next = { inputTokens: 150, outputTokens: 30 }
  const reset = { inputTokens: 5, outputTokens: 1 }
  for (const [eventId, total] of [[1, first], [2, next], [1, first], [3, reset], [2, next]]) {
    const last = total === next ? { inputTokens: 50, outputTokens: 10 } : total
    x.emit('thread/tokenUsage/updated', { eventId, tokenUsage: { total, last } })
  }
  for (const pair of [[100, 20], [150, 30], [100, 20]]) y.usage(...pair)
  for (const lane of [x, y]) lane.end('completed')
  assert.deepEqual((await x.result).usage, { inputTokens: 155, outputTokens: 31 })
  assert.equal((await x.result).usageReliable, true)
  assert.deepEqual((await y.result).usage, next)
  assert.equal((await y.result).usageReliable, false)
})

test('a confirmed reset restarts every counter and inconsistent totals prevent settlement', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  const before = { inputTokens: 100, outputTokens: 20, totalTokens: 120 }
  const after = { inputTokens: 10, outputTokens: 22, totalTokens: 32 }
  for (const total of [before, after])
    x.emit('thread/tokenUsage/updated', { tokenUsage: { total, last: total } })
  y.emit('thread/tokenUsage/updated', { tokenUsage: { total: { ...before, totalTokens: 125 } } })
  x.end('completed')
  y.end('completed')
  assert.deepEqual((await x.result).usage, { inputTokens: 110, outputTokens: 42, totalTokens: 152 })
  assert.equal((await x.result).usageReliable, true)
  assert.equal((await y.result).usageReliable, false)
})

test('Codex derives omitted totals for resume, confirmed resets and generation bounds', async (t) => {
  const { a, b } = fixture(t)
  const previousUsage = { inputTokens: 100, outputTokens: 20 }
  const last = { inputTokens: 10, outputTokens: 2 }
  const reset = { ...last, totalTokens: 12 }
  const total = { inputTokens: 110, outputTokens: 22, totalTokens: 132 }
  const [x, y] = await lanes(t, [a, { ...b, session: 'resume', previousUsage }])
  x.usage(100, 20)
  x.emit('thread/tokenUsage/updated', { tokenUsage: { total: reset, last: reset } })
  y.emit('thread/tokenUsage/updated', { tokenUsage: { total, last } })
  for (const [lane, expected] of [[x, total], [y, reset]]) {
    lane.end('completed')
    const out = await lane.result
    assert.equal(out.usageReliable, true)
    assert.deepEqual(out.usage, expected)
  }
  const next = { inputTokens: 110, outputTokens: 22 }
  for (const bad of [{ totalTokens: 50 }, { ...last, totalTokens: 11 }])
    assert.equal(await reliable(t, a, { total: previousUsage }, { total: next, last: bad }), false)
})

test('ID-less cumulative replays may add consistent derived totals', async (t) => {
  const { a } = fixture(t)
  const total = { inputTokens: 110, outputTokens: 22 }, last = { inputTokens: 10, outputTokens: 2 }
  const first = { total, last }
  const replay = { total: { ...total, totalTokens: 132 }, last }
  assert.equal(await reliable(t, a, first, replay, { total, last: { ...last, totalTokens: 12 } }), true)
  assert.equal(await reliable(t, a, first, { total: { ...total, totalTokens: 133 }, last }), false)
})

test('fresh input and output replace a stale optional totalTokens count', async (t) => {
  const { a, b, db, cfg } = fixture(t)
  const first = { total: { inputTokens: 70, outputTokens: 11, totalTokens: 81 } }
  const total = { inputTokens: 130, outputTokens: 211 }
  const next = { total, last: { inputTokens: 60, outputTokens: 200 } }
  const [x] = await lanes(t, [a])
  x.emit('thread/tokenUsage/updated', { tokenUsage: first })
  x.emit('item/agentMessage/delta', { itemId: 'f', delta: 'ok', phase: 'final_answer' })
  x.emit('thread/tokenUsage/updated', { tokenUsage: next })
  x.emit('item/completed', { item: { type: 'agentMessage', id: 'f', text: 'ok' } })
  x.end('completed')
  const out = await x.result
  assert.equal(out.usageReliable, true)
  assert.deepEqual(out.usage, total)
  assert.deepEqual(charge(a.endpoint, out), { amount: 341, method: 'metered' })
  db.finish(a, { ...out, verified: true }, cfg)
  assert.equal(db.task(a.task).phase, 'succeeded')
  const previousUsage = db.task(a.task).usage
  assert.deepEqual(previousUsage, { ...total, totalTokens: 341 })
  const [y] = await lanes(t, [{ ...b, session: out.session, previousUsage }])
  y.emit('thread/tokenUsage/updated', { tokenUsage: {
    total: { inputTokens: 135, outputTokens: 212, totalTokens: 347 },
  } })
  y.end('completed')
  const resumed = await y.result
  const reset = { inputTokens: 5, outputTokens: 1, totalTokens: 6 }
  assert.equal(resumed.usageReliable, true)
  assert.deepEqual(resumed.usage, reset)
  assert.equal(await reliable(t, b, first, { total, last: { ...next.last, totalTokens: 260 } }), true)
  assert.equal(await reliable(t, b, first, { total }, { total: reset, last: reset }), true)
  assert.equal(await reliable(t, b, first, next, { total: { ...total, totalTokens: 341 } }), true)
  assert.equal(await reliable(t, b, first, next, { total: { ...total, totalTokens: 342 } }), false)
})

test('an incomplete terminal total cannot settle with stale billable fields', async (t) => {
  const { a, b } = fixture(t)
  const [x, y] = await lanes(t, [a, b])
  x.emit('thread/tokenUsage/updated', { tokenUsage: { total: { inputTokens: 100, outputTokens: 20, totalTokens: 120 } } })
  for (const lane of [x, y]) {
    lane.emit('thread/tokenUsage/updated', { tokenUsage: {
      total: { inputTokens: 110, totalTokens: 140 }, last: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
    } })
    lane.end('completed')
    assert.equal((await lane.result).usageReliable, false)
  }
  assert.equal((await x.result).usageCumulative.outputTokens, 20)
})

async function reliable(t, job, ...snapshots) {
  const [lane] = await lanes(t, [job])
  for (const tokenUsage of snapshots) lane.emit('thread/tokenUsage/updated', { tokenUsage })
  lane.end('completed')
  return (await lane.result).usageReliable
}

test('fresh usage validates first and newly appearing counters against zero', async (t) => {
  const { a } = fixture(t)
  const total = { inputTokens: 12, outputTokens: 3 }
  const cached = { total: { ...total, cachedInputTokens: 1 }, last: { cachedInputTokens: 10 } }
  for (const frame of [cached, { total, last: { ...total, outputTokens: 12 } },
    { total: { ...total, totalTokens: 15 }, last: { totalTokens: 16 } },
    { total, last: { reasoningOutputTokens: 1 } }])
    assert.equal(await reliable(t, a, frame), false)
  assert.equal(await reliable(t, a, { total: { inputTokens: 1, outputTokens: 1 } }, cached), false)
})

test('an insufficient correction cannot settle a growth shortfall before a reset', async (t) => {
  const { a } = fixture(t)
  const frames = [
    { total: { inputTokens: 100, outputTokens: 20 } },
    { total: { inputTokens: 110, outputTokens: 25 }, last: { inputTokens: 15, outputTokens: 10 } },
    { total: { inputTokens: 115, outputTokens: 29 } },
  ]
  const reset = { inputTokens: 4, outputTokens: 1 }
  assert.equal(await reliable(t, a, ...frames), false)
  assert.equal(await reliable(t, a, ...frames, { total: reset, last: reset }), false)
  assert.equal(await reliable(t, a, ...frames, { total: { inputTokens: 115, outputTokens: 30 } }), true)
})

test('missing totals accumulate last-counter bounds until corrected in the same segment', async (t) => {
  const { a } = fixture(t)
  const before = { total: { inputTokens: 100, outputTokens: 20 } }
  const last = { inputTokens: 10, outputTokens: 10 }
  const short = { total: { inputTokens: 115, outputTokens: 25 } }
  const corrected = { total: { inputTokens: 115, outputTokens: 30 } }
  const reset = { inputTokens: 4, outputTokens: 1 }
  for (const frame of [{ total: { inputTokens: 110 }, last }, { last }]) {
    assert.equal(await reliable(t, a, before, frame, short), false)
    assert.equal(await reliable(t, a, before, frame, short, { total: reset, last: reset }), false)
    assert.equal(await reliable(t, a, before, frame, short, corrected), true)
    assert.equal(await reliable(t, a, before, frame, { ...corrected, last: { outputTokens: 1 } }), false)
  }
})

test('only a consistent total in the same segment can repair contradictory usage', async (t) => {
  const { a } = fixture(t)
  const before = { total: { inputTokens: 100, outputTokens: 20 } }
  const corrected = { total: { inputTokens: 120, outputTokens: 30, totalTokens: 150 } }
  const reset = { inputTokens: 4, outputTokens: 1 }
  for (const bad of [
    { total: { inputTokens: 110 }, last: { inputTokens: 10, outputTokens: 5 } },
    { total: { ...before.total, totalTokens: 125 } },
    { total: { inputTokens: 110, outputTokens: 25 }, last: { inputTokens: 10, outputTokens: 10 } },
  ]) {
    assert.equal(await reliable(t, a, before, bad), false)
    assert.equal(await reliable(t, a, before, bad, { total: reset, last: reset }), false)
    assert.equal(await reliable(t, a, before, bad, corrected), true)
  }
})

test('cached inputs require fresh counters bounded by both session and attempt input', async (t) => {
  const { a } = fixture(t)
  const before = { inputTokens: 100, outputTokens: 20, cachedInputTokens: 5 }
  const total = { inputTokens: 110, outputTokens: 25 }
  const missing = { total: { inputTokens: 120, outputTokens: 30 } }
  const fresh = { total: { inputTokens: 125, outputTokens: 32, cachedInputTokens: 10 } }
  for (const updates of [[{ total: before }, { total }], [{ total, last: { cachedInputTokens: 5 } }]]) {
    assert.equal(await reliable(t, a, ...updates, missing), false)
    assert.equal(await reliable(t, a, ...updates, missing, fresh), true)
  }
  const reset = { inputTokens: 2, outputTokens: 1, cachedInputTokens: 3 }
  assert.equal(await reliable(t, a, { total: before }, { total: reset, last: reset }), false)
  const resumed = { ...a, session: 'resume', previousUsage: before }
  assert.equal(await reliable(t, resumed, { total: { ...before, inputTokens: 101, cachedInputTokens: 7 } }), false)
})

test('malformed error and usage scopes flag only the affected lanes and invalidate lost usage', async (t) => {
  const { a, b } = fixture(t)
  for (const method of ['error', 'thread/tokenUsage/updated']) {
    for (const scope of [{ threadId: 42 }, { item: { threadId: 's1' } }, { turnId: '' }, { item: { turnId: 'other' } }]) {
      const [x, y] = await lanes(t, [a, b])
      x.emit(method, { ...scope, error: { code: 'EPIPE' }, tokenUsage: { last: { inputTokens: 5 } } })
      for (const lane of [x, y]) {
        lane.usage(10, 2)
        lane.end('failed', { status: 429 })
        const out = await lane.result
        const affected = lane === x || scope.threadId !== undefined || scope.item?.threadId !== undefined
        assert.equal(!!out.uncertain, affected)
        if (affected) assert.match(out.externalEvidence, /Unattributed/)
        assert.equal(out.usageReliable, !affected || method === 'error')
      }
    }
  }
})

test('unattributed tool activity leaves no replayable lane', async (t) => {
  const { a, b } = fixture(t)
  const missing = { threadId: undefined, turnId: undefined }
  for (const scope of [missing, { ...missing, item: { type: 'mcpToolCall' } }, { threadId: 42 },
    { threadId: '' }, { thread: { id: 's1' } }, { threadId: undefined, thread: { id: 42 } }]) {
    const active = await lanes(t, [a, b])
    active[0].emit(scope.item ? 'item/started' : 'webSearch/started', scope)
    for (const lane of active) {
      lane.usage(10, 2)
      lane.end('interrupted')
      const out = await lane.result
      assert.ok(out.uncertain && out.possiblyExternal)
      assert.match(out.externalEvidence, /Unattributed/)
    }
  }
})

test('malformed turns flag only their thread and valid foreign turns stay isolated', async (t) => {
  const { a, b } = fixture(t)
  for (const scope of [{ turnId: 42 }, { turnId: '' }, { turn: { id: 'other' } }]) {
    const [x, y] = await lanes(t, [a, b])
    x.emit('webSearch/started', scope)
    y.emit('webSearch/started', { turnId: 'other' })
    x.end('interrupted')
    y.end('interrupted')
    assert.match((await x.result).externalEvidence, /Unattributed/)
    assert.equal((await y.result).possiblyExternal, false)
  }
})

test('a verified completion without usage can retry after cost review', async (t) => {
  const { a, db, cfg } = fixture(t)
  const [x] = await lanes(t, [a])
  x.emit('item/completed', { item: { type: 'agentMessage', text: 'ok' } })
  x.end('completed')
  db.finish(a, { ...await x.result, verified: true }, cfg)
  assert.equal(db.task(a.task).phase, 'blocked')
  assert.equal(db.health()[0].fault, 'cost_review')
  db.receipt(a.attempt, 12)
  assert.deepEqual(db.health(), [])
  db.control({ op: 'retry', target: a.run, epoch: 1, key: 'retry' })
  assert.equal(db.task(a.task).phase, 'queued')
})

test('reconciliation supplies a reason when uncertainty is the only evidence', (t) => {
  const { a, db, cfg } = fixture(t)
  db.finish(a, { answer: '', uncertain: true, measuredMicroUsd: 12 }, cfg)
  assert.equal(db.task(a.task).phase, 'reconcile')
  assert.equal(db.task(a.task).reason, 'Uncertain execution outcome')
})

for (const cause of ['deadline_exceeded', 'engine_interrupted', 'user_cancelled', 'host_lost', 'fault', 'uncertain']) {
  test('unconfirmed billing still reconciles on ' + cause, (t) => {
    const { a, db, cfg } = fixture(t)
    const stop = cause === 'fault' ? { fault: 'limit' } : cause === 'uncertain' ? { uncertain: true }
      : { stopReason: cause }
    db.finish(a, { answer: '', turnCompleted: true, ...stop }, cfg)
    assert.equal(db.task(a.task).phase, 'reconcile')
    assert.match(db.task(a.task).reason, /Unconfirmed billing/)
  })
}
