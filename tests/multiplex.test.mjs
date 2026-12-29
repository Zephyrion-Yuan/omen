import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { PassThrough } from 'node:stream'
import { setImmediate as tick } from 'node:timers/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { mkdtempSync, realpathSync, rmSync } from 'node:fs'
const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-mux-')))
after(() => rmSync(root, { recursive: true, force: true }))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'config')
const { CodexMux } = await import('../dist/adapters/codex-mux.js')
const { OpenCodeMux } = await import('../dist/adapters/opencode-mux.js')
const { domain, layout } = await import('../dist/pool.js')
const { config, requests, endpoint } = await import('../dist/types.js')
const { Store } = await import('../dist/storage/store.js')
const { initial, Router } = await import('../dist/registry.js')
const { Admission } = await import('../dist/admission.js')
const { openCode, rules } = await import('../dist/adapters/engines.js')
const ep = endpoint.parse({
  engine: 'codex',
  provider: 'p',
  model: 'm',
  groups: ['g'],
  enabled: true,
  tier: 3,
  caps: ['read'],
  pool: 'sol',
})
const repo = {
  path: root,
  network: true,
  write: true,
  sources: ['x'],
  verify: ['true'],
  warmMs: 5000,
}
const ro = { path: root, identity: 'a', writer: false, kind: 'reader' }
const job = {
  attempt: 'a',
  goal: 'probe',
  source: 'x',
  endpoint: ep,
  workspace: ro,
  repo,
  generation: 'one',
  memoryMiB: 384,
}
const defaults = initial().admission
test('host placement separates trust, generations, workspaces and all exclusive operations', () => {
  assert.deepEqual(defaults.maxMux, { codex: 8, opencode: 8, agy: 8, gemini: 8 })
  assert.equal(layout(job, defaults).width, 8)
  for (const change of [
    { source: 'y' },
    { generation: 'two' },
    { workspace: { ...ro, identity: 'b' } },
    { endpoint: { ...ep, account: 'secondary' } },
    { endpoint: { ...ep, effort: 'high' } },
    { repo: { ...repo, accountScope: 'isolated' } },
    { repo: { ...repo, network: false } },
    { repo: { ...repo, toolDirs: ['/usr/bin'] } },
  ])
    assert.notEqual(domain(job), domain({ ...job, ...change }))
  for (const change of [
    { workspace: { ...ro, writer: true } },
    { session: 'resume' },
    { resumeFrom: 'previous' },
  ]) {
    const j = { ...job, ...change }
    assert.equal(layout(j, defaults).width, 1)
    assert.notEqual(layout(j, defaults).key, layout({ ...j, attempt: 'b' }, defaults).key)
  }
  for (const maxMux of [{ agy: 65 }, { codex: 65 }, { opencode: 0 }])
    assert.throws(() => config.parse({ ...initial(), admission: { maxMux } }))
})
test('128 logical slots pack by host, including incremental charging in one transaction', () => {
  const cfg = initial()
  cfg.repos.test = repo
  cfg.sources.x = ep
  Object.assign(cfg.admission, {
    maxColdStarts: 1,
    workerBudgetMiB: 384 + 7 * 12,
    initialWindow: 128,
  })
  const r = new Router(cfg),
    db = new Store(':memory:')
  const batch = Array.from({ length: 10 }, (_, i) => ({
    task: db.submit(
      requests.run.parse({ goal: 'inspect', repo: 'test', key: 't' + i, model: 'x' }),
      r,
    ).task,
    work: ro,
  }))
  const lanes = db.admit(batch, r, new Admission(cfg.admission, [], 20000))
  assert.equal(lanes.length, 8)
  assert.equal(db.hosts().length, 1)
  assert.equal(new Set(lanes.map((j) => j.hostId)).size, 1)
  assert.equal(db.hosts()[0].used, 8)
  db.finish(lanes[0], { answer: 'ok', verified: true }, cfg)
  const replacement = db.admit(
    batch.slice(8),
    r,
    new Admission(
      cfg.admission,
      [{ reserved: 384 + 6 * 12, measured: 301, starting: true, writer: false }],
      20000,
    ),
  )
  assert.equal(replacement[0].hostId, lanes[0].hostId)
  db.exec("UPDATE hosts SET state='draining'")
  db.finish(lanes[1], { answer: '', fault: 'host_lost', uncertain: true }, cfg)
  assert.equal(db.task(lanes[1].task).phase, 'reconcile')
  assert.equal(
    db.admit(
      batch.slice(9),
      r,
      new Admission(
        cfg.admission,
        [{ reserved: 456, measured: 301, starting: false, writer: false }],
        20000,
      ),
    ).length,
    0,
  )
  db.db.close()
})
test('one Codex reader routes out-of-order RPCs, usage, quotas, approval and interrupt by turn', async () => {
  const stdin = new PassThrough(),
    stdout = new PassThrough()
  const input = [],
    seen = [[], [], []]
  const answers = ['x'.repeat(5 * 1024 * 1024), 'answer1', 'answer2']
  stdin.on('data', (b) => input.push(JSON.parse(b)))
  const mux = new CodexMux({ stdin, stdout })
  const send = (x) => stdout.write(JSON.stringify(x) + '\n')
  const jobs = seen.map((events, i) =>
    mux.run({ ...job, attempt: 'a' + i }, (event) => events.push(event)),
  )
  assert.equal(input.length, 1)
  send({ id: 1, result: {} })
  await tick()
  const starts = input.filter((x) => x.method === 'thread/start')
  for (const i of [2, 0, 1])
    send({
      id: starts[i].id,
      result: {
        thread: { id: 's' + i },
        cwd: '/work',
        model: 'm',
        approvalPolicy: 'never',
        activePermissionProfile: { id: 'omen-reader', extends: ':read-only' },
        sandbox: {
          type: 'workspaceWrite',
          networkAccess: false,
          excludeSlashTmp: true,
          excludeTmpdirEnvVar: true,
          writableRoots: ['/tmp/target', '/tmp/pip-cache', '/tmp/omen-cache'],
        },
      },
    })
  await tick()
  const turns = input.filter((x) => x.method === 'turn/start')
  for (const t of turns.reverse())
    send({ id: t.id, result: { turn: { id: 't' + t.params.threadId[1] } } })
  await tick()
  mux.cancel('a1')
  const stop = input.find((x) => x.method === 'turn/interrupt')
  assert.deepEqual(stop.params, { threadId: 's1', turnId: 't1' })
  assert.deepEqual(
    input.filter((x) => x.id).map((x) => x.id),
    [1, 2, 3, 4, 5, 6, 7, 8],
  )
  send({ id: stop.id, result: {} })
  send({
    id: 20,
    method: 'item/permissions/requestApproval',
    params: { threadId: 's2', turnId: 't2' },
  })
  for (const i of [2, 1, 0]) {
    const push = (method, p) =>
      send({ method, params: { threadId: 's' + i, turnId: 't' + i, ...p } })
    push('thread/tokenUsage/updated', { tokenUsage: { last: { inputTokens: 100 + i } } })
    push('account/rateLimits/updated', { rateLimits: { primary: { usedPercent: i } } })
    push('item/completed', { item: { type: 'agentMessage', text: answers[i] } })
    push('item/completed', { turnId: 'stale', item: { type: 'agentMessage', text: 'wrong' } })
    push('turn/completed', { turn: { id: 't' + i, status: i === 1 ? 'interrupted' : 'completed' } })
  }
  const results = await Promise.all(jobs)
  assert.deepEqual(
    results.map((j) => j.fault),
    [undefined, 'task', 'policy'],
  )
  results.forEach((j, i) => {
    assert.equal(j.answer, answers[i])
    assert.equal(j.quota.remaining, 100 - i)
    assert.equal(j.usage.inputTokens, 100 + i)
    assert.ok(seen[i].every((x) => x.params.threadId === 's' + i))
  })
  stdout.end()
})

function openCodeStream(t) {
  let stream
  const body = new ReadableStream({
    start(controller) {
      stream = controller
    },
  })
  t.mock.method(global, 'fetch', async () => new Response(body))
  const failures = []
  const mux = new OpenCodeMux('http://localhost', {}, (reason) => failures.push(reason))
  t.after(() => {
    mux.close()
    stream.close()
  })
  return { mux, stream, failures }
}

test('R7b-P2-02: coalesced OpenCode events over 16e6 characters keep the shared stream open', async (t) => {
  const { mux, stream, failures } = openCodeStream(t)
  const seen = []
  for (const sid of ['s0', 's1']) {
    await mux.subscribe('attempt-' + sid, sid, (event) => {
      seen.push([sid, event.type, event.data?.delta?.length])
    })
  }
  const record = (sessionID, delta) =>
    'data: ' + JSON.stringify({ type: 'message.part.updated', data: { sessionID, delta } }) + '\n\n'
  const size = 16e6 - record('s0', '').length
  const chunk = record('s0', 'x'.repeat(size)) + record('s1', 'ok')
  assert.ok(chunk.length > 16e6)
  const next = record('s0', 'next')
  stream.enqueue(Buffer.from(chunk + next.slice(0, 10)))
  await tick()
  stream.enqueue(Buffer.from(next.slice(10)))
  await tick()
  assert.deepEqual(failures, [])
  assert.deepEqual(seen, [
    ['s0', 'message.part.updated', size],
    ['s1', 'message.part.updated', 2],
    ['s0', 'message.part.updated', 4],
  ])
})

for (const kind of ['complete', 'incomplete']) {
  test(`R7b-P2-02: an oversized ${kind} OpenCode line closes the stream`, async (t) => {
    const { mux, stream, failures } = openCodeStream(t)
    const seen = []
    await mux.subscribe('a', 's0', (event) => seen.push(event.type))
    const chunk = Buffer.alloc(16e6, ' ')
    if (kind === 'complete') chunk.write('\n\n', chunk.length - 2)
    stream.enqueue(Buffer.from('data: {"type":"large","sessionID":"s0"}'))
    stream.enqueue(chunk)
    await tick()
    assert.deepEqual(failures, ['OpenCode event stream closed'])
    assert.deepEqual(seen, ['omen.stream.closed'])
  })
}

test('one SSE subscription, interleaved permission failure and cancellation are session-local', async (t) => {
  const old = global.fetch
  let stream,
    subscriptions = 0,
    prompts = 0,
    ids = 0
  const sessions = new Map(),
    interrupted = []
  const emit = (id, type, data = {}) =>
    stream.enqueue(
      new TextEncoder().encode(
        'data: ' + JSON.stringify({ type, data: { sessionID: id, ...data } }) + '\n\n',
      ),
    )
  global.fetch = async (url, options) => {
    if (url.endsWith('/event')) {
      subscriptions++
      return new Response(
        new ReadableStream({
          start(c) {
            stream = c
          },
        }),
      )
    }
    if (url.endsWith('/session')) {
      const id = 's' + ids++,
        session = { ...JSON.parse(options.body), id }
      sessions.set(id, session)
      return Response.json({ data: session })
    }
    const [id, cmd] = url.split('/session/')[1].split('/')
    if (cmd === 'prompt') {
      prompts++
      return Response.json({})
    }
    if (cmd === 'interrupt') {
      interrupted.push(id)
      emit(id, 'session.execution.interrupted')
      return Response.json({})
    }
    if (cmd === 'message')
      return Response.json({
        data:
          prompts === 4
            ? [
                {
                  id: 'r' + id,
                  type: 'assistant',
                  finish: 'stop',
                  model: sessions.get(id).model,
                  content: [{ type: 'text', text: id }],
                },
              ]
            : [],
      })
    return Response.json({ data: sessions.get(id) })
  }
  const base = 'http://localhost',
    mux = new OpenCodeMux(base, {})
  t.after(() => {
    global.fetch = old
    mux.close()
    stream.close()
  })
  const ctrl = new AbortController()
  const delta = 'x'.repeat(5 * 1024 * 1024)
  const deltas = []
  const jobs = [0, 1, 2, 3].map((i) =>
    openCode(
      { ...job, attempt: 'a' + i, endpoint: { ...ep, engine: 'opencode' } },
      (event) => {
        if (event.type === 'message.part.updated') deltas.push([i, event.data.delta])
      },
      base,
      'secret',
      '/work',
      mux,
      i === 1 ? ctrl.signal : undefined,
    ),
  )
  await tick()
  assert.equal(prompts, 4)
  assert.equal(subscriptions, 1)
  assert.ok(sessions.get('s0').permissions.length >= rules(false).length)
  emit('s0', 'message.part.updated', { delta })
  ctrl.abort()
  emit('s3', 'permission.asked')
  emit('s2', 'session.tool.failed', { error: { type: 'permission.rejected' } })
  emit('s2', 'session.execution.succeeded')
  emit('s0', 'session.execution.succeeded')
  const result = await Promise.all(jobs)
  assert.deepEqual(
    result.map((r) => r.fault),
    [undefined, 'task', 'policy', 'policy'],
  )
  assert.equal(result[0].answer, 's0')
  assert.deepEqual(deltas, [[0, delta]])
  assert.deepEqual(interrupted, ['s1', 's3'])
})
test('schema 2 to 3 preserves run IDs and old durable attempts without inventing a host', () => {
  const file = join(root, 'upgrade.db'),
    cfg = initial()
  cfg.sources.x = ep
  cfg.repos.test = repo
  const router = new Router(cfg),
    before = new Store(file)
  const spec = requests.run.parse({ key: 'resume-old', repo: 'test', goal: 'read', model: 'x' })
  const saved = before.submit(spec, router)
  const [j] = before.admit([{ task: saved.task, work: ro }], router)
  before.db.exec(
    'DROP TRIGGER release_lane; DROP TABLE host_attempts; DROP TABLE hosts; PRAGMA user_version=2',
  )
  before.db.close()
  const after = new Store(file)
  assert.deepEqual(after.submit(spec, router), saved)
  assert.equal(after.row('PRAGMA user_version').user_version, 17)
  assert.equal(after.outstanding()[0].job.attempt, j.attempt)
  assert.equal(after.hosts().length, 0)
  after.finish(j, { answer: 'old result', verified: true }, cfg)
  assert.equal(after.task(j.task).phase, 'succeeded')
  assert.equal(after.row('SELECT count(*) AS n FROM leases').n, 0)
  after.db.close()
})

test('Agy packs compatible lanes and refunds pre-prompt auth failures before rerouting', (t) => {
  const cfg = initial()
  cfg.repos.test = { ...repo, sources: ['x', 'y'] }
  cfg.sources.x = { ...ep, engine: 'agy', priority: 1 }
  cfg.sources.y = { ...ep, engine: 'agy', account: 'second', priority: 2 }
  const router = new Router(cfg)
  const db = new Store(':memory:')
  t.after(() => db.db.close())
  const tasks = Array.from({ length: 9 }, (_, i) => {
    const req = requests.run.parse({ goal: 'inspect', repo: 'test', key: 'agy-' + i, model: 'sol' })
    return { task: db.submit(req, router).task, work: ro }
  })
  Object.assign(cfg.admission, { initialWindow: 16, maxColdStarts: 1, workerMaxMiB: 512 + 7 * 64 })
  const lanes = db.admit(tasks, router, new Admission(cfg.admission, [], 20000))
  assert.equal(lanes.length, 8)
  assert.equal(db.hosts().length, 1)
  assert.equal(db.hosts()[0].extra, 64)
  assert.equal(db.hosts()[0].used, 8)
  assert.equal(lanes[0].hostLimitMiB, 960)
  assert.equal(lanes[0].source, 'x')
  db.finish(
    lanes[0],
    { answer: '', fault: 'auth', prepareFailed: true, reason: 'Authentication required' },
    cfg,
  )
  assert.equal(db.task(tasks[0].task).phase, 'queued')
  assert.equal(db.row('SELECT count(*) AS n FROM charges').n, 0)
  assert.equal(db.row('SELECT sum(spent) AS n FROM funds').n, 0)
  const [retry] = db.admit([tasks[0]], router, new Admission(cfg.admission, [], 20000))
  assert.equal(retry.source, 'y')
})
