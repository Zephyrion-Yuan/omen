import test from 'node:test'
import assert from 'node:assert/strict'
import { setImmediate as tick, setTimeout as sleep } from 'node:timers/promises'
import { mkdtempSync, rmSync, mkdirSync, realpathSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { tmpdir } from 'node:os'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { Client as MCP } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'

const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-wait-')))
test.after(() => rmSync(root, { recursive: true, force: true }))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'config')
process.env.OMEN_SUPERVISION = 'process'
delete process.env.OMEN_SOCKET
const { Store } = await import('../dist/storage/store.js')
const { initial, init, save, Router } = await import('../dist/registry.js')
const { requests, endpoint } = await import('../dist/types.js')
const { WaitHub, queryBatch } = await import('../dist/wait.js')
const { Client } = await import('../dist/ipc.js')
const { SerialWaits } = await import('../dist/serial-wait.js')
const parse = (a) => requests.wait.parse(a)
const cfg = initial()
const path = join(root, 'repo')
mkdirSync(path)
cfg.repos.demo = { path, network: false, sources: ['offline'], write: false }
cfg.sources.offline = endpoint.parse({
  engine: 'codex',
  provider: 'demo',
  model: 'mock',
  pool: 'sol',
  tier: 3,
  caps: ['code'],
  enabled: true,
  groups: ['test'],
})
cfg.admission.hostReserveMiB = 1048576
const router = new Router(cfg)
const spec = (key) => ({ key, goal: 'noop', repo: 'demo', model: 'offline' })
function fixture(t, file = ':memory:') {
  const db = new Store(file)
  const responses = new Map()
  const hub = new WaitHub(db, (id, result, error) => {
    assert(!responses.has(id))
    responses.set(id, error ?? result)
  })
  db.onEvent = (run) => hub.notify(run)
  t.after(() => {
    if (db.db.isOpen) db.db.close()
  })
  const submit = (key, count = 1) =>
    db.submit(
      requests.run.parse({
        ...spec(key),
        nodes: Array.from({ length: count }, (_, i) => ({
          id: 'n' + i,
          goal: 'test',
          role: 'core_coder',
        })),
      }),
      router,
    )
  const done = (task, phase = 'succeeded') =>
    db.tx(() => db.persist({ ...db.task(task), summary: 'done' }, phase))
  const wait = (id, q) => hub.wait(id, parse(q))
  return { db, hub, responses, submit, done, wait }
}

test('wait sets reject mixed, invalid and future cursors; single waits keep old defaults', (t) => {
  const { wait, submit, responses, hub } = fixture(t)
  const a = submit('a')
  for (const bad of [
    { runs: [] },
    { runs: [a.run, a.run] },
    { runs: [a.run], run: a.run },
    { runs: [a.run], key: 'a' },
    { runs: [a.run], after: 0 },
    { runs: [a.run], targets: [] },
    { runs: [a.run], cursors: { bad: 1 } },
    { runs: [a.run], ms: 600001 },
    { runs: ['a'], cursors: { a: -1 } },
    { runs: Array.from({ length: 257 }, (_, i) => 'r' + i) },
  ])
    assert.throws(() => parse(bad))
  assert.equal(parse({ runs: [a.run] }).ms, 120000)
  assert.equal(parse({ run: a.run }).ms, 0)
  assert.throws(() => wait('bad', { runs: [a.run, 'missing'] }), /Unknown run/)
  assert.throws(
    () => wait('future', { runs: [a.run], cursors: { [a.run]: a.seq + 1 } }),
    /Future cursor/,
  )
  assert.equal(hub.metrics().active, 0)
  wait('list', {})
  assert.equal(responses.get('list').runs[0].id, a.run)
  wait('key', { key: 'a' })
  assert.equal(responses.get('key').run, a.run)
  wait('missing', { key: 'missing' })
  assert.equal(responses.get('missing').found, false)
})

test('wake on first finish, coalesce simultaneous results, resume cursors across restart', async (t) => {
  const file = join(root, 'cursor.db')
  const { db, submit, wait, done, hub, responses } = fixture(t, file)
  const a = submit('a', 2),
    b = submit('b'),
    c = submit('c')
  const [first, second] = db.all(a.run)
  const q = { runs: [a.run, b.run, c.run], ms: 1000 }
  wait('any', q)
  wait('all', { ...q, mode: 'all' })
  wait('single', { key: 'b', ms: 1000 })
  const unobserved = submit('other')
  done(unobserved.task)
  await tick()
  assert.equal(responses.size, 0)
  assert.throws(
    () =>
      db.tx(() => {
        done(c.task)
        throw Error('rollback')
      }),
    /rollback/,
  )
  await tick()
  assert.equal(responses.size, 0)
  db.tx(() => {
    done(b.task)
    done(first.id, 'failed')
  })
  await tick()
  const out = responses.get('any')
  assert.equal(out.complete, false)
  assert.deepEqual(
    out.ready.map((x) => x.task),
    [b.task, first.id],
  )
  assert.equal(out.ready[1].state, 'failed')
  assert.equal(out.ready[0].summary, 'done')
  assert.deepEqual(out.next.runs.sort(), [a.run, c.run].sort())
  assert.equal(responses.get('single').complete, true)
  assert.equal(hub.metrics().active, 1)
  hub.abort('all')
  assert.equal(hub.metrics().watchedRuns, 0)
  if (db.db.isOpen) db.db.close()
  const next = fixture(t, file)
  next.db.event(next.db.task(first.id), 'adopt')
  next.wait('continued', out.next)
  await tick()
  assert.equal(next.responses.size, 0)
  next.done(second.id)
  await tick()
  assert.deepEqual(
    next.responses.get('continued').ready.map((x) => x.task),
    [second.id],
  )
  next.done(c.task)
  next.wait('last', next.responses.get('continued').next)
  assert.equal(next.responses.get('last').complete, true)
  assert.deepEqual(
    next.responses.get('last').ready.map((x) => x.task),
    [c.task],
  )
  assert.equal(next.hub.metrics().batchDeliveryAgeMs.samples, 2)
})

test('one deadline for the entire wait set, partial timeout, and no pending subscription after abort', async (t) => {
  const { submit, wait, done, hub, responses } = fixture(t)
  const a = submit('a'),
    b = submit('b')
  const q = { runs: [a.run, b.run], ms: 40 }
  wait('empty', q)
  await sleep(70)
  assert.equal(responses.get('empty').expired, true)
  assert.deepEqual(responses.get('empty').ready, [])
  wait('abort', q)
  hub.abort('abort')
  wait('all', { ...q, mode: 'all' })
  done(b.task, 'blocked')
  await tick()
  assert(!responses.has('all'))
  await sleep(70)
  assert.equal(responses.get('all').expired, true)
  assert.equal(responses.get('all').ready[0].state, 'blocked')
  assert.deepEqual(responses.get('all').next.runs, [a.run])
  assert.equal(hub.metrics().emptyExpired, 1)
  assert.equal(hub.metrics().cancelled, 1)
  assert.equal(hub.metrics().active, 0)
  done(a.task)
  await tick()
  assert(!responses.has('abort'))
  wait('done', { ...q, mode: 'all' })
  assert.equal(responses.get('done').complete, true)
  assert.equal(responses.get('done').ready.length, 2)
})

test('bounded pages never skip or replay interleaved terminal events', (t) => {
  const { db, submit, done } = fixture(t)
  const runs = [submit('manyA', 40).run, submit('manyB', 40).run]
  const lists = runs.map((r) => db.all(r))
  const tasks = lists[0].flatMap((a, i) => [a, lists[1][i]])
  for (const task of tasks) done(task.id)
  const ids = []
  let q = { runs, mode: 'all' }
  do {
    const page = queryBatch(db, parse(q))
    assert.ok(page.ready.length <= 32)
    ids.push(...page.ready.map((y) => y.task))
    assert.equal(page.complete, !page.next)
    q = page.next
  } while (q)
  assert.deepEqual(
    ids,
    tasks.map((x) => x.id),
  )
})

test('all-mode pagination drains once and then blocks again', async (t) => {
  const { db, submit, done, wait, responses } = fixture(t)
  const many = submit('page', 36)
  const tasks = db.all(many.run)
  for (const task of tasks.slice(0, -1)) done(task.id)
  wait('a', { runs: [many.run], mode: 'all', ms: 20 })
  await sleep(60)
  const a = responses.get('a')
  assert(a.more && a.expired && !a.complete)
  assert.equal(a.next.ms, 0)
  wait('b', a.next)
  const b = responses.get('b')
  assert.equal(b.ready.length, 3)
  assert(b.next.ms > 0)
  wait('c', b.next)
  assert(!responses.has('c'))
  done(tasks.at(-1).id)
  await tick()
  assert.equal(responses.get('c').ready[0].task, tasks.at(-1).id)
})

test('fan-out delivers to overlapping subscribers without scanning on progress', async (t) => {
  const { db, submit, done, hub, wait, responses } = fixture(t)
  const runs = Array.from({ length: 100 }, (_, i) => submit('watch' + i))
  const ids = runs.map((x) => x.run)
  wait('first', { runs: ids })
  wait('second', { runs: ids.slice(40) })
  wait('other', { runs: ids.slice(0, 10) })
  const rows = db.rows.bind(db)
  let reads = 0
  db.rows = (sql, ...a) => {
    if (sql.includes('WITH hits')) reads++
    return rows(sql, ...a)
  }
  db.event(db.task(runs[42].task), 'warm_turn')
  await tick()
  assert.equal(reads, 0)
  done(runs[42].task)
  await tick()
  assert.equal(reads, 2)
  assert.equal(responses.get('first').ready[0].run, runs[42].run)
  assert.equal(responses.get('second').ready[0].run, runs[42].run)
  assert(!responses.has('other'))
  hub.abort('other')
  assert.equal(hub.metrics().watchedRuns, 0)
})

test('Agy avoids serial sibling waits, scopes by repo and never consumes a hinted result', async () => {
  let now = 0
  const calls = []
  let completed = false
  const bridge = new SerialWaits(
    {
      async call(op, a) {
        calls.push(a)
        if (a.runs) {
          completed = true
          return { ready: [{ run: 'b', seq: 4 }] }
        }
        return {
          run: a.run,
          seq: 4,
          complete: completed && a.run === 'b',
          ready: completed && a.run === 'b' ? [{ task: 'fast' }] : [],
        }
      },
    },
    () => now,
  )
  for (const id of ['a', 'b', 'c', 'd'])
    bridge.remember(id === 'd' ? 'other' : 'repo', id, { run: id, state: 'queued', seq: 1 })
  const wait = (run, extra = {}) => bridge.wait(parse({ run, ms: 90000, ...extra }))
  const first = await wait('a')
  assert.deepEqual(first.alsoReady, ['b'])
  assert.equal(first.yielded, true)
  assert.deepEqual(first.ready, [])
  assert.deepEqual(calls.find((x) => x.runs).runs, ['a', 'b', 'c'])
  assert.equal((await wait('b')).ready[0].task, 'fast')
  assert.equal((await wait('c')).yielded, true)
  assert.equal(calls.filter((x) => x.ms > 0).length, 1)
  now += 2000
  await wait('d')
  assert.equal(calls.at(-1).ms, 90000)
  await wait('a', { mode: 'all' })
  assert.equal(calls.at(-1).mode, 'all')
  await wait('a', { targets: ['node'] })
  assert.deepEqual(calls.at(-1).targets, ['node'])
})

test('async iterator skips empty deadlines and respects consumer backpressure', async () => {
  const client = new Client()
  let calls = 0
  client.call = async (op, q) => {
    calls++
    if (calls === 1) return { expired: true, ready: [], next: q }
    if (calls === 2) return { ready: [{ run: 'a' }], next: { runs: ['b'] } }
    assert.deepEqual(q.runs, ['b'])
    return { ready: [{ run: 'b' }], complete: true }
  }
  const stream = client.watchRuns(['a', 'b'])
  assert.equal((await stream.next()).value.ready[0].run, 'a')
  await tick()
  assert.equal(calls, 2)
  assert.equal((await stream.next()).value.ready[0].run, 'b')
  assert.equal((await stream.next()).done, true)
})

test(
  'MCP to daemon: a fast result overtakes slow peers and sequential waits share one deadline',
  { timeout: 20000 },
  async (t) => {
    save(init(), cfg)
    const daemon = spawn(process.execPath, ['dist/daemon.js'], {
      stdio: ['ignore', 'pipe', 'inherit'],
    })
    const cli = new MCP({ name: 'antigravity-client', version: 'test' })
    const operator = new Client(true)
    t.after(async () => {
      operator.close()
      await cli.close()
      if (daemon.exitCode === null) {
        daemon.kill()
        await once(daemon, 'exit')
      }
    })
    await Promise.race([
      once(daemon.stdout, 'data'),
      once(daemon, 'exit').then(() => {
        throw Error('daemon stopped')
      }),
    ])
    await cli.connect(
      new StdioClientTransport({
        command: process.execPath,
        args: [resolve('dist/mcp.js')],
        env: process.env,
      }),
    )
    const call = async (op, args) => {
      const res = await cli.callTool({ name: 'omen_' + op, arguments: args })
      assert(!res.isError, res.content[0].text)
      return JSON.parse(res.content[0].text)
    }
    const launch = async (name) => (await call('run', spec(name))).run
    const cancel = async (run) =>
      call('control', { op: 'cancel', target: run, epoch: 1, key: 'cancel-' + run })
    const runs = await Promise.all(['left', 'right', 'third', 'fourth'].map(launch))
    const began = performance.now()
    for (const run of runs) assert.equal((await call('wait', { run, ms: 500 })).complete, false)
    const serial = performance.now() - began
    assert(serial < 1500, 'should not stack four 500 ms timeouts')
    const pending = call('wait', { runs, ms: 6000 })
    await sleep(100)
    const from = performance.now()
    await cancel(runs[2])
    const page = await pending
    assert.deepEqual(
      page.ready.map((x) => x.run),
      [runs[2]],
    )
    assert.equal(page.ready[0].state, 'cancelled')
    assert.equal(page.next.runs.length, 3)
    const latency = performance.now() - from
    assert(latency < 3000)
    console.log(
      'four sequential waits (500ms each):',
      Math.round(serial),
      'ms, fast result:',
      Math.round(latency),
      'ms',
    )
    // Agy may still send a whole turn of single-run waits in order. Even the
    // first call for a slow peer must wake on a different run's result.
    const legacy = call('wait', { key: 'left', ms: 5000 })
    await sleep(100)
    const signalAt = performance.now()
    await cancel(runs[3])
    const hint = await legacy
    assert.deepEqual(hint.alsoReady, [runs[3]])
    assert.deepEqual(hint.ready, [])
    assert.equal(hint.yielded, true)
    const justFinished = await call('wait', { run: runs[3], ms: 5000 })
    assert.equal(justFinished.state, 'cancelled')
    const slow = await call('wait', { run: runs[1], ms: 5000 })
    assert.equal(slow.yielded, true)
    const elapsed = performance.now() - signalAt
    assert(elapsed < 2500)
    console.log('legacy fast peer plus trailing slow wait:', Math.round(elapsed), 'ms')
    const ctrl = new AbortController()
    const waiting = operator.call('wait', { runs: [runs[0], runs[1]], ms: 5000 }, ctrl.signal)
    await sleep(30)
    ctrl.abort()
    await assert.rejects(waiting, /cancel/i)
    const usage = await operator.call('usage')
    assert.equal(usage.metrics.waits.active, 0)
    assert.equal(usage.metrics.waits.watchedRuns, 0)
    assert(usage.metrics.waits.cancelled >= 1)
    const disconnected = new Client()
    const orphan = disconnected.call('wait', { runs: [runs[0]], ms: 5000 })
    await sleep(40)
    disconnected.close()
    await assert.rejects(orphan, /disconnect/)
    for (let i = 0; i < 50 && (await operator.call('usage')).metrics.waits.active; i++)
      await sleep(10)
    assert.equal((await operator.call('usage')).metrics.waits.watchedRuns, 0)
    const stream = operator.watchRuns([runs[0], runs[1]])
    const first = stream.next()
    await cancel(runs[1])
    assert.equal((await first).value.ready[0].run, runs[1])
    await cancel(runs[0])
    assert.equal((await stream.next()).value.ready[0].run, runs[0])
    assert.equal((await stream.next()).done, true)
  },
)
