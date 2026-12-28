import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import {
  mkdtempSync,
  realpathSync,
  rmSync,
  mkdirSync,
  writeFileSync,
  readFileSync,
  fstatSync,
  readdirSync,
  existsSync,
} from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { DatabaseSync } from 'node:sqlite'
import { Worker } from 'node:worker_threads'
import { once } from 'node:events'
const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-scale-')))
after(() => rmSync(root, { recursive: true, force: true }))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'cfg')
const { Store } = await import('../dist/storage/store.js')
const { initial, Router } = await import('../dist/registry.js')
const { config, endpoint, requests } = await import('../dist/types.js')
const { profileHome, profileKey, projectProfile, invalidate } = await import('../dist/profiles.js')
const { authorized, routingFingerprint, securityFingerprint } =
  await import('../dist/fingerprints.js')
const { accountKey } = await import('../dist/quota.js')
const { Admission, writerSlotLimit } = await import('../dist/admission.js')
const { memoryAvailable, tryPermit, verifier } = await import('../dist/resources.js')
const { eligible, domain } = await import('../dist/pool.js')
const { inspect, git, allocate } = await import('../dist/work.js')
const { state, privateDir, hash } = await import('../dist/paths.js')
const { openCode, rules, classify } = await import('../dist/adapters/engines.js')
const { children } = await import('../dist/workflow.js')
privateDir(state)
const path = join(root, 'repo')
mkdirSync(path)
writeFileSync(join(path, 'readme'), 'body')
const ro = inspect({ path }, path, false)
const ok = { answer: 'OK', verified: true }
const pref = 'provider-a/flash',
  second = 'provider-b/flash',
  last = 'free/flash',
  neon = 'google/neon'
function setup(t, file = ':memory:') {
  const c = initial()
  for (const [i, key] of [pref, second, last, neon].entries()) {
    c.sources[key] = endpoint.parse({
      engine: 'opencode',
      account: 'test',
      provider: key.split('/')[0],
      model: key.split('/')[1],
      pool: key === neon ? 'neon' : 'flash',
      tier: 1,
      caps: ['read'],
      groups: ['shared-billing'],
      priority: i * 10,
      enabled: true,
    })
  }
  c.repos.demo = {
    path,
    network: true,
    sources: Object.keys(c.sources),
    write: true,
    verify: ['true'],
  }
  const cfg = config.parse(c),
    router = new Router(cfg),
    db = new Store(file)
  t.after(() => {
    if (db.db.isOpen) db.db.close()
  })
  let i = 0
  const spec = (options = {}) =>
    requests.run.parse({
      repo: 'demo',
      goal: 'inspect',
      key: 'k' + ++i,
      role: 'core_coder',
      model: 'flash',
      ...options,
    })
  const submit = (options = {}) => db.submit(spec(options), router)
  const take = (options = {}, gate) =>
    db.admit([{ task: submit(options).task, work: ro }], router, gate)[0]
  return { cfg, router, db, spec, submit, take }
}
test('defaults, 128 nodes, normalized specs, counted leases, rollback and recovery', (t) => {
  const file = join(root, 'reserve.sqlite')
  const { cfg, db, router, submit } = setup(t, file)
  assert.deepEqual(
    [cfg.capacity, cfg.perRun, cfg.maxNodes, cfg.sources[pref].limit],
    [128, 512, 128, 128],
  )
  assert.deepEqual(
    [
      cfg.admission.maxColdStarts,
      cfg.admission.maxWriters,
      cfg.admission.maxVerifiers,
      cfg.admission.maxIdleHosts,
    ],
    [4, 'auto', 2, 4],
  )
  cfg.repos.demo.network = false
  const nodes = Array.from({ length: 128 }, (_, n) => ({
    id: 'n' + n,
    goal: 'a'.repeat(1024),
    role: 'core_coder',
  }))
  const { run } = submit({ nodes })
  const batch = db.pending().map((t) => ({ task: t.id, work: ro }))
  const original = db.exec.bind(db)
  let inserts = 0
  db.exec = (sql, ...a) => {
    if (sql.startsWith('INSERT INTO leases(')) inserts++
    return original(sql, ...a)
  }
  const start = performance.now()
  const jobs = db.admit(batch, router)
  const ms = performance.now() - start
  assert.equal(jobs.length, 128)
  assert.equal(inserts, 256)
  const bytes = db.row('SELECT sum(length(data)) AS n FROM tasks').n
  assert.ok(bytes < 400000)
  assert.equal(
    db.row("SELECT count(*) n FROM tasks WHERE json_type(data,'$.spec') IS NOT NULL").n,
    0,
  )
  assert.equal(db.row('select count(*) n from run_specs').n, 1)
  assert.equal(db.all(run).length, 128)
  console.log(
    '128 DAG admitted',
    ms.toFixed(2),
    'ms, slot inserts',
    inserts,
    'task JSON bytes',
    bytes,
  )
  assert.equal(db.row("SELECT used FROM slot_counts WHERE bucket='slot:'").used, 128)
  const extra = submit()
  assert.equal(db.admit([{ task: extra.task, work: ro }], router).length, 0)
  db.db.close()
  const fresh = new Store(file)
  try {
    assert.equal(fresh.task(jobs[0].task).spec.model, 'flash')
    assert.equal(fresh.outstanding().length, 128)
    cfg.capacity = 1
    for (const job of jobs) fresh.finish(job, ok, cfg)
    assert.equal(fresh.row('select sum(used) n from slot_counts').n, 0)
    assert.equal(fresh.row('select count(*) n from leases').n, 0)
    assert.equal(fresh.admit([{ task: extra.task, work: ro }], router).length, 1)
  } finally {
    fresh.db.close()
  }
})
test('graph cap configurable to 256, planner cannot enlarge the requested model grant', (t) => {
  const { cfg, spec, submit } = setup(t)
  const nodes = Array.from({ length: 256 }, (_, i) => ({
    id: 'n' + i,
    goal: 'x',
    role: 'core_coder',
  }))
  assert.throws(() => submit({ nodes }), /graph size/)
  cfg.maxNodes = 256
  assert.ok(submit({ nodes }))
  assert.throws(() => submit({ nodes: [...nodes, nodes[0]] }))
  assert.throws(
    () => children(JSON.stringify({ nodes: [{ ...nodes[0], model: second }] }), spec()),
    /Planner changed/,
  )
  assert.throws(() => submit({ nodes: [{ ...nodes[0], access: 'rw' }] }), /delegate writes/)
})
test('pool, exact source, role fallback and per-node selection preserve grants and caller caps', (t) => {
  const { db, router, cfg, submit, take } = setup(t)
  assert.throws(() => submit({ model: undefined }), /No authorized/)
  assert.throws(() => submit({ caps: ['vision'] }))
  assert.equal(take().source, pref)
  assert.equal(take({ model: neon }).source, neon)
  const graph = submit({
    access: 'rw',
    nodes: [
      { id: 'writer', goal: 'write', role: 'core_coder', model: second, access: 'rw' },
      { id: 'reader', goal: 'read', role: 'strict_auditor', model: 'neon' },
    ],
  })
  const [w, r] = db.all(graph.run)
  const work = allocate(cfg.repos.demo, w.id, true)
  const [wj, rj] = db.admit(
    [
      { task: w.id, work },
      { task: r.id, work: ro },
    ],
    router,
  )
  assert.equal(wj.source, second)
  assert.equal(wj.workspace.kind, 'copy')
  assert.equal(rj.source, neon)
  db.finish(wj, { answer: '', fault: 'quota', checkpoint: 'digest' }, cfg)
  assert.deepEqual(db.candidates(db.task(w.id), router).keys, [])
  cfg.repos.demo.sources = cfg.repos.demo.sources.filter((x) => x !== second)
  assert.throws(() => submit({ model: second }), /No authorized/)
  cfg.sources[neon].enabled = false
  assert.throws(() => submit({ model: neon }))
  cfg.repos.demo.write = false
  assert.throws(() => submit({ access: 'rw' }), /REPO_READ_ONLY/)
})
test('AIMD spills into secondary pools, coalesces 429s, honors retry-after and recovers through a single probe', (t) => {
  const { db, cfg, take, submit, router } = setup(t)
  const burst = Array.from({ length: 4 }, () => take())
  assert.ok(burst.every((j) => j.source === pref))
  assert.equal(take().source, second)
  const key = accountKey(burst[0].repo, burst[0].endpoint),
    now = Date.now()
  for (const job of burst)
    db.finish(
      job,
      { answer: '', ...classify({ status: 429, headers: { 'retry-after': '7' } }) },
      cfg,
    )
  const cooled = db.window(key, cfg)
  assert.equal(cooled.width, 2)
  assert.ok(cooled.until_ms >= now + 7000)
  assert.equal(db.health().length, 0)
  assert.equal(take().source, second)
  const pinned = submit({ model: pref })
  assert.equal(db.admit([{ task: pinned.task, work: ro }], router).length, 0)
  db.exec('UPDATE provider_windows SET until_ms=0')
  const probe = db.admit([{ task: pinned.task, work: ro }], router)[0]
  assert.equal(probe.source, pref)
  assert.equal(take().source, second)
  db.finish(probe, ok, cfg)
  const x = take(),
    y = take()
  assert.equal(x.source, pref)
  assert.equal(y.source, pref)
  db.finish(x, ok, cfg)
  db.finish(y, ok, cfg)
  assert.equal(db.window(key, cfg).width, 3)
  const z = take()
  db.finish(z, { answer: '', fault: 'overload' }, cfg)
  assert.equal(db.window(key, cfg).width, 1)
  assert.equal(take().source, second)
})
test('route changes keep in-flight access and hot domain, security revocations fence it', (t) => {
  const { cfg, take } = setup(t)
  const j = take(),
    next = structuredClone(cfg),
    r = next.repos.demo,
    e = next.sources[j.source]
  e.limit = 1
  e.priority = 99
  e.cost = 12
  r.warmMs = 400
  assert.ok(authorized(next, j))
  assert.equal(securityFingerprint(r, e, false), securityFingerprint(j.repo, j.endpoint, false))
  assert.notEqual(routingFingerprint(r, e), j.routingRevision)
  assert.equal(domain(j), domain({ ...j, repo: r, endpoint: e }))
  for (const change of [
    { engine: 'agy' },
    { enabled: false },
    { provider: 'other' },
    { model: 'other' },
    { account: 'other' },
    { effort: 'high' },
  ]) {
    const copy = structuredClone(next)
    Object.assign(copy.sources[j.source], change)
    assert.ok(!authorized(copy, j))
  }
  assert.ok(!eligible({ ...j, endpoint: { ...e, engine: 'agy' } }))
  r.sources = []
  assert.ok(!authorized(next, j))
})
test('100 writers ramp up as hosts become ready, bounded by memory rather than a fixed count', (t) => {
  const { cfg, db, submit, router } = setup(t)
  cfg.repos.demo.network = false // Isolate writer scheduling from the provider window.
  submit({
    access: 'rw',
    nodes: Array.from({ length: 100 }, (_, i) => ({
      id: 'w' + i,
      role: 'core_coder',
      goal: 'write',
      access: 'rw',
    })),
  })
  const pending = db.pending()
  const work = { ...ro, kind: 'preparing', writer: true }
  const running = []
  // Model one repository: each preparation takes the origin lease, then hands it
  // off to an isolated Git workspace. No model processes or large allocations.
  const admit = (gate) => {
    const task = pending[running.length].id
    const [job] = db.admit([{ task, work }], router, gate)
    if (!job) return false
    db.prepared(job, {
      kind: 'git',
      writer: true,
      path: join(root, task),
      identity: task,
      common: 'test',
      branch: 'omen/' + task,
      base: 'base',
    })
    running.push({
      id: job.hostId,
      writer: true,
      starting: false,
      measured: 256,
      reserved: job.memoryMiB,
      hardLimit: job.hostLimitMiB,
      settled: true,
      measurementValid: true,
    })
    return true
  }
  const nextGate = () => new Admission(cfg.admission, running, 256 * 1024)
  for (let wave = 0; wave < 2; wave++) {
    const gate = nextGate()
    for (let i = 0; i < 4; i++) assert.ok(admit(gate))
    assert.equal(admit(gate), false, 'no fifth simultaneous cold start')
  }
  assert.equal(admit(nextGate()), false, '8 × 1536 MiB exhausts the default 12 GiB ceiling')
  assert.equal(db.usedWriterSlots(), 8)
  assert.equal(db.pending().length, 92)
  assert.equal(db.task(pending[8].id).tries, 0)

  cfg.admission.workerMaxMiB = 150 * 1024
  while (running.length < pending.length) {
    const gate = nextGate()
    const batchSize = Math.min(cfg.admission.maxColdStarts, pending.length - running.length)
    for (let i = 0; i < batchSize; i++) assert.ok(admit(gate))
  }
  assert.equal(db.usedWriterSlots(), 100)
  assert.equal(db.pending().length, 0)
  assert.equal(new Set(running.map((c) => c.id)).size, 100)
})

test('explicit writer limits and reader reservations apply to durable slots across reloads', (t) => {
  const { cfg, db, submit, router } = setup(t)
  const parse = (maxWriters) => config.parse({ ...cfg, admission: { maxWriters } })
  assert.equal(parse(undefined).admission.maxWriters, 'auto')
  assert.equal(writerSlotLimit(parse(100)), 100)
  assert.equal(writerSlotLimit(parse(256)), cfg.capacity)
  for (const invalid of [0, -1, 1.5, 257, '3']) assert.throws(() => parse(invalid))
  cfg.capacity = 5
  cfg.admission.readerReserveSlots = 1
  cfg.admission.maxWriters = 3
  const batch = Array.from({ length: 5 }, () => {
    const task = submit({ access: 'rw' }).task
    return {
      task,
      work: { path: join(root, task), identity: task, kind: 'preparing', writer: true },
    }
  })
  const jobs = db.admit(batch, router, new Admission(cfg.admission, [], 32768))
  assert.equal(jobs.length, 3)
  const retry = () => db.admit(batch.slice(3), router, new Admission(cfg.admission, [], 32768))
  assert.equal(retry().length, 0, 'a fresh gate must still see durable reservations')
  cfg.admission.maxWriters = 'auto'
  assert.equal(retry().length, 1, 'reserved reader slot remains protected')
  assert.equal(db.usedWriterSlots(), 4)
  assert.equal(db.admit([{ task: submit().task, work: ro }], router).length, 1)
  assert.equal(db.task(batch[4].task).tries, 0)
  db.finish(jobs[0], { answer: '', fault: 'prepare', prepareFailed: true }, cfg)
  assert.equal(db.usedWriterSlots(), 3)
  assert.equal(retry()[0].task, batch[4].task, 'a released writer slot goes to queued work')
})

test('memory headroom, cost ledger, writer/cold caps defer without leases or preallocation', (t) => {
  const { cfg, db, submit, router } = setup(t)
  assert.equal(memoryAvailable('MemAvailable:   1048576 kB'), 1024)
  const { admission: l } = cfg
  // The 5200 MiB measurement plus the next 1536 MiB writer must exceed a real cap.
  l.workerMaxMiB = 6144
  l.maxWriters = 3
  const intent = { ...ro, kind: 'preparing', writer: true }
  const item = { task: submit({ access: 'rw' }).task, work: intent }
  const cost = { reserved: 1536, measured: 500, writer: true, starting: false }
  for (const gate of [
    new Admission(l, [], 4095),
    new Admission(l, [cost], 6300),
    new Admission(l, [cost, cost, cost], 50000),
    new Admission(l, [{ ...cost, measured: 5200 }], 50000),
    new Admission(
      l,
      Array(4).fill({ ...cost, writer: false, reserved: 400, starting: true }),
      50000,
    ),
  ]) {
    assert.equal(db.admit([item], router, gate).length, 0)
    assert.equal(db.task(item.task).tries, 0)
    assert.equal(db.row('select count(*) n from leases').n, 0)
    assert.ok(!existsSync(join(state, 'copies', item.task)))
  }
  const [job] = db.admit([item], router, new Admission(l, [], 20000))
  assert.equal(db.outstanding()[0].state, 'preparing')
  assert.equal(job.memoryMiB, 1536)
  db.finish(job, { answer: '', fault: 'prepare', prepareFailed: true }, cfg)
  assert.equal(db.row('select count(*) n from leases').n, 0)
  assert.equal(db.row('select sum(held) n from funds').n, 0)
})
test('kernel verification and idle leases enforce caps and reopen on release', async () => {
  const a = tryPermit('verify', 1)
  assert.ok(a)
  assert.equal(tryPermit('verify', 1), undefined)
  assert.equal(tryPermit('idle', 0), undefined)
  const idle = tryPermit('idle', 1)
  assert.equal(tryPermit('idle', 1), undefined)
  idle.release()
  const ctrl = new AbortController()
  const next = verifier(() => 1, ctrl.signal)
  setTimeout(a.release, 40)
  const b = await next
  assert.ok(b)
  b.release()
})
test('concurrent profile snapshots use one inode, independent offsets, reject stale WAL and invalidate on rotation', async () => {
  const repo = { accountScope: 'shared', path },
    e = { engine: 'opencode', account: 'hundred' }
  const base = profileHome(repo, e),
    p = join(base, '.local/share/opencode')
  mkdirSync(p, { recursive: true })
  const db = new DatabaseSync(join(p, 'opencode.db'))
  try {
    db.exec(
      'PRAGMA journal_mode=WAL;CREATE TABLE session(id);CREATE TABLE login(id);INSERT INTO login VALUES(1)',
    )
    const snapshots = await Promise.all(Array.from({ length: 100 }, () => projectProfile(repo, e)))
    const first = snapshots[0],
      inode = fstatSync(first.files[0].fd).ino
    try {
      assert.equal(new Set(snapshots.map((x) => fstatSync(x.files[0].fd).ino)).size, 1)
      assert.equal(fstatSync(first.files[0].fd).mode & 0o777, 0o400)
      for (const x of snapshots.slice(1)) {
        assert.equal(readFileSync(x.files[0].fd).subarray(0, 15).toString(), 'SQLite format 3')
        x.close()
      }
      const parent = join(state, 'projection-cache', hash(profileKey(repo, e)))
      assert.equal(readdirSync(parent).length, 1)
      invalidate(repo, e)
      assert.deepEqual(readdirSync(parent), [])
      const fresh = await projectProfile(repo, e)
      assert.notEqual(first.generation, fresh.generation)
      assert.notEqual(fstatSync(fresh.files[0].fd).ino, inode)
      fresh.close()
      db.exec('INSERT INTO session VALUES(1)')
      await assert.rejects(projectProfile(repo, e), /login-only/)
    } finally {
      for (const s of snapshots) s.close()
    }
  } finally {
    db.close()
  }
})
test('OpenCode interrupted ends without waiting for a success event or accepting stale text', async (t) => {
  const prior = global.fetch
  t.after(() => (global.fetch = prior))
  let stream
  const model = { providerID: 'fixture', id: 'm' }
  global.fetch = async (url) => {
    if (url.endsWith('/event'))
      return new Response(
        new ReadableStream({
          start(c) {
            stream = c
          },
        }),
      )
    if (url.endsWith('/prompt')) {
      stream.enqueue(
        new TextEncoder().encode(
          'data: {"type":"session.execution.interrupted","data":{"sessionID":"x"}}\n\n',
        ),
      )
      return Response.json({})
    }
    if (url.endsWith('/message')) return Response.json({ data: [] })
    return Response.json({
      data: { id: 'x', location: { directory: '/work' }, model, permissions: rules(false) },
    })
  }
  const out = await openCode(
    { workspace: ro, endpoint: { provider: 'fixture', model: 'm' } },
    () => {},
    'http://localhost',
    'x',
  )
  assert.equal(out.fault, 'task')
  assert.match(out.reason, /interrupted/)
})
test('concurrent worktree workers serialize on the common git directory', async () => {
  const repo = { path: join(root, 'project'), write: true }
  mkdirSync(repo.path)
  git(repo.path, 'init', '-q')
  git(
    repo.path,
    '-c',
    'user.name=Fixture',
    '-c',
    'user.email=demo@example.invalid',
    'commit',
    '--allow-empty',
    '-qm',
    'init',
  )
  const origin = inspect(repo, repo.path, false)
  const { identity } = await import('../dist/copy.js')
  const { kernelLock } = await import('../dist/work.js')
  const { closeSync } = await import('node:fs')
  const fd = kernelLock(
    join(state, 'lock-' + hash('git-admin:' + identity(join(repo.path, '.git')))),
  )
  const jobs = Array.from({ length: 4 }, (_, i) => ({
    repo,
    task: 'parallel' + i,
    workspace: { ...origin, kind: 'preparing', writer: true },
  }))
  const workers = jobs.map(
    (workerData) =>
      new Worker(new URL('../dist/snapshot-worker.js', import.meta.url), { workerData }),
  )
  const done = Promise.all(workers.map((w) => once(w, 'message')))
  try {
    await new Promise((resolve) => setTimeout(resolve, 350))
    assert.ok(jobs.every((j) => !existsSync(join(state, 'worktrees', j.task))))
  } finally {
    closeSync(fd)
  }
  const leases = (await done).flat()
  assert.equal(new Set(leases.map((w) => w.identity)).size, 4)
  assert.ok(leases.every((w, i) => w.branch === 'omen/parallel' + i))
})

test('upgrade normalizes v1 tasks and counts open slots before accepting new work', (t) => {
  const file = join(root, 'prior.sqlite')
  const { cfg, db, take } = setup(t, file)
  const j = take()
  db.db.exec(`
 UPDATE tasks SET data=json_set(data,'$.spec',json((SELECT spec FROM run_specs WHERE run=tasks.run)));
 DROP TABLE run_specs;
 DROP TRIGGER release_slot;
 DROP TRIGGER IF EXISTS outbox_legacy_win_o_ins;
 DROP TRIGGER IF EXISTS outbox_legacy_win_o_upd;
 DROP TRIGGER IF EXISTS outbox_legacy_win_l_ins;
 DROP TRIGGER IF EXISTS outbox_legacy_win_l_del;
 DROP TRIGGER IF EXISTS outbox_dirty_win_upd;
 DROP TRIGGER IF EXISTS outbox_dirty_win_del;
 DROP INDEX IF EXISTS leases_by_bucket;
 DROP TABLE slot_counts;
 DELETE FROM leases WHERE bucket LIKE 'window:%';
 UPDATE leases SET k=bucket||'0';
 ALTER TABLE leases DROP COLUMN bucket;
 PRAGMA user_version=1;`)
  db.db.close()
  const next = new Store(file)
  try {
    assert.equal(next.task(j.task).spec.model, 'flash')
    assert.equal(next.row("SELECT used FROM slot_counts WHERE bucket='slot:'").used, 1)
    next.finish(j, ok, cfg)
    assert.equal(next.row('SELECT sum(used) n FROM slot_counts').n, 0)
    assert.equal(next.row('PRAGMA user_version').user_version, 17)
  } finally {
    next.db.close()
  }
})
test('explicit source never changes identity after an edit and source caps can drain', (t) => {
  const { db, router, cfg, take, submit } = setup(t)
  const j = take({ model: pref }),
    k = take({ model: pref })
  const pinned = submit({ model: pref })
  cfg.sources[pref].limit = 1
  const attempt = () => db.admit([{ task: pinned.task, work: ro }], router)
  assert.equal(attempt().length, 0)
  db.finish(j, ok, cfg)
  assert.equal(attempt().length, 0)
  db.finish(k, ok, cfg)
  cfg.sources[pref].provider = 'replacement'
  assert.equal(attempt().length, 0)
  assert.equal(db.task(pinned.task).phase, 'blocked')
  assert.equal(db.row('SELECT sum(used) n FROM slot_counts').n, 0)
})
test('independent accounts spill over while two model aliases share one upstream window', (t) => {
  const { cfg, db, router, submit } = setup(t)
  cfg.admission.initialWindow = 1
  cfg.sources[second].provider = cfg.sources[pref].provider
  const jobs = db.admit(
    [1, 2].map(() => ({ task: submit().task, work: ro })),
    router,
  )
  assert.deepEqual(
    jobs.map((j) => j.source),
    [pref, last],
  )
})
test('independent runtime workers publish exactly one OpenCode template for an account', async () => {
  const e = { engine: 'opencode', account: 'parallel' },
    r = { accountScope: 'shared', path }
  const folder = join(profileHome(r, e), '.local/share/opencode')
  mkdirSync(folder, { recursive: true })
  const db = new DatabaseSync(join(folder, 'opencode.db'))
  db.exec('CREATE TABLE fixture(id);INSERT INTO fixture VALUES(8)')
  db.close()
  const workerCode = `
 const {parentPort,workerData:d}=require('node:worker_threads')
 import(d.url).then(async ({projectProfile})=>{
 const snapshot=await projectProfile(d.r,d.e)
 parentPort.postMessage(require('node:fs').fstatSync(snapshot.files[0].fd).ino)
 snapshot.close()
 })`
  const results = await Promise.all(
    Array.from({ length: 6 }, () =>
      once(
        new Worker(workerCode, {
          eval: true,
          workerData: { url: new URL('../dist/profiles.js', import.meta.url).href, r, e },
        }),
        'message',
      ),
    ),
  )
  assert.equal(new Set(results.flat()).size, 1)
})
test('OpenCode prompt 429 and nested provider errors carry Retry-After', async (t) => {
  const prior = global.fetch
  t.after(() => (global.fetch = prior))
  global.fetch = async (url) => {
    if (url.endsWith('/event'))
      return new Response(
        new ReadableStream({
          start(c) {
            c.close()
          },
        }),
      )
    if (url.endsWith('/prompt'))
      return new Response('rate limited', { status: 429, headers: { 'Retry-After': '9' } })
    if (url.endsWith('/message')) return Response.json({ data: [] })
    return Response.json({
      data: {
        id: 'x',
        location: { directory: '/work' },
        model: { providerID: 'fixture', id: 'm' },
        permissions: rules(false),
      },
    })
  }
  const out = await openCode(
    { workspace: ro, endpoint: { provider: 'fixture', model: 'm' } },
    () => {},
    'http://localhost',
    'x',
  )
  assert.equal(out.fault, 'limit')
  assert.equal(out.delay, 9000)
  const nested = classify({
    name: 'APIError',
    data: { statusCode: 503, responseHeaders: { 'Retry-After': '7' } },
  })
  assert.equal(nested.fault, 'overload')
  assert.equal(nested.delay, 7000)
})
