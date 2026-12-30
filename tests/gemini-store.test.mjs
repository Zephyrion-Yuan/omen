import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, realpathSync, rmSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-gemini-store-')))
after(() => rmSync(root, { recursive: true, force: true }))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'cfg')
process.env.OMEN_ARCHIVE_PATH = join(root, 'resume.json')

const { Store } = await import('../dist/storage/store.js')
const { initial, Router } = await import('../dist/registry.js')
const { compile, reviewNode } = await import('../dist/workflow.js')
const { GeminiMux } = await import('../dist/adapters/gemini-mux.js')
const { config, endpoint, requests } = await import('../dist/types.js')
const { Admission } = await import('../dist/admission.js')
const { probeProfile, accountKey } = await import('../dist/quota.js')
const { inspect } = await import('../dist/work.js')
const { state, privateDir, dir } = await import('../dist/paths.js')
const { snapshotSession, restoreSession, archivePath } = await import('../dist/sessions.js')
const { spawn } = await import('node:child_process')
const { resolve } = await import('node:path')

privateDir(state)
const repoPath = join(root, 'repo')
mkdirSync(repoPath)
writeFileSync(join(repoPath, 'README.md'), 'hello gemini\n')
const roLease = inspect({ path: repoPath }, repoPath, false)

function makeEnv(t, overrides = {}) {
  const c = initial()
  c.sources['gemini/carbon'] = endpoint.parse({
    engine: 'gemini',
    provider: 'gemini',
    model: 'carbon',
    pool: 'carbon',
    tier: 4,
    caps: ['read', 'plan', 'reason', 'audit'],
    groups: ['gemini'],
    quota: 'passive',
    priority: 1,
    limit: 128,
    enabled: true,
  })
  c.sources['gemini/neon'] = endpoint.parse({
    engine: 'gemini',
    provider: 'gemini',
    model: 'neon',
    pool: 'neon',
    tier: 3,
    caps: ['read', 'plan', 'reason'],
    groups: ['gemini'],
    quota: 'passive',
    priority: 1,
    limit: 128,
    enabled: true,
  })
  c.sources['codex/gpt-5.3-codex'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'gpt-5.3-codex',
    pool: 'sol',
    tier: 3,
    caps: ['read', 'code', 'plan', 'reason'],
    groups: ['codex'],
    quota: 'passive',
    priority: 5,
    limit: 128,
    enabled: true,
  })
  c.sources['codex/gpt-5.4-astra'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'gpt-5.4-astra',
    pool: 'astra',
    tier: 4,
    caps: ['read', 'code', 'plan', 'reason', 'audit'],
    groups: ['codex'],
    quota: 'passive',
    priority: 10,
    limit: 128,
    enabled: true,
  })
  c.roles.strict_auditor.chain = ['carbon', 'astra', 'opus']
  c.roles.core_coder.chain = ['sol', 'carbon', 'astra']
  c.repos.online = { path: repoPath, network: true, write: true, sources: '*', verify: ['true'], warmMs: 30000 }
  c.repos.offline = { path: repoPath, network: false, write: true, sources: '*', verify: ['true'], warmMs: 30000 }
  if (overrides.mutate) overrides.mutate(c)
  const cfg = config.parse(c)
  const router = new Router(cfg)
  const db = new Store(overrides.dbPath ?? ':memory:')
  t.after(() => {
    if (db.db.isOpen) db.db.close()
  })
  let seq = 0
  const makeSpec = (opts = {}) =>
    requests.run.parse({ key: 'req-' + ++seq, repo: 'online', goal: 'inspect repo', ...opts })
  return { cfg, router, db, makeSpec }
}

test('P0-01: submit, candidates, writer failover, and coordinator plan enforce gemini read-only & network invariants while allowing ro nodes inside rw DAGs', (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t)

  assert.throws(
    () => db.submit(makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'rw' }), router),
    /read-only and cannot run with access="rw"/i,
  )
  assert.throws(
    () => db.submit(makeSpec({ role: 'core_coder', model: 'gemini/carbon', access: 'ro' }), router),
    /incompatible with role "core_coder"/i,
  )
  assert.throws(
    () => db.submit(makeSpec({ role: 'quick_runner', model: 'gemini/neon', access: 'ro' }), router),
    /incompatible with role "quick_runner"/i,
  )
  assert.throws(
    () => db.submit(makeSpec({ repo: 'offline', role: 'scout', model: 'gemini/carbon', access: 'ro' }), router),
    /requires network access/i,
  )

  const writerSub = db.submit(makeSpec({ role: 'core_coder', access: 'rw' }), router)
  const writerTask = db.task(writerSub.task)
  db.exec('INSERT OR REPLACE INTO health VALUES(?,?,?)', 'e:codex/gpt-5.3-codex', Date.now() + 60000, 'transport')
  const failover = db.candidates(writerTask, router)
  assert.equal(failover.keys.includes('gemini/carbon'), false)
  assert.equal(failover.keys.includes('gemini/neon'), false)
  assert.deepEqual(failover.keys, ['codex/gpt-5.4-astra'])

  db.exec("DELETE FROM health WHERE k='e:codex/gpt-5.3-codex'")
  cfg.roles.rw_reader = { tier: 1, caps: ['read'], chain: ['carbon', 'sol'], context: 0 }
  const router2 = new Router(cfg)
  const rwCustom = db.submit(makeSpec({ role: 'rw_reader', access: 'rw' }), router2)
  const rwCustomCands = db.candidates(db.task(rwCustom.task), router2)
  assert.equal(rwCustomCands.keys.includes('gemini/carbon'), false)
  assert.deepEqual(rwCustomCands.keys, ['codex/gpt-5.3-codex'])

  const planSub = db.submit(makeSpec({ workflow: 'plan', access: 'rw', model: 'gemini/carbon', goal: 'plan mutation' }), router)
  const [plannerJob] = db.admit([{ task: planSub.task, work: roLease }], router)
  assert.ok(plannerJob)
  assert.equal(plannerJob.source, 'gemini/carbon')
  assert.equal(plannerJob.role, 'coordinator')
  db.finish(
    plannerJob,
    { answer: JSON.stringify({ nodes: [{ id: 'mutate', role: 'scout', access: 'rw', goal: 'write file', deps: [] }] }), verified: true },
    cfg,
  )
  const finishedPlanner = db.task(planSub.task)
  assert.equal(finishedPlanner.phase, 'blocked')
  assert.equal(finishedPlanner.reason, 'Invalid or unauthorized delegation')
  assert.equal(db.all(planSub.run).length, 1)

  const dagSub = db.submit(
    makeSpec({
      access: 'rw',
      nodes: [
        { id: 'impl', role: 'core_coder', access: 'rw', model: 'codex/gpt-5.4-astra', goal: 'edit' },
        {
          id: 'audit',
          role: 'strict_auditor',
          access: 'ro',
          model: 'gemini/carbon',
          deps: ['impl'],
          goal: 'audit edit',
          context: { files: [], includeWriterDiff: true },
        },
        { id: 'scout', role: 'scout', access: 'ro', model: 'gemini/neon', goal: 'scout repo' },
        { id: 'coord', role: 'coordinator', access: 'ro', model: 'gemini/carbon', goal: 'coordinate' },
      ],
    }),
    router,
  )
  // R1-02: Pinned Gemini strict_auditor without context fails closed at submit time.
  assert.throws(
    () =>
      db.submit(
        makeSpec({
          role: 'strict_auditor',
          access: 'ro',
          model: 'gemini/carbon',
          goal: 'audit without context',
        }),
        router,
      ),
    /GEMINI_CONTEXT_REQUIRED/,
  )
  const dagTasks = Object.fromEntries(db.all(dagSub.run).map((tk) => [tk.node.id, tk]))
  assert.deepEqual(db.candidates(dagTasks.impl, router).keys, ['codex/gpt-5.4-astra'])
  assert.deepEqual(db.candidates(dagTasks.audit, router).keys, ['gemini/carbon'])
  assert.deepEqual(db.candidates(dagTasks.scout, router).keys, ['gemini/neon'])
  assert.deepEqual(db.candidates(dagTasks.coord, router).keys, ['gemini/carbon'])

  const iaSub = db.submit(makeSpec({ workflow: 'implement-audit', access: 'rw', goal: 'add feature' }), router)
  const iaTasks = Object.fromEntries(db.all(iaSub.run).map((tk) => [tk.node.id, tk]))
  assert.equal(db.candidates(iaTasks.implement, router).keys.includes('gemini/carbon'), false)
  assert.equal(db.candidates(iaTasks.audit, router).keys[0], 'gemini/carbon')
})

test('Store constructs Job with role and explicit context (files, gitDiff, includeWriterDiff) and preserves plan child context', (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t)
  const explicitContext = { files: ['README.md', 'src/index.ts'], gitDiff: { mode: 'ref', ref: 'HEAD~1' }, includeWriterDiff: false }
  const sub = db.submit(makeSpec({ role: 'strict_auditor', model: 'gemini/carbon', access: 'ro', context: explicitContext }), router)
  const [job] = db.admit([{ task: sub.task, work: roLease }], router)
  assert.ok(job)
  assert.equal(job.role, 'strict_auditor')
  assert.deepEqual(job.context, explicitContext)

  // R2-04: Standalone includeWriterDiff: true without a bindable rw writer dependency fails closed.
  assert.throws(
    () =>
      db.submit(
        makeSpec({
          role: 'strict_auditor',
          model: 'gemini/carbon',
          access: 'ro',
          context: { files: [], includeWriterDiff: true },
        }),
        router,
      ),
    /GEMINI_CONTEXT_WRITER_REQUIRED/,
  )

  const planSub = db.submit(makeSpec({ workflow: 'plan', access: 'ro', model: 'gemini/carbon', goal: 'plan read-only review' }), router)
  const [plannerJob] = db.admit([{ task: planSub.task, work: roLease }], router)
  assert.ok(plannerJob)
  const childContext = { files: ['README.md'], gitDiff: 'working', includeWriterDiff: false }
  db.finish(
    plannerJob,
    { answer: JSON.stringify({ nodes: [{ id: 'deep_read', role: 'scout', access: 'ro', goal: 'read readme', deps: [], context: childContext }] }), verified: true },
    cfg,
  )
  assert.equal(db.task(planSub.task).phase, 'succeeded')
  const childTask = db.all(planSub.run).find((tk) => tk.node.id === 'deep_read')
  assert.ok(childTask)
  assert.deepEqual(childTask.node.context, childContext)
  const [childJob] = db.admit([{ task: childTask.id, work: roLease }], router)
  assert.ok(childJob)
  assert.equal(childJob.role, 'scout')
  assert.deepEqual(childJob.context, childContext)
})

test('Store.admit defense-in-depth rejects read-only engine for writer workspace and offline repo', (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t)
  const rwSub = db.submit(makeSpec({ role: 'core_coder', access: 'rw' }), router)
  const rogueRouter = { cfg, candidates: () => ['gemini/carbon'] }
  assert.throws(
    () => db.admit([{ task: rwSub.task, work: { ...roLease, kind: 'preparing', writer: true } }], rogueRouter),
    /Engine gemini does not support access rw/,
  )
  const offSub = db.submit(makeSpec({ repo: 'offline', role: 'scout', access: 'ro' }), router)
  assert.throws(
    () => db.admit([{ task: offSub.task, work: roLease }], rogueRouter),
    /Engine gemini requires network authorization/,
  )
})

test('P1-05: localBackpressure does not shrink provider AIMD window or poison health, while confirmed limit does shrink AIMD window', (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t, { mutate: (c) => { c.admission.initialWindow = 8 } })
  const ep = cfg.sources['gemini/carbon']
  const repo = cfg.repos.online
  const acc = accountKey(repo, ep)
  const srcKey = acc + '/gemini/carbon'

  const sub = db.submit(makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), router)
  const scoreBefore = db.score('gemini/carbon', repo, ep).success
  for (let i = 0; i < 3; i++) {
    const [j] = db.admit([{ task: sub.task, work: roLease }], router)
    assert.ok(j, `attempt ${i + 1} should admit`)
    assert.equal(db.row('SELECT width FROM provider_windows WHERE k=?', acc).width, 8)
    assert.equal(db.row('SELECT width FROM provider_windows WHERE k=?', srcKey).width, 8)
    db.finish(j, { answer: '', fault: 'transport', localBackpressure: true, delay: 1500, uncertain: false, reason: 'capacity-full' }, cfg)
    const afterTk = db.task(sub.task)
    assert.equal(afterTk.phase, 'queued')
    assert.equal(afterTk.tries, 0, 'localBackpressure must not consume retry tries')
    assert.ok((afterTk.preClaimNotBefore ?? 0) > Date.now() + 500, 'localBackpressure must enforce task-local delay')
    assert.equal(db.row('SELECT coalesce(sum(spent), 0) AS spent FROM funds').spent, 0, 'localBackpressure must refund without spending units')
    assert.equal(db.row('SELECT coalesce(sum(held), 0) AS held FROM funds').held, 0)
    assert.equal(db.score('gemini/carbon', repo, ep).success, scoreBefore, 'localBackpressure must not degrade provider score')
    assert.deepEqual(db.health(), [])
    // Clear preClaimNotBefore to drive next loop iteration deterministically.
    db.exec("UPDATE tasks SET data=json_remove(data,'$.preClaimNotBefore') WHERE id=?", sub.task)
  }

  // Priced endpoint: localBackpressure must refund provisional reserve and NEVER trigger cost_review.
  const pricedEnv = makeEnv(t, {
    mutate: (c) => {
      c.money = { daily: 100000, perRun: 50000, perTask: 10000, maxUpgradeRatio: 2 }
      c.sources['gemini/carbon'].pricing = { reserve: 250, input: 100, output: 100, version: 'v1' }
    },
  })
  const pricedSub = pricedEnv.db.submit(pricedEnv.makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), pricedEnv.router)
  const [pricedJob] = pricedEnv.db.admit([{ task: pricedSub.task, work: roLease }], pricedEnv.router)
  assert.ok(pricedJob)
  pricedEnv.db.finish(pricedJob, { answer: '', fault: 'transport', localBackpressure: true, delay: 1500, uncertain: false, reason: 'capacity-full' }, pricedEnv.cfg)
  assert.equal(pricedEnv.db.task(pricedSub.task).phase, 'queued')
  assert.deepEqual(pricedEnv.db.health(), [], 'localBackpressure must NEVER poison priced source with cost_review')
  assert.equal(pricedEnv.db.row("SELECT coalesce(sum(spent),0) AS s FROM funds WHERE k LIKE 'usd:%'").s, 0)
  assert.equal(pricedEnv.db.row("SELECT coalesce(sum(provisional),0) AS p FROM funds WHERE k LIKE 'usd:%'").p, 0)

  const cancelSub = db.submit(makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), router)
  const [cancelJob] = db.admit([{ task: cancelSub.task, work: roLease }], router)
  assert.ok(cancelJob)
  db.exec("UPDATE tasks SET phase='cancelled', data=json_set(data,'$.phase','cancelled') WHERE id=?", cancelSub.task)
  assert.equal(db.settleInactiveAttempt(cancelJob, { answer: '', fault: 'transport', localBackpressure: true, uncertain: false, reason: 'session-busy' }, cfg), true)
  assert.equal(db.row('SELECT width FROM provider_windows WHERE k=?', acc).width, 8)
  assert.equal(db.score('gemini/carbon', repo, ep).success, scoreBefore)
  assert.deepEqual(db.health(), [])

  const [job2] = db.admit([{ task: sub.task, work: roLease }], router)
  assert.ok(job2)
  db.finish(job2, { answer: '', fault: 'limit', reason: '429 Too Many Requests' }, cfg)
  assert.equal(db.row('SELECT width FROM provider_windows WHERE k=?', acc).width, 4)
  assert.equal(db.row('SELECT width FROM provider_windows WHERE k=?', srcKey).width, 4)
})

test('R1-01: post-acceptance Gemini polling failure enters reconcile and blocks second admission/replay', async (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t)
  const sub = db.submit(makeSpec({ role: 'scout', access: 'ro', goal: '[WAIT_AUTH_EXPIRED] inspect' }), router)
  const [job] = db.admit([{ task: sub.task, work: roLease }], router)
  assert.ok(job)
  assert.equal(job.endpoint.engine, 'gemini')

  const dataDir = mkdtempSync(join(root, 'mux-r101-'))
  const child = spawn(resolve('tests/fixtures/gemini-run-mcp'), [], {
    env: { ...process.env, GEMINI_MCP_DATA_DIR: dataDir },
    stdio: ['pipe', 'pipe', 'pipe'],
  })
  t.after(() => {
    try { child.kill('SIGKILL') } catch {}
  })
  const mux = new GeminiMux(child, repoPath, dataDir)
  let startedCount = 0
  const outcome = await mux.run(job, () => {}, () => { startedCount++ })
  assert.equal(startedCount, 1)
  assert.equal(outcome.fault, 'auth')
  assert.equal(outcome.uncertain, true, 'post-acceptance polling auth_expired MUST set uncertain: true')
  assert.match(outcome.webUrl ?? '', /^https:\/\/gemini\.google\.com\/app\//)

  db.finish(job, outcome, cfg)
  const settled = db.task(sub.task)
  assert.equal(settled.phase, 'reconcile', 'post-acceptance uncertain polling error must transition to reconcile, never queued')
  const replay = db.admit([{ task: sub.task, work: roLease }], router)
  assert.equal(replay.length, 0, 'reconcile task must never be re-admitted to Codex or Gemini')
})

function geminiTurns(t, dbPath) {
  const { db, router, cfg, makeSpec } = makeEnv(t, { dbPath })
  const queue = (resume, model = 'gemini/carbon') => {
    const { task } = db.submit(makeSpec({ role: 'scout', model, resume }), router)
    return { task, work: roLease }
  }
  const complete = (session) => {
    const [job] = db.admit([queue()], router)
    writeFileSync(
      join(privateDir(dir(job.attempt)), 'native-session'),
      JSON.stringify({ engine: 'gemini', sid: session, conversationId: session }),
    )
    db.finish(job, { answer: 'done', verified: true, session }, cfg)
    assert.equal(db.task(job.task).archiveState, 'ready')
    return job.task
  }
  return { db, router, cfg, queue, complete }
}

test('GEM-02: an uncertain Gemini resume excludes sibling turns across restart until operator cancellation', (t) => {
  const dbPath = join(root, 'gemini.sqlite')
  const { db, router, cfg, queue, complete } = geminiTurns(t, dbPath)
  const session = 'c_123456abcdef'
  const a = complete(session)
  const b = queue(a)
  const c = queue(a)
  const [job] = db.admit([b], router)
  assert.equal(job.session, session)
  assert.deepEqual(db.admit([c], router), [])
  // GeminiMux maps a cancelled turn with cloudStopped: false to an uncertain task fault.
  db.finish(job, { answer: '', fault: 'task', reason: 'Gemini turn cancelled', uncertain: true, session }, cfg)

  const checkDeferred = (store) => {
    assert.equal(store.task(b.task).phase, 'reconcile')
    assert.deepEqual(store.admit([c], router), [])
    assert.equal(store.task(c.task).phase, 'queued')
    assert.equal(store.task(c.task).tries, 0)
    assert.equal(store.hasOpenCapacity(store.task(c.task), router, [job.source]), false)
    assert.equal(store.row('SELECT count(*) AS n FROM leases').n, 0)
    assert.equal(store.row('SELECT coalesce(sum(used), 0) AS n FROM slot_counts').n, 0)
    assert.equal(store.row('SELECT sum(held) AS n FROM funds').n, 0)
  }
  checkDeferred(db)
  const other = queue(complete('c_other999'))
  db.db.close()
  const reopened = new Store(dbPath)
  t.after(() => reopened.db.close())
  checkDeferred(reopened)
  const batch = reopened.admit([c, other], router)
  assert.deepEqual(batch.map((j) => j.session), ['c_other999'])
  reopened.finish(batch[0], { answer: 'done', verified: true }, cfg)
  assert.equal(reopened.reconcile(job).state, 'cancelled')
  const [next] = reopened.admit([c], router)
  assert.equal(next.session, session)
  reopened.finish(next, { answer: 'done', verified: true }, cfg)
  assert.equal(reopened.row('SELECT count(*) AS n FROM leases').n, 0)
})

test('GEM-02: inactive resumes and original Gemini turns both exclude the conversation across sources', (t) => {
  const { db, router, cfg, queue, complete } = geminiTurns(t)
  const session = 'c_123456abcdef'
  const a = complete(session)
  const c = queue(a)
  const [resume, original] = db.admit([queue(a), queue(undefined, 'gemini/neon')], router)
  db.persist(db.task(resume.task), 'cancelled')
  const uncertain = { answer: '', fault: 'task', reason: 'Gemini turn cancelled', uncertain: true }
  assert.equal(db.settleInactiveAttempt(resume, { ...uncertain, session: 'g_0123456789abcdef' }, cfg), true)
  assert.equal(db.task(resume.task).phase, 'reconcile')
  assert.deepEqual(db.admit([c], router), [])
  db.control({ key: 'cancel-original', op: 'cancel', target: original.run, epoch: 1 })
  db.finish(original, { ...uncertain, session }, cfg)
  assert.equal(db.task(original.task).phase, 'reconcile')
  db.reconcile(resume)
  assert.deepEqual(db.admit([c], router), [])
  const [codex] = db.admit([queue(undefined, 'codex/gpt-5.4-astra')], router)
  db.finish(codex, { ...uncertain, session }, cfg)
  db.reconcile(original)
  const [next] = db.admit([c], router)
  assert.equal(next.session, session)
  db.finish(next, { answer: 'done', verified: true }, cfg)
  db.reconcile(codex)
})

test('GEM-05: only completed Gemini turns round-trip bounded file hashes on cold resume', async (t) => {
  const prior = process.env.OMEN_GEMINI_DATA_DIR
  t.after(() => {
    if (prior === undefined) delete process.env.OMEN_GEMINI_DATA_DIR
    else process.env.OMEN_GEMINI_DATA_DIR = prior
  })
  const sessionId = 'g_0123456789abcdef'
  const conversationId = 'c_123456abcdef'
  const job = { endpoint: { engine: 'gemini' }, session: conversationId }
  const src = join(root, 'source')
  const dst = join(root, 'cold')
  const file = join('sessions', sessionId + '.json')
  mkdirSync(join(src, 'sessions'), { recursive: true })
  const snapshot = async (fields) => {
    process.env.OMEN_GEMINI_DATA_DIR = src
    writeFileSync(join(src, file), JSON.stringify({ sessionId, conversationId, ...fields }))
    return JSON.parse(await snapshotSession(job, conversationId))
  }
  const restore = (packet) => {
    process.env.OMEN_GEMINI_DATA_DIR = dst
    writeFileSync(archivePath, JSON.stringify(packet))
    restoreSession(job)
    return JSON.parse(readFileSync(join(dst, file), 'utf8'))
  }
  const hash = '0123456789abcdef'
  const valid = { 'src/index.ts': hash, 'README.md': 'fedcba9876543210', ['x'.repeat(512)]: hash }
  const unsafe = [
    '../escape', 'a/../b', '/abs', 'dir\\file', 'a\0b', 'a\nb', 'a\x7fb',
    '__proto__', 'constructor', 'dir/prototype', 'x'.repeat(513),
  ]
  const poisoned = {
    ...valid,
    ...Object.fromEntries(unsafe.map((key) => [key, hash])),
    bad: 'invalid', upper: hash.toUpperCase(), long: hash.repeat(4), nested: [hash],
  }
  const secrets = {
    credentials: 'SECRET', cookie: 'SECRET', resumeToken: 'SECRET',
    pendingTerminal: { status: 'completed', error: 'SECRET' }, output: 'SECRET', preview: 'SECRET',
  }
  const packet = await snapshot({ status: 'completed', syncedFiles: poisoned, ...secrets })
  assert.deepEqual(packet.syncedFiles, valid)
  assert.deepEqual(restore(packet).syncedFiles, valid)
  const stub = restore({ ...packet, syncedFiles: poisoned, ...secrets })
  assert.deepEqual(stub.syncedFiles, valid)
  for (const key of Object.keys(secrets)) {
    assert.equal(Object.hasOwn(packet, key), false)
    assert.equal(Object.hasOwn(stub, key), false)
  }
  for (const status of ['running', 'failed', 'cancelled', 'needs_input', undefined]) {
    assert.equal((await snapshot({ status, syncedFiles: valid })).syncedFiles, undefined)
    assert.equal(restore({ ...packet, status }).syncedFiles, undefined)
  }
  assert.equal((await snapshot({ ...packet, cloudStopped: false })).syncedFiles, undefined)
  assert.equal(restore({ ...packet, cloudStopped: false }).syncedFiles, undefined)
  for (const syncedFiles of [null, [hash], hash]) {
    assert.equal((await snapshot({ status: 'completed', syncedFiles })).syncedFiles, undefined)
    assert.equal(restore({ ...packet, syncedFiles }).syncedFiles, undefined)
  }
  const many = Object.fromEntries(Array.from({ length: 1025 }, (_, i) => ['file' + i, hash]))
  const capped = await snapshot({ status: 'completed', syncedFiles: many })
  assert.equal(Object.keys(capped.syncedFiles).length, 1024)
  assert.deepEqual(restore({ ...packet, syncedFiles: many }).syncedFiles, capped.syncedFiles)
})

test('R1-02 & R1-13: workflow context propagation, reviewNode writer diff, contextless audit routing, and custom caps', (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t)
  const ctx = { files: ['README.md'], includeWriterDiff: false }

  const planNodes = compile(makeSpec({ workflow: 'plan', access: 'ro', context: ctx }))
  assert.deepEqual(planNodes[0].context, ctx)

  const rev4Nodes = compile(makeSpec({ workflow: 'review4', access: 'ro', context: ctx }))
  assert.equal(rev4Nodes.length, 4)
  for (const n of rev4Nodes) assert.deepEqual(n.context, ctx)

  const iaNodes = compile(makeSpec({ workflow: 'implement-audit', access: 'rw', context: { files: ['README.md'] } }))
  const auditNode = iaNodes.find((n) => n.id === 'audit')
  assert.equal(auditNode.context.includeWriterDiff, true)
  assert.deepEqual(auditNode.context.files, ['README.md'])

  const rwReview = reviewNode([{ id: 'w1', role: 'core_coder', access: 'rw', goal: 'edit', deps: [] }])
  assert.equal(rwReview.context?.includeWriterDiff, true)

  // Contextless strict_auditor auto-routing excludes gemini and routes to codex instead.
  const autoAuditSub = db.submit(makeSpec({ role: 'strict_auditor', access: 'ro', goal: 'audit' }), router)
  const autoCands = db.candidates(db.task(autoAuditSub.task), router)
  assert.equal(autoCands.keys.includes('gemini/carbon'), false)
  assert.equal(autoCands.keys.includes('codex/gpt-5.4-astra'), true)

  // R1-13: Custom capabilities remain routable for established engines (codex/opencode/agy) but not gemini.
  const envCustom = makeEnv(t, {
    mutate: (c) => {
      c.roles.vision_role = { tier: 1, caps: ['read', 'vision'], chain: ['carbon', 'astra'], context: 0 }
      c.sources['codex/gpt-5.4-astra'].caps.push('vision')
      c.sources['gemini/carbon'].caps.push('vision')
    },
  })
  const vSub = envCustom.db.submit(envCustom.makeSpec({ role: 'vision_role', access: 'ro', goal: 'inspect image' }), envCustom.router)
  const vCands = envCustom.db.candidates(envCustom.db.task(vSub.task), envCustom.router)
  assert.deepEqual(vCands.keys, ['codex/gpt-5.4-astra'])
})

test('R2-03, R2-04, R2-06, R2-07, R2-10 & R2-11: review4/multi-writer context gating, pre-launch auth refund+cool, inactive session, backpressure tries & direct admit delay', (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t, {
    mutate: (c) => {
      c.money = { daily: 100000, perRun: 50000, perTask: 10000, maxUpgradeRatio: 2 }
      c.sources['gemini/carbon'].pricing = { reserve: 250, input: 100, output: 100, version: 'v1' }
      c.roles.scout.chain = ['carbon', 'astra']
    },
  })

  // R2-03: review4 without context excludes Gemini on ALL 4 nodes (including correctness scout!)
  const rev4NoCtx = db.submit(makeSpec({ workflow: 'review4', access: 'ro', goal: 'review repo' }), router)
  for (const tk of db.all(rev4NoCtx.run)) {
    assert.equal(tk.node.requireContext, true)
    assert.equal(db.candidates(tk, router).keys.some((k) => k.startsWith('gemini/')), false, `node ${tk.node.id} must exclude gemini without context`)
  }

  // R2-03: Contextless scout depending on a writer cannot route to Gemini
  const writerDepDag = db.submit(
    makeSpec({
      access: 'rw',
      nodes: [
        { id: 'w1', role: 'core_coder', access: 'rw', model: 'codex/gpt-5.4-astra', goal: 'edit' },
        { id: 's1', role: 'scout', access: 'ro', deps: ['w1'], goal: 'inspect writer' },
      ],
    }),
    router,
  )
  const s1Task = db.all(writerDepDag.run).find((tk) => tk.node.id === 's1')
  assert.equal(db.candidates(s1Task, router).keys.some((k) => k.startsWith('gemini/')), false)

  // R2-04 & R3-03: Multi-writer plan reviewNode omits unbindable includeWriterDiff, sets requireContext: true,
  // and excludes Gemini on coordinator_review when no parent context is provided (while pinned Gemini blocks cleanly)
  const multiRwReview = reviewNode([
    { id: 'w1', role: 'core_coder', access: 'rw', goal: 'edit 1', deps: [] },
    { id: 'w2', role: 'core_coder', access: 'rw', goal: 'edit 2', deps: [] },
  ])
  assert.equal(multiRwReview.context?.includeWriterDiff, undefined)
  assert.equal(multiRwReview.requireContext, true)
  const planEnv = makeEnv(t, {
    mutate: (c) => {
      c.roles.coordinator.chain = ['carbon', 'astra']
    },
  })
  const multiPlan = planEnv.db.submit(
    planEnv.makeSpec({ workflow: 'plan', access: 'rw', goal: 'plan two writers' }),
    planEnv.router,
  )
  const [planJob] = planEnv.db.admit([{ task: multiPlan.task, work: roLease }], planEnv.router)
  assert.ok(planJob)
  planEnv.db.finish(
    planJob,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w1', role: 'core_coder', access: 'rw', goal: 'edit 1', deps: [] },
          { id: 'w2', role: 'core_coder', access: 'rw', goal: 'edit 2', deps: [] },
        ],
      }),
      verified: true,
    },
    planEnv.cfg,
  )
  const coordTask = planEnv.db.all(multiPlan.run).find((tk) => tk.node.id === 'coordinator_review')
  assert.ok(coordTask, 'plan expansion must create coordinator_review')
  assert.equal(coordTask.node.requireContext, true)
  assert.equal(coordTask.node.context?.includeWriterDiff, undefined)
  assert.equal(
    planEnv.db.candidates(coordTask, planEnv.router).keys.some((k) => k.startsWith('gemini/')),
    false,
    'R3-03: contextless multi-writer coordinator_review must exclude gemini',
  )
  assert.equal(
    planEnv.db.candidates(coordTask, planEnv.router).keys.includes('codex/gpt-5.4-astra'),
    true,
  )
  // Gemini-only coordinator multi-writer plan without context must block planner with GEMINI_CONTEXT_REQUIRED
  const geminiOnlyCoordEnv = makeEnv(t, {
    mutate: (c) => {
      c.roles.coordinator.chain = ['carbon']
      c.roles.core_coder.chain = ['astra']
    },
  })
  const geminiOnlyPlan = geminiOnlyCoordEnv.db.submit(
    geminiOnlyCoordEnv.makeSpec({ workflow: 'plan', access: 'rw', goal: 'plan two writers gemini-only coord' }),
    geminiOnlyCoordEnv.router,
  )
  const [geminiOnlyPlanJob] = geminiOnlyCoordEnv.db.admit([{ task: geminiOnlyPlan.task, work: roLease }], geminiOnlyCoordEnv.router)
  assert.equal(geminiOnlyPlanJob.source, 'gemini/carbon')
  geminiOnlyCoordEnv.db.finish(
    geminiOnlyPlanJob,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w1', role: 'core_coder', access: 'rw', goal: 'edit 1', deps: [] },
          { id: 'w2', role: 'core_coder', access: 'rw', goal: 'edit 2', deps: [] },
        ],
      }),
      verified: true,
    },
    geminiOnlyCoordEnv.cfg,
  )
  assert.equal(geminiOnlyCoordEnv.db.task(geminiOnlyPlan.task).phase, 'blocked')
  assert.match(geminiOnlyCoordEnv.db.task(geminiOnlyPlan.task).reason ?? '', /GEMINI_CONTEXT_REQUIRED/)
  assert.equal(geminiOnlyCoordEnv.db.all(geminiOnlyPlan.run).length, 1, 'blocked multi-writer plan must not spawn orphan child tasks')

  // R2-06: Pre-launch Gemini auth_expired (prepareFailed: true, fault: 'auth') refunds priced reserve, cools account, and re-queues for failover
  const authSub = db.submit(makeSpec({ role: 'scout', access: 'ro', goal: 'reason about algorithm' }), router)
  const [authJob] = db.admit([{ task: authSub.task, work: roLease }], router)
  assert.equal(authJob.source, 'gemini/carbon')
  db.finish(authJob, { answer: '', fault: 'auth', prepareFailed: true, uncertain: false, reason: 'Gemini auth expired' }, cfg)
  assert.equal(db.task(authSub.task).phase, 'queued')
  assert.equal(db.row("SELECT coalesce(sum(spent),0) AS s FROM funds WHERE k LIKE 'usd:%'").s, 0)
  assert.equal(db.row("SELECT coalesce(sum(provisional),0) AS p FROM funds WHERE k LIKE 'usd:%'").p, 0)
  assert.equal(db.health().some((h) => h.fault === 'cost_review'), false)
  assert.equal(db.health().some((h) => h.fault === 'auth'), true)
  const [failoverJob] = db.admit([{ task: authSub.task, work: roLease }], router)
  assert.equal(failoverJob.source, 'codex/gpt-5.4-astra')
  db.finish(failoverJob, { answer: 'done', verified: true }, cfg)

  // R2-10 & R2-11: localBackpressure restores tries on cancelling/inactive AND direct Store.admit enforces preClaimNotBefore
  const envBp = makeEnv(t)
  const bpSub = envBp.db.submit(envBp.makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), envBp.router)
  const [bpJob] = envBp.db.admit([{ task: bpSub.task, work: roLease }], envBp.router)
  envBp.db.finish(bpJob, { answer: '', fault: 'transport', localBackpressure: true, delay: 5000, uncertain: false, reason: 'capacity-full' }, envBp.cfg)
  assert.equal(envBp.db.admit([{ task: bpSub.task, work: roLease }], envBp.router).length, 0, 'direct Store.admit must respect preClaimNotBefore')

  const cancelBp = envBp.db.submit(envBp.makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), envBp.router)
  const [cancelBpJob] = envBp.db.admit([{ task: cancelBp.task, work: roLease }], envBp.router)
  envBp.db.exec("UPDATE tasks SET phase='cancelling', data=json_set(data,'$.phase','cancelling') WHERE id=?", cancelBp.task)
  envBp.db.finish(cancelBpJob, { answer: '', fault: 'transport', localBackpressure: true, uncertain: false, reason: 'capacity-full' }, envBp.cfg)
  assert.equal(envBp.db.task(cancelBp.task).tries, 0, 'cancelling localBackpressure must restore tries')

  // R2-07 & R2-10: settleInactiveAttempt preserves session and restores tries on localBackpressure
  const inactSub = envBp.db.submit(envBp.makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), envBp.router)
  const [inactJob] = envBp.db.admit([{ task: inactSub.task, work: roLease }], envBp.router)
  envBp.db.exec("UPDATE tasks SET phase='cancelled', data=json_set(data,'$.phase','cancelled') WHERE id=?", inactSub.task)
  envBp.db.settleInactiveAttempt(inactJob, { answer: '', fault: 'transport', localBackpressure: true, uncertain: false, session: 'g_0000000000000001' }, envBp.cfg)
  assert.equal(envBp.db.task(inactSub.task).tries, 0)
  assert.equal(envBp.db.task(inactSub.task).session, 'g_0000000000000001')

  // R3-04: settleInactiveAttempt overrides a stale earlier session with current attempt's result.session
  const staleSub = envBp.db.submit(envBp.makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), envBp.router)
  const [staleJob] = envBp.db.admit([{ task: staleSub.task, work: roLease }], envBp.router)
  envBp.db.exec("UPDATE tasks SET phase='cancelled', data=json_set(data,'$.phase','cancelled','$.session','codex_stale_session') WHERE id=?", staleSub.task)
  envBp.db.settleInactiveAttempt(staleJob, { answer: '', fault: 'transport', uncertain: true, session: 'g_0000000000000002' }, envBp.cfg)
  assert.equal(envBp.db.task(staleSub.task).session, 'g_0000000000000002')
})

test('P1-03: 100-way gemini reader scheduling packs across 13 hosts and releases 100% of reservations, and assessReaderPlacement uses geminiSessionMiB', (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t, {
    mutate: (c) => {
      c.capacity = 128
      c.perRun = 512
      c.daily = 1000
      c.admission.maxMux.gemini = 8
      c.admission.geminiMiB = 256
      c.admission.geminiSessionMiB = 12
      c.admission.maxColdStarts = 4
      c.admission.initialWindow = 128
      c.admission.workerBudgetMiB = 8192
      c.admission.workerMaxMiB = undefined
    },
  })

  const tasks = Array.from({ length: 100 }, (_, i) =>
    db.submit(makeSpec({ goal: 'read slice ' + i, role: 'scout', model: 'gemini/carbon', access: 'ro' }), router).task,
  )
  const pendingBatch = tasks.map((task) => ({ task, work: roLease }))
  const admitted = []

  let guard = 0
  while (admitted.length < 100 && guard++ < 10) {
    const charges = db.hosts().map((h) => ({
      id: h.id,
      kind: 'reader',
      reserved: h.base + Math.max(0, h.used - 1) * h.extra,
      measured: h.base + Math.max(0, h.used - 1) * h.extra,
      measurementValid: true,
      settled: false,
      hardLimit: h.base + (h.width - 1) * h.extra,
      writer: false,
      starting: false,
    }))
    const gate = new Admission(cfg.admission, charges, 32768)
    const remaining = pendingBatch.filter((item) => db.task(item.task).phase === 'queued')
    const wave = db.admit(remaining, router, gate, 128)
    assert.ok(wave.length > 0)
    admitted.push(...wave)
  }

  assert.equal(admitted.length, 100)
  const hosts = db.hosts()
  assert.equal(hosts.length, 13)
  assert.deepEqual(hosts.map((h) => h.used).sort((a, b) => b - a), [8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 4])
  for (const h of hosts) {
    assert.equal(h.base, 256)
    assert.equal(h.extra, 12)
    assert.equal(h.width, 8)
  }
  assert.equal(db.row("SELECT used FROM slot_counts WHERE bucket='slot:'").used, 100)

  for (const j of admitted) db.finish(j, { answer: 'ok', verified: true }, cfg)
  assert.equal(db.row('SELECT coalesce(sum(used), 0) AS n FROM slot_counts').n, 0)
  assert.equal(db.row('SELECT count(*) AS n FROM leases').n, 0)
  assert.equal(db.row('SELECT coalesce(sum(held), 0) AS n FROM funds').n, 0)
  assert.equal(db.hosts().every((h) => h.used === 0), true)

  const env2 = makeEnv(t, {
    mutate: (c) => {
      c.admission.maxMux.gemini = 8
      c.admission.geminiMiB = 256
      c.admission.geminiSessionMiB = 8
      c.admission.opencodeSessionMiB = 128
      c.admission.workerBudgetMiB = 264
      c.admission.workerMaxMiB = undefined
      c.admission.initialWindow = 8
    },
  })
  const t1 = env2.db.submit(env2.makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), env2.router).task
  const t2 = env2.db.submit(env2.makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), env2.router).task
  const [j1] = env2.db.admit([{ task: t1, work: roLease }], env2.router, new Admission(env2.cfg.admission, [], 32768))
  assert.ok(j1)
  const h1 = env2.db.hosts()[0]
  assert.equal(h1.extra, 8)
  const tightGate = new Admission(
    env2.cfg.admission,
    [{ id: h1.id, kind: 'reader', reserved: 256, measured: 256, measurementValid: true, settled: false, hardLimit: 256 + 7 * 8, writer: false, starting: false }],
    32768,
  )
  assert.equal(env2.db.assessReaderPlacement(env2.db.task(t2), env2.cfg.repos.online, ['gemini/carbon'], env2.router, tightGate, false).feasible, true)
})

test('probeProfile rejects gemini and opencode fail-closed', async (t) => {
  const { cfg } = makeEnv(t)
  const repo = cfg.repos.online
  const geminiPassive = cfg.sources['gemini/carbon']
  const geminiNative = endpoint.parse({ ...geminiPassive, quota: 'native' })
  const opencodeNative = endpoint.parse({
    engine: 'opencode',
    provider: 'demo',
    model: 'fast',
    pool: 'flash',
    tier: 1,
    caps: ['read'],
    groups: ['demo'],
    quota: 'native',
    enabled: true,
  })
  await assert.rejects(() => probeProfile(repo, [geminiPassive]), /Native quota probe is not supported for gemini/)
  await assert.rejects(() => probeProfile(repo, [geminiNative]), /Native quota probe is not supported for gemini/)
  await assert.rejects(() => probeProfile(repo, [opencodeNative]), /Native quota probe is not supported for opencode/)
})

test('R4-04: active localBackpressure finish persists current Gemini session across requeue, cancelling, exhausted, and Codex failover paths', (t) => {
  const { cfg, router, db, makeSpec } = makeEnv(t, {
    mutate: (c) => {
      c.roles.scout.chain = ['astra', 'carbon']
    },
  })

  // Repro 1a: Active finish() with localBackpressure on retry/requeue path persists result.session.
  const requeueSub = db.submit(makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), router)
  const [requeueJob] = db.admit([{ task: requeueSub.task, work: roLease }], router)
  assert.ok(requeueJob)
  assert.equal(requeueJob.source, 'gemini/carbon')
  db.finish(
    requeueJob,
    {
      answer: '',
      fault: 'transport',
      localBackpressure: true,
      delay: 1500,
      uncertain: false,
      reason: 'session-busy',
      session: 'g_00000000000000aa',
    },
    cfg,
  )
  const afterRequeue = db.task(requeueSub.task)
  assert.equal(afterRequeue.phase, 'queued')
  assert.equal(afterRequeue.tries, 0)
  assert.equal(afterRequeue.preClaimRetries, 1)
  assert.equal(afterRequeue.session, 'g_00000000000000aa')

  // Repro 1b: Exhausted localBackpressure path (preClaimRetries > 8) persists result.session.
  const exhaustSub = db.submit(makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), router)
  db.exec(
    "UPDATE tasks SET data=json_set(data,'$.preClaimRetries',8) WHERE id=?",
    exhaustSub.task,
  )
  const [exhaustJob] = db.admit([{ task: exhaustSub.task, work: roLease }], router)
  assert.ok(exhaustJob)
  db.finish(
    exhaustJob,
    {
      answer: '',
      fault: 'transport',
      localBackpressure: true,
      delay: 1500,
      uncertain: false,
      reason: 'session-busy',
      session: 'g_00000000000000aa',
    },
    cfg,
  )
  const afterExhaust = db.task(exhaustSub.task)
  assert.equal(afterExhaust.phase, 'failed')
  assert.match(afterExhaust.reason ?? '', /Local backpressure retries exhausted/)
  assert.equal(afterExhaust.session, 'g_00000000000000aa')

  // Repro 1c: Cancelling localBackpressure path persists result.session.
  const cancelSub = db.submit(makeSpec({ role: 'scout', model: 'gemini/carbon', access: 'ro' }), router)
  const [cancelJob] = db.admit([{ task: cancelSub.task, work: roLease }], router)
  assert.ok(cancelJob)
  db.exec("UPDATE tasks SET phase='cancelling', data=json_set(data,'$.phase','cancelling') WHERE id=?", cancelSub.task)
  db.finish(
    cancelJob,
    {
      answer: '',
      fault: 'transport',
      localBackpressure: true,
      delay: 1500,
      uncertain: false,
      reason: 'session-busy',
      session: 'g_00000000000000aa',
    },
    cfg,
  )
  const afterCancel = db.task(cancelSub.task)
  assert.equal(afterCancel.phase, 'cancelled')
  assert.equal(afterCancel.tries, 0)
  assert.equal(afterCancel.session, 'g_00000000000000aa')

  // Repro 2: Codex failure leaves a prior Codex session, then failover to Gemini with
  // localBackpressure overrides the stale Codex session with the current Gemini session.
  const failoverSub = db.submit(makeSpec({ role: 'scout', access: 'ro', goal: 'analyze architecture' }), router)
  const [codexJob] = db.admit([{ task: failoverSub.task, work: roLease }], router)
  assert.ok(codexJob)
  assert.equal(codexJob.source, 'codex/gpt-5.4-astra')
  db.finish(
    codexJob,
    {
      answer: '',
      fault: 'transport',
      uncertain: false,
      reason: 'codex transport failure',
      session: 'codex_prior_session',
    },
    cfg,
  )
  assert.equal(db.task(failoverSub.task).phase, 'queued')
  assert.equal(db.task(failoverSub.task).session, 'codex_prior_session')

  const [geminiFailoverJob] = db.admit([{ task: failoverSub.task, work: roLease }], router)
  assert.ok(geminiFailoverJob)
  assert.equal(geminiFailoverJob.source, 'gemini/carbon')
  db.finish(
    geminiFailoverJob,
    {
      answer: '',
      fault: 'transport',
      localBackpressure: true,
      delay: 1500,
      uncertain: false,
      reason: 'session-busy',
      session: 'g_00000000000000bb',
    },
    cfg,
  )
  const afterFailoverBp = db.task(failoverSub.task)
  assert.equal(afterFailoverBp.phase, 'queued')
  assert.equal(afterFailoverBp.session, 'g_00000000000000bb')
})
