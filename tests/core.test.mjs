import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, realpathSync, rmSync, writeFileSync, readFileSync, mkdirSync, symlinkSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { execFileSync } from 'node:child_process'
import { PassThrough } from 'node:stream'
import { Store } from '../dist/storage/store.js'
import { initial, Router, change } from '../dist/registry.js'
import { requests, endpoint } from '../dist/types.js'
import { compile } from '../dist/workflow.js'
import { encode, fill, page } from '../dist/tokens.js'
import { inspect, overlap } from '../dist/work.js'
import { dir, hash, privateDir, stable } from '../dist/paths.js'
import { classify, usageDelta, agy, codex, openCode, rules } from '../dist/adapters/engines.js'
function setup() {
  const c = initial()
  const source = (pool, tier, group, priority) =>
    endpoint.parse({
      engine: 'codex',
      provider: 'demo',
      pool,
      model: pool,
      caps: ['code', 'reason', 'read', 'audit', 'plan'],
      enabled: true,
      groups: [group],
      tier,
      priority,
    })
  c.sources = {
    a: source('sol', 3, 'one', 1),
    b: source('sol', 3, 'one', 2),
    c: source('astra', 4, 'two', 3),
  }
  c.repos.demo = {
    path: realpathSync(tmpdir()),
    network: false,
    sources: ['a', 'b', 'c'],
    write: true,
    verify: ['true'],
  }
  const db = new Store(':memory:'),
    r = new Router(c)
  const spec = (key, other = {}) =>
    requests.run.parse({
      key,
      repo: 'demo',
      goal: 'Review code',
      role: 'core_coder',
      access: 'rw',
      ...other,
    })
  const submit = (key, other) => db.submit(spec(key, other), r)
  const admit = (t, params = {}) =>
    db.admit(
      [
        {
          task: t.task,
          work: {
            path: '/work',
            identity: 'a',
            writer: true,
            branch: 'feature',
            common: 'repo',
            base: 'dead',
            ...params,
          },
        },
      ],
      r,
    )[0]
  return { c, db, r, spec, submit, admit }
}
test('empty registry refuses unknown repositories without reserving the key', () => {
  const { c, db, submit } = setup()
  const repo = c.repos.demo
  delete c.repos.demo
  assert.throws(() => submit('grant'), /REPO_NOT_REGISTERED.*omen repo demo/)
  assert.equal(db.row('select count(*) as n from runs').n, 0)
  c.repos.demo = { ...repo, write: false }
  assert.throws(() => submit('grant'), /REPO_READ_ONLY/)
  c.repos.demo = repo
  assert.equal(submit('grant').state, 'queued')
})
test('idempotency keys bind request contents and control epoch', () => {
  const { submit, db } = setup(),
    run = submit('x')
  assert.deepEqual(submit('x'), run)
  assert.throws(() => submit('x', { goal: 'different' }), /conflict/)
  const a = { op: 'adopt', epoch: 1, target: run.run, key: 'y' }
  assert.equal(db.control(a).epoch, 2)
  assert.equal(db.control(a).epoch, 2)
  assert.throws(() => db.control({ ...a, key: 'z' }), /stale/)
})
test('writer conflicts, inode alias, path overlap, branch and rollback', () => {
  const { db, submit, admit } = setup()
  const x = submit('x'),
    y = submit('y')
  const first = admit(x)
  assert.ok(first)
  for (const change of [
    { path: '/alias', branch: 'y' },
    { path: '/work/sub', identity: 'b', branch: 'y' },
    { path: '/separate', identity: 'b' },
  ])
    assert.equal(admit(y, change), undefined)
  assert.equal(db.row('select sum(held) n from funds').n, 3)
  assert.equal(db.outstanding().length, 1)
  assert.equal(admit(x), undefined)
  assert.ok(admit(y, { path: '/other', identity: 'b', branch: 'other' }))
  assert.ok(!overlap('/work', '/workspace'))
})
test('shared quota, no downgrade, checkpoints, stale outcome fencing', () => {
  const { db, submit, admit, c } = setup(),
    t = submit('x'),
    a = admit(t)
  assert.equal(a.source, 'a')
  assert.ok(db.finish(a, { answer: 'partial', fault: 'quota', checkpoint: 'snap' }, c))
  assert.equal(db.row("select holder from leases where k='inode:a'").holder, t.task)
  const b = admit(t)
  assert.equal(b.source, 'c')
  assert.equal(b.expected, 'snap')
  assert.equal(db.finish(a, { answer: 'stale', verified: true }, c), false)
  db.finish(b, { fault: 'quota', answer: '', checkpoint: 'snap2' }, c)
  db.exec("delete from health where k='g:one'")
  assert.equal(admit(t), undefined)
  assert.equal(db.task(t.task).phase, 'waiting')
})
test('budget and slots cannot be inflated by request', () => {
  const { c, submit, admit, db } = setup()
  c.capacity = 1
  c.daily = 1
  const a = admit(submit('x')),
    t = submit('b')
  assert.equal(admit(t, { path: '/b', branch: 'b', identity: 'b' }), undefined)
  const fakeCkpt = hash(stable([a.workspace, '', []]))
  privateDir(dir(a.attempt))
  writeFileSync(join(dir(a.attempt), 'changes'), '[]')
  writeFileSync(
    join(dir(a.attempt), 'checkpoint'),
    JSON.stringify({
      workspace: a.workspace,
      staged: '',
      digest: fakeCkpt,
      filesDigest: hash(stable([])),
      files: [],
    }),
  )
  db.finish(a, { answer: 'ok', verified: true, checkpoint: fakeCkpt, verifiedDigest: fakeCkpt }, c)
  assert.equal(admit(t, { path: '/b', branch: 'b', identity: 'b' }), undefined)
  assert.equal(db.task(t.task).phase, 'blocked')
  assert.throws(() => requests.run.parse({ capacity: 999, key: 'x', goal: 'test', repo: 'demo' }))
})
test('unconfirmed results retain writer and never blindly replay', () => {
  const { c, submit, admit, db } = setup(),
    t = submit('x'),
    j = admit(t)
  db.finish(j, { answer: '', fault: 'transport', uncertain: true }, c)
  assert.equal(db.task(t.task).phase, 'reconcile')
  assert.equal(admit(submit('y')), undefined)
  assert.throws(() => db.control({ key: 'r', op: 'retry', target: t.run, epoch: 1 }))
})
test('policy refusal and test failure never cause provider failover', () => {
  for (const fault of ['policy', 'task']) {
    const { c, submit, admit, db } = setup(),
      t = submit('x')
    db.finish(admit(t), { answer: '', fault, checkpoint: 'a' }, c)
    assert.deepEqual(db.health(), [])
    assert.equal(admit(t), undefined)
  }
})
test('graph checks, planner delegation and readiness', () => {
  const { c, submit, admit, db, spec } = setup()
  const node = { id: 'a', role: 'scout', goal: 'read' }
  assert.throws(() => compile(spec('a', { nodes: [{ ...node, deps: ['a'] }] })), /Cycle/)
  assert.throws(
    () => compile(spec('a', { access: 'ro', nodes: [{ ...node, access: 'rw' }] })),
    /writes/,
  )
  const t = submit('abc', { workflow: 'plan', access: 'ro' }),
    j = admit(t, { writer: false })
  const body = JSON.stringify({ nodes: [node, { ...node, id: 'b', deps: ['a'] }] })
  db.finish(j, { answer: body, verified: true }, c)
  assert.equal(db.all(t.run).length, 4)
  assert.equal(db.pending()[0].node.id, 'a')
})
test('unknown pools do not fall through and implicit routing keeps its eligibility floor', () => {
  const { r, spec, c } = setup()
  assert.deepEqual(r.candidates(spec('x', { model: 'flash' }), 'core_coder', 0, 0), [])
  c.repos.demo.sources = ['a']
  assert.deepEqual(r.candidates(spec('x'), 'core_coder', 0, 0), ['a'])
  assert.deepEqual(r.candidates(spec('x'), 'core_coder', 4, 0), [])
  change(c, { op: 'disable', source: 'a' })
  assert.deepEqual(new Router(c).candidates(spec('x'), 'core_coder', 0, 0), [])
})
test('bounded multilingual output and water filling', () => {
  const x = ['a', 'b', '试'.repeat(120), '🐘'.repeat(240)]
  const out = fill(x, 80)
  assert.equal(out[0], 'a')
  assert.ok(out.reduce((n, v) => n + encode(v).length, 0) <= 80)
  const text = '🐘分词'.repeat(120)
  let i = 0,
    s = ''
  do {
    const p = page(text, i, 9)
    s += p.content
    i = p.next
  } while (i !== null)
  assert.equal(s, text)
})
test('retry classification and cumulative usage', () => {
  assert.equal(classify({ status: 429 }).fault, 'limit')
  assert.equal(classify({ status: 429, reason: 'billing_exhausted' }).fault, 'billing')
  assert.equal(classify({ message: 'tests produced 429 lines' }).fault, 'unknown')
  // HTTP 5xx gateway/upstream/socket failures classify as recoverable transport/overload, not unknown.
  assert.equal(
    classify({
      type: 'provider.internal',
      message: 'Provider request failed with HTTP 502: Bad Gateway',
      status: 502,
      response: { body: 'Bad Gateway' },
    }).fault,
    'transport',
  )
  assert.equal(classify({ message: 'Provider request failed with HTTP 502: Bad Gateway' }).fault, 'transport')
  assert.equal(classify({ status: 504 }).fault, 'transport')
  assert.equal(classify({ status: 500 }).fault, 'transport')
  assert.equal(classify({ status: 522 }).fault, 'transport')
  assert.equal(classify({ data: { status: 502 } }).fault, 'transport')
  assert.equal(classify({ code: 'ECONNREFUSED', message: 'connect ECONNREFUSED 127.0.0.1:9999' }).fault, 'transport')
  assert.equal(classify({ message: 'fetch failed' }).fault, 'transport')
  assert.equal(classify({ message: 'socket hang up' }).fault, 'transport')
  assert.equal(classify({ message: 'Local provider bridge unavailable' }).fault, 'transport')
  assert.equal(classify({ message: 'Provider request failed with HTTP 503: Service Unavailable' }).fault, 'overload')
  // Precedence and negative false-positive guards.
  assert.equal(classify({ status: 502, reason: 'billing_exhausted' }).fault, 'billing')
  assert.equal(classify({ status: 500, type: 'policy_denied' }).fault, 'policy')
  assert.equal(classify({ message: 'tests produced 502 lines' }).fault, 'unknown')
  assert.equal(classify({ message: 'pipeline step returned 500 items' }).fault, 'unknown')
  assert.equal(classify({ message: 'status 5000 ok' }).fault, 'unknown')
  assert.deepEqual(usageDelta({ total_tokens: 50 }, { total_tokens: 73 }), { total_tokens: 23 })
})
test('HTTP 502 Bad Gateway cools dead endpoint and fails over to sibling source', () => {
  const { c, submit, admit, db } = setup()
  c.repos.demo.network = true
  const t = submit('gateway-502', { access: 'ro' })
  const first = admit(t, { writer: false })
  assert.equal(first.source, 'a')
  const classified = classify({
    type: 'provider.internal',
    message: 'Provider request failed with HTTP 502: Bad Gateway',
    status: 502,
    response: { body: 'Bad Gateway' },
  })
  assert.equal(classified.fault, 'transport')
  db.finish(first, { answer: '', ...classified }, c)
  assert.equal(db.task(t.task).phase, 'queued')
  assert.ok(db.health().some((h) => h.k === 'e:a' && h.fault === 'transport'))
  const score = db.score('a', c.repos.demo, c.sources.a)
  assert.equal(score.attempts, 1)
  assert.ok(score.success < 0.5)
  assert.equal(db.sourceStats(c).find((s) => s.source === 'a')?.status, 'transport')
  const second = admit(t, { writer: false })
  assert.equal(second.source, 'b')
})
test('actual linked checkout required, primary and symlink rejected', (t) => {
  const tmp = realpathSync(mkdtempSync(join(tmpdir(), 'omen-test-')))
  t.after(() => rmSync(tmp, { recursive: true, force: true }))
  const path = join(tmp, 'repo'),
    wt = join(tmp, 'wt'),
    repo = { path, write: true }
  mkdirSync(path)
  const git = (...args) => execFileSync('git', ['-C', path, ...args], { stdio: 'ignore' })
  git('init')
  writeFileSync(join(path, 'file'), 'ok')
  git('add', 'file')
  git('-c', 'user.name=Tester', '-c', 'user.email=demo@example.org', 'commit', '-m', 'initial')
  git('worktree', 'add', '-b', 'branch', wt)
  assert.equal(inspect(repo, wt, true, 'branch').branch, 'branch')
  assert.throws(() => inspect(repo, path, true, 'branch'))
  assert.throws(() => inspect(repo, wt, true, 'wrong'))
  symlinkSync(wt, join(tmp, 'alias'))
  assert.throws(() => inspect(repo, join(tmp, 'alias'), true, 'branch'))
  assert.equal(readFileSync(join(path, 'file'), 'utf8'), 'ok')
})
function pipes(events) {
  const stdin = new PassThrough(),
    stdout = new PassThrough()
  stdout.end(events.map((x) => JSON.stringify(x)).join('\n') + '\n')
  return { stdin, stdout }
}
test('Codex handshake and interrupted turn', async () => {
  const p = pipes([
    { id: 1, result: {} },
    {
      id: 2,
      result: {
        thread: { id: 'th' },
        cwd: '/work',
        model: 'test',
        activePermissionProfile: { id: 'omen-reader', extends: ':read-only' },
        sandbox: {
          type: 'workspaceWrite',
          networkAccess: false,
          excludeSlashTmp: true,
          excludeTmpdirEnvVar: true,
          writableRoots: ['/tmp/omen-cache', '/tmp/target', '/tmp/pip-cache'],
        },
        approvalPolicy: 'never',
      },
    },
    { id: 3, result: { turn: { id: 't' } } },
    {
      method: 'turn/completed',
      params: { threadId: 'th', turn: { id: 't', status: 'interrupted' } },
    },
  ])
  const r = await codex(p, { workspace: { writer: false }, endpoint: { model: 'test' } }, () => {})
  assert.ok(r.fault)
  assert.match(p.stdin.read().toString(), /initialized/)
})
test('Agy soft denial is not success', async () => {
  const p = pipes([
    { event: 'step_update', step_update: { tool_info: { error: { type: 'permission.denied' } } } },
    { event: 'result', result: { status: 'SUCCESS', response: 'ok' } },
  ])
  assert.equal((await agy(p, { goal: 'test' }, () => {})).fault, 'policy')
})
test('OpenCode listens before prompt and selects only a new reply', async (t) => {
  const old = global.fetch
  t.after(() => (global.fetch = old))
  let stream,
    submitted = false
  const model = { providerID: 'p', id: 'm' }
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
      assert.ok(stream)
      submitted = true
      stream.enqueue(
        new TextEncoder().encode(
          'data: {"type":"session.execution.succeeded","data":{"sessionID":"s"}}\n\n',
        ),
      )
      return Response.json({})
    }
    if (url.endsWith('/message'))
      return Response.json({
        data: (submitted ? ['old', 'new'] : ['old']).map((id) => ({
          type: 'assistant',
          finish: 'stop',
          id,
          model,
          content: [{ type: 'text', text: id }],
        })),
      })
    return Response.json({
      data: { id: 's', permissions: rules(false), location: { directory: '/work' }, model },
    })
  }
  const out = await openCode(
    { endpoint: { provider: 'p', model: 'm' }, workspace: { writer: false } },
    () => {},
    'http://localhost',
    'fixture',
  )
  assert.equal(out.answer, 'new')
})
test('three concurrent workers cannot duplicate a half-open quota probe', () => {
  const { db, c, submit, admit } = setup()
  c.sources.c.enabled = false
  db.exec("INSERT INTO health VALUES('g:one',0,'limit')")
  const a = submit('x'),
    b = submit('y'),
    third = submit('z')
  assert.ok(admit(a))
  assert.equal(admit(b, { path: '/wt2', identity: 'b', branch: 'bar' }), undefined)
  assert.equal(admit(third, { path: '/wt3', identity: 'c', branch: 'baz' }), undefined)
})
test('a file checkpoint cannot be reused after unverified changes', () => {
  const { db, c, submit, admit } = setup(),
    t = submit('x')
  const j = admit(t)
  db.finish(j, { answer: 'looks good', verified: true }, c)
  assert.equal(db.task(t.task).phase, 'reconcile')
  db.reconcile(j)
  assert.equal(db.outstanding().length, 0)
  assert.throws(() => db.reconcile(j))
})
test('role graph cannot request undeclared source powers', () => {
  const { submit } = setup()
  assert.throws(() => submit('q', { overrides: { core_coder: ['other'] } }))
  assert.throws(() => submit('z', { caps: ['vision'] }))
})
test('reserved request survives a DB connection restart', (t) => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'ost-')))
  t.after(() => rmSync(root, { force: true, recursive: true }))
  const file = join(root, 'db'),
    { r, spec } = setup()
  const db = new Store(file),
    a = db.submit(spec('x'), r)
  const [j] = db.admit(
    [
      {
        task: a.task,
        work: { writer: true, path: '/a', identity: 'x', common: 'git', branch: 'b', base: 'oid' },
      },
    ],
    r,
  )
  db.db.close()
  const after = new Store(file)
  assert.deepEqual(after.submit(spec('x'), r), a)
  assert.equal(after.outstanding()[0].job.attempt, j.attempt)
  assert.equal(after.outstanding()[0].state, 'pending')
  after.db.close()
})

test('no implicit multi-branch fan-in or writer inheritance', () => {
  const { spec } = setup()
  const n = { goal: 'g', role: 'core_coder', access: 'rw' }
  const nodes = [
    { ...n, id: 'a' },
    { ...n, id: 'b' },
    { ...n, id: 'review', access: 'ro', deps: ['a', 'b'] },
  ]
  assert.throws(() => compile(spec('a', { nodes })), /single read-only/)
})

test('role discovery, single-task defaults and actionable routing errors', async (t) => {
  const { tools } = await import('../dist/tools.js')
  const { c, db, r, spec } = setup()
  t.after(() => db.db.close())
  const schema = tools.find((tool) => tool.name === 'omen_run').inputSchema
  assert.ok(!schema.required.includes('role'))
  const help = schema.properties.role.description
  for (const name of [...Object.keys(c.roles), 'omen_roster']) assert.ok(help.includes(name))
  for (const [access, model, role] of [
    ['ro', undefined, 'scout'],
    ['rw', undefined, 'scout'],
    ['ro', 'sol', 'scout'],
    ['rw', 'sol', 'core_coder'],
  ]) {
    assert.equal(compile(spec('defaults', { role: undefined, access, model }))[0].role, role)
  }
  c.roles = { custom: c.roles.scout, scout: c.roles.scout }
  for (const role of ['auditor', 'constructor']) {
    assert.throws(() => r.candidates(spec('missing'), role, 0, 0), {
      message: `Unknown role "${role}". Available roles: custom, scout`,
    })
  }
  assert.throws(() => r.candidates(spec('repo', { repo: 'missing' }), 'custom', 0, 0), {
    message: 'Unknown repository "missing"',
  })
})
