import { test, after } from 'node:test'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync, mkdirSync, statSync, symlinkSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import assert from 'node:assert/strict'
import { createServer } from 'node:net'
import { once } from 'node:events'
const tmp = mkdtempSync(join(tmpdir(), 'omen-native-'))
after(() => rmSync(tmp, { recursive: true, force: true }))
process.env.HOME = join(tmp, 'home')
mkdirSync(process.env.HOME, { recursive: true })
process.env.XDG_STATE_HOME = join(tmp, 'state')
process.env.XDG_CONFIG_HOME = join(tmp, 'config')
delete process.env.OMEN_SOCKET
const { Client } = await import('../dist/ipc.js')
const { sandbox } = await import('../dist/sandbox.js')
const { profileHome, profileKey, lockProfile, invalidate, generation } =
  await import('../dist/profiles.js')
const { state, privateDir, dir } = await import('../dist/paths.js')
const { requests, endpoint, config } = await import('../dist/types.js')
const { initial, Router } = await import('../dist/registry.js')
const { Store } = await import('../dist/storage/store.js')
const { domain } = await import('../dist/pool.js')
const { accountKey, quotaKey } = await import('../dist/quota.js')
const { children, parseDecision, reviewAnswer } = await import('../dist/workflow.js')
const fixture = join(tmp, 'cli')
mkdirSync(fixture)
for (const name of ['codex', 'opencode', 'agy'])
  symlinkSync(resolve('tests/fixtures/codex'), join(fixture, name))
symlinkSync(resolve('tests/fixtures/gemini-run-mcp'), join(fixture, 'gemini-run-mcp'))
process.env.PATH = fixture + ':' + process.env.PATH
function setup() {
  const c = initial()
  const a = endpoint.parse({
    engine: 'codex',
    model: 'example',
    provider: 'demo',
    pool: 'astra',
    tier: 4,
    caps: ['read'],
    enabled: true,
    groups: ['g'],
  })
  c.sources = { s: a, s2: { ...a, provider: 'other' } }
  for (const k of ['a', 'b', 'c', 'd']) {
    const path = join(tmp, k)
    mkdirSync(path, { recursive: true })
    c.repos[k] = {
      path,
      network: true,
      sources: [k === 'b' ? 's2' : 's'],
      ...(k === 'c' || k === 'd' ? { accountScope: 'isolated' } : {}),
    }
  }
  return config.parse(c)
}
test('doctor exits zero without admin socket, also for a missing forwarded socket', () => {
  for (const env of [process.env, { ...process.env, OMEN_SOCKET: join(tmp, 'nothing.sock') }]) {
    const p = spawnSync(process.execPath, ['dist/cli.js', 'doctor'], {
      env,
      timeout: 4000,
      encoding: 'utf8',
    })
    assert.equal(p.status, 0, p.stderr)
    assert.equal(JSON.parse(p.stdout).service, 'unavailable')
    assert.doesNotMatch(p.stderr, /Unhandled|Error:/)
  }
})
test('disconnected IPC rejects outstanding requests then reconnects', async () => {
  const c = new Client()
  const path = join(tmp, 'absent')
  process.env.OMEN_SOCKET = path
  const server = createServer((conn) =>
    conn.once('data', (b) =>
      conn.end(JSON.stringify({ id: JSON.parse(b).id, value: 'recovered' }) + '\n'),
    ),
  )
  try {
    const replies = await Promise.allSettled([c.call('wait'), c.call('wait')])
    assert.ok(replies.every((r) => r.status === 'rejected'))
    server.listen(path)
    await once(server, 'listening')
    assert.equal(await c.call('wait'), 'recovered')
  } finally {
    c.close()
    server.close()
    delete process.env.OMEN_SOCKET
  }
})
test('strict JSON accepts only bare objects or one unadorned outer fence', () => {
  const obj = { decision: 'approve', summary: 'Here is a literal ' + '\x60'.repeat(3) }
  const raw = JSON.stringify(obj),
    f = '\x60'.repeat(3)
  const wrap = (x, lang = 'json') => f + lang + '\n' + x + '\n' + f
  for (const payload of [
    raw,
    wrap(raw),
    wrap(raw, ''),
    wrap(raw, 'JSON').replaceAll('\n', '\r\n'),
  ]) {
    assert.deepEqual(reviewAnswer.parse(parseDecision(' \n' + payload + '\n\t')), obj)
  }
  const invalid = [
    '',
    wrap(''),
    wrap(raw, 'js'),
    wrap(raw, 'json note'),
    wrap(wrap(raw)),
    wrap(raw) + '\n' + wrap(raw),
    raw + raw,
    'ok\n' + wrap(raw),
    wrap(raw) + ' text',
    f + raw + f,
    f + 'json\n' + raw,
    raw + '\n' + f,
    wrap('{"decision":"approve","summary":"x","role":"writer"}'),
  ]
  for (const payload of invalid) assert.throws(() => reviewAnswer.parse(parseDecision(payload)))
  const plan = { nodes: [{ id: 'read', role: 'scout', goal: 'review' }] }
  assert.equal(children(wrap(JSON.stringify(plan)), { access: 'ro' })[0].access, 'ro')
  for (const extra of [
    { access: 'rw' },
    { unexpected: true },
    { deps: ['read'] },
    { id: 'coordinator_review' },
  ]) {
    assert.throws(() =>
      children(wrap(JSON.stringify({ nodes: [{ ...plan.nodes[0], ...extra }] })), { access: 'ro' }),
    )
  }
})
test('profile scope defaults to shared and separates account, engine and workspace', () => {
  const {
    repos: { a, b, c, d },
    sources: { s, s2 },
  } = setup()
  assert.equal(a.accountScope, 'shared')
  assert.equal(profileHome(a, s), profileHome(b, s))
  assert.equal(profileHome(a, s), join(state, 'accounts/shared/codex/default'))
  assert.equal(statSync(profileHome(a, s)).mode & 0o777, 0o700)
  assert.notEqual(profileHome(c, s), profileHome(d, s))
  assert.notEqual(profileHome(a, s), profileHome(c, s))
  assert.notEqual(profileHome(a, s), profileHome(a, { ...s, engine: 'agy' }))
  assert.notEqual(profileHome(a, s), profileHome(a, { ...s, account: 'second' }))
  assert.equal(profileKey(a, s), profileKey(b, s2))
  assert.notEqual(accountKey(a, s), accountKey(b, s2))
  assert.equal(quotaKey(a, s), quotaKey(b, s))
  assert.notEqual(quotaKey(a, s), quotaKey(c, s))
  assert.throws(() => profileHome(a, { ...s, account: '../other' }))
})
test('profile sharing does not overrule capacity or endpoint limits', () => {
  const c = setup(),
    router = new Router(c),
    db = new Store(':memory:')
  const make = (k) => {
    const t = db.submit(requests.run.parse({ key: k, repo: k, goal: 'read' }), router)
    return { task: t.task, work: { path: c.repos[k].path, writer: false, identity: k } }
  }
  c.sources.s.limit = 2
  const a = make('a'),
    b = make('b'),
    isolated = make('c')
  const jobs = db.admit([a, b, isolated], router)
  assert.equal(jobs.length, 3)
  assert.equal(db.row("SELECT count(*) n FROM leases WHERE k LIKE 'profile:%'").n, 0)
  const held = make('d')
  assert.equal(db.admit([held], router).length, 0)
  assert.equal(db.task(held.task).tries, 0)
  db.finish(jobs[0], { answer: 'ok', verified: true }, c)
  assert.equal(db.admit([held], router)[0].task, held.task)
  db.db.close()
})
test('profile lock fences concurrent writes and changes the shared host domain on rotation', async () => {
  const {
    repos: { a, b, c },
    sources: { s },
  } = setup()
  const unlock = lockProfile(a, s)
  assert.throws(() => lockProfile(b, s), /busy/)
  lockProfile(c, s)()
  unlock()
  lockProfile(b, s)()
  const key = () =>
    domain({
      workspace: { path: a.path, writer: false },
      repo: a,
      source: 's',
      endpoint: s,
      generation: generation(a, s),
    })
  const before = key()
  invalidate(c, s)
  assert.equal(key(), before)
  invalidate(b, s)
  assert.notEqual(key(), before)
})
test('native launch argv differ only in the dedicated account mount', () => {
  const {
    repos: { a },
    sources: { s },
  } = setup()
  for (const engine of ['codex', 'opencode', 'agy']) {
    const e = { ...s, engine }
    const job = {
      workspace: { kind: 'copy', path: a.path, writer: true },
      repo: a,
      attempt: 'native',
      endpoint: e,
    }
    privateDir(dir(job.attempt))
    const scoped = { ...a, accountScope: 'isolated' }
    const first = sandbox(job),
      second = sandbox({ ...job, repo: scoped })
    assert.deepEqual(first, second)
    assert.equal(first.at(-1), '/opt/omen/engine.js')
    assert.ok(!first.includes(profileHome(a, e)))
    assert.ok(!second.includes(profileHome(scoped, e)))
    assert.ok(!first.includes(process.env.HOME))
    assert.ok(!sandbox({ ...job, repo: { ...a, network: false } }).includes(profileHome(a, e)))
    assert.ok(
      !sandbox({ ...job, repo: { ...a, verify: ['true'] } }, true).includes(profileHome(a, e)),
    )
  }
  {
    const e = { ...s, engine: 'gemini' }
    const job = {
      workspace: { kind: 'reader', path: a.path, identity: 'a', writer: false },
      repo: a,
      attempt: 'native-gemini',
      endpoint: e,
    }
    privateDir(dir(job.attempt))
    const scoped = { ...a, accountScope: 'isolated' }
    const first = sandbox(job),
      second = sandbox({ ...job, repo: scoped })
    assert.deepEqual(first, second)
    assert.equal(first.at(-1), '/opt/omen/engine.js')
    assert.ok(first.includes('/opt/gemini-run-mcp'))
    assert.ok(first.includes('/opt/omen-bin/gemini-node'))
    assert.ok(!first.includes(profileHome(a, e)))
    assert.ok(!second.includes(profileHome(scoped, e)))
    assert.ok(!first.includes(process.env.HOME))
    assert.throws(
      () => sandbox({ ...job, workspace: { kind: 'copy', path: a.path, writer: true } }),
      /read-only/,
    )
    assert.throws(() => sandbox({ ...job, repo: { ...a, network: false } }), /read-only|network/)
    assert.ok(
      !sandbox({ ...job, repo: { ...a, verify: ['true'] } }, true).includes(profileHome(a, e)),
    )
  }
})

if (process.env.OMEN_SYSTEM_TEST)
  test('native probe shares one call among models and cannot race an account writer', async () => {
    const { probeProfile } = await import('../dist/quota.js')
    const { copyFileSync, chmodSync, readFileSync, unlinkSync } = await import('node:fs')
    // Replace the temporary symlink so a chmod never touches the project fixture.
    const path = join(fixture, 'codex')
    unlinkSync(path)
    copyFileSync('tests/fixtures/codex', path)
    chmodSync(path, 0o700)
    const {
      repos: { a },
      sources: { s },
    } = setup()
    const endpoints = ['one', 'two'].map((quotaBucket) => ({ ...s, quota: 'native', quotaBucket }))
    const release = lockProfile(a, s)
    try {
      await assert.rejects(probeProfile(a, endpoints), /busy/)
    } finally {
      release()
    }
    const values = await probeProfile(a, endpoints)
    assert.deepEqual(
      values.map((q) => q.remaining),
      [80, 40],
    )
    assert.equal(
      (await import('node:fs')).existsSync(join(profileHome(a, s), 'probe-count')),
      false,
    )
  })
