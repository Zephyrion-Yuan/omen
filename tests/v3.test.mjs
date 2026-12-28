import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { createServer as createHttpServer, request as httpRequest } from 'node:http'
import { createConnection, createServer as createNetServer } from 'node:net'
import { spawnSync } from 'node:child_process'
import { once } from 'node:events'
import {
  chmodSync,
  closeSync,
  existsSync,
  fstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  readdirSync,
  realpathSync,
  renameSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
  writeSync,
  fsyncSync,
} from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { PassThrough } from 'node:stream'
import { DatabaseSync } from 'node:sqlite'

const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-v3-')))
after(() => rmSync(root, { recursive: true, force: true }))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'conf')

const { privateDir, dir, hash, state } = await import('../dist/paths.js')
privateDir(state)
const { endpoint, requests } = await import('../dist/types.js')
const { initial, validate, mergeDiscovered, Router } = await import('../dist/registry.js')
const { repository } = await import('../dist/project.js')
const { resolveFacts, preflightVerify, resolveScopedVerify } = await import('../dist/facts.js')
const { expireGrants } = await import('../dist/auto.js')
const { securityFingerprint, authorized } = await import('../dist/fingerprints.js')
const { domain } = await import('../dist/pool.js')
const { agy, agyArgs } = await import('../dist/adapters/engines.js')
const { verifyResult, reverifyCopyTask } = await import('../dist/supervisor.js')
const { verifier } = await import('../dist/resources.js')
const { profileHome, projectProfile } = await import('../dist/profiles.js')
const { inspectProviderEgress, startEgressProxy, allowHost, PROXY_KEY_SENTINEL } = await import(
  '../dist/egress-proxy.js'
)
const {
  git,
  allocate,
  checkpoint,
  common,
  computeGitGcInventory,
  computeGitGcInventoryAsync,
  inspect,
  kernelLock,
  materializeFrozenGitVerifyDir,
  snapshot,
  verifyFrozenGitVerifyDir,
  verifyWorkspace,
  verifyWorkspaceAsync,
  withGitAdminLockAsync,
} = await import('../dist/work.js')
const { decodeStrictUtf8Records, deleteBranchRefAtomic, gitRaw } = await import(
  '../dist/git-capability.js'
)
const { Store } = await import('../dist/storage/store.js')
const { integrateRun, recoverIntegrations, reconcileIntegration } = await import('../dist/integrate.js')
const { runGc, runGcAsync, recoverGcReclaims, restoreQuarantinedForRetryAsync } = await import(
  '../dist/gc.js'
)
const { upstreamProxyFor } = await import('../dist/network.js')
const {
  allocateCopy,
  applyCopy,
  computeCopyGcInventory,
  computeCopyGcInventoryAsync,
  copyCheckpoint,
  copySnapshot,
  identity,
  recoverCopyApplies,
} = await import('../dist/copy.js')
const { Admission, admitWithSlidingScan } = await import('../dist/admission.js')
const { execute, sandbox } = await import('../dist/sandbox.js')

function simulate(frames) {
  const stdin = new PassThrough(),
    stdout = new PassThrough()
  stdout.end(frames.map((x) => JSON.stringify(x)).join('\n') + '\n')
  return { stdin, stdout }
}

test('P0-1 & P0-5: empty repo evolves without @integrity crash; explicit grant narrowing revokes, dynamic deps split host domain', () => {
  const cfg = initial()
  cfg.sources['provider-a/deepseek-v4.1-flash'] = endpoint.parse({
    engine: 'opencode',
    provider: 'provider-a',
    model: 'deepseek-v4.1-flash',
    pool: 'flash',
    tier: 1,
    caps: ['read', 'code'],
    groups: ['provider-a'],
    enabled: true,
    egressHosts: ['custom.example.com'],
  })
  const proj = join(root, 'evolving')
  mkdirSync(proj)
  cfg.repos.evolving = {
    ...repository(cfg, proj, ['--write']),
    verify: ['@integrity'],
    deps: [],
  }
  validate(cfg)
  assert.deepEqual(cfg.repos.evolving.verify, [])
  assert.equal(cfg.repos.evolving.sources, '*')

  const f1 = resolveFacts(cfg.repos.evolving, true)
  assert.equal(f1.writerKind, 'copy')
  assert.equal(f1.verifyKind, 'integrity')
  assert.deepEqual(f1.verify, [])
  preflightVerify(f1, cfg.repos.evolving)

  const ep = cfg.sources['provider-a/deepseek-v4.1-flash']
  const fpBefore = securityFingerprint(cfg.repos.evolving, ep, true)
  const domBefore = domain({
    attempt: 'a1',
    source: 'provider-a/deepseek-v4.1-flash',
    endpoint: ep,
    repo: cfg.repos.evolving,
    repoKey: 'evolving',
    facts: f1,
    workspace: { kind: 'reader', path: proj, identity: 'id1', writer: false },
    generation: 'g1',
    memoryMiB: 512,
  })

  // Grow .git + package.json + node_modules:
  git(proj, 'init', '-q')
  writeFileSync(
    join(proj, 'package.json'),
    JSON.stringify({ name: 'evolving', scripts: { test: 'node -e "process.exit(0)"' } }),
  )
  mkdirSync(join(proj, 'node_modules'))
  git(proj, 'add', 'package.json')
  git(proj, '-c', 'user.name=test', '-c', 'user.email=test@example.org', 'commit', '-qm', 'init')

  const f2 = resolveFacts(cfg.repos.evolving, true)
  assert.equal(f2.writerKind, 'git')
  assert.equal(f2.verifyKind, 'command')
  assert.deepEqual(f2.verify, ['npm', 'test'])
  assert.ok(f2.deps.includes('node_modules'))
  preflightVerify(f2, cfg.repos.evolving)

  // Dynamic deps growth does NOT revoke in-flight Writer, but DOES split warm Host domain for new tasks!
  assert.equal(securityFingerprint(cfg.repos.evolving, ep, true), fpBefore)
  const domAfter = domain({
    attempt: 'a2',
    source: 'provider-a/deepseek-v4.1-flash',
    endpoint: ep,
    repo: cfg.repos.evolving,
    repoKey: 'evolving',
    facts: f2,
    workspace: { kind: 'reader', path: proj, identity: 'id1', writer: false },
    generation: 'g1',
    memoryMiB: 512,
  })
  assert.notEqual(domBefore, domAfter)

  const fakeJob = {
    source: 'provider-a/deepseek-v4.1-flash',
    endpoint: structuredClone(ep),
    repo: structuredClone(cfg.repos.evolving),
    repoKey: 'evolving',
    workspace: { writer: true, kind: 'git', path: join(root, 'wt') },
  }
  assert.equal(authorized(cfg, fakeJob), true)

  // P0-05: Narrowing endpoint.egressHosts or explicit repo.deps MUST revoke immediately!
  const narrowedEpCfg = structuredClone(cfg)
  narrowedEpCfg.sources['provider-a/deepseek-v4.1-flash'].egressHosts = []
  assert.equal(authorized(narrowedEpCfg, fakeJob), false)

  const withExplicitDep = { ...fakeJob, repo: { ...fakeJob.repo, deps: ['node_modules'] } }
  const cfgWithDep = structuredClone(cfg)
  cfgWithDep.repos.evolving.deps = ['node_modules']
  assert.equal(authorized(cfgWithDep, withExplicitDep), true)
  cfgWithDep.repos.evolving.deps = []
  assert.equal(authorized(cfgWithDep, withExplicitDep), false)

  const badRepo = { ...cfg.repos.evolving, verify: ['nonexistent-binary-omen-v3-xyz'] }
  const fBad = resolveFacts(badRepo, true)
  assert.throws(() => preflightVerify(fBad, badRepo), /VERIFY_UNAVAILABLE/)
})

test('P0-4 & P1-12: wildcard sources="*", expireGrants intersection, and conservative mergeDiscovered', () => {
  const cfg = initial()
  const baseEp = (model, overrides = {}) =>
    endpoint.parse({
      engine: 'opencode',
      provider: 'provider-a',
      model,
      pool: 'flash',
      tier: 1,
      caps: ['read'],
      groups: ['provider-a'],
      enabled: true,
      ...overrides,
    })
  cfg.sources['s1'] = baseEp('m1', { priority: 0, limit: 64 })
  cfg.sources['legacyDisabled'] = baseEp('m2', { enabled: false, limit: 2 })
  cfg.sources['customDisabled'] = baseEp('m4', {
    enabled: false,
    account: 'chosen',
    priority: 3,
    limit: 7,
    cost: 9,
  })
  const discovered = {
    s1: baseEp('m1', { enabled: false, priority: 10, limit: 128 }),
    legacyDisabled: baseEp('m2', { enabled: false, priority: 10, limit: 128 }),
    customDisabled: baseEp('m4', { enabled: false, priority: 10, limit: 128 }),
    s3: baseEp('m3', { enabled: true, priority: 10, limit: 128 }),
  }
  const merged = mergeDiscovered(cfg.sources, discovered)
  // Enabled customizations preserved:
  assert.equal(merged.s1.priority, 0)
  assert.equal(merged.s1.limit, 64)
  assert.equal(merged.s1.enabled, true)
  // Untouched legacy limit:2 disabled source upgraded to 128:
  assert.equal(merged.legacyDisabled.limit, 128)
  assert.equal(merged.legacyDisabled.enabled, false)
  // P1-12: Customized disabled source preserves account, priority, limit, cost!
  assert.equal(merged.customDisabled.account, 'chosen')
  assert.equal(merged.customDisabled.priority, 3)
  assert.equal(merged.customDisabled.limit, 7)
  assert.equal(merged.customDisabled.cost, 9)
  assert.equal(merged.s3.enabled, true)

  const p = join(root, 'wild')
  mkdirSync(p)
  cfg.sources = merged
  cfg.repos.wild = repository(cfg, p, [])
  assert.equal(cfg.repos.wild.sources, '*')
  const r = new Router(cfg)
  const spec = requests.run.parse({ key: 'w1', repo: 'wild', goal: 'read', role: 'bulk_reader' })
  assert.ok(r.candidates(spec, 'bulk_reader', 0, 0).includes('s3'))

  const autoParent = join(root, 'auto-parent')
  const autoChild = join(autoParent, 'app')
  mkdirSync(autoChild, { recursive: true })
  cfg.autoGrant = {
    roots: [autoParent],
    sources: ['s1'],
    network: false,
    write: false,
    web: false,
    byName: false,
  }
  cfg.repos.app = { ...repository(cfg, autoChild, ['s1', 's3']), automatic: true }
  expireGrants(cfg)
  assert.ok(cfg.repos.app)
  assert.deepEqual(cfg.repos.app.sources, ['s1'])
})

test('P0-2, P0-3 & P2-02: Agy denied_actions/TOOL_ERROR -> policy, verified narration split, never truncate partial delta', async () => {
  const aborted = await agy(
    simulate([
      { event: 'step_update', step_update: { step_index: 1, state: 'DONE', text_delta: "I'll start." } },
      {
        event: 'step_update',
        step_update: {
          step_index: 2,
          state: 'ERROR',
          tool_name: 'run_command',
          tool_info: {
            name: 'run_command',
            error: {
              type: 'TOOL_ERROR',
              message: 'permission check failed for command "cd /work && ls": user denied permission',
            },
          },
        },
      },
      {
        event: 'result',
        result: {
          conversation_id: 'c1',
          status: 'SUCCESS',
          response: "I'll start.",
          denied_actions: [{ action: 'command', display_name: 'Bash' }],
        },
      },
    ]),
    { goal: 'inspect' },
    () => {},
  )
  assert.equal(aborted.fault, 'policy')
  assert.ok((aborted.deniedOps ?? 0) >= 1)
  const verified = await verifyResult(
    { attempt: 'agy-denied-check', workspace: { writer: false }, repo: {} },
    { answer: 'ok', deniedOps: 1 },
    new AbortController(),
  )
  assert.equal(verified.fault, 'policy')
  assert.equal(verified.verified, false)

  // Exact concatenation boundary verified -> narration cleanly stripped to answer, full kept in transcript:
  const multi = await agy(
    simulate([
      {
        event: 'step_update',
        step_update: { step_index: 10, state: 'DONE', text_delta: 'Core modules read. Waiting.' },
      },
      { event: 'step_update', step_update: { step_index: 20, state: 'ACTIVE', text_delta: '# Final Report\n' } },
      { event: 'step_update', step_update: { step_index: 20, state: 'DONE', text_delta: 'All checks passed.' } },
      {
        event: 'result',
        result: {
          conversation_id: 'c2',
          status: 'SUCCESS',
          response: 'Core modules read. Waiting.# Final Report\nAll checks passed.',
        },
      },
    ]),
    { goal: 'audit' },
    () => {},
  )
  assert.equal(multi.fault, undefined)
  assert.equal(multi.answer, '# Final Report\nAll checks passed.')
  assert.match(multi.transcript, /Waiting/)

  // P2-02: Missing/partial streaming delta -> boundary NOT verified -> MUST keep full result.response untouched!
  const partialDelta = await agy(
    simulate([
      { event: 'step_update', step_update: { step_index: 1, state: 'DONE', text_delta: 'intro' } },
      { event: 'step_update', step_update: { step_index: 2, state: 'DONE', text_delta: 'partial' } },
      {
        event: 'result',
        result: {
          conversation_id: 'c3',
          status: 'SUCCESS',
          response: 'complete and correct output',
        },
      },
    ]),
    { goal: 'audit' },
    () => {},
  )
  assert.equal(partialDelta.answer, 'complete and correct output')
  assert.equal(partialDelta.transcript, undefined)

  // Cloud exfiltration tools denied by default; search_web allowed only with web=true:
  const defaultPerms = JSON.parse(agyArgs({ model: 'x' }, false, undefined, false).at(-1)).permissions
  assert.ok(defaultPerms.deny.includes('read_url(*)'))
  assert.ok(defaultPerms.deny.includes('browser*'))
  assert.ok(defaultPerms.deny.includes('search_web'))
  const webPerms = JSON.parse(agyArgs({ model: 'x' }, false, undefined, true).at(-1)).permissions
  assert.ok(!webPerms.deny.includes('search_web'))
  assert.ok(webPerms.deny.includes('read_url(*)'))
})

test('P1-1, P1-11 & P2-3: EgressProxy allowlists/blocks, fail-closed OpenCode multi-provider isolation & scrubbing', async () => {
  const realKey = 'sk-omen-super-secret-key-999'
  const oldKey = 'sk-omen-inactive-historical-key-777'
  const otherProvKey = 'sk-provider-b-unrelated-provider-secret-555'
  let seenAuth = ''
  const mockProvider = createHttpServer((req, res) => {
    seenAuth = String(req.headers.authorization || '')
    res.writeHead(200, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify({ ok: true, url: req.url }))
  })
  mockProvider.listen(0, '127.0.0.1')
  await once(mockProvider, 'listening')
  const port = mockProvider.address().port
  try {
    const repo = {
      path: join(root, 'proxy-repo'),
      accountScope: 'shared',
      network: true,
      write: false,
      web: false,
      egressHosts: [],
    }
    const ep = endpoint.parse({
      engine: 'opencode',
      provider: 'provider-a',
      model: 'deepseek-v4.1-flash',
      pool: 'flash',
      tier: 1,
      caps: ['read'],
      groups: ['provider-a'],
      enabled: true,
    })
    const home = profileHome(repo, ep)
    mkdirSync(join(home, '.config/opencode'), { recursive: true })
    mkdirSync(join(home, '.local/share/opencode'), { recursive: true })
    writeFileSync(
      join(home, '.config/opencode/opencode.json'),
      JSON.stringify({
        providers: {
          'provider-a': { settings: { baseURL: `http://127.0.0.1:${port}/v1`, apiKey: realKey } },
          'provider-b': { settings: { baseURL: 'http://127.0.0.1:33001/v1', apiKey: otherProvKey } },
        },
      }),
    )
    writeFileSync(
      join(home, '.local/share/opencode/auth.json'),
      JSON.stringify({
        'provider-a': { type: 'api', key: realKey },
        'provider-b': { type: 'api', key: otherProvKey },
      }),
    )
    const db = new DatabaseSync(join(home, '.local/share/opencode/opencode.db'))
    db.exec(
      'CREATE TABLE credential(id TEXT PRIMARY KEY, integration_id TEXT, value TEXT, active INTEGER, time_updated INTEGER); CREATE TABLE env_secret(k TEXT PRIMARY KEY, v TEXT)',
    )
    db.prepare('INSERT INTO credential VALUES(?,?,?,?,?)').run(
      'cred_1',
      'provider-a',
      JSON.stringify({ type: 'api', key: realKey }),
      1,
      Date.now(),
    )
    db.prepare('INSERT INTO credential VALUES(?,?,?,?,?)').run(
      'cred_old',
      'provider-a',
      JSON.stringify({ type: 'api', key: oldKey }),
      0,
      Date.now() - 1000,
    )
    db.prepare('INSERT INTO credential VALUES(?,?,?,?,?)').run(
      'cred_other',
      'provider-b',
      JSON.stringify({ type: 'api', key: otherProvKey }),
      1,
      Date.now(),
    )
    db.prepare('INSERT INTO env_secret VALUES(?,?)').run('SECRET', otherProvKey)
    db.close()

    const spec = inspectProviderEgress(repo, ep)
    assert.deepEqual(spec.localPorts, [port])
    assert.deepEqual(spec.scrubProviders, ['provider-a'])
    assert.equal(spec.activeProvider, 'provider-a')
    assert.equal(allowHost(spec, '127.0.0.1', port), true)
    assert.equal(allowHost(spec, '127.0.0.1', 33001), false)
    assert.equal(allowHost(spec, 'evil.example.com', 443), false)

    // P1-11: Projected files MUST NOT contain active key, inactive historical key, OR unrelated provider key!
    const proj = await projectProfile(repo, ep, undefined, {
      scrubProviders: spec.scrubProviders,
      activeProvider: spec.activeProvider,
    })
    try {
      for (const f of proj.files) {
        const buf = readFileSync(f.fd)
        assert.equal(buf.includes(realKey), false, 'Active key leaked in ' + f.relative)
        assert.equal(buf.includes(oldKey), false, 'Historical inactive key leaked in ' + f.relative)
        assert.equal(buf.includes(otherProvKey), false, 'Unrelated provider key leaked in ' + f.relative)
        assert.equal(buf.includes(PROXY_KEY_SENTINEL), true, 'Missing sentinel in ' + f.relative)
      }
    } finally {
      proj.close()
    }

    const proxy = await startEgressProxy('11111111-1111-1111-1111-111111111111', spec)
    try {
      const okResp = await new Promise((resolve, reject) => {
        const r = httpRequest(
          {
            socketPath: proxy.socketPath,
            method: 'GET',
            path: `http://127.0.0.1:${port}/v1/models`,
            headers: {
              host: `127.0.0.1:${port}`,
              authorization: 'Bearer ' + PROXY_KEY_SENTINEL,
            },
          },
          (res) => {
            let body = ''
            res.on('data', (c) => (body += c))
            res.on('end', () => resolve({ status: res.statusCode, body }))
          },
        )
        r.on('error', reject)
        r.end()
      })
      assert.equal(okResp.status, 200)
      assert.equal(seenAuth, 'Bearer ' + realKey)

      const blockedLocal = await new Promise((resolve, reject) => {
        const r = httpRequest(
          {
            socketPath: proxy.socketPath,
            method: 'GET',
            path: 'http://127.0.0.1:18080/secret',
            headers: { host: '127.0.0.1:18080' },
          },
          (res) => {
            res.resume()
            res.on('end', () => resolve(res.statusCode))
          },
        )
        r.on('error', reject)
        r.end()
      })
      assert.equal(blockedLocal, 403)

      const blockedConnect = await new Promise((resolve, reject) => {
        const sock = createConnection(proxy.socketPath, () => {
          sock.write('CONNECT evil.example.com:443 HTTP/1.1\r\nHost: evil.example.com:443\r\n\r\n')
        })
        let text = ''
        sock.on('data', (d) => (text += d.toString()))
        sock.on('end', () => resolve(text))
        sock.on('error', reject)
      })
      assert.match(blockedConnect, /^HTTP\/1\.1 403 Forbidden/)
    } finally {
      await proxy.close()
    }

    // P1-11: Fail closed if auth.json is corrupt (must throw, NEVER copy raw file!)
    writeFileSync(join(home, '.local/share/opencode/auth.json'), '{corrupt json')
    await assert.rejects(() =>
      projectProfile(repo, ep, undefined, {
        scrubProviders: ['provider-a'],
        activeProvider: 'provider-a',
      }),
    )
  } finally {
    mockProvider.close()
  }
})

test('P0-01/02/03/04 & P1-01..07: strict scoped verify, CAS fast-forward integrate, ignored-file guard, readable verifyRef, safe GC', async () => {
  // P0-04: Strict allowlist-only scoped verify rejects ALL flag-bearing no-op tricks!
  assert.deepEqual(resolveScopedVerify(['npm', 'test'], 'npm test -- tests/foo.test.mjs'), [
    'npm',
    'test',
    '--',
    'tests/foo.test.mjs',
  ])
  assert.deepEqual(resolveScopedVerify(['go', 'test', './...'], 'go test ./pkg/core'), [
    'go',
    'test',
    './pkg/core',
  ])
  assert.deepEqual(
    resolveScopedVerify(['python3', '-m', 'pytest', '-q'], 'python3 -m pytest -q tests/test_a.py::test_x'),
    ['python3', '-m', 'pytest', '-q', 'tests/test_a.py::test_x'],
  )
  assert.deepEqual(
    resolveScopedVerify(['cargo', 'test', '--offline'], 'cargo test --offline --test api_test'),
    ['cargo', 'test', '--offline', '--test', 'api_test'],
  )
  for (const [repoV, badNodeV] of [
    [['npm', 'test'], 'npm test -- --help'],
    [['npm', 'test'], 'npm test -- --eval "evil()"'],
    [['python3', '-m', 'pytest', '-q'], 'python3 -m pytest -q --collect-only'],
    [['go', 'test', './...'], 'go test ./pkg -list=.'],
    [['cargo', 'test', '--offline'], 'cargo test --offline --no-run'],
    [['npm', 'test'], 'rm -rf /work'],
  ]) {
    assert.equal(resolveScopedVerify(repoV, badNodeV), undefined, 'Should reject: ' + badNodeV)
  }

  const repoPath = join(root, 'int-repo')
  mkdirSync(repoPath)
  git(repoPath, 'init', '-q')
  mkdirSync(join(repoPath, 'target'))
  writeFileSync(join(repoPath, '.gitignore'), 'ignored.local\n')
  writeFileSync(join(repoPath, 'a.txt'), 'a-committed\n')
  writeFileSync(join(repoPath, 'b.txt'), 'b-committed\n')
  writeFileSync(join(repoPath, 'target/tracked.txt'), 'tracked-v1\n')
  git(repoPath, 'add', '.gitignore', 'a.txt', 'b.txt', 'target/tracked.txt')
  git(repoPath, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')

  // Uncommitted tracked edit + local ignored file:
  writeFileSync(join(repoPath, 'a.txt'), 'a-local-uncommitted\n')
  writeFileSync(join(repoPath, 'ignored.local'), 'user-ignored-secret\n')

  const cfg = initial()
  cfg.sources['s1'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'gpt-6.2-sol',
    pool: 'sol',
    tier: 3,
    caps: ['read', 'code'],
    groups: ['codex'],
    enabled: true,
  })
  cfg.repos.int = { ...repository(cfg, repoPath, ['--write']), verify: ['true'] }
  const db = new Store(':memory:')
  const router = new Router(cfg)
  const submitTwo = (key) =>
    db.submit(
      requests.run.parse({
        key,
        repo: 'int',
        goal: 'parallel edits',
        access: 'rw',
        nodes: [
          { id: 'w1', role: 'core_coder', goal: 'edit a', access: 'rw' },
          { id: 'w2', role: 'core_coder', goal: 'edit b', access: 'rw' },
        ],
      }),
      router,
    )

  // Run 1: Non-conflicting parallel Writers + tracked file inside `target/` (P1-02) + ignored-file collision (P1-03):
  const r1 = submitTwo('int-clean')
  const tasks1 = db.all(r1.run)
  const w1 = allocate(cfg.repos.int, tasks1[0].id, true)
  const w2 = allocate(cfg.repos.int, tasks1[1].id, true)
  assert.equal(readFileSync(join(w1.path, 'a.txt'), 'utf8'), 'a-local-uncommitted\n')
  assert.equal(w1.base, w2.base)
  assert.equal(git(repoPath, 'stash', 'list').trim(), '')

  const jobs1 = db.admit(
    [
      { task: tasks1[0].id, work: w1, facts: resolveFacts(cfg.repos.int, true) },
      { task: tasks1[1].id, work: w2, facts: resolveFacts(cfg.repos.int, true) },
    ],
    router,
  )
  writeFileSync(join(w1.path, 'a.txt'), 'a-from-w1\n')
  writeFileSync(join(w1.path, 'target/tracked.txt'), 'tracked-v2\n')
  writeFileSync(join(w2.path, 'b.txt'), 'b-from-w2\n')
  writeFileSync(join(w2.path, 'ignored.local'), 'writer-wants-ignored\n')
  git(w2.path, 'add', '-f', 'ignored.local')
  for (const j of jobs1) {
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths }, cfg)
  }

  // Dirty user tree -> creates omen/run-<id>, preserves tracked target/ file, readable verifyRef:
  const res1 = await integrateRun(db, cfg, r1.run, { merge: true, configProvider: () => cfg })
  assert.equal(res1.integrated, true, JSON.stringify(res1))
  assert.ok(res1.verifyRef)
  assert.ok(existsSync(join(db.artifactDir(res1.verifyRef), 'result')))
  assert.equal(res1.merged, false)
  assert.equal(git(repoPath, 'show', res1.branch + ':target/tracked.txt'), 'tracked-v2\n')

  // P1-03: Clean tracked working tree, but `ignored.local` exists locally -> --merge MUST refuse to overwrite it!
  git(repoPath, 'checkout', '--', 'a.txt')
  const res1Ignored = await integrateRun(db, cfg, r1.run, { merge: true, configProvider: () => cfg })
  assert.equal(res1Ignored.integrated, true)
  assert.equal(res1Ignored.commit, res1.commit) // Deterministic OID, no non-FF rewrite!
  assert.equal(res1Ignored.merged, false)
  assert.match(res1Ignored.mergeSkippedReason, /ignored/i)
  assert.equal(readFileSync(join(repoPath, 'ignored.local'), 'utf8'), 'user-ignored-secret\n')

  // Remove local ignored file -> clean --merge succeeds and fast-forwards!
  rmSync(join(repoPath, 'ignored.local'))
  const res1Merge = await integrateRun(db, cfg, r1.run, { merge: true, configProvider: () => cfg })
  assert.equal(res1Merge.merged, true)
  assert.equal(readFileSync(join(repoPath, 'target/tracked.txt'), 'utf8'), 'tracked-v2\n')

  // P0-02: If user commits a diverging change on top of `omen/run-<id>`, re-integrating MUST refuse non-FF!
  const blobOid = git(repoPath, 'hash-object', '-w', '--stdin')
  const divergeTree = git(repoPath, 'mktree')
  assert.ok(blobOid && divergeTree)
  const divergeCommit = git(
    repoPath,
    '-c',
    'user.name=u',
    '-c',
    'user.email=u@e.org',
    'commit-tree',
    divergeTree.trim(),
    '-m',
    'user extra commit on integration branch',
  ).trim()
  git(repoPath, 'update-ref', 'refs/heads/' + res1.branch, divergeCommit)
  const resDiverged = await integrateRun(db, cfg, r1.run, { configProvider: () => cfg })
  assert.equal(resDiverged.integrated, false)
  assert.equal(resDiverged.conflict, true)
  assert.match(resDiverged.reason, /non-fast-forward/)
  assert.equal(git(repoPath, 'rev-parse', 'refs/heads/' + res1.branch).trim(), divergeCommit)

  // P1-01: Default `git diff --check HEAD` in integrate MUST catch trailing whitespace introduced by Writers!
  const cfgDefaultVerify = structuredClone(cfg)
  cfgDefaultVerify.repos.int.verify = []
  const routerDefaultVerify = new Router(cfgDefaultVerify)
  const rWs = db.submit(
    requests.run.parse({
      key: 'int-whitespace',
      repo: 'int',
      goal: 'parallel edits',
      access: 'rw',
      nodes: [
        { id: 'w1', role: 'core_coder', goal: 'edit a', access: 'rw' },
        { id: 'w2', role: 'core_coder', goal: 'edit b', access: 'rw' },
      ],
    }),
    routerDefaultVerify,
  )
  const tasksWs = db.all(rWs.run)
  const ws1 = allocate(cfgDefaultVerify.repos.int, tasksWs[0].id, true)
  const ws2 = allocate(cfgDefaultVerify.repos.int, tasksWs[1].id, true)
  const jobsWs = db.admit(
    [
      { task: tasksWs[0].id, work: ws1, facts: resolveFacts(cfgDefaultVerify.repos.int, true) },
      { task: tasksWs[1].id, work: ws2, facts: resolveFacts(cfgDefaultVerify.repos.int, true) },
    ],
    routerDefaultVerify,
  )
  writeFileSync(join(ws1.path, 'a.txt'), 'trailing space   \n')
  writeFileSync(join(ws2.path, 'b.txt'), 'clean b\n')
  for (const j of jobsWs) {
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths }, cfgDefaultVerify)
  }
  const resWs = await integrateRun(db, cfgDefaultVerify, rWs.run, {
    configProvider: () => cfgDefaultVerify,
  })
  assert.equal(resWs.integrated, false)
  assert.equal(resWs.verified, false)
  assert.ok(resWs.verifyRef)
  assert.ok(existsSync(join(db.artifactDir(resWs.verifyRef), 'verify')))

  // Conflict detection (P2-03):
  const r2 = submitTwo('int-conflict')
  const tasks2 = db.all(r2.run)
  const c1 = allocate(cfg.repos.int, tasks2[0].id, true)
  const c2 = allocate(cfg.repos.int, tasks2[1].id, true)
  const jobs2 = db.admit(
    [
      { task: tasks2[0].id, work: c1, facts: resolveFacts(cfg.repos.int, true) },
      { task: tasks2[1].id, work: c2, facts: resolveFacts(cfg.repos.int, true) },
    ],
    router,
  )
  writeFileSync(join(c1.path, 'a.txt'), 'conflict-one\n')
  writeFileSync(join(c2.path, 'a.txt'), 'conflict-two\n')
  for (const j of jobs2) {
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths }, cfg)
  }
  const resConflict = await integrateRun(db, cfg, r2.run, { configProvider: () => cfg })
  assert.equal(resConflict.integrated, false)
  assert.equal(resConflict.conflict, true)
  assert.deepEqual(resConflict.files, ['a.txt'])
  assert.deepEqual(resConflict.conflictTasks, { left: ['w1'], right: 'w2' })

  // P0-01 & P1-06: GC strict validation, NEVER deletes unaccepted `succeeded` runs even past TTL,
  // and honors full TTL from terminal event timestamp (NO 1h shortcut)!
  assert.throws(() => runGc(db, cfg, { ttlHours: 0 }))
  assert.throws(() => runGc(db, cfg, { ttlHours: -5 }))
  assert.throws(() => runGc(db, cfg, { ttlHours: Number.NaN }))

  // Age r1 events past TTL while r1 is STILL unaccepted `succeeded`: GC MUST NOT touch r1!
  db.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, r1.run)
  const gcProtected = runGc(db, cfg, { ttlHours: 168 })
  assert.equal(existsSync(w1.path), true, 'GC must NEVER delete unaccepted succeeded Writer!')
  assert.equal(gcProtected.worktreesRemoved, 0)

  // Explicitly accept r1 (terminal event is NOW, within 168h TTL) -> GC MUST NOT delete after 2h!
  db.control({ key: 'acc-r1', target: r1.run, epoch: 1, op: 'accept' })
  db.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 2 * 3600 * 1000, r1.run)
  const gcWithinTtl = runGc(db, cfg, { ttlHours: 168 })
  assert.equal(existsSync(w1.path), true, 'GC must honor full TTL after accept (no 1h shortcut)!')
  assert.equal(gcWithinTtl.worktreesRemoved, 0)

  // Now age accepted r1 terminal events past TTL -> Cycle 1 quarantines, Cycle 2 reclaims worktrees
  // & untouched branches while SKIPPING diverged `omen/run-<r1>` branch where user committed!
  db.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, r1.run)
  const deadHostId = '22222222-2222-2222-2222-222222222222'
  const deadSock = join(state, 'e-' + deadHostId + '.sock')
  // Create a real S_IFSOCK dead Unix socket file (process killed by SIGKILL leaves real socket inode on disk):
  spawnSync(
    process.execPath,
    ['-e', "require('node:net').createServer().listen(process.argv[1],()=>process.kill(process.pid,'SIGKILL'))", deadSock],
  )
  assert.equal(existsSync(deadSock), true, 'Helper must create real dead Unix socket')
  const oldSockSec = Math.floor((Date.now() - 200 * 3600 * 1000) / 1000)
  utimesSync(deadSock, oldSockSec, oldSockSec)
  db.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created) VALUES(?,'dom','dead',1,100,0,0,?)",
    deadHostId,
    Date.now() - 200 * 3600 * 1000,
  )
  const gcCycle1 = runGc(db, cfg, { ttlHours: 168 })
  assert.equal(gcCycle1.quarantined >= 2, true, JSON.stringify(gcCycle1))
  assert.equal(gcCycle1.worktreesRemoved, 0, 'Cycle 1 must quarantine without synchronous delete')
  assert.equal(existsSync(deadSock), false)
  const gcExpired = runGc(db, cfg, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcExpired.worktreesRemoved >= 2, true, JSON.stringify(gcExpired))
  assert.equal(existsSync(w1.path), false)
  assert.equal(existsSync(w2.path), false)
  assert.equal(existsSync(c1.path), true)
  assert.ok(
    gcExpired.skipped.some((s) => s.includes('omen/run-' + r1.run)),
    'GC must skip integration branch with user commits: ' + JSON.stringify(gcExpired.skipped),
  )

  // P1-07: Resume refuses tasks whose archiveState is pending / missing native-session file!
  const roRun = db.submit(
    requests.run.parse({ key: 'ro-pending', repo: 'int', goal: 'read', role: 'core_coder' }),
    router,
  )
  const [roJob] = db.admit(
    [{ task: roRun.task, work: { kind: 'reader', path: repoPath, identity: 'id', writer: false } }],
    router,
  )
  db.finish(roJob, { answer: 'ok', verified: true, session: 'sess-1' }, cfg)
  assert.equal(db.task(roRun.task).archiveState, 'pending')
  assert.throws(
    () =>
      db.submit(
        requests.run.parse({
          key: 'ro-resume-fail',
          repo: 'int',
          goal: 'continue',
          role: 'core_coder',
          resume: roRun.task,
        }),
        router,
      ),
    /SESSION_ARCHIVE_UNAVAILABLE/,
  )
  db.db.close()
})

test('P2-01 & P1-5: EWMA comparator is 100% transitive across all registration orders and omen_wait returns next hint', () => {
  const mkCfg = (order) => {
    const cfg = initial()
    const ep = (provider, priority) =>
      endpoint.parse({
        engine: 'opencode',
        provider,
        model: 'deepseek-v4.1-flash',
        pool: 'flash',
        tier: 1,
        caps: ['read'],
        groups: [provider],
        priority,
        enabled: true,
      })
    for (const name of order) cfg.sources[name] = ep(name, 10)
    const p = join(root, 'lat-' + order.join(''))
    mkdirSync(p, { recursive: true })
    cfg.repos.lat = repository(cfg, p, [])
    return cfg
  }
  // Exact Astra reproducer: A (0.60, 30ms), B (0.56, 20ms), C (0.52, 10ms)
  const scores = {
    A: { remaining: null, success: 0.6, ewmaMs: 30 },
    B: { remaining: null, success: 0.56, ewmaMs: 20 },
    C: { remaining: null, success: 0.52, ewmaMs: 10 },
  }
  const perms = [
    ['A', 'B', 'C'],
    ['A', 'C', 'B'],
    ['B', 'A', 'C'],
    ['B', 'C', 'A'],
    ['C', 'A', 'B'],
    ['C', 'B', 'A'],
  ]
  const results = perms.map((order) => {
    const cfg = mkCfg(order)
    const router = new Router(cfg)
    const spec = requests.run.parse({ key: 'k', repo: 'lat', goal: 'read', role: 'bulk_reader' })
    return router.candidates(spec, 'bulk_reader', 0, 0, (k) => scores[k])
  })
  // Every single permutation MUST produce the exact same order!
  for (const r of results) assert.deepEqual(r, results[0])

  // Priority still overrides EWMA, while equal priority + same success decile picks faster EWMA:
  const cfg = mkCfg(['slow', 'fast'])
  cfg.sources['preferred'] = endpoint.parse({
    engine: 'opencode',
    provider: 'preferred',
    model: 'deepseek-v4.1-flash',
    pool: 'flash',
    tier: 1,
    caps: ['read'],
    groups: ['preferred'],
    priority: 0,
    enabled: true,
  })
  const db = new Store(':memory:')
  const router = new Router(cfg)
  db.updateLatency('slow', 4200)
  db.updateLatency('fast', 120)
  db.updateLatency('preferred', 9000)
  const sub = db.submit(
    requests.run.parse({ key: 'lat-1', repo: 'lat', goal: 'read', role: 'bulk_reader' }),
    router,
  )
  const qRunning = db.query({ run: sub.run, after: 0, mode: 'all', ms: 0 })
  assert.equal(qRunning.complete, false)
  assert.deepEqual(qRunning.next, { after: qRunning.seq, ms: 30000 })
  assert.deepEqual(db.candidates(db.task(sub.task), router).keys, ['preferred', 'fast', 'slow'])
  db.db.close()
})

test('Round 2 P0-01/02/03 & P1-01..05 & P2-01/02: checked-out branch safety, crash recovery, single-writer verify, ownership, memory gate, SHA-256, file-to-dir', async () => {
  const mkRepo = (name, extraInit = []) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', ...extraInit)
    writeFileSync(join(p, 'a'), 'initial-file-a\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init')
    return p
  }
  const mkCfg = (repoPath, repoName, verify = ['true']) => {
    const cfg = initial()
    cfg.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.2-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    cfg.repos[repoName] = { ...repository(cfg, repoPath, ['--write']), verify }
    return cfg
  }
  const runSingleWriter = (db, cfg, router, repoName, key, editFn) => {
    const sub = db.submit(
      requests.run.parse({
        key,
        repo: repoName,
        goal: 'single edit ' + key,
        access: 'rw',
        role: 'core_coder',
      }),
      router,
    )
    const t = db.task(sub.task)
    const w = allocate(cfg.repos[repoName], t.id, true)
    const [j] = db.admit([{ task: t.id, work: w, facts: resolveFacts(cfg.repos[repoName], true) }], router)
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths }, cfg)
    return { run: sub.run, task: t.id, work: w, job: j }
  }

  // P0-01 & P0-02: Checked-out `omen/run-<id>` MUST NOT be moved without --merge and MUST NOT be deleted by GC!
  const pCo = mkRepo('r2-checkedout')
  const cfgCo = mkCfg(pCo, 'co', ['true'])
  const dbCo = new Store(':memory:')
  const routerCo = new Router(cfgCo)
  const runCo = runSingleWriter(dbCo, cfgCo, routerCo, 'co', 'co-1', (wp) => {
    writeFileSync(join(wp, 'b.txt'), 'from-writer\n')
  })
  // Simulate user manually checking out `omen/run-<id>` at baseline before integration:
  const targetBranch = 'omen/run-' + runCo.run
  git(pCo, 'checkout', '-q', '-b', targetBranch)
  const headBefore = git(pCo, 'rev-parse', 'HEAD').trim()

  // Without --merge: MUST refuse and leave working tree & HEAD completely untouched!
  const noMergeRes = await integrateRun(dbCo, cfgCo, runCo.run, {
    merge: false,
    configProvider: () => cfgCo,
  })
  assert.equal(noMergeRes.integrated, false)
  assert.equal(noMergeRes.conflict, true)
  assert.ok(noMergeRes.commit)
  assert.equal(git(pCo, 'rev-parse', 'HEAD').trim(), headBefore)
  assert.equal(git(pCo, 'status', '--porcelain').trim(), '')

  // Round 4 P0-01: Checked-out target branch `omen/run-<id>` refuses EVEN with --merge,
  // preserving verified commit on internal `refs/omen/runs/<id>` and leaving HEAD & working tree untouched!
  const withMergeRes = await integrateRun(dbCo, cfgCo, runCo.run, {
    merge: true,
    configProvider: () => cfgCo,
  })
  assert.equal(withMergeRes.integrated, false)
  assert.equal(withMergeRes.conflict, true)
  assert.ok(withMergeRes.internalRef)
  assert.equal(git(pCo, 'rev-parse', withMergeRes.internalRef).trim(), withMergeRes.commit)
  assert.equal(git(pCo, 'rev-parse', 'HEAD').trim(), headBefore)
  assert.equal(git(pCo, 'status', '--porcelain').trim(), '')

  // P0-02: Even after accept + TTL expiry, GC MUST NOT delete checked-out `omen/run-<id>`!
  dbCo.control({ key: 'acc-co', target: runCo.run, epoch: 1, op: 'accept' })
  dbCo.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runCo.run)
  runGc(dbCo, cfgCo, { ttlHours: 168 })
  assert.equal(git(pCo, 'rev-parse', '--verify', 'HEAD').trim(), headBefore)
  assert.equal(git(pCo, 'rev-parse', 'refs/heads/' + targetBranch).trim(), headBefore)

  // P0-03: Crash recovery state machine for verifying / publishing(published) / publishing(unmodified) / publishing(diverged)
  const pCrash = mkRepo('r2-crash')
  const cfgCrash = mkCfg(pCrash, 'cr', ['true'])
  const dbCrash = new Store(':memory:')
  const routerCrash = new Router(cfgCrash)
  const runC1 = runSingleWriter(dbCrash, cfgCrash, routerCrash, 'cr', 'cr-1', (wp) => {
    writeFileSync(join(wp, 'c1.txt'), 'hello\n')
  })
  const fakeTmp = join(privateDir(join(state, 'worktrees')), 'integrate-dead-verifying')
  mkdirSync(fakeTmp, { recursive: true })
  const now = Date.now()
  dbCrash.exec(
    "INSERT INTO integrations(id,run,epoch,req_key,req_digest,state,worktree,ref_owned,created,updated) VALUES('int-v',?,1,'req-v','dig-v','verifying',?,0,?,?)",
    runC1.run,
    fakeTmp,
    now,
    now,
  )
  dbCrash.exec("INSERT INTO leases(k,holder) VALUES(?,'int-v')", 'integrate:' + runC1.run)
  // Same-key retry after restart automatically recovers crashed verifying row & succeeds!
  const retryRes = await integrateRun(dbCrash, cfgCrash, runC1.run, {
    reqKey: 'req-v',
    reqDigest: 'dig-v',
    configProvider: () => cfgCrash,
  })
  assert.equal(retryRes.integrated, true)
  assert.equal(existsSync(fakeTmp), false)
  assert.equal(dbCrash.row("SELECT state FROM integrations WHERE id='int-v'").state, 'failed')

  // Publishing crash where Git ref ALREADY moved to commit_oid -> recovers as published + populates idempotent requests!
  const runC2 = runSingleWriter(dbCrash, cfgCrash, routerCrash, 'cr', 'cr-2', (wp) => {
    writeFileSync(join(wp, 'c2.txt'), 'two\n')
  })
  const headC2 = git(pCrash, 'rev-parse', 'HEAD').trim()
  const c2Branch = 'omen/run-' + runC2.run
  git(pCrash, 'update-ref', 'refs/heads/' + c2Branch, headC2)
  dbCrash.exec(
    "INSERT INTO integrations(id,run,epoch,req_key,req_digest,state,branch,commit_oid,expected_old_oid,ref_owned,created,updated) VALUES('int-p1',?,1,'req-p1','dig-p1','publishing',?,?,?,1,?,?)",
    runC2.run,
    c2Branch,
    headC2,
    '0'.repeat(headC2.length),
    now,
    now,
  )
  dbCrash.exec("INSERT INTO leases(k,holder) VALUES(?,'int-p1')", 'integrate:' + runC2.run)
  const rec1 = recoverIntegrations(dbCrash, cfgCrash)
  assert.deepEqual(rec1.recoveredPublished, ['int-p1'])
  assert.equal(dbCrash.row("SELECT state, ref_owned FROM integrations WHERE id='int-p1'").state, 'published')
  assert.equal(dbCrash.row("SELECT count(*) AS n FROM leases WHERE holder='int-p1'").n, 0)
  // Same-key retry returns cached published result:
  const cachedP1 = await integrateRun(dbCrash, cfgCrash, runC2.run, {
    reqKey: 'req-p1',
    reqDigest: 'dig-p1',
    configProvider: () => cfgCrash,
  })
  assert.equal(cachedP1.integrated, true)
  assert.equal(cachedP1.commit, headC2)

  // Publishing crash where Git ref points to an unrelated commit -> escalates to reconcile + resolved via reconcileIntegration!
  const runC3 = runSingleWriter(dbCrash, cfgCrash, routerCrash, 'cr', 'cr-3', (wp) => {
    writeFileSync(join(wp, 'c3.txt'), 'three\n')
  })
  const c3Branch = 'omen/run-' + runC3.run
  git(pCrash, 'update-ref', 'refs/heads/' + c3Branch, headC2)
  dbCrash.exec(
    "INSERT INTO integrations(id,run,epoch,req_key,req_digest,state,branch,commit_oid,expected_old_oid,ref_owned,created,updated) VALUES('int-rec',?,1,'req-rec','dig-rec','publishing',?,'1111111111111111111111111111111111111111','2222222222222222222222222222222222222222',1,?,?)",
    runC3.run,
    c3Branch,
    now,
    now,
  )
  dbCrash.exec("INSERT INTO leases(k,holder) VALUES(?,'int-rec')", 'integrate:' + runC3.run)
  const rec2 = recoverIntegrations(dbCrash, cfgCrash)
  assert.deepEqual(rec2.markedReconcile, ['int-rec'])
  assert.equal(dbCrash.row("SELECT count(*) AS n FROM leases WHERE holder='int-rec'").n, 1)
  reconcileIntegration(dbCrash, cfgCrash, 'int-rec', runC3.run, 'failed')
  assert.equal(dbCrash.row("SELECT count(*) AS n FROM leases WHERE holder='int-rec'").n, 0)

  // P1-01: Single Writer MUST NOT bypass candidate commit verification (untracked trailing whitespace & updated repo.verify=['false'])!
  const pSingle = mkRepo('r2-single')
  const cfgSingle = mkCfg(pSingle, 'sg', [])
  const dbSingle = new Store(':memory:')
  const routerSingle = new Router(cfgSingle)
  const runWs1 = runSingleWriter(dbSingle, cfgSingle, routerSingle, 'sg', 'sg-ws', (wp) => {
    writeFileSync(join(wp, 'untracked_bad.txt'), 'trailing space   \n')
  })
  const resWs1 = await integrateRun(dbSingle, cfgSingle, runWs1.run, {
    configProvider: () => cfgSingle,
  })
  assert.equal(resWs1.integrated, false)
  assert.equal(resWs1.verified, false)
  assert.ok(resWs1.verifyRef)

  // Single Writer adding a new failing package.json test is caught by Phase 2 candidate-tree verification!
  const runNewPkg = runSingleWriter(dbSingle, cfgSingle, routerSingle, 'sg', 'sg-newpkg', (wp) => {
    writeFileSync(
      join(wp, 'package.json'),
      JSON.stringify({ name: 'sg', scripts: { test: 'node -e "process.exit(1)"' } }) + '\n',
    )
  })
  const resNewPkg = await integrateRun(dbSingle, cfgSingle, runNewPkg.run, {
    configProvider: () => cfgSingle,
  })
  assert.equal(resNewPkg.integrated, false)
  assert.equal(resNewPkg.verified, false)
  assert.ok(resNewPkg.verifyRef)

  // P1-02: Changing repo.verify after Writer ran, strict config failure, and source revocation all abort publish!
  const runPol = runSingleWriter(dbSingle, cfgSingle, routerSingle, 'sg', 'sg-pol', (wp) => {
    writeFileSync(join(wp, 'clean.txt'), 'clean line\n')
  })
  const cfgStrictFail = structuredClone(cfgSingle)
  cfgStrictFail.repos.sg.verify = ['false']
  await assert.rejects(
    () =>
      integrateRun(dbSingle, cfgStrictFail, runPol.run, {
        configProvider: () => cfgStrictFail,
      }),
    /authorization revoked/i,
  )

  await assert.rejects(
    () =>
      integrateRun(dbSingle, cfgSingle, runPol.run, {
        configProvider: () => {
          throw Error('REGISTRY_LOAD_FAILED: corrupt')
        },
      }),
    /REGISTRY_LOAD_FAILED/,
  )
  const cfgRevoked = structuredClone(cfgSingle)
  cfgRevoked.sources.s1.enabled = false
  await assert.rejects(
    () => integrateRun(dbSingle, cfgRevoked, runPol.run, { configProvider: () => cfgRevoked }),
    /authorization revoked/i,
  )
  // Policy change mid-integration (between Phase 2 verify and Phase 3 publish) aborts publish!
  let polCalls = 0
  await assert.rejects(
    () =>
      integrateRun(dbSingle, cfgSingle, runPol.run, {
        configProvider: () => {
          polCalls++
          if (polCalls >= 5) {
            const mutated = structuredClone(cfgSingle)
            mutated.repos.sg.verify = ['false']
            return mutated
          }
          return cfgSingle
        },
      }),
    /verification policy changed|authorization revoked/i,
  )

  // P1-05 & R5 P2-02: Unified memory admission returns structured verification failure with readable verifyRef!
  const resLowMem = await integrateRun(dbSingle, cfgSingle, runPol.run, {
    configProvider: () => cfgSingle,
    availableMemoryMiB: () => cfgSingle.admission.hostReserveMiB + 500,
  })
  assert.equal(resLowMem.integrated, false)
  assert.equal(resLowMem.verified, false)
  assert.equal(resLowMem.fault, 'verification')
  assert.ok(resLowMem.verifyRef && resLowMem.integrationId)
  assert.match(resLowMem.reason, /Insufficient host memory headroom/)
  assert.equal(JSON.parse(readFileSync(join(dbSingle.artifactDir(resLowMem.verifyRef), 'result'), 'utf8')).verified, false)

  // P1-03: User-created branch with identical tree is reused WITHOUT claiming ref ownership -> GC preserves it!
  const pOwn = mkRepo('r2-own')
  const cfgOwn = mkCfg(pOwn, 'own', ['true'])
  const dbOwn = new Store(':memory:')
  const routerOwn = new Router(cfgOwn)
  const runOwn = runSingleWriter(dbOwn, cfgOwn, routerOwn, 'own', 'own-1', (wp) => {
    writeFileSync(join(wp, 'same.txt'), 'same-content\n')
  })
  // User manually creates `omen/run-<id>` with same tree but distinct commit message/timestamp:
  const tmpTreeDir = join(root, 'own-user-wt')
  git(pOwn, 'worktree', 'add', '-q', '-b', 'omen/run-' + runOwn.run, tmpTreeDir, 'HEAD')
  writeFileSync(join(tmpTreeDir, 'same.txt'), 'same-content\n')
  git(tmpTreeDir, 'add', 'same.txt')
  git(tmpTreeDir, '-c', 'user.name=human', '-c', 'user.email=h@e.org', 'commit', '-qm', 'human commit')
  const humanOid = git(tmpTreeDir, 'rev-parse', 'HEAD').trim()
  git(pOwn, 'worktree', 'remove', '--force', tmpTreeDir)
  const resOwn = await integrateRun(dbOwn, cfgOwn, runOwn.run, { configProvider: () => cfgOwn })
  assert.equal(resOwn.integrated, true)
  assert.equal(resOwn.commit, humanOid)
  assert.equal(resOwn.reusedExistingRef, true)
  assert.equal(resOwn.refOwned, false)
  dbOwn.control({ key: 'acc-own', target: runOwn.run, epoch: 1, op: 'accept' })
  dbOwn.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runOwn.run)
  runGc(dbOwn, cfgOwn, { ttlHours: 168 })
  const gcOwn = runGc(dbOwn, cfgOwn, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(git(pOwn, 'rev-parse', 'refs/heads/omen/run-' + runOwn.run).trim(), humanOid)
  assert.ok(gcOwn.skipped.some((s) => s.includes('omen/run-' + runOwn.run)))

  // P1-04: User-edited worktree preserved by GC; GC'd failed task refuses retry; missing copy workDir skipped!
  const pGc = mkRepo('r2-gc-edit')
  const cfgGc = mkCfg(pGc, 'gce', ['true'])
  const dbGc = new Store(':memory:')
  const routerGc = new Router(cfgGc)
  const runMod = runSingleWriter(dbGc, cfgGc, routerGc, 'gce', 'gce-mod', (wp) => {
    writeFileSync(join(wp, 'm.txt'), 'v1\n')
  })
  dbGc.control({ key: 'acc-mod', target: runMod.run, epoch: 1, op: 'accept' })
  // User edits file inside accepted worktree after checkpoint:
  writeFileSync(join(runMod.work.path, 'm.txt'), 'human-post-edit\n')
  dbGc.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runMod.run)
  const gcMod = runGc(dbGc, cfgGc, { ttlHours: 168 })
  assert.equal(existsSync(runMod.work.path), true, 'Modified worktree MUST be preserved by GC!')
  assert.ok(gcMod.skipped.some((s) => s.includes('modified after checkpoint')))

  // Failed task reclaimed by GC sets workspaceReleasedAt and refuses stale retry:
  const subFail = dbGc.submit(
    requests.run.parse({ key: 'gce-fail', repo: 'gce', goal: 'fail', access: 'rw', role: 'core_coder' }),
    routerGc,
  )
  const wFail = allocate(cfgGc.repos.gce, subFail.task, true)
  const [jFail] = dbGc.admit([{ task: subFail.task, work: wFail, facts: resolveFacts(cfgGc.repos.gce, true) }], routerGc)
  privateDir(dir(jFail.attempt))
  const snapFail = checkpoint(jFail)
  dbGc.finish(jFail, { answer: '', fault: 'task', checkpoint: snapFail.digest }, cfgGc)
  dbGc.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subFail.run)
  const gcFail1 = runGc(dbGc, cfgGc, { ttlHours: 168 })
  assert.equal(gcFail1.quarantined, 1)
  const gcFail = runGc(dbGc, cfgGc, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcFail.worktreesRemoved, 1)
  assert.ok(dbGc.task(subFail.task).workspaceReleasedAt)
  assert.throws(
    () => dbGc.control({ key: 'retry-fail', target: subFail.run, epoch: 1, op: 'retry' }),
    /WORKSPACE_RECLAIMED/,
  )

  // Copy writer with missing `work/` dir MUST NOT have its whole container deleted by GC!
  const pCopy = join(root, 'r2-copy-missing')
  mkdirSync(pCopy, { recursive: true })
  writeFileSync(join(pCopy, 'f.txt'), 'copy\n')
  cfgGc.repos.cp = { ...repository(cfgGc, pCopy, ['--write']), verify: [] }
  const subCp = dbGc.submit(
    requests.run.parse({ key: 'cp-miss', repo: 'cp', goal: 'copy', access: 'rw', role: 'core_coder' }),
    routerGc,
  )
  const wCp = allocateCopy(cfgGc.repos.cp, subCp.task)
  const [jCp] = dbGc.admit([{ task: subCp.task, work: wCp, facts: resolveFacts(cfgGc.repos.cp, true) }], routerGc)
  privateDir(dir(jCp.attempt))
  const snapCp = checkpoint(jCp)
  dbGc.finish(jCp, { answer: 'ok', verified: true, checkpoint: snapCp.digest, verifiedDigest: snapCp.digest }, cfgGc)
  dbGc.control({ key: 'acc-cp', target: subCp.run, epoch: 1, op: 'accept' })
  rmSync(wCp.path, { recursive: true, force: true }) // remove only `work/`, container still exists
  dbGc.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subCp.run)
  const gcCp = runGc(dbGc, cfgGc, { ttlHours: 168 })
  assert.equal(gcCp.copiesRemoved, 0)
  assert.equal(existsSync(join(state, 'copies', subCp.task)), true)

  // P2-01: SHA-256 Git repository first publish succeeds with 64-char OID!
  const p256 = mkRepo('r2-sha256', ['--object-format=sha256'])
  const cfg256 = mkCfg(p256, 's256', ['true'])
  const db256 = new Store(':memory:')
  const router256 = new Router(cfg256)
  const run256 = runSingleWriter(db256, cfg256, router256, 's256', 'sha256-1', (wp) => {
    writeFileSync(join(wp, 'sha256.txt'), 'ok\n')
  })
  const res256 = await integrateRun(db256, cfg256, run256.run, { configProvider: () => cfg256 })
  assert.equal(res256.integrated, true)
  assert.equal(res256.commit.length, 64)

  // P2-02: Replacing tracked file `a` with directory `a/` containing `a/b` integrates cleanly!
  const pF2D = mkRepo('r2-file2dir')
  const cfgF2D = mkCfg(pF2D, 'f2d', ['true'])
  const dbF2D = new Store(':memory:')
  const routerF2D = new Router(cfgF2D)
  const runF2D = runSingleWriter(dbF2D, cfgF2D, routerF2D, 'f2d', 'f2d-1', (wp) => {
    rmSync(join(wp, 'a'))
    mkdirSync(join(wp, 'a'))
    writeFileSync(join(wp, 'a/b'), 'now-inside-dir\n')
  })
  const resF2D = await integrateRun(dbF2D, cfgF2D, runF2D.run, { configProvider: () => cfgF2D })
  assert.equal(resF2D.integrated, true, JSON.stringify(resF2D))
  assert.equal(git(pF2D, 'show', resF2D.branch + ':a/b'), 'now-inside-dir\n')

  dbCo.db.close()
  dbCrash.db.close()
  dbSingle.db.close()
  dbOwn.db.close()
  dbGc.db.close()
  db256.db.close()
  dbF2D.db.close()
})

test('Round 2 P1-06/07/08 & P2-03/04: HTTPS OpenCode inline key preserved, ALL_PROXY honored, no HOL blocking, dead-host archiveState, full envFingerprint', async () => {
  // P1-06: HTTPS OpenCode provider keeps its own inline apiKey while still isolating unrelated providers!
  const httpsKey = 'sk-https-real-key-12345'
  const httpKey = 'sk-http-other-key-67890'
  const repoHttps = {
    path: join(root, 'https-oc-repo'),
    accountScope: 'shared',
    network: true,
    write: false,
    web: false,
    egressHosts: [],
  }
  const epHttps = endpoint.parse({
    engine: 'opencode',
    provider: 'customhttps',
    model: 'my-model',
    pool: 'flash',
    tier: 1,
    caps: ['read'],
    groups: ['customhttps'],
    enabled: true,
  })
  const ocHome = profileHome(repoHttps, epHttps)
  mkdirSync(join(ocHome, '.config/opencode'), { recursive: true })
  mkdirSync(join(ocHome, '.local/share/opencode'), { recursive: true })
  writeFileSync(
    join(ocHome, '.config/opencode/opencode.json'),
    JSON.stringify({
      providers: {
        customhttps: { settings: { baseURL: 'https://api.example.com/v1', apiKey: httpsKey } },
        otherhttp: { settings: { baseURL: 'http://127.0.0.1:17864/v1', apiKey: httpKey } },
      },
    }),
  )
  // Ensure auth.json is valid JSON (previous test intentionally corrupted shared opencode auth.json)
  writeFileSync(
    join(ocHome, '.local/share/opencode/auth.json'),
    JSON.stringify({
      customhttps: { type: 'api', key: httpsKey },
      otherhttp: { type: 'api', key: httpKey },
    }),
  )
  const specHttps = inspectProviderEgress(repoHttps, epHttps)
  assert.deepEqual(specHttps.scrubProviders, [])
  assert.equal(specHttps.activeProvider, 'customhttps')
  assert.equal(allowHost(specHttps, 'api.example.com', 443), true)
  const projHttps = await projectProfile(repoHttps, epHttps, undefined, {
    scrubProviders: specHttps.scrubProviders,
    activeProvider: specHttps.activeProvider,
  })
  try {
    const cfgFile = projHttps.files.find((f) => f.relative === '.config/opencode/opencode.json')
    assert.ok(cfgFile)
    const content = readFileSync(cfgFile.fd, 'utf8')
    assert.equal(content.includes(httpsKey), true, 'HTTPS provider inline apiKey MUST be preserved')
    assert.equal(content.includes(httpKey), false, 'Unrelated HTTP provider MUST remain isolated')
    assert.equal(content.includes(PROXY_KEY_SENTINEL), false, 'HTTPS provider MUST NOT get sentinel')
  } finally {
    projHttps.close()
  }

  // P1-07: upstreamProxyFor honors HTTP/HTTPS ALL_PROXY and still rejects unsupported schemes!
  assert.deepEqual(
    upstreamProxyFor('api.openai.com', 'https:', { ALL_PROXY: 'https://proxy.corp:8443' }),
    { host: 'proxy.corp', port: 8443, auth: undefined, protocol: 'https:' },
  )
  assert.deepEqual(
    upstreamProxyFor('api.openai.com', 'http:', { all_proxy: 'http://proxy.corp:8080' }),
    { host: 'proxy.corp', port: 8080, auth: undefined, protocol: 'http:' },
  )
  assert.throws(
    () => upstreamProxyFor('api.openai.com', 'https:', { ALL_PROXY: 'socks5://127.0.0.1:1080' }),
    /Unsupported upstream proxy protocol/,
  )

  // P1-08: No head-of-line blocking when source A is full (1/1) and source B is free!
  const holCfg = initial()
  holCfg.capacity = 2
  holCfg.sources['srcA'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'm-a',
    pool: 'poolA',
    tier: 1,
    caps: ['read'],
    groups: ['gA'],
    limit: 1,
    enabled: true,
  })
  holCfg.sources['srcB'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'm-b',
    pool: 'poolB',
    tier: 1,
    caps: ['read'],
    groups: ['gB'],
    limit: 1,
    enabled: true,
  })
  holCfg.roles.roleA = { tier: 1, caps: ['read'], chain: ['poolA'], context: 0 }
  holCfg.roles.roleB = { tier: 1, caps: ['read'], chain: ['poolB'], context: 0 }
  const holRepo = join(root, 'r2-hol')
  mkdirSync(holRepo, { recursive: true })
  holCfg.repos.hol = repository(holCfg, holRepo, [])
  const holDb = new Store(':memory:')
  const holRouter = new Router(holCfg)
  const a1 = holDb.submit(requests.run.parse({ key: 'a1', repo: 'hol', goal: 'a1', role: 'roleA' }), holRouter)
  const a2 = holDb.submit(requests.run.parse({ key: 'a2', repo: 'hol', goal: 'a2', role: 'roleA' }), holRouter)
  const b1 = holDb.submit(requests.run.parse({ key: 'b1', repo: 'hol', goal: 'b1', role: 'roleB' }), holRouter)
  const lease = { kind: 'reader', path: holRepo, identity: 'id-hol', writer: false }
  const adm1 = holDb.admit([{ task: a1.task, work: lease }], holRouter, undefined, 1)
  assert.equal(adm1.length, 1)
  assert.equal(holDb.hasOpenCapacity(holDb.task(a2.task), holRouter, ['srcA']), false)
  assert.equal(holDb.hasOpenCapacity(holDb.task(b1.task), holRouter, ['srcB']), true)
  const adm2 = holDb.admit(
    [
      { task: a2.task, work: lease },
      { task: b1.task, work: lease },
    ],
    holRouter,
    undefined,
    1,
  )
  assert.equal(adm2.length, 1)
  assert.equal(adm2[0].task, b1.task)

  // P2-03: Dead host before finish() marks archiveState='failed' (never stuck in 'pending')!
  holDb.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created) VALUES('dead-host-1','dom','dead',1,256,0,0,?)",
    Date.now(),
  )
  const deadJob = { ...adm1[0], hostId: 'dead-host-1' }
  holDb.finish(deadJob, { answer: 'ok', verified: true, session: 'sess-dead' }, holCfg)
  assert.equal(holDb.task(a1.task).archiveState, 'failed')
  assert.equal(holDb.task(a1.task).resumable, false)
  holDb.db.close()

  // P2-04: Branch switch, HEAD advance, and in-place toolDir replacement all split warm Host domain()!
  const envRepo = join(root, 'r2-env')
  const toolDir = join(root, 'r2-tooldir')
  mkdirSync(envRepo, { recursive: true })
  mkdirSync(toolDir, { recursive: true })
  git(envRepo, 'init', '-q', '-b', 'main')
  writeFileSync(join(envRepo, 'f.txt'), 'v1\n')
  git(envRepo, 'add', 'f.txt')
  git(envRepo, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'c1')
  const envCfg = initial()
  envCfg.sources['s1'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'gpt-6.2-sol',
    pool: 'sol',
    tier: 3,
    caps: ['read', 'code'],
    groups: ['codex'],
    enabled: true,
  })
  envCfg.repos.env = repository(envCfg, envRepo, ['--tool-dir', toolDir])
  const mkDom = () =>
    domain({
      attempt: 'a',
      source: 's1',
      endpoint: envCfg.sources.s1,
      repo: envCfg.repos.env,
      repoKey: 'env',
      facts: resolveFacts(envCfg.repos.env, false),
      workspace: { kind: 'reader', path: envRepo, identity: 'same-root-ino', writer: false },
      generation: 'g1',
      memoryMiB: 384,
    })
  const d1 = mkDom()
  // 1. Switch branch at same commit OID:
  git(envRepo, 'checkout', '-q', '-b', 'feature-x')
  const d2 = mkDom()
  assert.notEqual(d1, d2, 'Branch switch MUST split warm Host domain')
  // 2. Advance HEAD on feature-x:
  writeFileSync(join(envRepo, 'f.txt'), 'v2\n')
  git(envRepo, 'add', 'f.txt')
  git(envRepo, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'c2')
  const d3 = mkDom()
  assert.notEqual(d2, d3, 'HEAD advance MUST split warm Host domain')
  // 3. Replace toolDir directory in place (new inode at same path):
  rmSync(toolDir, { recursive: true, force: true })
  mkdirSync(toolDir, { recursive: true })
  const d4 = mkDom()
  assert.notEqual(d3, d4, 'Replaced toolDir inode MUST split warm Host domain')
})

test('Round 3 P0-01..04, P1-01..08, P2-01..03: race-free publish, DB fail durability, ignored-file GC safety, multi-writer atomic GC, ownership ledger, sliding scan, envFingerprint mount verification', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, '.gitignore'), '*.local\n')
    writeFileSync(join(p, 'a'), 'base-a\n')
    mkdirSync(join(p, 'old'))
    writeFileSync(join(p, 'old/child'), 'tracked-child\n')
    git(p, 'add', '.gitignore', 'a', 'old/child')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init')
    return p
  }
  const mkCfg = (repoPath, repoName, verify = ['true']) => {
    const cfg = initial()
    cfg.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.2-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    cfg.repos[repoName] = { ...repository(cfg, repoPath, ['--write']), verify }
    return cfg
  }
  const runWriter = (db, cfg, router, repoName, key, editFn) => {
    const sub = db.submit(
      requests.run.parse({ key, repo: repoName, goal: 'edit ' + key, access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoName], sub.task, true)
    const [j] = db.admit([{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoName], true) }], router)
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths }, cfg)
    return { run: sub.run, task: sub.task, work: w, job: j }
  }

  // P0-01a: Concurrent checkout of `omen/run-<id>` AFTER `state='publishing'` persists is atomically refused by Git!
  const pRace = mkRepo('r3-race')
  const cfgRace = mkCfg(pRace, 'race')
  const dbRace = new Store(':memory:')
  const routerRace = new Router(cfgRace)
  const runRace = runWriter(dbRace, cfgRace, routerRace, 'race', 'race-1', (wp) => {
    writeFileSync(join(wp, 'b'), 'new-b\n')
  })
  const raceBranch = 'omen/run-' + runRace.run
  const baseHead = git(pRace, 'rev-parse', 'HEAD').trim()
  git(pRace, 'branch', raceBranch, baseHead) // exists, NOT checked out yet
  const origExec = dbRace.exec.bind(dbRace)
  let racedCheckout = false
  dbRace.exec = function (sql, ...args) {
    const out = origExec(sql, ...args)
    if (!racedCheckout && typeof sql === 'string' && sql.includes("state='publishing'")) {
      racedCheckout = true
      // Simulate concurrent `git checkout omen/run-<id>` right after SQLite persisted publishing!
      git(pRace, 'checkout', '-q', raceBranch)
    }
    return out
  }
  const raceRes = await integrateRun(dbRace, cfgRace, runRace.run, {
    merge: false,
    configProvider: () => cfgRace,
  })
  dbRace.exec = origExec
  assert.equal(racedCheckout, true)
  assert.equal(raceRes.integrated, false)
  assert.equal(raceRes.conflict, true)
  assert.equal(git(pRace, 'rev-parse', 'HEAD').trim(), baseHead)
  assert.equal(git(pRace, 'status', '--porcelain').trim(), '')
  assert.equal(existsSync(join(pRace, 'b')), false)
  git(pRace, 'checkout', '-q', 'main')

  // P0-01b: Switching to an unrelated branch mid-integration prevents `--merge` from merging into the switched branch!
  git(pRace, 'branch', 'unrelated', baseHead)
  const runSwitch = runWriter(dbRace, cfgRace, routerRace, 'race', 'race-switch', (wp) => {
    writeFileSync(join(wp, 'sw.txt'), 'sw\n')
  })
  let swCalls = 0
  const swRes = await integrateRun(dbRace, cfgRace, runSwitch.run, {
    merge: true,
    configProvider: () => {
      swCalls++
      if (swCalls === 4) git(pRace, 'checkout', '-q', 'unrelated')
      return cfgRace
    },
  })
  assert.equal(swRes.integrated, true)
  assert.equal(swRes.merged, false)
  assert.match(swRes.mergeSkippedReason, /branch or HEAD changed/i)
  assert.equal(git(pRace, 'rev-parse', 'refs/heads/unrelated').trim(), baseHead)
  git(pRace, 'checkout', '-q', 'main')

  // P0-02: DB commit failure AFTER Git publish MUST keep `state='publishing'` + lease, NEVER flip to `'failed'`!
  const pDbFail = mkRepo('r3-dbfail')
  const cfgDbFail = mkCfg(pDbFail, 'dbf')
  const dbFail = new Store(':memory:')
  const routerDbFail = new Router(cfgDbFail)
  const runDbFail = runWriter(dbFail, cfgDbFail, routerDbFail, 'dbf', 'dbf-1', (wp) => {
    writeFileSync(join(wp, 'from-omen.txt'), 'from-omen\n')
  })
  dbFail.db.exec(
    "CREATE TRIGGER fail_publish_commit BEFORE UPDATE ON integrations WHEN NEW.state='published' BEGIN SELECT RAISE(ABORT, 'injected_db_commit_error'); END;",
  )
  await assert.rejects(
    () =>
      integrateRun(dbFail, cfgDbFail, runDbFail.run, {
        reqKey: 'control:dbf-k',
        configProvider: () => cfgDbFail,
      }),
    /injected_db_commit_error/,
  )
  const rowAfterDbFail = dbFail.row('SELECT state, ref_owned, commit_oid FROM integrations WHERE run=?', runDbFail.run)
  assert.equal(rowAfterDbFail.state, 'publishing', 'MUST NOT clobber published Git ref to failed!')
  assert.equal(rowAfterDbFail.ref_owned, 0, 'Publishing intent MUST NOT pre-claim ref_owned=1 before confirm!')
  assert.equal(dbFail.row('SELECT count(*) AS n FROM leases WHERE k=?', 'integrate:' + runDbFail.run).n, 1)
  assert.equal(git(pDbFail, 'show', 'omen/run-' + runDbFail.run + ':from-omen.txt'), 'from-omen\n')
  dbFail.db.exec('DROP TRIGGER fail_publish_commit')
  const recDbFail = recoverIntegrations(dbFail, cfgDbFail)
  assert.equal(recDbFail.recoveredPublished.length, 1)
  assert.equal(dbFail.row('SELECT state FROM integrations WHERE run=?', runDbFail.run).state, 'published')
  assert.equal(dbFail.row('SELECT ref_owned FROM integrations WHERE run=?', runDbFail.run).ref_owned, 0)
  assert.equal(dbFail.row('SELECT count(*) AS n FROM leases WHERE k=?', 'integrate:' + runDbFail.run).n, 0)

  // P0-03: GC MUST preserve manually added gitignored file (`notes.local`) and Copy excluded dir (`dist/user.txt`)!
  const pIgn = mkRepo('r3-gc-ignored')
  const cfgIgn = mkCfg(pIgn, 'ign')
  const dbIgn = new Store(':memory:')
  const routerIgn = new Router(cfgIgn)
  const runIgn = runWriter(dbIgn, cfgIgn, routerIgn, 'ign', 'ign-1', (wp) => {
    writeFileSync(join(wp, 'ok.txt'), 'ok\n')
  })
  dbIgn.control({ key: 'acc-ign', target: runIgn.run, epoch: 1, op: 'accept' })
  writeFileSync(join(runIgn.work.path, 'notes.local'), 'precious human ignored note\n')
  dbIgn.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runIgn.run)
  const gcIgn = runGc(dbIgn, cfgIgn, { ttlHours: 168 })
  assert.equal(gcIgn.worktreesRemoved, 0)
  assert.equal(existsSync(join(runIgn.work.path, 'notes.local')), true, 'Ignored user file MUST NOT be deleted!')

  const pCpIgn = join(root, 'r3-copy-ignored')
  mkdirSync(pCpIgn, { recursive: true })
  writeFileSync(join(pCpIgn, 'src.txt'), 'v1\n')
  cfgIgn.repos.cpign = { ...repository(cfgIgn, pCpIgn, ['--write']), verify: [] }
  const subCpIgn = dbIgn.submit(
    requests.run.parse({ key: 'cpign-1', repo: 'cpign', goal: 'cp', access: 'rw', role: 'core_coder' }),
    routerIgn,
  )
  const wCpIgn = allocateCopy(cfgIgn.repos.cpign, subCpIgn.task)
  const [jCpIgn] = dbIgn.admit([{ task: subCpIgn.task, work: wCpIgn, facts: resolveFacts(cfgIgn.repos.cpign, true) }], routerIgn)
  privateDir(dir(jCpIgn.attempt))
  const snapCpIgn = checkpoint(jCpIgn)
  dbIgn.finish(jCpIgn, { answer: 'ok', verified: true, checkpoint: snapCpIgn.digest, verifiedDigest: snapCpIgn.digest }, cfgIgn)
  dbIgn.control({ key: 'acc-cpign', target: subCpIgn.run, epoch: 1, op: 'accept' })
  mkdirSync(join(wCpIgn.path, 'dist'), { recursive: true })
  writeFileSync(join(wCpIgn.path, 'dist/human-export.txt'), 'keep me\n')
  dbIgn.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subCpIgn.run)
  const gcCpIgn = runGc(dbIgn, cfgIgn, { ttlHours: 168 })
  assert.equal(gcCpIgn.copiesRemoved, 0)
  assert.equal(existsSync(join(wCpIgn.path, 'dist/human-export.txt')), true)

  // P0-04: Two-Writer run: if Writer 2 has manual edits, GC preserves BOTH Writer 1 and Writer 2;
  // AND if Writer 1 is explicitly released, integrate MUST throw WORKSPACE_RECLAIMED (never partial integrate!).
  const pMulti = mkRepo('r3-multi-gc')
  const cfgMulti = mkCfg(pMulti, 'mg')
  const dbMulti = new Store(':memory:')
  const routerMulti = new Router(cfgMulti)
  const subM = dbMulti.submit(
    requests.run.parse({
      key: 'mg-1',
      repo: 'mg',
      goal: 'two writers',
      access: 'rw',
      nodes: [
        { id: 'one', role: 'core_coder', goal: 'w1', access: 'rw' },
        { id: 'two', role: 'core_coder', goal: 'w2', access: 'rw' },
      ],
    }),
    routerMulti,
  )
  const tM = dbMulti.all(subM.run)
  const wM1 = allocate(cfgMulti.repos.mg, tM[0].id, true)
  const wM2 = allocate(cfgMulti.repos.mg, tM[1].id, true)
  const jM = dbMulti.admit(
    [
      { task: tM[0].id, work: wM1, facts: resolveFacts(cfgMulti.repos.mg, true) },
      { task: tM[1].id, work: wM2, facts: resolveFacts(cfgMulti.repos.mg, true) },
    ],
    routerMulti,
  )
  writeFileSync(join(wM1.path, 'writer0'), 'zero\n')
  writeFileSync(join(wM2.path, 'writer1'), 'one\n')
  for (const j of jM) {
    privateDir(dir(j.attempt))
    const s = checkpoint(j)
    dbMulti.finish(j, { answer: 'ok', verified: true, checkpoint: s.digest, verifiedDigest: s.digest, changes: s.paths }, cfgMulti)
  }
  dbMulti.control({ key: 'acc-mg', target: subM.run, epoch: 1, op: 'accept' })
  writeFileSync(join(wM2.path, 'writer1'), 'edited-by-human\n')
  dbMulti.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subM.run)
  const gcM = runGc(dbMulti, cfgMulti, { ttlHours: 168 })
  assert.equal(gcM.worktreesRemoved, 0, 'Modified sibling MUST protect entire run!')
  assert.equal(existsSync(wM1.path), true)
  assert.equal(existsSync(wM2.path), true)
  // Restore wM2, then explicitly release wM1 -> integrate MUST refuse WORKSPACE_RECLAIMED!
  writeFileSync(join(wM2.path, 'writer1'), 'one\n')
  dbMulti.markWorkspaceReleased(tM[0].id)
  await assert.rejects(
    () => integrateRun(dbMulti, cfgMulti, subM.run, { configProvider: () => cfgMulti }),
    /WORKSPACE_RECLAIMED/,
  )

  // P1-01, P1-02 & P2-02: Ownership ledger, CAS-race non-ownership, external recreation revokes GC,
  // and 2-pass GC reclaims previously checked-out branch AFTER task.work was cleared!
  const pOwn2 = mkRepo('r3-own2')
  const cfgOwn2 = mkCfg(pOwn2, 'own2')
  const dbOwn2 = new Store(':memory:')
  const routerOwn2 = new Router(cfgOwn2)
  // 1) P1-02: Omen creates branch -> user deletes & recreates same OID -> 2nd integrate returns refOwned=false -> GC keeps it!
  const runO1 = runWriter(dbOwn2, cfgOwn2, routerOwn2, 'own2', 'o1', (wp) => {
    writeFileSync(join(wp, 'o1.txt'), 'o1\n')
  })
  const resO1a = await integrateRun(dbOwn2, cfgOwn2, runO1.run, { configProvider: () => cfgOwn2 })
  assert.equal(resO1a.refOwned, true)
  git(pOwn2, 'branch', '-D', resO1a.branch)
  git(pOwn2, 'branch', resO1a.branch, resO1a.commit)
  const resO1b = await integrateRun(dbOwn2, cfgOwn2, runO1.run, { configProvider: () => cfgOwn2 })
  assert.equal(resO1b.refOwned, false)
  assert.equal(resO1b.reusedExistingRef, true)
  dbOwn2.control({ key: 'acc-o1', target: runO1.run, epoch: 1, op: 'accept' })
  dbOwn2.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runO1.run)
  runGc(dbOwn2, cfgOwn2, { ttlHours: 168 })
  runGc(dbOwn2, cfgOwn2, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(git(pOwn2, 'rev-parse', 'refs/heads/' + resO1a.branch).trim(), resO1a.commit)

  // 2) P2-02: Task branch recorded as owned while checked out elsewhere is reclaimed atomically on pass 2 after checkout changes!
  const runO2 = runWriter(dbOwn2, cfgOwn2, routerOwn2, 'own2', 'o2', (wp) => {
    writeFileSync(join(wp, 'o2.txt'), 'o2\n')
  })
  const resO2 = await integrateRun(dbOwn2, cfgOwn2, runO2.run, { configProvider: () => cfgOwn2 })
  assert.equal(resO2.refOwned, true)
  const taskBranchO2 = runO2.work.branch
  const taskBaseO2 = runO2.work.base
  const taskCommonO2 = runO2.work.common
  dbOwn2.control({ key: 'acc-o2', target: runO2.run, epoch: 1, op: 'accept' })
  dbOwn2.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runO2.run)
  // Cycle 1 quarantines, Cycle 2 removes worktree & task branch cleanly and clears task.work; verify internal ref also cleaned while user branch preserved:
  const gcPass1q = runGc(dbOwn2, cfgOwn2, { ttlHours: 168 })
  assert.equal(gcPass1q.quarantined, 1)
  const gcPass1 = runGc(dbOwn2, cfgOwn2, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcPass1.worktreesRemoved, 1)
  assert.equal(dbOwn2.task(runO2.task).work, undefined)
  assert.equal(git(pOwn2, 'rev-parse', 'refs/heads/' + resO2.branch).trim(), resO2.commit)
  // Simulate a previously skipped owned private task branch in `ref_ownership` checked out during pass 1b, then released before pass 2:
  git(pOwn2, 'branch', taskBranchO2, taskBaseO2)
  git(pOwn2, 'checkout', '-q', taskBranchO2)
  dbOwn2.exec(
    "INSERT OR REPLACE INTO ref_ownership(repo_common,ref_name,run,repo_key,repo_path,owned_oid,publication_id,state,updated) VALUES(?,?,?,?,?,?,?,'owned',?)",
    taskCommonO2,
    'refs/heads/' + taskBranchO2,
    runO2.run,
    'own2',
    pOwn2,
    taskBaseO2,
    runO2.task,
    Date.now(),
  )
  const gcPass1b = runGc(dbOwn2, cfgOwn2, { ttlHours: 168 })
  assert.equal(gcPass1b.branchesDeleted, 0)
  assert.ok(gcPass1b.skipped.some((s) => s.includes('checked out')))
  git(pOwn2, 'checkout', '-q', 'main')
  const gcPass2 = runGc(dbOwn2, cfgOwn2, { ttlHours: 168 })
  assert.equal(gcPass2.branchesDeleted, 1, '2nd GC MUST delete private task branch after checkout changed!')

  // 3) P1-01: CAS push failure when another process concurrently wrote same OID MUST set refOwned=false!
  const runCas = runWriter(dbOwn2, cfgOwn2, routerOwn2, 'own2', 'o-cas', (wp) => {
    writeFileSync(join(wp, 'cas.txt'), 'cas\n')
  })
  const origExecO2 = dbOwn2.exec.bind(dbOwn2)
  let racedCreate = false
  dbOwn2.exec = function (sql, ...args) {
    const out = origExecO2(sql, ...args)
    if (!racedCreate && typeof sql === 'string' && sql.includes("state='publishing'")) {
      racedCreate = true
      const [branchArg, commitArg] = args
      git(pOwn2, 'update-ref', 'refs/heads/' + branchArg, commitArg)
    }
    return out
  }
  const resCas = await integrateRun(dbOwn2, cfgOwn2, runCas.run, { configProvider: () => cfgOwn2 })
  dbOwn2.exec = origExecO2
  assert.equal(racedCreate, true)
  assert.equal(resCas.integrated, true)
  assert.equal(resCas.reusedExistingRef, true)
  assert.equal(resCas.refOwned, false, 'Failed CAS MUST NOT claim ownership!')

  // P1-03: Rebound repo refuses recovery to published; reconcile --accept-published rejects missing ref!
  const pOther = mkRepo('r3-rebound-other')
  const cfgReb = structuredClone(cfgOwn2)
  const runReb = runWriter(dbOwn2, cfgOwn2, routerOwn2, 'own2', 'o-reb', (wp) => {
    writeFileSync(join(wp, 'reb.txt'), 'reb\n')
  })
  const fakeOid = git(pOther, 'rev-parse', 'HEAD').trim()
  git(pOther, 'update-ref', 'refs/heads/omen/run-' + runReb.run, fakeOid)
  const nowTs = Date.now()
  dbOwn2.exec(
    "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,branch,commit_oid,expected_old_oid,ref_owned,created,updated) VALUES('int-reb',?,1,'publishing','own2',?,?,?,?,?,1,?,?)",
    runReb.run,
    pOwn2,
    runReb.work.common,
    'omen/run-' + runReb.run,
    fakeOid,
    '0'.repeat(fakeOid.length),
    nowTs,
    nowTs,
  )
  dbOwn2.exec("INSERT INTO leases(k,holder) VALUES(?,'int-reb')", 'integrate:' + runReb.run)
  cfgReb.repos.own2.path = pOther // rebound to DIFFERENT repo!
  const recReb = recoverIntegrations(dbOwn2, cfgReb)
  assert.deepEqual(recReb.markedReconcile, ['int-reb'])
  // Missing branch on original repo -> reconcileIntegration('published') MUST reject!
  assert.throws(
    () => reconcileIntegration(dbOwn2, cfgOwn2, 'int-reb', runReb.run, 'published'),
    /does not exist/,
  )
  // Unverified commit on original repo -> reconcileIntegration('published') MUST NOT mark verified=true!
  const origHead = git(pOwn2, 'rev-parse', 'HEAD').trim()
  git(pOwn2, 'update-ref', 'refs/heads/omen/run-' + runReb.run, origHead)
  const recExt = reconcileIntegration(dbOwn2, cfgOwn2, 'int-reb', runReb.run, 'published')
  assert.equal(recExt.state, 'reconciled_external')
  assert.equal(recExt.verified, false)

  // P1-04: Unified `requests` idempotency rejects conflicting `control(pause)` while `integrate` is pending!
  const pIdem = mkRepo('r3-idem')
  const cfgIdem = mkCfg(pIdem, 'idem')
  const dbIdem = new Store(':memory:')
  const routerIdem = new Router(cfgIdem)
  const runIdem = runWriter(dbIdem, cfgIdem, routerIdem, 'idem', 'idem-1', (wp) => {
    writeFileSync(join(wp, 'i.txt'), 'i\n')
  })
  let checkedPauseConflict = false
  const resIdem = await integrateRun(dbIdem, cfgIdem, runIdem.run, {
    reqKey: 'control:shared-key',
    reqDigest: 'digest-integrate',
    configProvider: () => {
      if (!checkedPauseConflict && dbIdem.row("SELECT 1 FROM requests WHERE k='control:shared-key'")) {
        checkedPauseConflict = true
        assert.throws(
          () => dbIdem.control({ key: 'shared-key', target: runIdem.run, epoch: 1, op: 'pause' }),
          /Idempotency conflict/,
        )
      }
      return cfgIdem
    },
  })
  assert.equal(checkedPauseConflict, true)
  assert.equal(resIdem.integrated, true)

  // P1-05: HTTPS request via EgressProxy + upstream CONNECT proxy actually routes through the CONNECT tunnel!
  let connectReceived = ''
  let tunnelBytes = 0
  const upstreamMock = createHttpServer((_req, res) => {
    res.writeHead(405)
    res.end()
  })
  upstreamMock.on('connect', (req, sock) => {
    connectReceived = String(req.url || '')
    sock.write('HTTP/1.1 200 Connection Established\r\n\r\n')
    sock.on('data', (chunk) => {
      tunnelBytes += chunk.length
      sock.end()
    })
  })
  upstreamMock.listen(0, '127.0.0.1')
  await once(upstreamMock, 'listening')
  const upPort = upstreamMock.address().port
  const prevHttpsProxy = process.env.HTTPS_PROXY
  const prevNoProxy = process.env.NO_PROXY
  process.env.HTTPS_PROXY = `http://127.0.0.1:${upPort}`
  process.env.NO_PROXY = '127.0.0.1,localhost'
  const egProxy = await startEgressProxy('33333333-3333-3333-3333-333333333333', {
    patterns: [{ host: 'nonexistent.example.invalid', wildcard: false, port: 443, loopback: false }],
    localPorts: [],
    injections: new Map(),
    scrubProviders: [],
  })
  try {
    await new Promise((resolve) => {
      const r = httpRequest(
        {
          socketPath: egProxy.socketPath,
          method: 'GET',
          path: 'https://nonexistent.example.invalid/v1/test',
          headers: { host: 'nonexistent.example.invalid' },
        },
        (res) => {
          res.resume()
          res.on('end', resolve)
        },
      )
      r.on('error', resolve)
      r.end()
    })
    assert.equal(connectReceived, 'nonexistent.example.invalid:443')
    assert.ok(tunnelBytes > 0, 'TLS ClientHello MUST flow directly through the established CONNECT tunnel!')
  } finally {
    await egProxy.close()
    upstreamMock.close()
    if (prevHttpsProxy === undefined) delete process.env.HTTPS_PROXY
    else process.env.HTTPS_PROXY = prevHttpsProxy
    if (prevNoProxy === undefined) delete process.env.NO_PROXY
    else process.env.NO_PROXY = prevNoProxy
  }

  // P1-06: Sliding scan admits runnable Reader #33 sitting behind 32 memory-blocked Writers on tick 1!
  const scCfg = initial()
  scCfg.capacity = 1
  scCfg.sources['s1'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'm1',
    pool: 'sol',
    tier: 3,
    caps: ['read', 'code'],
    groups: ['codex'],
    enabled: true,
  })
  const scRepoPath = join(root, 'r3-scan')
  mkdirSync(scRepoPath, { recursive: true })
  scCfg.repos.sc = repository(scCfg, scRepoPath, ['--write'])
  const scDb = new Store(':memory:')
  const scRouter = new Router(scCfg)
  for (let i = 0; i < 32; i++) {
    scDb.submit(
      requests.run.parse({ key: 'w-' + i, repo: 'sc', goal: 'write ' + i, role: 'core_coder', access: 'rw' }),
      scRouter,
    )
  }
  const readerSub = scDb.submit(
    requests.run.parse({ key: 'r-33', repo: 'sc', goal: 'read 33', role: 'core_coder', access: 'ro' }),
    scRouter,
  )
  // Available headroom = 700 MiB (hostReserveMiB + 700): Writers need 1536 MiB, Codex Reader needs 384 MiB!
  const scGate = new Admission(scCfg.admission, [], scCfg.admission.hostReserveMiB + 700)
  const scState = { cursor: 0, sweepScanned: 0 }
  const scPending = scDb.pending()
  assert.equal(scPending.length, 33)
  const scRes = admitWithSlidingScan(
    scPending,
    1,
    scState,
    () => 'ok',
    (t) => ({
      task: t.id,
      work:
        t.node.access === 'rw'
          ? { kind: 'preparing', path: scRepoPath, identity: 'id', writer: true }
          : { kind: 'reader', path: scRepoPath, identity: 'id', writer: false },
    }),
    (batch, rem) => scDb.admit(batch, scRouter, scGate, rem).length,
  )
  assert.equal(scRes.admitted, 1, 'Reader #33 MUST be admitted behind 32 memory-blocked Writers!')
  assert.equal(scDb.task(readerSub.task).phase, 'running')
  scDb.db.close()

  // P1-07: Locked worktree (`git worktree remove` fails) MUST preserve attempt audit evidence!
  const pLock = mkRepo('r3-lock-gc')
  const cfgLock = mkCfg(pLock, 'lck')
  const dbLock = new Store(':memory:')
  const routerLock = new Router(cfgLock)
  const runLock = runWriter(dbLock, cfgLock, routerLock, 'lck', 'lck-1', (wp) => {
    writeFileSync(join(wp, 'l.txt'), 'locked\n')
  })
  dbLock.control({ key: 'acc-lck', target: runLock.run, epoch: 1, op: 'accept' })
  git(pLock, 'worktree', 'lock', runLock.work.path)
  dbLock.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runLock.run)
  const gcLock = runGc(dbLock, cfgLock, { ttlHours: 168 })
  assert.ok(gcLock.skipped.some((s) => s.includes('git worktree remove failed')))
  assert.equal(existsSync(runLock.work.path), true)
  assert.equal(
    existsSync(join(dir(runLock.job.attempt), 'checkpoint')),
    true,
    'Attempt evidence MUST be preserved when git worktree remove fails!',
  )
  git(pLock, 'worktree', 'unlock', runLock.work.path)

  // P1-08: Verifier that mutates a tracked file and exits 0 MUST record verified=false in verifyRef/result!
  const pMut = mkRepo('r3-mut-verify')
  const cfgMut = mkCfg(pMut, 'mut', ['sh', '-c', 'echo mutated >> a'])
  const dbMut = new Store(':memory:')
  const routerMut = new Router(cfgMut)
  const runMut = runWriter(dbMut, cfgMut, routerMut, 'mut', 'mut-1', (wp) => {
    writeFileSync(join(wp, 'ok.txt'), 'ok\n')
  })
  const resMut = await integrateRun(dbMut, cfgMut, runMut.run, { configProvider: () => cfgMut })
  assert.equal(resMut.integrated, false)
  assert.equal(resMut.verified, false)
  assert.ok(resMut.verifyRef)
  const artResult = JSON.parse(readFileSync(join(dbMut.artifactDir(resMut.verifyRef), 'result'), 'utf8'))
  assert.equal(artResult.verified, false)
  assert.match(artResult.reason, /modified source files/i)

  // P2-01: Converting tracked directory `old/child` -> regular file `old` cleanly merges with `--merge`!
  const pD2F = mkRepo('r3-dir2file')
  const cfgD2F = mkCfg(pD2F, 'd2f')
  const dbD2F = new Store(':memory:')
  const routerD2F = new Router(cfgD2F)
  const runD2F = runWriter(dbD2F, cfgD2F, routerD2F, 'd2f', 'd2f-1', (wp) => {
    rmSync(join(wp, 'old'), { recursive: true, force: true })
    writeFileSync(join(wp, 'old'), 'now-a-regular-file\n')
  })
  const resD2F = await integrateRun(dbD2F, cfgD2F, runD2F.run, {
    merge: true,
    configProvider: () => cfgD2F,
  })
  assert.equal(resD2F.integrated, true)
  assert.equal(resD2F.merged, true, 'Dir-to-file replacement MUST merge cleanly: ' + JSON.stringify(resD2F))
  assert.equal(readFileSync(join(pD2F, 'old'), 'utf8'), 'now-a-regular-file\n')

  // P2-03: sandbox() rejects ENV_FINGERPRINT_CHANGED if branch switched after resolveFacts froze envFingerprint!
  const pFp = mkRepo('r3-fp-mount')
  const cfgFp = mkCfg(pFp, 'fp')
  const frozenFacts = resolveFacts(cfgFp.repos.fp, false)
  git(pFp, 'checkout', '-q', '-b', 'other')
  const attemptFp = '44444444-4444-4444-4444-444444444444'
  privateDir(dir(attemptFp))
  assert.throws(
    () =>
      sandbox(
        {
          attempt: attemptFp,
          task: 't-fp',
          run: 'r-fp',
          epoch: 1,
          source: 's1',
          endpoint: cfgFp.sources.s1,
          repo: cfgFp.repos.fp,
          facts: frozenFacts,
          workspace: { kind: 'reader', path: pFp, identity: 'id', writer: false },
          goal: 'read',
          timeout: 30000,
        },
        false,
      ),
    /ENV_FINGERPRINT_CHANGED/,
  )

  dbRace.db.close()
  dbFail.db.close()
  dbIgn.db.close()
  dbMulti.db.close()
  dbOwn2.db.close()
  dbIdem.db.close()
  dbLock.db.close()
  dbMut.db.close()
  dbD2F.db.close()
})

test('Round 4 P0-01..04, P1-01..07, P2-01..03: atomic branch delete, no fallback rmSync, content-hashed GC, non-throwing large inventory, paid-source env retry, merge recovery, readable preflight verifyRef', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, '.gitignore'), '*.local\n')
    writeFileSync(join(p, 'a'), 'base-a\n')
    git(p, 'add', '.gitignore', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init')
    return p
  }
  const mkCfg = (repoPath, repoName, verify = ['true']) => {
    const cfg = initial()
    cfg.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.2-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    cfg.repos[repoName] = { ...repository(cfg, repoPath, ['--write']), verify }
    return cfg
  }
  const runWriter = (db, cfg, router, repoName, key, editFn) => {
    const sub = db.submit(
      requests.run.parse({ key, repo: repoName, goal: 'edit ' + key, access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoName], sub.task, true)
    const [j] = db.admit([{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoName], true) }], router)
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths }, cfg)
    return { run: sub.run, task: sub.task, work: w, job: j }
  }

  // P0-02 & P1-02: deleteBranchRefAtomic atomically refuses checked-out branch & auto GC preserves user-recreated `omen/run-<id>` WITHOUT a 2nd integrate!
  const pDel = mkRepo('r4-atomic-del')
  const cfgDel = mkCfg(pDel, 'del')
  const dbDel = new Store(':memory:')
  const routerDel = new Router(cfgDel)
  const runDel = runWriter(dbDel, cfgDel, routerDel, 'del', 'del-1', (wp) => {
    writeFileSync(join(wp, 'd.txt'), 'd\n')
  })
  const resDel = await integrateRun(dbDel, cfgDel, runDel.run, { configProvider: () => cfgDel })
  assert.equal(resDel.integrated, true)
  // User deletes and recreates `omen/run-<id>` at same OID WITHOUT calling integrate a 2nd time:
  git(pDel, 'branch', '-D', resDel.branch)
  git(pDel, 'branch', resDel.branch, resDel.commit)
  dbDel.control({ key: 'acc-del', target: runDel.run, epoch: 1, op: 'accept' })
  dbDel.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runDel.run)
  runGc(dbDel, cfgDel, { ttlHours: 168 })
  assert.equal(
    git(pDel, 'rev-parse', 'refs/heads/' + resDel.branch).trim(),
    resDel.commit,
    'Auto GC MUST preserve user-visible integration branch!',
  )
  // Atomic delete refusal when branch is checked out:
  git(pDel, 'checkout', '-q', resDel.branch)
  const atomFail = deleteBranchRefAtomic(pDel, 'refs/heads/' + resDel.branch, resDel.commit)
  assert.equal(atomFail.ok, false)
  assert.equal(atomFail.checkedOut, true)
  assert.equal(git(pDel, 'rev-parse', '--verify', 'HEAD').trim(), resDel.commit)
  git(pDel, 'checkout', '-q', 'main')

  // P0-04: Unregistering repo from config MUST NOT force-rmSync a locked Git worktree, AND crash recovery MUST NOT rmSync a locked detached integrate worktree!
  const pUnreg = mkRepo('r4-unreg')
  const cfgUnreg = mkCfg(pUnreg, 'unreg')
  const dbUnreg = new Store(':memory:')
  const routerUnreg = new Router(cfgUnreg)
  const runUnreg = runWriter(dbUnreg, cfgUnreg, routerUnreg, 'unreg', 'unreg-1', (wp) => {
    writeFileSync(join(wp, 'u.txt'), 'u\n')
  })
  dbUnreg.control({ key: 'acc-unreg', target: runUnreg.run, epoch: 1, op: 'accept' })
  git(pUnreg, 'worktree', 'lock', runUnreg.work.path)
  dbUnreg.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runUnreg.run)
  const cfgWithoutRepo = structuredClone(cfgUnreg)
  delete cfgWithoutRepo.repos.unreg
  const gcUnreg = runGc(dbUnreg, cfgWithoutRepo, { ttlHours: 168 })
  assert.equal(gcUnreg.worktreesRemoved, 0)
  assert.equal(existsSync(runUnreg.work.path), true, 'Locked worktree MUST survive repo unregistration!')
  git(pUnreg, 'worktree', 'unlock', runUnreg.work.path)

  // Crash recovery on locked detached integrate worktree with human file MUST preserve it:
  const lockedIntWt = join(privateDir(join(state, 'worktrees')), 'integrate-locked-r4')
  git(pUnreg, 'worktree', 'add', '-q', '--detach', lockedIntWt, 'HEAD')
  git(pUnreg, 'worktree', 'lock', lockedIntWt)
  writeFileSync(join(lockedIntWt, 'human-inside-tmp.txt'), 'keep me\n')
  const now4 = Date.now()
  dbUnreg.exec(
    "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,worktree,ref_owned,created,updated) VALUES('int-lck',?,1,'verifying','unreg',?,?,?,0,?,?)",
    runUnreg.run,
    pUnreg,
    runUnreg.work.common,
    lockedIntWt,
    now4,
    now4,
  )
  recoverIntegrations(dbUnreg, cfgUnreg)
  assert.equal(existsSync(join(lockedIntWt, 'human-inside-tmp.txt')), true, 'Locked integrate worktree MUST NOT be rmSync-ed!')
  git(pUnreg, 'worktree', 'unlock', lockedIntWt)
  git(pUnreg, 'worktree', 'remove', '--force', lockedIntWt)

  // P1-03 & P2-01: Reused-tree branch with distinct external commit + --merge + DB commit error:
  // merges ONLY verified mergedCommit, stays publishing on DB error, recovers merged=true & internal ref ownership!
  const pMergeRec = mkRepo('r4-merge-rec')
  const cfgMergeRec = mkCfg(pMergeRec, 'mr')
  const dbMergeRec = new Store(':memory:')
  const routerMergeRec = new Router(cfgMergeRec)
  const runMR = runWriter(dbMergeRec, cfgMergeRec, routerMergeRec, 'mr', 'mr-1', (wp) => {
    writeFileSync(join(wp, 'mr.txt'), 'mr-val\n')
  })
  // Create external commit on `omen/run-<id>` with IDENTICAL tree but distinct commit message/OID:
  const extWt = join(root, 'mr-ext-wt')
  git(pMergeRec, 'worktree', 'add', '-q', '-b', 'omen/run-' + runMR.run, extWt, 'HEAD')
  writeFileSync(join(extWt, 'mr.txt'), 'mr-val\n')
  git(extWt, 'add', 'mr.txt')
  git(extWt, '-c', 'user.name=ext', '-c', 'user.email=ext@e.org', 'commit', '-qm', 'external distinct history')
  const extOid = git(extWt, 'rev-parse', 'HEAD').trim()
  git(pMergeRec, 'worktree', 'remove', '--force', extWt)
  dbMergeRec.db.exec(
    "CREATE TRIGGER fail_mr_pub BEFORE UPDATE ON integrations WHEN NEW.state='published' BEGIN SELECT RAISE(ABORT, 'mr_db_fail'); END;",
  )
  await assert.rejects(
    () =>
      integrateRun(dbMergeRec, cfgMergeRec, runMR.run, {
        merge: true,
        reqKey: 'control:mr-req',
        configProvider: () => cfgMergeRec,
      }),
    /mr_db_fail/,
  )
  // DB stayed publishing (NOT failed!), and `main` moved ONLY to verified candidate commit (NOT extOid!):
  const mrRow = dbMergeRec.row('SELECT state, internal_commit_oid, commit_oid FROM integrations WHERE run=?', runMR.run)
  assert.equal(mrRow.state, 'publishing')
  assert.notEqual(mrRow.internal_commit_oid, extOid)
  assert.equal(git(pMergeRec, 'rev-parse', 'refs/heads/main').trim(), mrRow.internal_commit_oid)
  dbMergeRec.db.exec('DROP TRIGGER fail_mr_pub')
  const mrRec = recoverIntegrations(dbMergeRec, cfgMergeRec)
  assert.equal(mrRec.recoveredPublished.length, 1)
  const mrReplay = await integrateRun(dbMergeRec, cfgMergeRec, runMR.run, {
    merge: true,
    reqKey: 'control:mr-req',
    configProvider: () => cfgMergeRec,
  })
  assert.equal(mrReplay.integrated, true)
  assert.equal(mrReplay.merged, true, 'Recovered replay MUST report merged=true!')
  assert.equal(mrReplay.mergeState, 'merged')
  assert.equal(
    dbMergeRec.row(
      "SELECT count(*) AS n FROM ref_ownership WHERE run=? AND ref_name=? AND state='owned'",
      runMR.run,
      'refs/omen/runs/' + runMR.run,
    ).n,
    1,
    'Recovery MUST restore internal ref ownership!',
  )

  // P1-04: Content-hashed GC inventory detects same-size, same-inode, same-mtime modification of ignored file!
  const pHash = mkRepo('r4-content-hash')
  const cfgHash = mkCfg(pHash, 'ch')
  const dbHash = new Store(':memory:')
  const routerHash = new Router(cfgHash)
  const runHash = runWriter(dbHash, cfgHash, routerHash, 'ch', 'ch-1', (wp) => {
    writeFileSync(join(wp, 'code.txt'), 'ok\n')
    writeFileSync(join(wp, 'ignored.local'), 'xx')
  })
  dbHash.control({ key: 'acc-ch', target: runHash.run, epoch: 1, op: 'accept' })
  const ignPath = join(runHash.work.path, 'ignored.local')
  const stBefore = (await import('node:fs')).statSync(ignPath)
  writeFileSync(ignPath, 'YY') // same length (2 bytes), same inode!
  utimesSync(ignPath, stBefore.atime, stBefore.mtime) // restore exact mtime!
  dbHash.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runHash.run)
  const gcHash = runGc(dbHash, cfgHash, { ttlHours: 168 })
  assert.equal(gcHash.worktreesRemoved, 0, 'Content change preserving size/ino/mtime MUST be caught!')
  assert.equal(readFileSync(ignPath, 'utf8'), 'YY')

  // P1-05: Verifier writing a legitimate gitignored build/cache artifact MUST NOT fail integration!
  const pCache = mkRepo('r4-verify-cache')
  const cfgCache = mkCfg(pCache, 'vc', ['sh', '-c', 'echo cache-ok > build.local'])
  const dbCache = new Store(':memory:')
  const routerCache = new Router(cfgCache)
  const runCache = runWriter(dbCache, cfgCache, routerCache, 'vc', 'vc-1', (wp) => {
    writeFileSync(join(wp, 'src.txt'), 'clean\n')
  })
  const resCache = await integrateRun(dbCache, cfgCache, runCache.run, {
    configProvider: () => cfgCache,
  })
  assert.equal(resCache.integrated, true, 'Gitignored verifier cache MUST NOT fail integration: ' + JSON.stringify(resCache))
  assert.equal(resCache.verified, true)

  // P1-06: Copy Writer with >10,000 files in excluded `build/` succeeds checkpoint() cleanly & GC preserves it!
  const pBigCp = join(root, 'r4-big-copy')
  mkdirSync(pBigCp, { recursive: true })
  writeFileSync(join(pBigCp, 'main.txt'), 'v1\n')
  const cfgBig = initial()
  cfgBig.sources['s1'] = cfgCache.sources.s1
  cfgBig.repos.bigcp = { ...repository(cfgBig, pBigCp, ['--write']), verify: [] }
  const dbBig = new Store(':memory:')
  const routerBig = new Router(cfgBig)
  const subBig = dbBig.submit(
    requests.run.parse({ key: 'bigcp-1', repo: 'bigcp', goal: 'big build', access: 'rw', role: 'core_coder' }),
    routerBig,
  )
  const wBig = allocateCopy(cfgBig.repos.bigcp, subBig.task)
  const [jBig] = dbBig.admit([{ task: subBig.task, work: wBig, facts: resolveFacts(cfgBig.repos.bigcp, true) }], routerBig)
  mkdirSync(join(wBig.path, 'build'), { recursive: true })
  for (let i = 0; i < 10005; i++) writeFileSync(join(wBig.path, 'build', 'f' + i), '')
  privateDir(dir(jBig.attempt))
  const snapBig = checkpoint(jBig) // MUST NOT throw!
  assert.ok(snapBig.digest)
  const cpJson = JSON.parse(readFileSync(join(dir(jBig.attempt), 'checkpoint'), 'utf8'))
  assert.equal(cpJson.gcInventoryState, 'unknown')
  dbBig.finish(jBig, { answer: 'ok', verified: true, checkpoint: snapBig.digest, verifiedDigest: snapBig.digest }, cfgBig)
  assert.equal(dbBig.task(subBig.task).phase, 'succeeded')
  dbBig.control({ key: 'acc-big', target: subBig.run, epoch: 1, op: 'accept' })
  dbBig.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subBig.run)
  const gcBig = runGc(dbBig, cfgBig, { ttlHours: 168 })
  assert.equal(gcBig.copiesRemoved, 0, 'Copy workspace with unknown GC inventory MUST be preserved!')
  assert.equal(existsSync(wBig.path), true)

  // P1-07: Paid source receiving `fault: 'environment_changed'` refunds held, writes 0 charges, 0 cost_review, and re-queues!
  const paidCfg = initial()
  paidCfg.money = { daily: 1000000, perRun: 100000, perTask: 10000, maxUpgradeRatio: 2 }
  paidCfg.sources['paid1'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'paid-m',
    pool: 'sol',
    tier: 3,
    caps: ['read', 'code'],
    groups: ['codex'],
    enabled: true,
    pricing: { reserve: 1000, input: 100, output: 200, version: 'v1' },
  })
  paidCfg.repos.paid = repository(paidCfg, pCache, [])
  const paidDb = new Store(':memory:')
  const paidRouter = new Router(paidCfg)
  const paidSub = paidDb.submit(
    requests.run.parse({ key: 'paid-env', repo: 'paid', goal: 'read', role: 'core_coder' }),
    paidRouter,
  )
  const [paidJob] = paidDb.admit(
    [{ task: paidSub.task, work: { kind: 'reader', path: pCache, identity: 'id', writer: false } }],
    paidRouter,
  )
  paidDb.finish(
    paidJob,
    { answer: '', fault: 'environment_changed', uncertain: false, reason: 'ENV_FINGERPRINT_CHANGED' },
    paidCfg,
  )
  assert.equal(paidDb.task(paidSub.task).phase, 'queued', 'environment_changed MUST cleanly re-queue!')
  assert.equal(paidDb.row('SELECT count(*) AS n FROM charges').n, 0, 'ZERO charges for pre-dispatch env change!')
  assert.equal(paidDb.row("SELECT count(*) AS n FROM health WHERE fault='cost_review'").n, 0, 'ZERO cost_review freeze!')
  assert.equal(paidDb.row('SELECT sum(held) AS h FROM funds').h, 0, 'All held reservations refunded!')

  // P2-02: VERIFY_UNAVAILABLE during preflight returns structured result with readable verifyRef & integrationId!
  const pPre = mkRepo('r4-preflight-ref')
  const cfgPre = mkCfg(pPre, 'pre', ['nonexistent-omen-verify-cmd-xyz'])
  const dbPre = new Store(':memory:')
  const routerPre = new Router(cfgPre)
  const runPre = runWriter(dbPre, cfgPre, routerPre, 'pre', 'pre-1', (wp) => {
    writeFileSync(join(wp, 'p.txt'), 'p\n')
  })
  const resPre = await integrateRun(dbPre, cfgPre, runPre.run, { configProvider: () => cfgPre })
  assert.equal(resPre.integrated, false)
  assert.equal(resPre.verified, false)
  assert.equal(resPre.fault, 'verification')
  assert.match(resPre.reason, /VERIFY_UNAVAILABLE/)
  assert.ok(resPre.verifyRef && resPre.integrationId)
  const preArtPath = join(dbPre.artifactDir(resPre.verifyRef), 'result')
  assert.equal(existsSync(preArtPath), true, 'verifyRef MUST be registered and readable on preflight error!')
  assert.equal(JSON.parse(readFileSync(preArtPath, 'utf8')).verified, false)

  dbDel.db.close()
  dbUnreg.db.close()
  dbMergeRec.db.close()
  dbHash.db.close()
  dbCache.db.close()
  dbBig.db.close()
  paidDb.db.close()
  dbPre.db.close()
})

test('Round 5 P0-01..04, P1-01..05, P2-01..03: monotonic attemptSeq re-admission, Git/Copy quarantine GC + crash recovery, detached commit guard, nested git repo guard, checked-out reuse refusal, applying merge recovery, file->dir --merge, CAS internal ref', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, '.gitignore'), '*.local\n')
    writeFileSync(join(p, 'a'), 'base-a\n')
    git(p, 'add', '.gitignore', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init')
    return p
  }
  const mkCfg = (repoPath, repoName, verify = ['true']) => {
    const cfg = initial()
    cfg.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.2-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    cfg.repos[repoName] = { ...repository(cfg, repoPath, ['--write']), verify }
    return cfg
  }
  const runWriter = (db, cfg, router, repoName, key, editFn) => {
    const sub = db.submit(
      requests.run.parse({ key, repo: repoName, goal: 'edit ' + key, access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoName], sub.task, true)
    const [j] = db.admit([{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoName], true) }], router)
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths }, cfg)
    return { run: sub.run, task: sub.task, work: w, job: j }
  }

  // P0-01: `environment_changed` full re-admission in the same batch with sibling task + 3 retries cap + DB restart!
  const pEnv = mkRepo('r5-env-retry')
  const envDbPath = join(root, 'r5-env.db')
  const envCfg = mkCfg(pEnv, 'env')
  envCfg.money = { daily: 1000000, perRun: 100000, perTask: 10000, maxUpgradeRatio: 2 }
  envCfg.sources.s1 = endpoint.parse({
    ...envCfg.sources.s1,
    pricing: { reserve: 1000, input: 100, output: 200, version: 'v1' },
  })
  const envDb = new Store(envDbPath)
  const envRouter = new Router(envCfg)
  const subA = envDb.submit(requests.run.parse({ key: 'env-a', repo: 'env', goal: 'read A', role: 'core_coder' }), envRouter)
  const subB = envDb.submit(requests.run.parse({ key: 'env-b', repo: 'env', goal: 'read B', role: 'core_coder' }), envRouter)
  const roLease = { kind: 'reader', path: pEnv, identity: 'id-env', writer: false }
  const [jA1] = envDb.admit([{ task: subA.task, work: roLease }], envRouter)
  envDb.finish(jA1, { answer: '', fault: 'environment_changed', uncertain: false, reason: 'ENV_FINGERPRINT_CHANGED' }, envCfg)
  // Re-admit A AND B together in ONE batch — MUST NOT throw UNIQUE(task,n) or rollback B!
  const batch2 = envDb.admit(
    [
      { task: subA.task, work: roLease },
      { task: subB.task, work: roLease },
    ],
    envRouter,
  )
  assert.equal(batch2.length, 2, 'Both retried A and sibling B MUST admit cleanly!')
  assert.equal(envDb.task(subA.task).attemptSeq, 2)
  assert.equal(envDb.task(subA.task).tries, 1)
  // Simulate daemon DB restart & verify 3 consecutive envRetries then cap at blocked on 4th:
  envDb.finish(batch2[0], { answer: '', fault: 'environment_changed', uncertain: false }, envCfg)
  envDb.db.close()
  const envDb2 = new Store(envDbPath)
  const [jA3] = envDb2.admit([{ task: subA.task, work: roLease }], envRouter)
  assert.ok(jA3)
  envDb2.finish(jA3, { answer: '', fault: 'environment_changed', uncertain: false }, envCfg)
  assert.equal(envDb2.task(subA.task).phase, 'queued')
  const [jA4] = envDb2.admit([{ task: subA.task, work: roLease }], envRouter)
  assert.ok(jA4)
  envDb2.finish(jA4, { answer: '', fault: 'environment_changed', uncertain: false }, envCfg)
  assert.equal(envDb2.task(subA.task).phase, 'blocked', '4th consecutive environment_changed MUST cap at blocked!')
  assert.equal(envDb2.row('SELECT count(*) AS n FROM charges').n, 0)
  envDb2.db.close()

  // P0-02: Git worktree quarantine restores worktree if concurrent edit occurred inside quarantine window!
  const pQ = mkRepo('r5-git-quarantine')
  const cfgQ = mkCfg(pQ, 'gq')
  const dbQ = new Store(':memory:')
  const routerQ = new Router(cfgQ)
  const runQ = runWriter(dbQ, cfgQ, routerQ, 'gq', 'gq-1', (wp) => {
    writeFileSync(join(wp, 'w.txt'), 'ok\n')
  })
  dbQ.control({ key: 'acc-gq', target: runQ.run, epoch: 1, op: 'accept' })
  dbQ.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runQ.run)
  const origExecQ = dbQ.exec.bind(dbQ)
  let injectedInQuarantine = false
  dbQ.exec = function (sql, ...args) {
    const out = origExecQ(sql, ...args)
    if (!injectedInQuarantine && typeof sql === 'string' && sql.includes("state='quarantined'")) {
      injectedInQuarantine = true
      const qRow = dbQ.row("SELECT quarantine_path FROM gc_reclaims WHERE state='quarantined' LIMIT 1")
      writeFileSync(join(qRow.quarantine_path, 'human-late-write.txt'), 'saved!\n')
    }
    return out
  }
  const gcQ1 = runGc(dbQ, cfgQ, { ttlHours: 168 })
  dbQ.exec = origExecQ
  assert.equal(injectedInQuarantine, true)
  assert.equal(gcQ1.quarantined, 1)
  const gcQ = runGc(dbQ, cfgQ, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcQ.worktreesRemoved, 0, 'Quarantine re-verify MUST catch late edit and restore worktree!')
  assert.equal(existsSync(join(runQ.work.path, 'human-late-write.txt')), true)

  // P0-03: Orphaned 1h detached integrate worktree with tracked edit AND verifying crash with human file MUST be preserved!
  const pOrph = mkRepo('r5-orphan')
  const cfgOrph = mkCfg(pOrph, 'orp')
  const dbOrph = new Store(':memory:')
  const routerOrph = new Router(cfgOrph)
  const runOrph = runWriter(dbOrph, cfgOrph, routerOrph, 'orp', 'orp-1', (wp) => {
    writeFileSync(join(wp, 'x.txt'), 'x\n')
  })
  const oldOrphWt = join(privateDir(join(state, 'worktrees')), 'integrate-dirty-orphan')
  git(pOrph, 'worktree', 'add', '-q', '--detach', oldOrphWt, 'HEAD')
  writeFileSync(join(oldOrphWt, 'a'), 'human-edited-tracked-file\n')
  const twoHoursAgo = new Date(Date.now() - 2 * 3600 * 1000)
  utimesSync(oldOrphWt, twoHoursAgo, twoHoursAgo)
  const gcOrph = runGc(dbOrph, cfgOrph, { ttlHours: 168 })
  assert.equal(gcOrph.worktreesRemoved, 0)
  assert.equal(readFileSync(join(oldOrphWt, 'a'), 'utf8'), 'human-edited-tracked-file\n')
  git(pOrph, 'worktree', 'remove', '--force', oldOrphWt)

  const crashWt = join(privateDir(join(state, 'worktrees')), 'integrate-crash-human')
  git(pOrph, 'worktree', 'add', '-q', '--detach', crashWt, 'HEAD')
  writeFileSync(join(crashWt, 'human-added.txt'), 'do not delete\n')
  const now5 = Date.now()
  dbOrph.exec(
    "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,worktree,ref_owned,created,updated) VALUES('int-ch',?,1,'verifying','orp',?,?,?,0,?,?)",
    runOrph.run,
    pOrph,
    runOrph.work.common,
    crashWt,
    now5,
    now5,
  )
  recoverIntegrations(dbOrph, cfgOrph)
  assert.equal(existsSync(join(crashWt, 'human-added.txt')), true, 'Crash recovery MUST preserve human files in integrate worktree!')
  git(pOrph, 'worktree', 'remove', '--force', crashWt)

  // P0-04: Detached user commit inside clean Writer worktree MUST be preserved by GC!
  const pDet = mkRepo('r5-detached-user')
  const cfgDet = mkCfg(pDet, 'det')
  const dbDet = new Store(':memory:')
  const routerDet = new Router(cfgDet)
  const runDet = runWriter(dbDet, cfgDet, routerDet, 'det', 'det-1', () => {}) // 0 changes -> clean checkpoint
  git(runDet.work.path, 'checkout', '-q', '--detach', 'HEAD')
  writeFileSync(join(runDet.work.path, 'personal.txt'), 'my personal commit\n')
  git(runDet.work.path, 'add', 'personal.txt')
  git(runDet.work.path, '-c', 'user.name=u', '-c', 'user.email=u@e.org', 'commit', '-qm', 'personal detached')
  const personalOid = git(runDet.work.path, 'rev-parse', 'HEAD').trim()
  dbDet.control({ key: 'acc-det', target: runDet.run, epoch: 1, op: 'accept' })
  dbDet.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runDet.run)
  const gcDet = runGc(dbDet, cfgDet, { ttlHours: 168 })
  assert.equal(gcDet.worktreesRemoved, 0, 'Worktree with detached user commit MUST NOT be deleted!')
  assert.equal(git(runDet.work.path, 'rev-parse', 'HEAD').trim(), personalOid)

  // P1-01 & P1-02: Normal untouched Copy Writer succeeds dryRun AND actual quarantine GC; interrupted quarantine recovers cleanly!
  const pCpOk = join(root, 'r5-copy-ok')
  mkdirSync(pCpOk, { recursive: true })
  writeFileSync(join(pCpOk, 'f.txt'), 'copy-v1\n')
  const cfgCpOk = initial()
  cfgCpOk.sources.s1 = cfgDet.sources.s1
  cfgCpOk.repos.cpok = { ...repository(cfgCpOk, pCpOk, ['--write']), verify: [] }
  const dbCpOk = new Store(':memory:')
  const routerCpOk = new Router(cfgCpOk)
  const subCp1 = dbCpOk.submit(requests.run.parse({ key: 'cpok-1', repo: 'cpok', goal: 'cp', access: 'rw', role: 'core_coder' }), routerCpOk)
  const wCp1 = allocateCopy(cfgCpOk.repos.cpok, subCp1.task)
  const [jCp1] = dbCpOk.admit([{ task: subCp1.task, work: wCp1, facts: resolveFacts(cfgCpOk.repos.cpok, true) }], routerCpOk)
  writeFileSync(join(wCp1.path, 'f.txt'), 'copy-v2\n')
  privateDir(dir(jCp1.attempt))
  const snapCp1 = checkpoint(jCp1)
  dbCpOk.finish(jCp1, { answer: 'ok', verified: true, checkpoint: snapCp1.digest, verifiedDigest: snapCp1.digest }, cfgCpOk)
  dbCpOk.control({ key: 'acc-cpok1', target: subCp1.run, epoch: 1, op: 'accept' })
  dbCpOk.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subCp1.run)
  const gcCpDry = runGc(dbCpOk, cfgCpOk, { ttlHours: 168, dryRun: true })
  assert.equal(gcCpDry.quarantined, 1)
  const gcCpQ = runGc(dbCpOk, cfgCpOk, { ttlHours: 168 })
  assert.equal(gcCpQ.quarantined, 1)
  const gcCpDry2 = runGc(dbCpOk, cfgCpOk, { ttlHours: 168, dryRun: true, quarantineGraceMs: 0 })
  assert.equal(gcCpDry2.copiesRemoved, 1)
  const gcCpReal = runGc(dbCpOk, cfgCpOk, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcCpReal.copiesRemoved, 1, 'Normal untouched Copy Writer MUST reclaim cleanly via quarantine: ' + JSON.stringify(gcCpReal))
  assert.equal(existsSync(join(state, 'copies', subCp1.task)), false)
  assert.ok(dbCpOk.task(subCp1.task).workspaceReleasedAt)

  // Interrupted Copy quarantine crash recovery: restores quarantined dir instead of falsely marking already-released!
  const subCp2 = dbCpOk.submit(requests.run.parse({ key: 'cpok-2', repo: 'cpok', goal: 'cp2', access: 'rw', role: 'core_coder' }), routerCpOk)
  const wCp2 = allocateCopy(cfgCpOk.repos.cpok, subCp2.task)
  const [jCp2] = dbCpOk.admit([{ task: subCp2.task, work: wCp2, facts: resolveFacts(cfgCpOk.repos.cpok, true) }], routerCpOk)
  privateDir(dir(jCp2.attempt))
  const snapCp2 = checkpoint(jCp2)
  dbCpOk.finish(jCp2, { answer: 'ok', verified: true, checkpoint: snapCp2.digest, verifiedDigest: snapCp2.digest }, cfgCpOk)
  dbCpOk.control({ key: 'acc-cpok2', target: subCp2.run, epoch: 1, op: 'accept' })
  const origCp2 = join(state, 'copies', subCp2.task)
  const fakeQuarCp2 = join(state, 'copies', '.gc-quarantine-crash-test')
  renameSync(origCp2, fakeQuarCp2)
  dbCpOk.exec(
    "INSERT INTO gc_reclaims(id,task,run,kind,orig_path,quarantine_path,work_identity,state,created,updated) VALUES('rec-cp2',?,?,'copy',?,?,?,'quarantined',?,?)",
    subCp2.task,
    subCp2.run,
    origCp2,
    fakeQuarCp2,
    wCp2.identity,
    now5,
    now5,
  )
  const recCpRes = recoverGcReclaims(dbCpOk, cfgCpOk)
  assert.equal(recCpRes.restored, 1)
  assert.equal(existsSync(origCp2), true, 'Interrupted quarantine MUST restore copy dir cleanly!')
  assert.equal(existsSync(join(dir(jCp2.attempt), 'checkpoint')), true)

  // P1-03: Target branch checked out in a linked worktree MUST return conflict EVEN on same-OID/same-tree reuse with --merge!
  const pReuseCo = mkRepo('r5-reuse-co')
  const cfgReuseCo = mkCfg(pReuseCo, 'rco')
  const dbReuseCo = new Store(':memory:')
  const routerReuseCo = new Router(cfgReuseCo)
  const runRco = runWriter(dbReuseCo, cfgReuseCo, routerReuseCo, 'rco', 'rco-1', (wp) => {
    writeFileSync(join(wp, 'rco.txt'), 'rco\n')
  })
  const rco1 = await integrateRun(dbReuseCo, cfgReuseCo, runRco.run, { configProvider: () => cfgReuseCo })
  assert.equal(rco1.integrated, true)
  const linkedCoWt = join(root, 'r5-linked-co-wt')
  git(pReuseCo, 'worktree', 'add', '-q', linkedCoWt, rco1.branch)
  const mainHeadBefore = git(pReuseCo, 'rev-parse', 'HEAD').trim()
  const rco2 = await integrateRun(dbReuseCo, cfgReuseCo, runRco.run, {
    merge: true,
    configProvider: () => cfgReuseCo,
  })
  assert.equal(rco2.integrated, false, 'Checked-out target branch MUST NOT bypass via same-OID/tree shortcut!')
  assert.equal(rco2.conflict, true)
  assert.equal(git(pReuseCo, 'rev-parse', 'HEAD').trim(), mainHeadBefore)
  git(pReuseCo, 'worktree', 'remove', '--force', linkedCoWt)

  // P1-04: `merge_state='applying'` where `main` stayed at baseline MUST escalate to `reconcile` on recovery!
  const pApply = mkRepo('r5-apply-rec')
  const cfgApply = mkCfg(pApply, 'apr')
  const dbApply = new Store(':memory:')
  const routerApply = new Router(cfgApply)
  const runApr = runWriter(dbApply, cfgApply, routerApply, 'apr', 'apr-1', (wp) => {
    writeFileSync(join(wp, 'apr.txt'), 'apr\n')
  })
  const resApr1 = await integrateRun(dbApply, cfgApply, runApr.run, { configProvider: () => cfgApply })
  const mainOidApr = git(pApply, 'rev-parse', 'refs/heads/main').trim()
  dbApply.exec(
    "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,branch,commit_oid,internal_commit_oid,expected_old_oid,initial_head_ref,initial_head_oid,merge_requested,merge_state,ref_owned,created,updated) VALUES('int-apr',?,1,'publishing','apr',?,?,?,?,?,?,?, ?,1,'applying',0,?,?)",
    runApr.run,
    pApply,
    runApr.work.common,
    resApr1.branch,
    resApr1.commit,
    resApr1.commit,
    mainOidApr,
    'refs/heads/main',
    mainOidApr,
    now5,
    now5,
  )
  dbApply.exec("INSERT INTO leases(k,holder) VALUES(?,'int-apr')", 'integrate:' + runApr.run)
  const recApr = recoverIntegrations(dbApply, cfgApply)
  assert.deepEqual(recApr.markedReconcile, ['int-apr'], 'applying merge without confirmed landing on initial_head_ref MUST escalate to reconcile!')
  assert.equal(dbApply.row("SELECT count(*) AS n FROM leases WHERE holder='int-apr'").n, 1)

  // P1-05: Nested Git repository inside Writer worktree returns `gcInventoryState='unknown'` and is preserved by GC!
  const pNest = mkRepo('r5-nested-git')
  const cfgNest = mkCfg(pNest, 'nst')
  const dbNest = new Store(':memory:')
  const routerNest = new Router(cfgNest)
  const runNest = runWriter(dbNest, cfgNest, routerNest, 'nst', 'nst-1', (wp) => {
    const sub = join(wp, 'nested')
    mkdirSync(sub)
    git(sub, 'init', '-q')
    writeFileSync(join(sub, 'inner.txt'), 'v1\n')
    git(sub, 'add', 'inner.txt')
    git(sub, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'nested init')
  })
  writeFileSync(join(runNest.work.path, 'nested/inner.txt'), 'human-edited-nested\n')
  dbNest.control({ key: 'acc-nst', target: runNest.run, epoch: 1, op: 'accept' })
  dbNest.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runNest.run)
  const gcNest = runGc(dbNest, cfgNest, { ttlHours: 168 })
  assert.equal(gcNest.worktreesRemoved, 0, 'Worktree containing nested Git repo MUST be preserved by GC!')
  assert.equal(readFileSync(join(runNest.work.path, 'nested/inner.txt'), 'utf8'), 'human-edited-nested\n')

  // P2-01: File `a` -> directory `a/b` with `merge: true` cleanly fast-forwards without ENOTDIR!
  const pF2Dm = mkRepo('r5-f2d-merge')
  const cfgF2Dm = mkCfg(pF2Dm, 'f2dm')
  const dbF2Dm = new Store(':memory:')
  const routerF2Dm = new Router(cfgF2Dm)
  const runF2Dm = runWriter(dbF2Dm, cfgF2Dm, routerF2Dm, 'f2dm', 'f2dm-1', (wp) => {
    rmSync(join(wp, 'a'))
    mkdirSync(join(wp, 'a'))
    writeFileSync(join(wp, 'a/b'), 'file-to-dir-merged\n')
  })
  const resF2Dm = await integrateRun(dbF2Dm, cfgF2Dm, runF2Dm.run, {
    merge: true,
    configProvider: () => cfgF2Dm,
  })
  assert.equal(resF2Dm.integrated, true)
  assert.equal(resF2Dm.merged, true, 'File->dir replacement MUST merge cleanly without ENOTDIR: ' + JSON.stringify(resF2Dm))
  assert.equal(readFileSync(join(pF2Dm, 'a/b'), 'utf8'), 'file-to-dir-merged\n')

  // P2-03: Diverged internal `refs/omen/runs/<id>` refuses overwrite (conflict), AND DB error before publish creates ZERO untracked internal ref!
  const pIntRef = mkRepo('r5-intref')
  const cfgIntRef = mkCfg(pIntRef, 'ir')
  const dbIntRef = new Store(':memory:')
  const routerIntRef = new Router(cfgIntRef)
  const runIr1 = runWriter(dbIntRef, cfgIntRef, routerIntRef, 'ir', 'ir-1', (wp) => {
    writeFileSync(join(wp, 'ir1.txt'), 'ir1\n')
  })
  // Inject DB failure on publishing before git update-ref -> internal ref MUST NOT be left on disk!
  dbIntRef.db.exec(
    "CREATE TRIGGER fail_ir_pub BEFORE UPDATE ON integrations WHEN NEW.state='publishing' BEGIN SELECT RAISE(ABORT, 'ir_pub_fail'); END;",
  )
  await assert.rejects(
    () => integrateRun(dbIntRef, cfgIntRef, runIr1.run, { configProvider: () => cfgIntRef }),
    /ir_pub_fail/,
  )
  dbIntRef.db.exec('DROP TRIGGER fail_ir_pub')
  assert.throws(() => git(pIntRef, 'rev-parse', '--verify', 'refs/omen/runs/' + runIr1.run))

  // Externally create a diverging commit on `refs/omen/runs/<id>` -> integrate MUST refuse overwrite!
  const divTree = git(pIntRef, 'mktree').trim()
  const divCommit = git(
    pIntRef,
    '-c',
    'user.name=u',
    '-c',
    'user.email=u@e.org',
    'commit-tree',
    divTree,
    '-m',
    'external diverged internal ref',
  ).trim()
  git(pIntRef, 'update-ref', 'refs/omen/runs/' + runIr1.run, divCommit)
  const resIrDiv = await integrateRun(dbIntRef, cfgIntRef, runIr1.run, { configProvider: () => cfgIntRef })
  assert.equal(resIrDiv.integrated, false)
  assert.equal(resIrDiv.conflict, true)
  assert.equal(git(pIntRef, 'rev-parse', 'refs/omen/runs/' + runIr1.run).trim(), divCommit)

  dbQ.db.close()
  dbOrph.db.close()
  dbDet.db.close()
  dbCpOk.db.close()
  dbReuseCo.db.close()
  dbApply.db.close()
  dbNest.db.close()
  dbF2Dm.db.close()
  dbIntRef.db.close()
})

test('Round 6 P0-01..04, P1-01..06, P2-01..04: symlink escape, preserved detached commit, assume-unchanged, CAS commit build, merge lock reconcile, reuse verify, open-FD cross-cycle GC, applyCopy conflict, restore_conflict, git worktree repair, crash branch cleanup, no-ckpt copy GC, --no-renames, SIGKILL verifyRef', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base-content-for-rename-check\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init')
    return p
  }
  const mkCfg = (repoPath, key = 'r', verify = ['true']) => {
    const c = initial()
    c.sources.s1 = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.2-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, runKey, editFn) => {
    const sub = db.submit(
      requests.run.parse({ key: runKey, repo: repoKey, goal: runKey, access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'ok', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest }, cfg)
    return { ...sub, work: w, attempt: j.attempt, snap }
  }

  // P0-01: Symlink inside `worktrees/integrate-*` pointing to an external clean detached worktree MUST NOT be followed or deleted!
  const pSym = mkRepo('r6-symlink-escape')
  const cfgSym = mkCfg(pSym, 'sym')
  const dbSym = new Store(':memory:')
  const extWt = join(root, 'r6-external-real-wt')
  git(pSym, 'worktree', 'add', '-q', '--detach', extWt, 'HEAD')
  const evilLink = join(privateDir(join(state, 'worktrees')), 'integrate-evil-symlink')
  symlinkSync(extWt, evilLink)
  const gcSym = runGc(dbSym, cfgSym, { ttlHours: 168 })
  assert.equal(gcSym.worktreesRemoved, 0, 'Symlink escape MUST be refused by orphan sweep!')
  assert.equal(existsSync(extWt), true, 'External worktree MUST remain intact!')
  unlinkSyncSafe(evilLink)
  git(pSym, 'worktree', 'remove', '--force', extWt)
  dbSym.db.close()

  // P0-02: Detached human commit inside crashed `integrate-*` worktree MUST stay preserved across recovery AND subsequent >1h GC!
  const pPres = mkRepo('r6-preserved-detached')
  const cfgPres = mkCfg(pPres, 'pres')
  const dbPres = new Store(':memory:')
  const routerPres = new Router(cfgPres)
  const runPres = runWriter(dbPres, cfgPres, routerPres, 'pres', 'pres-1', (wp) => {
    writeFileSync(join(wp, 'p.txt'), 'p\n')
  })
  const baseHeadPres = git(pPres, 'rev-parse', 'HEAD').trim()
  const presWt = join(privateDir(join(state, 'worktrees')), 'integrate-preserved-user')
  git(pPres, 'worktree', 'add', '-q', '--detach', presWt, baseHeadPres)
  writeFileSync(join(presWt, 'user-work.txt'), 'important human commit\n')
  git(presWt, 'add', 'user-work.txt')
  git(presWt, '-c', 'user.name=u', '-c', 'user.email=u@e.org', 'commit', '-qm', 'human detached')
  const humanPresOid = git(presWt, 'rev-parse', 'HEAD').trim()
  const now6 = Date.now()
  dbPres.exec(
    "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,commit_oid,internal_commit_oid,worktree,cleanup_state,ref_owned,created,updated) VALUES('int-pres',?,1,'verifying','pres',?,?,?,?,?,'active',0,?,?)",
    runPres.run,
    pPres,
    runPres.work.common,
    baseHeadPres,
    baseHeadPres,
    presWt,
    now6,
    now6,
  )
  dbPres.exec(
    "INSERT INTO integrate_worktrees(path,integration_id,run,repo_path,repo_common,expected_commit,state,created,updated) VALUES(?,'int-pres',?,?,?,?,'active',?,?)",
    presWt,
    runPres.run,
    pPres,
    runPres.work.common,
    baseHeadPres,
    now6,
    now6,
  )
  recoverIntegrations(dbPres, cfgPres)
  const intPresRow = dbPres.row("SELECT worktree, cleanup_state FROM integrations WHERE id='int-pres'")
  assert.equal(intPresRow.worktree, presWt, 'Preserved worktree MUST NOT be cleared to NULL!')
  assert.equal(intPresRow.cleanup_state, 'preserved')
  const oldTime = new Date(Date.now() - 3 * 3600 * 1000)
  utimesSync(presWt, oldTime, oldTime)
  const gcPres = runGc(dbPres, cfgPres, { ttlHours: 168 })
  assert.equal(gcPres.worktreesRemoved, 0, 'Preserved detached human commit MUST NEVER be deleted by 1h orphan GC!')
  assert.equal(git(presWt, 'rev-parse', 'HEAD').trim(), humanPresOid)
  git(pPres, 'worktree', 'remove', '--force', presWt)
  dbPres.db.close()

  // P0-03: `assume-unchanged` AND `skip-worktree` hidden edits on tracked files MUST be preserved by GC!
  const pAss = mkRepo('r6-assume-unchanged')
  const cfgAss = mkCfg(pAss, 'ass')
  const dbAss = new Store(':memory:')
  const routerAss = new Router(cfgAss)
  const runAss = runWriter(dbAss, cfgAss, routerAss, 'ass', 'ass-1', () => {})
  git(runAss.work.path, 'update-index', '--assume-unchanged', 'a')
  writeFileSync(join(runAss.work.path, 'a'), 'hidden-assume-unchanged-edit\n')
  dbAss.control({ key: 'acc-ass', target: runAss.run, epoch: 1, op: 'accept' })
  dbAss.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runAss.run)
  const gcAss1 = runGc(dbAss, cfgAss, { ttlHours: 168 })
  const gcAss2 = runGc(dbAss, cfgAss, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcAss1.quarantined, 0, 'assume-unchanged hidden edit MUST block quarantine!')
  assert.equal(gcAss2.worktreesRemoved, 0)
  assert.equal(readFileSync(join(runAss.work.path, 'a'), 'utf8'), 'hidden-assume-unchanged-edit\n')
  // Also test skip-worktree:
  const runSk = runWriter(dbAss, cfgAss, routerAss, 'ass', 'sk-1', () => {})
  git(runSk.work.path, 'update-index', '--skip-worktree', 'a')
  writeFileSync(join(runSk.work.path, 'a'), 'hidden-skip-worktree-edit\n')
  dbAss.control({ key: 'acc-sk', target: runSk.run, epoch: 1, op: 'accept' })
  dbAss.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runSk.run)
  assert.equal(runGc(dbAss, cfgAss, { ttlHours: 168 }).quarantined, 0)
  assert.equal(readFileSync(join(runSk.work.path, 'a'), 'utf8'), 'hidden-skip-worktree-edit\n')
  dbAss.db.close()

  // P0-04: Candidate commit is built strictly from frozen CAS checkpoint objects (removing CAS blob fails integrate instead of reading live worktree!).
  const pCas = mkRepo('r6-cas-commit')
  const cfgCas = mkCfg(pCas, 'cas')
  const dbCas = new Store(':memory:')
  const routerCas = new Router(cfgCas)
  const runCas = runWriter(dbCas, cfgCas, routerCas, 'cas', 'cas-1', (wp) => {
    writeFileSync(join(wp, 'b.txt'), 'from-omen-cas\n')
  })
  const ckptCas = JSON.parse(readFileSync(join(dir(runCas.attempt), 'checkpoint'), 'utf8'))
  const casObjPath = join(state, 'objects', ckptCas.files.find((f) => f.path === 'b.txt').digest)
  const casBackup = readFileSync(casObjPath)
  rmSync(casObjPath)
  await assert.rejects(
    () => integrateRun(dbCas, cfgCas, runCas.run, { configProvider: () => cfgCas }),
    /Missing immutable checkpoint object/,
    'snapshotWorktreeCommit MUST build from immutable CAS objects, never re-reading live worktree bytes!',
  )
  writeFileSync(casObjPath, casBackup)
  const resCasOk = await integrateRun(dbCas, cfgCas, runCas.run, { configProvider: () => cfgCas })
  assert.equal(resCasOk.integrated, true)
  assert.equal(git(pCas, 'show', resCasOk.commit + ':b.txt'), 'from-omen-cas\n')
  dbCas.db.close()

  // P1-01: Pre-existing `refs/heads/main.lock` causes `git merge` to fail AFTER writing working tree/index -> MUST escalate to `reconcile` and keep lease!
  const pMlk = mkRepo('r6-merge-lock')
  const cfgMlk = mkCfg(pMlk, 'mlk')
  const dbMlk = new Store(':memory:')
  const routerMlk = new Router(cfgMlk)
  const runMlk = runWriter(dbMlk, cfgMlk, routerMlk, 'mlk', 'mlk-1', (wp) => {
    writeFileSync(join(wp, 'b'), 'staged-partial\n')
  })
  const mainLock = join(pMlk, '.git', 'refs', 'heads', 'main.lock')
  writeFileSync(mainLock, 'lock\n')
  await assert.rejects(
    () => integrateRun(dbMlk, cfgMlk, runMlk.run, { merge: true, configProvider: () => cfgMlk }),
    /reconcil/i,
  )
  const mlkRow = dbMlk.row('SELECT id, state, merge_state FROM integrations WHERE run=?', runMlk.run)
  assert.equal(mlkRow.state, 'reconcile', 'Partial working-tree/index mutation on merge error MUST enter reconcile!')
  assert.equal(mlkRow.merge_state, 'reconcile')
  assert.equal(dbMlk.row('SELECT count(*) AS n FROM leases WHERE holder=?', mlkRow.id).n, 1, 'Lease MUST remain held!')
  rmSync(mainLock, { force: true })
  dbMlk.db.close()

  // P1-02: Reused-OID/tree path detects concurrent target branch move right after `publishing` commits!
  const pRmv = mkRepo('r6-reuse-move')
  const cfgRmv = mkCfg(pRmv, 'rmv')
  const dbRmv = new Store(':memory:')
  const routerRmv = new Router(cfgRmv)
  const runRmv = runWriter(dbRmv, cfgRmv, routerRmv, 'rmv', 'rmv-1', (wp) => {
    writeFileSync(join(wp, 'rmv.txt'), 'rmv\n')
  })
  const baseMainRmv = git(pRmv, 'rev-parse', 'refs/heads/main').trim()
  const rmv1 = await integrateRun(dbRmv, cfgRmv, runRmv.run, { configProvider: () => cfgRmv })
  assert.equal(rmv1.integrated, true)
  const origExecRmv = dbRmv.exec.bind(dbRmv)
  let movedRefAfterPub = false
  dbRmv.exec = function (sql, ...args) {
    const out = origExecRmv(sql, ...args)
    if (!movedRefAfterPub && typeof sql === 'string' && sql.includes("state='publishing'")) {
      movedRefAfterPub = true
      git(pRmv, 'update-ref', 'refs/heads/' + rmv1.branch, baseMainRmv)
    }
    return out
  }
  const rmv2 = await integrateRun(dbRmv, cfgRmv, runRmv.run, { configProvider: () => cfgRmv })
  dbRmv.exec = origExecRmv
  assert.equal(movedRefAfterPub, true)
  assert.equal(rmv2.integrated, false, 'Reused-OID path MUST NOT return integrated=true when target branch moved!')
  assert.equal(rmv2.conflict, true)
  dbRmv.db.close()

  // P1-03: Open writable FD blocks Cycle 2 quarantine deletion for BOTH Git AND Copy workspaces; late write via open FD is preserved!
  const pFd = mkRepo('r6-open-fd-gc')
  const cfgFd = mkCfg(pFd, 'fdg')
  const pFdCopy = join(root, 'r6-open-fd-copy')
  mkdirSync(pFdCopy, { recursive: true })
  writeFileSync(join(pFdCopy, 'note.txt'), 'initial\n')
  cfgFd.repos.fdc = { ...repository(cfgFd, pFdCopy, ['--write']), verify: [] }
  const dbFd = new Store(':memory:')
  const routerFd = new Router(cfgFd)
  const runFdGit = runWriter(dbFd, cfgFd, routerFd, 'fdg', 'fdg-1', (wp) => {
    writeFileSync(join(wp, 'open.txt'), 'v1\n')
  })
  dbFd.control({ key: 'acc-fdg', target: runFdGit.run, epoch: 1, op: 'accept' })
  dbFd.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runFdGit.run)

  const subFdc = dbFd.submit(
    requests.run.parse({ key: 'fdc-1', repo: 'fdc', goal: 'fdc', access: 'rw', role: 'core_coder' }),
    routerFd,
  )
  const wFdc = allocateCopy(cfgFd.repos.fdc, subFdc.task)
  const [jFdc] = dbFd.admit([{ task: subFdc.task, work: wFdc, facts: resolveFacts(cfgFd.repos.fdc, true) }], routerFd)
  privateDir(dir(jFdc.attempt))
  const snapFdc = checkpoint(jFdc)
  dbFd.finish(jFdc, { answer: 'ok', verified: true, checkpoint: snapFdc.digest, verifiedDigest: snapFdc.digest }, cfgFd)
  dbFd.control({ key: 'acc-fdc', target: subFdc.run, epoch: 1, op: 'accept' })
  dbFd.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subFdc.run)

  // Open writable FDs BEFORE Cycle 1 quarantine!
  const gitFd = openSync(join(runFdGit.work.path, 'open.txt'), 'r+')
  const copyFd = openSync(join(wFdc.path, 'note.txt'), 'r+')
  try {
    const gcFd1 = runGc(dbFd, cfgFd, { ttlHours: 168 })
    assert.equal(gcFd1.quarantined, 2)
    assert.equal(gcFd1.worktreesRemoved, 0)
    assert.equal(gcFd1.copiesRemoved, 0)
    // Cycle 2 while FDs are STILL open MUST refuse deletion!
    const gcFd2 = runGc(dbFd, cfgFd, { ttlHours: 168, quarantineGraceMs: 0 })
    assert.equal(gcFd2.worktreesRemoved, 0, 'Open FD on Git quarantine MUST block deletion!')
    assert.equal(gcFd2.copiesRemoved, 0, 'Open FD on Copy quarantine MUST block deletion!')
    assert.ok(gcFd2.skipped.some((s) => s.includes('open file descriptor')))
    // Write through the open FDs & fsync, then close:
    writeSync(gitFd, 'editor-saved-git\n')
    fsyncSync(gitFd)
    writeSync(copyFd, 'editor-saved-copy\n')
    fsyncSync(copyFd)
  } finally {
    closeSync(gitFd)
    closeSync(copyFd)
  }
  // Cycle 2 after close sees modified content and safely restores BOTH back to original paths!
  const gcFd3 = runGc(dbFd, cfgFd, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcFd3.worktreesRemoved, 0)
  assert.equal(gcFd3.copiesRemoved, 0)
  assert.equal(readFileSync(join(runFdGit.work.path, 'open.txt'), 'utf8'), 'editor-saved-git\n')
  assert.equal(readFileSync(join(wFdc.path, 'note.txt'), 'utf8'), 'editor-saved-copy\n')
  dbFd.db.close()

  // P1-04: `applyCopy` blocks open writable FD on destination BEFORE mutating, and retains durable backup in `state/apply-backups/` on clean commit!
  const pApp = join(root, 'r6-apply-open')
  mkdirSync(pApp, { recursive: true })
  writeFileSync(join(pApp, 'a'), 'orig-v1\n')
  const cfgApp = initial()
  cfgApp.sources.s1 = cfgFd.sources.s1
  cfgApp.repos.app = { ...repository(cfgApp, pApp, ['--write']), verify: [] }
  const dbApp = new Store(':memory:')
  const routerApp = new Router(cfgApp)
  const subApp = dbApp.submit(
    requests.run.parse({ key: 'app-1', repo: 'app', goal: 'app', access: 'rw', role: 'core_coder' }),
    routerApp,
  )
  const wApp = allocateCopy(cfgApp.repos.app, subApp.task)
  const [jApp] = dbApp.admit([{ task: subApp.task, work: wApp, facts: resolveFacts(cfgApp.repos.app, true) }], routerApp)
  writeFileSync(join(wApp.path, 'a'), 'accepted-v2\n')
  privateDir(dir(jApp.attempt))
  const snapApp = checkpoint(jApp)
  dbApp.finish(
    jApp,
    { answer: 'ok', verified: true, checkpoint: snapApp.digest, verifiedDigest: snapApp.digest },
    cfgApp,
  )
  const openDestFd = openSync(join(pApp, 'a'), 'r+')
  try {
    assert.throws(
      () => applyCopy(wApp, snapApp.digest, { taskId: subApp.task, db: dbApp }),
      /APPLY_CONFLICT/,
      'applyCopy MUST refuse overwriting a file with an open writable FD!',
    )
    assert.equal(readFileSync(join(pApp, 'a'), 'utf8'), 'orig-v1\n')
  } finally {
    closeSync(openDestFd)
  }
  const applied = applyCopy(wApp, snapApp.digest, { taskId: subApp.task, db: dbApp })
  assert.deepEqual(applied, ['a'])
  assert.equal(readFileSync(join(pApp, 'a'), 'utf8'), 'accepted-v2\n')
  const backupDirs = readdirSync(join(state, 'apply-backups'))
  assert.ok(backupDirs.length >= 1, 'applyCopy MUST retain durable original backup in state/apply-backups/')
  const latestTx = backupDirs
    .map((d) => JSON.parse(readFileSync(join(state, 'apply-backups', d, 'tx.json'), 'utf8')))
    .find((tx) => tx.origin === pApp)
  assert.equal(latestTx.state, 'completed')
  assert.equal(readFileSync(join(latestTx.durableBackupDir, 'a'), 'utf8'), 'orig-v1\n')
  dbApp.db.close()

  // P1-05: Recreating `orig_path` while Git worktree is quarantined transitions to `restore_conflict` (NEVER nests inside `<orig>/.gc-quarantine-*`)!
  const pRc = mkRepo('r6-restore-conflict')
  const cfgRc = mkCfg(pRc, 'rc')
  const dbRc = new Store(':memory:')
  const routerRc = new Router(cfgRc)
  const runRc = runWriter(dbRc, cfgRc, routerRc, 'rc', 'rc-1', (wp) => {
    writeFileSync(join(wp, 'rc.txt'), 'rc1\n')
  })
  dbRc.control({ key: 'acc-rc', target: runRc.run, epoch: 1, op: 'accept' })
  dbRc.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runRc.run)
  assert.equal(runGc(dbRc, cfgRc, { ttlHours: 168 }).quarantined, 1)
  const rcRow = dbRc.row("SELECT id, quarantine_path FROM gc_reclaims WHERE task=?", runRc.task)
  writeFileSync(join(rcRow.quarantine_path, 'human.txt'), 'keep-me\n')
  mkdirSync(runRc.work.path, { recursive: true })
  writeFileSync(join(runRc.work.path, 'other.txt'), 'recreated\n')
  const gcRc2 = runGc(dbRc, cfgRc, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcRc2.worktreesRemoved, 0)
  assert.equal(dbRc.row('SELECT state FROM gc_reclaims WHERE id=?', rcRow.id).state, 'restore_conflict')
  assert.equal(existsSync(join(rcRow.quarantine_path, 'human.txt')), true)
  assert.equal(existsSync(join(runRc.work.path, 'other.txt')), true)
  assert.equal(
    readdirSync(runRc.work.path).some((n) => n.startsWith('.gc-quarantine-')),
    false,
    'MUST NEVER nest quarantine inside recreated orig_path!',
  )
  rmSync(runRc.work.path, { recursive: true, force: true })
  git(pRc, 'worktree', 'remove', '--force', rcRow.quarantine_path)
  dbRc.db.close()

  // P1-06: Partial `git worktree move` crash (directory moved, Git admin still points to orig_path, DB state='planned') repairs and restores cleanly!
  const pRep = mkRepo('r6-partial-move')
  const cfgRep = mkCfg(pRep, 'rep')
  const dbRep = new Store(':memory:')
  const routerRep = new Router(cfgRep)
  const runRep = runWriter(dbRep, cfgRep, routerRep, 'rep', 'rep-1', (wp) => {
    writeFileSync(join(wp, 'rep.txt'), 'rep\n')
  })
  const quarRep = join(state, 'worktrees', '.gc-quarantine-partial-crash')
  renameSync(runRep.work.path, quarRep) // Directory moved WITHOUT updating Git admin!
  dbRep.exec(
    "INSERT INTO gc_reclaims(id,task,run,kind,repo_path,repo_common,branch,branch_base,branch_state,orig_path,quarantine_path,work_identity,state,created,updated) VALUES('rec-rep',?,?,'git',?,?,?,?,'pending',?,?,?,'planned',?,?)",
    runRep.task,
    runRep.run,
    pRep,
    runRep.work.common,
    runRep.work.branch,
    runRep.work.base,
    runRep.work.path,
    quarRep,
    runRep.work.identity,
    now6,
    now6,
  )
  const recRep = recoverGcReclaims(dbRep, cfgRep)
  assert.equal(recRep.restored, 1, 'Partial git worktree move crash MUST repair & restore cleanly!')
  assert.equal(dbRep.row("SELECT state FROM gc_reclaims WHERE id='rec-rep'").state, 'restored')
  assert.equal(existsSync(join(runRep.work.path, 'rep.txt')), true)
  assert.equal(existsSync(quarRep), false)
  dbRep.db.close()

  // P2-01: Crash right after physical worktree deletion (while state='deleting') still deletes persisted task branch on recovery!
  const pBr = mkRepo('r6-branch-crash')
  const cfgBr = mkCfg(pBr, 'br')
  const dbBr = new Store(':memory:')
  const routerBr = new Router(cfgBr)
  const runBr = runWriter(dbBr, cfgBr, routerBr, 'br', 'br-1', (wp) => {
    writeFileSync(join(wp, 'br.txt'), 'br\n')
  })
  const brRef = 'refs/heads/' + runBr.work.branch
  dbBr.control({ key: 'acc-br', target: runBr.run, epoch: 1, op: 'accept' })
  dbBr.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runBr.run)
  assert.equal(runGc(dbBr, cfgBr, { ttlHours: 168 }).quarantined, 1)
  dbBr.db.exec(
    "CREATE TRIGGER fail_del_state BEFORE UPDATE ON gc_reclaims WHEN NEW.state='deleted' BEGIN SELECT RAISE(ABORT, 'crash_after_rm'); END;",
  )
  assert.throws(() => runGc(dbBr, cfgBr, { ttlHours: 168, quarantineGraceMs: 0 }), /crash_after_rm/)
  dbBr.db.exec('DROP TRIGGER fail_del_state')
  // Physical worktree is gone, DB stuck in `deleting`, branch still exists -> recovery MUST finalize & delete branch!
  assert.ok(git(pBr, 'rev-parse', '--verify', brRef).trim())
  const recBr = recoverGcReclaims(dbBr, cfgBr)
  assert.equal(recBr.finalized, 1)
  assert.equal(recBr.branchesDeleted, 1, 'Persisted branch metadata MUST clean up task branch after crash!')
  assert.throws(() => git(pBr, 'rev-parse', '--verify', brRef))
  dbBr.db.close()

  // P2-02: No-checkpoint failed Copy workspace reclaims cleanly via persisted `manifest.initialGcInventory`!
  const pNoCk = join(root, 'r6-copy-nockpt')
  mkdirSync(pNoCk, { recursive: true })
  writeFileSync(join(pNoCk, 'hello.txt'), 'clean\n')
  const cfgNoCk = initial()
  cfgNoCk.sources.s1 = cfgFd.sources.s1
  cfgNoCk.repos.nock = { ...repository(cfgNoCk, pNoCk, ['--write']), verify: [] }
  const dbNoCk = new Store(':memory:')
  const routerNoCk = new Router(cfgNoCk)
  const subNoCk = dbNoCk.submit(
    requests.run.parse({ key: 'nock-1', repo: 'nock', goal: 'nock', access: 'rw', role: 'core_coder' }),
    routerNoCk,
  )
  const wNoCk = allocateCopy(cfgNoCk.repos.nock, subNoCk.task)
  const [jNoCk] = dbNoCk.admit([{ task: subNoCk.task, work: wNoCk, facts: resolveFacts(cfgNoCk.repos.nock, true) }], routerNoCk)
  // Simulate prepare failure with NO checkpoint!
  dbNoCk.finish(jNoCk, { answer: '', fault: 'prepare', prepareFailed: true, reason: 'PREPARE_FAILED' }, cfgNoCk)
  dbNoCk.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subNoCk.run)
  const gcNoCk1 = runGc(dbNoCk, cfgNoCk, { ttlHours: 168 })
  assert.equal(gcNoCk1.quarantined, 1, 'No-checkpoint untouched Copy workspace MUST quarantine cleanly: ' + JSON.stringify(gcNoCk1))
  const gcNoCk2 = runGc(dbNoCk, cfgNoCk, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcNoCk2.copiesRemoved, 1, 'No-checkpoint untouched Copy workspace MUST reclaim cleanly!')
  assert.equal(existsSync(join(state, 'copies', subNoCk.task)), false)
  dbNoCk.db.close()

  // P2-03: File `a` -> directory `a/original` (100% rename!) + `a/another` merges cleanly with `--merge` (`--no-renames`)!
  const pRen = mkRepo('r6-file-dir-rename')
  const cfgRen = mkCfg(pRen, 'ren')
  const dbRen = new Store(':memory:')
  const routerRen = new Router(cfgRen)
  const runRen = runWriter(dbRen, cfgRen, routerRen, 'ren', 'ren-1', (wp) => {
    const origContent = readFileSync(join(wp, 'a'), 'utf8')
    rmSync(join(wp, 'a'))
    mkdirSync(join(wp, 'a'))
    writeFileSync(join(wp, 'a/original'), origContent)
    writeFileSync(join(wp, 'a/another'), 'brand-new\n')
  })
  const resRen = await integrateRun(dbRen, cfgRen, runRen.run, { merge: true, configProvider: () => cfgRen })
  assert.equal(resRen.integrated, true)
  assert.equal(resRen.merged, true, 'File->dir with R100 rename MUST merge without false overwrite collision: ' + JSON.stringify(resRen))
  assert.equal(readFileSync(join(pRen, 'a/another'), 'utf8'), 'brand-new\n')
  dbRen.db.close()

  // P2-04: Interrupted Phase 2 after `verify_ref` registration (e.g. SIGKILL) materializes readable `result` artifact on recovery!
  const pKill = mkRepo('r6-sigkill-vref')
  const cfgKill = mkCfg(pKill, 'kill')
  const dbKill = new Store(':memory:')
  const routerKill = new Router(cfgKill)
  const runKill = runWriter(dbKill, cfgKill, routerKill, 'kill', 'kill-1', (wp) => {
    writeFileSync(join(wp, 'k.txt'), 'k\n')
  })
  const fakeVref = '00000000-0000-4000-8000-00000000r6vk'.replace('r6vk', '1234')
  dbKill.exec(
    "INSERT INTO integration_artifacts(id,run,integration_id,command,commit_oid,created) VALUES(?,?,'int-kill','[\"true\"]',?,?)",
    fakeVref,
    runKill.run,
    runKill.work.base,
    now6,
  )
  dbKill.exec(
    "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,commit_oid,verify_ref,ref_owned,created,updated) VALUES('int-kill',?,1,'preparing','kill',?,?,?,?,0,?,?)",
    runKill.run,
    pKill,
    runKill.work.common,
    runKill.work.base,
    fakeVref,
    now6,
    now6,
  )
  recoverIntegrations(dbKill, cfgKill)
  const vResultPath = join(dir(fakeVref), 'result')
  assert.equal(existsSync(vResultPath), true, 'SIGKILL recovery MUST synthesize readable verifyRef result artifact!')
  const vParsed = JSON.parse(readFileSync(vResultPath, 'utf8'))
  assert.equal(vParsed.verified, false)
  assert.equal(vParsed.fault, 'verification')
  assert.equal(vParsed.interrupted, true)
  dbKill.db.close()
})

test('Round 7 P0-01..03, P1-01..08, P2-01..02: manifest binding, pre-verify contamination, copy container boundary, gitattributes & filter guard, first-publish ref verify, applyCopy crash recovery & post-install check, post-deleting FD check, quarantine retry restore, run-level GC batches, physical tracked inventory, v9 verified migration, 512-file async batched commit', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base-line\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init')
    return p
  }
  const mkCfg = (repoPath, key = 'r', verify = ['true']) => {
    const c = initial()
    c.sources.s1 = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.2-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, runKey, editFn) => {
    const sub = db.submit(
      requests.run.parse({ key: runKey, repo: repoKey, goal: runKey, access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'ok', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest }, cfg)
    return { ...sub, work: w, attempt: j.attempt, snap }
  }

  // P0-01: Tampered checkpoint manifest swapping a file's CAS digest to another valid CAS blob MUST be rejected!
  const pMan = mkRepo('r7-manifest-bind')
  const cfgMan = mkCfg(pMan, 'man')
  const dbMan = new Store(':memory:')
  const routerMan = new Router(cfgMan)
  const runMan = runWriter(dbMan, cfgMan, routerMan, 'man', 'man-1', (wp) => {
    writeFileSync(join(wp, 'b'), 'first\n')
    writeFileSync(join(wp, 'c'), 'second\n')
  })
  const ckptPathMan = join(dir(runMan.attempt), 'checkpoint')
  const ckptMan = JSON.parse(readFileSync(ckptPathMan, 'utf8'))
  const cDigest = ckptMan.files.find((f) => f.path === 'c').digest
  ckptMan.files.find((f) => f.path === 'b').digest = cDigest
  writeFileSync(ckptPathMan, JSON.stringify(ckptMan))
  await assert.rejects(
    () => integrateRun(dbMan, cfgMan, runMan.run, { configProvider: () => cfgMan }),
    /Corrupt checkpoint manifest|does not match verified workspace/,
    'Tampered checkpoint manifest MUST NEVER publish mismatched CAS object!',
  )
  dbMan.db.close()

  // P0-02: Pre-verification worktree contamination MUST fail verification AND preserve contaminated worktree!
  const pCon = mkRepo('r7-preverify-contam')
  const cfgCon = mkCfg(pCon, 'con', ['sh', '-c', 'grep -q NEEDLE a'])
  const dbCon = new Store(':memory:')
  const routerCon = new Router(cfgCon)
  const runCon = runWriter(dbCon, cfgCon, routerCon, 'con', 'con-1', (wp) => {
    writeFileSync(join(wp, 'b'), 'no needle in a\n')
  })
  const origExecCon = dbCon.exec.bind(dbCon)
  let contamPath = null
  dbCon.exec = function (sql, ...args) {
    const out = origExecCon(sql, ...args)
    if (!contamPath && typeof sql === 'string' && sql.includes('UPDATE integration_artifacts SET command')) {
      const rRow = dbCon.row("SELECT path FROM integration_resources WHERE resource_kind='verify_exec_dir' ORDER BY created DESC LIMIT 1")
      if (rRow?.path) {
        contamPath = rRow.path
        writeFileSync(join(contamPath, 'a'), 'NEEDLE\n')
      }
    }
    return out
  }
  const resCon = await integrateRun(dbCon, cfgCon, runCon.run, { configProvider: () => cfgCon })
  dbCon.exec = origExecCon
  assert.ok(contamPath)
  assert.equal(resCon.integrated, false, 'Pre-verify contamination MUST fail integration!')
  assert.equal(resCon.verified, false)
  assert.equal(existsSync(contamPath), true, 'Contaminated sandbox MUST be preserved, not deleted!')
  assert.equal(readFileSync(join(contamPath, 'a'), 'utf8'), 'NEEDLE\n')
  assert.equal(dbCon.row('SELECT cleanup_state FROM integrations WHERE id=?', resCon.integrationId).cleanup_state, 'preserved')
  rmSync(contamPath, { recursive: true, force: true })
  dbCon.db.close()

  // P0-03: Extra file inside Copy container root (`copies/<task>/notes`) MUST block GC deletion!
  const pCpEx = join(root, 'r7-copy-extra')
  mkdirSync(pCpEx, { recursive: true })
  writeFileSync(join(pCpEx, 'f.txt'), 'ok\n')
  const cfgCpEx = initial()
  cfgCpEx.sources.s1 = cfgMan.sources.s1
  cfgCpEx.repos.cpex = { ...repository(cfgCpEx, pCpEx, ['--write']), verify: [] }
  const dbCpEx = new Store(':memory:')
  const routerCpEx = new Router(cfgCpEx)
  const subCpEx = dbCpEx.submit(
    requests.run.parse({ key: 'cpex-1', repo: 'cpex', goal: 'cpex', access: 'rw', role: 'core_coder' }),
    routerCpEx,
  )
  const wCpEx = allocateCopy(cfgCpEx.repos.cpex, subCpEx.task)
  const [jCpEx] = dbCpEx.admit([{ task: subCpEx.task, work: wCpEx, facts: resolveFacts(cfgCpEx.repos.cpex, true) }], routerCpEx)
  privateDir(dir(jCpEx.attempt))
  const snapCpEx = checkpoint(jCpEx)
  dbCpEx.finish(jCpEx, { answer: 'ok', verified: true, checkpoint: snapCpEx.digest, verifiedDigest: snapCpEx.digest }, cfgCpEx)
  dbCpEx.control({ key: 'acc-cpex', target: subCpEx.run, epoch: 1, op: 'accept' })
  const notesPath = join(state, 'copies', subCpEx.task, 'notes')
  writeFileSync(notesPath, 'human notes at container root\n')
  dbCpEx.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subCpEx.run)
  assert.equal(runGc(dbCpEx, cfgCpEx, { ttlHours: 168 }).quarantined, 0)
  assert.equal(runGc(dbCpEx, cfgCpEx, { ttlHours: 168, quarantineGraceMs: 0 }).copiesRemoved, 0)
  assert.equal(readFileSync(notesPath, 'utf8'), 'human notes at container root\n')
  dbCpEx.db.close()

  // P1-01: `.gitattributes` `*.txt text eol=crlf` normalizes blob cleanly on `--merge`, AND external `filter` driver is rejected!
  const pAttr = mkRepo('r7-gitattributes')
  writeFileSync(join(pAttr, '.gitattributes'), '*.txt text eol=crlf\n*.secret filter=evil\n')
  git(pAttr, 'add', '.gitattributes')
  git(pAttr, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'attrs')
  const cfgAttr = mkCfg(pAttr, 'attr')
  const dbAttr = new Store(':memory:')
  const routerAttr = new Router(cfgAttr)
  const runAttr = runWriter(dbAttr, cfgAttr, routerAttr, 'attr', 'attr-1', (wp) => {
    writeFileSync(join(wp, 'b.txt'), 'hi\r\n')
  })
  const resAttr = await integrateRun(dbAttr, cfgAttr, runAttr.run, { merge: true, configProvider: () => cfgAttr })
  assert.equal(resAttr.integrated, true)
  assert.equal(resAttr.merged, true, 'CRLF text file with .gitattributes MUST merge cleanly: ' + JSON.stringify(resAttr))
  assert.equal(git(pAttr, 'show', resAttr.commit + ':b.txt'), 'hi\n', 'Blob MUST be LF-normalized per .gitattributes!')
  assert.equal(git(pAttr, 'status', '--porcelain').trim(), '', 'Working tree MUST be clean after --merge!')
  const runFilt = runWriter(dbAttr, cfgAttr, routerAttr, 'attr', 'filt-1', (wp) => {
    writeFileSync(join(wp, 'x.secret'), 'top-secret\n')
  })
  await assert.rejects(
    () => integrateRun(dbAttr, cfgAttr, runFilt.run, { configProvider: () => cfgAttr }),
    /UNSUPPORTED_GIT_FILTER/,
    'External Git filter driver MUST be explicitly refused!',
  )
  dbAttr.db.close()

  // P1-02: First-publish ref moved right when `merge_state='applying'` commits MUST escalate to `reconcile`!
  const pFp = mkRepo('r7-firstpub-verify')
  const cfgFp = mkCfg(pFp, 'fp')
  const dbFp = new Store(':memory:')
  const routerFp = new Router(cfgFp)
  const runFp = runWriter(dbFp, cfgFp, routerFp, 'fp', 'fp-1', (wp) => {
    writeFileSync(join(wp, 'fp.txt'), 'fp\n')
  })
  const baseFp = git(pFp, 'rev-parse', 'refs/heads/main').trim()
  const origExecFp = dbFp.exec.bind(dbFp)
  let sabotagedFp = false
  dbFp.exec = function (sql, ...args) {
    const out = origExecFp(sql, ...args)
    if (!sabotagedFp && typeof sql === 'string' && sql.includes("merge_state='applying'")) {
      sabotagedFp = true
      git(pFp, 'update-ref', 'refs/heads/omen/run-' + runFp.run, baseFp)
    }
    return out
  }
  await assert.rejects(
    () => integrateRun(dbFp, cfgFp, runFp.run, { merge: true, configProvider: () => cfgFp }),
    /diverged concurrently|reconcil/i,
  )
  dbFp.exec = origExecFp
  assert.equal(sabotagedFp, true)
  const fpRow = dbFp.row('SELECT id, state FROM integrations WHERE run=?', runFp.run)
  assert.equal(fpRow.state, 'reconcile')
  assert.equal(dbFp.row('SELECT count(*) AS n FROM leases WHERE holder=?', fpRow.id).n, 1)
  dbFp.db.close()

  // P1-03 & P1-04: Interrupted `applyCopy` SIGKILL recovery restores ALL files cleanly; incomplete rollback records `conflict`!
  const pAppRec = join(root, 'r7-apply-recover')
  mkdirSync(pAppRec, { recursive: true })
  const aOrig = join(pAppRec, 'a')
  const bOrig = join(pAppRec, 'b')
  writeFileSync(aOrig, 'orig-a\n', { mode: 0o644 })
  chmodSync(aOrig, 0o644)
  writeFileSync(bOrig, 'orig-b\n', { mode: 0o644 })
  chmodSync(bOrig, 0o644)
  const fakeTxId = 'r7-crash-tx-' + Date.now()
  const fakeTxDir = privateDir(join(privateDir(join(state, 'apply-backups')), fakeTxId))
  const aBak = join(pAppRec, '.omen-old-a')
  const bBak = join(pAppRec, '.omen-old-b')
  const aTmp = join(pAppRec, '.omen-new-a')
  const bTmp = join(pAppRec, '.omen-new-b')
  renameSync(aOrig, aBak)
  writeFileSync(aTmp, 'new-a\n', { mode: 0o644 })
  chmodSync(aTmp, 0o644)
  writeFileSync(aOrig, 'new-a\n', { mode: 0o644 })
  chmodSync(aOrig, 0o644)
  renameSync(bOrig, bBak)
  writeFileSync(bTmp, 'new-b\n', { mode: 0o644 })
  chmodSync(bTmp, 0o644)
  const fakeTx = {
    id: fakeTxId,
    origin: pAppRec,
    originIdentity: identity(pAppRec),
    copyPath: '/tmp/unused',
    state: 'installing',
    durableBackupDir: join(fakeTxDir, 'orig'),
    createdDirs: [],
    entries: [
      {
        path: 'a',
        dest: aOrig,
        tmp: aTmp,
        bak: aBak,
        durableOrig: null,
        oldDigest: hash(Buffer.from('orig-a\n')),
        oldMode: 0o644,
        oldInode: null,
        oldSize: null,
        oldCtimeNs: null,
        oldMtimeNs: null,
        newDigest: hash(Buffer.from('new-a\n')),
        newMode: 0o644,
        step: 'installed',
      },
      {
        path: 'b',
        dest: bOrig,
        tmp: bTmp,
        bak: bBak,
        durableOrig: null,
        oldDigest: hash(Buffer.from('orig-b\n')),
        oldMode: 0o644,
        oldInode: null,
        oldSize: null,
        oldCtimeNs: null,
        oldMtimeNs: null,
        newDigest: hash(Buffer.from('new-b\n')),
        newMode: 0o644,
        step: 'backed_up',
      },
    ],
    updated: Date.now(),
  }
  writeFileSync(join(fakeTxDir, 'tx.json'), JSON.stringify(fakeTx))
  const recApp = recoverCopyApplies()
  assert.ok(recApp.rolledBack >= 1)
  assert.equal(readFileSync(aOrig, 'utf8'), 'orig-a\n')
  assert.equal(readFileSync(bOrig, 'utf8'), 'orig-b\n')
  assert.equal(existsSync(aBak), false)
  assert.equal(existsSync(bBak), false)
  assert.equal(existsSync(aTmp), false)
  assert.equal(existsSync(bTmp), false)
  assert.equal(JSON.parse(readFileSync(join(fakeTxDir, 'tx.json'), 'utf8')).state, 'rolled_back')

  // P1-04: Occupied destination during rollback MUST enter `conflict` and preserve backup (NEVER falsely record `rolled_back`)!
  const pAppConf = join(root, 'r7-apply-conflict-rb')
  mkdirSync(pAppConf, { recursive: true })
  const cDest = join(pAppConf, 'c')
  const cBak = join(pAppConf, '.omen-old-c')
  writeFileSync(cBak, 'orig-c\n')
  writeFileSync(cDest, 'human-simultaneous-save\n')
  const confTxId = 'r7-conf-tx-' + Date.now()
  const confTxDir = privateDir(join(privateDir(join(state, 'apply-backups')), confTxId))
  writeFileSync(
    join(confTxDir, 'tx.json'),
    JSON.stringify({
      id: confTxId,
      origin: pAppConf,
      originIdentity: identity(pAppConf),
      copyPath: '/tmp/unused',
      state: 'installing',
      durableBackupDir: join(confTxDir, 'orig'),
      createdDirs: [],
      entries: [
        {
          path: 'c',
          dest: cDest,
          tmp: null,
          bak: cBak,
          durableOrig: null,
          oldDigest: hash(Buffer.from('orig-c\n')),
          oldMode: 0o644,
          oldInode: null,
          oldSize: null,
          oldCtimeNs: null,
          oldMtimeNs: null,
          newDigest: hash(Buffer.from('new-c\n')),
          newMode: 0o644,
          step: 'installed',
        },
      ],
      updated: Date.now(),
    }),
  )
  const recConf = recoverCopyApplies()
  assert.ok(recConf.conflicts >= 1)
  const confMeta = JSON.parse(readFileSync(join(confTxDir, 'tx.json'), 'utf8'))
  assert.equal(confMeta.state, 'conflict', 'Incomplete rollback MUST record conflict, NEVER rolled_back!')
  assert.equal(readFileSync(cDest, 'utf8'), 'human-simultaneous-save\n')
  assert.ok(readdirSync(pAppConf).some((f) => f.startsWith('c.omen-conflict-')))

  // P1-05: Opening & writing into quarantined worktree right when `state='deleting'` commits MUST abort deletion!
  const pDelRace = mkRepo('r7-deleting-race')
  const cfgDelRace = mkCfg(pDelRace, 'dr')
  const dbDelRace = new Store(':memory:')
  const routerDelRace = new Router(cfgDelRace)
  const runDr = runWriter(dbDelRace, cfgDelRace, routerDelRace, 'dr', 'dr-1', (wp) => {
    writeFileSync(join(wp, 'd.txt'), 'd1\n')
  })
  dbDelRace.control({ key: 'acc-dr', target: runDr.run, epoch: 1, op: 'accept' })
  dbDelRace.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runDr.run)
  assert.equal(runGc(dbDelRace, cfgDelRace, { ttlHours: 168 }).quarantined, 1)
  const origExecDr = dbDelRace.exec.bind(dbDelRace)
  let lateFd = -1
  let latePath = null
  dbDelRace.exec = function (sql, ...args) {
    const out = origExecDr(sql, ...args)
    if (lateFd === -1 && typeof sql === 'string' && sql.includes("SET state='deleting'")) {
      const qRow = dbDelRace.row('SELECT quarantine_path FROM gc_reclaims WHERE task=?', runDr.task)
      latePath = join(qRow.quarantine_path, 'd.txt')
      lateFd = openSync(latePath, 'r+')
      writeSync(lateFd, 'late-write-during-deleting\n')
      fsyncSync(lateFd)
    }
    return out
  }
  try {
    const gcDr2 = runGc(dbDelRace, cfgDelRace, { ttlHours: 168, quarantineGraceMs: 0 })
    dbDelRace.exec = origExecDr
    assert.equal(gcDr2.worktreesRemoved, 0, 'Post-deleting check MUST abort removal when FD opened during deleting!')
    assert.equal(statSync(latePath).nlink >= 1, true)
    assert.equal(readFileSync(latePath, 'utf8'), 'late-write-during-deleting\n')
  } finally {
    dbDelRace.exec = origExecDr
    if (lateFd !== -1) closeSync(lateFd)
  }
  dbDelRace.db.close()

  // P1-06: `retry` on a quarantined Copy Writer cancels GC batch, restores workspace, and allows clean `admit`!
  const pRet = join(root, 'r7-quar-retry')
  mkdirSync(pRet, { recursive: true })
  writeFileSync(join(pRet, 'q.txt'), 'q\n')
  const cfgRet = initial()
  cfgRet.sources.s1 = cfgMan.sources.s1
  cfgRet.repos.qret = { ...repository(cfgRet, pRet, ['--write']), verify: [] }
  const dbRet = new Store(':memory:')
  const routerRet = new Router(cfgRet)
  const subRet = dbRet.submit(
    requests.run.parse({ key: 'qret-1', repo: 'qret', goal: 'qret', access: 'rw', role: 'core_coder' }),
    routerRet,
  )
  const wRet = allocateCopy(cfgRet.repos.qret, subRet.task)
  const [jRet] = dbRet.admit([{ task: subRet.task, work: wRet, facts: resolveFacts(cfgRet.repos.qret, true) }], routerRet)
  privateDir(dir(jRet.attempt))
  const snapRet = checkpoint(jRet)
  dbRet.finish(jRet, { answer: '', fault: 'task', checkpoint: snapRet.digest }, cfgRet)
  dbRet.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subRet.run)
  assert.equal(runGc(dbRet, cfgRet, { ttlHours: 168 }).quarantined, 1)
  assert.equal(existsSync(wRet.path), false)
  dbRet.control({ key: 'retry-qret', target: subRet.run, epoch: 1, op: 'retry' })
  assert.equal(existsSync(wRet.path), true, 'retry MUST restore quarantined workspace before re-queuing!')
  const [jRet2] = dbRet.admit([{ task: subRet.task, work: wRet, facts: resolveFacts(cfgRet.repos.qret, true) }], routerRet)
  assert.ok(jRet2 && existsSync(jRet2.workspace.path))
  dbRet.db.close()

  // P1-07: Multi-writer interrupted batch AND `adopt`+TTL change during observation BOTH abort & restore!
  const pBat = mkRepo('r7-gc-batch')
  const cfgBat = mkCfg(pBat, 'bat')
  const dbBat = new Store(':memory:')
  const routerBat = new Router(cfgBat)
  const subBat = dbBat.submit(
    requests.run.parse({
      key: 'bat-1',
      repo: 'bat',
      goal: 'two writers',
      access: 'rw',
      nodes: [
        { id: 'w1', role: 'core_coder', goal: 'w1', access: 'rw' },
        { id: 'w2', role: 'core_coder', goal: 'w2', access: 'rw' },
      ],
    }),
    routerBat,
  )
  const batTasks = dbBat.all(subBat.run)
  const bw1 = allocate(cfgBat.repos.bat, batTasks[0].id, true)
  const bw2 = allocate(cfgBat.repos.bat, batTasks[1].id, true)
  const [bj1, bj2] = dbBat.admit(
    [
      { task: batTasks[0].id, work: bw1, facts: resolveFacts(cfgBat.repos.bat, true) },
      { task: batTasks[1].id, work: bw2, facts: resolveFacts(cfgBat.repos.bat, true) },
    ],
    routerBat,
  )
  writeFileSync(join(bw1.path, 'w1.txt'), '1\n')
  writeFileSync(join(bw2.path, 'w2.txt'), '2\n')
  privateDir(dir(bj1.attempt))
  privateDir(dir(bj2.attempt))
  const cbj1 = checkpoint(bj1).digest
  const cbj2 = checkpoint(bj2).digest
  dbBat.finish(bj1, { answer: 'ok', verified: true, checkpoint: cbj1, verifiedDigest: cbj1 }, cfgBat)
  dbBat.finish(bj2, { answer: 'ok', verified: true, checkpoint: cbj2, verifiedDigest: cbj2 }, cfgBat)
  dbBat.control({ key: 'acc-bat', target: subBat.run, epoch: 1, op: 'accept' })
  dbBat.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subBat.run)
  // Abort 2nd writer's gc_reclaims insert to simulate crash partway through Cycle 1!
  dbBat.db.exec(
    "CREATE TRIGGER fail_second_reclaim BEFORE INSERT ON gc_reclaims WHEN (SELECT count(*) FROM gc_reclaims WHERE batch_id=NEW.batch_id) >= 1 BEGIN SELECT RAISE(ABORT, 'second_reclaim_crash'); END;",
  )
  assert.throws(() => runGc(dbBat, cfgBat, { ttlHours: 168 }), /second_reclaim_crash/)
  dbBat.db.exec('DROP TRIGGER fail_second_reclaim')
  writeFileSync(join(bw2.path, 'w2.txt'), 'human-edited-sibling\n')
  const gcBat2 = runGc(dbBat, cfgBat, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcBat2.worktreesRemoved, 0, 'Incomplete batch MUST abort and restore w1 without deleting!')
  assert.equal(existsSync(bw1.path), true)
  assert.equal(existsSync(bw2.path), true)

  // P1-07 Repro 2: `adopt` during observation + TTL=8760 MUST abort batch & restore!
  const runAdopt = runWriter(dbBat, cfgBat, routerBat, 'bat', 'adopt-gc', (wp) => {
    writeFileSync(join(wp, 'ad.txt'), 'ad\n')
  })
  dbBat.control({ key: 'acc-ad', target: runAdopt.run, epoch: 1, op: 'accept' })
  dbBat.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runAdopt.run)
  assert.equal(runGc(dbBat, cfgBat, { ttlHours: 168 }).quarantined, 1)
  dbBat.control({ key: 'adopt-during-obs', target: runAdopt.run, epoch: 1, op: 'adopt' })
  const gcAd2 = runGc(dbBat, cfgBat, { ttlHours: 8760, quarantineGraceMs: 0 })
  assert.equal(gcAd2.worktreesRemoved, 0, 'adopt + TTL change MUST abort quarantine batch!')
  assert.equal(existsSync(runAdopt.work.path), true)
  dbBat.db.close()

  // P1-08: Physical tracked-file inventory defeats `ident`, `core.filemode=false` chmod, and `text eol=lf` CRLF edits!
  const pNorm = mkRepo('r7-git-norm-gc')
  writeFileSync(join(pNorm, '.gitattributes'), 'id.txt ident\nlf.txt text eol=lf\n')
  writeFileSync(join(pNorm, 'id.txt'), '$Id$\n')
  writeFileSync(join(pNorm, 'lf.txt'), 'hello\n')
  git(pNorm, 'add', '.gitattributes', 'id.txt', 'lf.txt')
  git(pNorm, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'norm files')
  git(pNorm, 'config', 'core.filemode', 'false')
  const cfgNorm = mkCfg(pNorm, 'norm')
  const dbNorm = new Store(':memory:')
  const routerNorm = new Router(cfgNorm)
  const rId = runWriter(dbNorm, cfgNorm, routerNorm, 'norm', 'norm-id', () => {})
  writeFileSync(join(rId.work.path, 'id.txt'), '$Id: human-edited-tag$\n')
  const rFm = runWriter(dbNorm, cfgNorm, routerNorm, 'norm', 'norm-fm', () => {})
  chmodSync(join(rFm.work.path, 'a'), 0o755)
  const rEol = runWriter(dbNorm, cfgNorm, routerNorm, 'norm', 'norm-eol', () => {})
  writeFileSync(join(rEol.work.path, 'lf.txt'), 'hello\r\n')
  for (const r of [rId, rFm, rEol]) {
    dbNorm.control({ key: 'acc-' + r.run, target: r.run, epoch: 1, op: 'accept' })
    dbNorm.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, r.run)
  }
  const gcNorm1 = runGc(dbNorm, cfgNorm, { ttlHours: 168 })
  assert.equal(gcNorm1.quarantined, 0, 'ident/filemode/eol physical edits MUST all be preserved by GC!')
  assert.equal(readFileSync(join(rId.work.path, 'id.txt'), 'utf8'), '$Id: human-edited-tag$\n')
  assert.equal(readFileSync(join(rEol.work.path, 'lf.txt'), 'utf8'), 'hello\r\n')
  dbNorm.db.close()

  // P2-01: Schema v9 `gc_reclaims.state='verified'` migrates cleanly to v11 and recovers quarantined worktree!
  const pV9 = mkRepo('r7-v9-migrate')
  const cfgV9 = mkCfg(pV9, 'v9')
  const v9DbPath = join(root, 'r7-v9.db')
  const seedStore = new Store(v9DbPath)
  const routerV9 = new Router(cfgV9)
  const runV9 = runWriter(seedStore, cfgV9, routerV9, 'v9', 'v9-1', (wp) => {
    writeFileSync(join(wp, 'v9.txt'), 'keep\n')
  })
  const quarV9 = join(state, 'worktrees', '.gc-quarantine-v9-legacy')
  git(pV9, 'worktree', 'move', runV9.work.path, quarV9)
  // Recreate exact v9 `gc_reclaims` table shape & drop `gc_batches` + set PRAGMA user_version=9!
  seedStore.db.exec('DROP TABLE gc_batches; DROP TABLE gc_reclaims;')
  seedStore.db.exec(
    'CREATE TABLE gc_reclaims(id TEXT PRIMARY KEY,task TEXT NOT NULL,run TEXT NOT NULL,kind TEXT NOT NULL,repo_path TEXT,repo_common TEXT,orig_path TEXT NOT NULL,quarantine_path TEXT NOT NULL,work_identity TEXT NOT NULL,expected_digest TEXT,expected_inventory TEXT,state TEXT NOT NULL,created INTEGER NOT NULL,updated INTEGER NOT NULL);',
  )
  seedStore.db
    .prepare(
      "INSERT INTO gc_reclaims(id,task,run,kind,repo_path,repo_common,orig_path,quarantine_path,work_identity,state,created,updated) VALUES('v9-rec',?,?,'git',?,?,?,?,?,'verified',?,?)",
    )
    .run(runV9.task, runV9.run, pV9, runV9.work.common, runV9.work.path, quarV9, runV9.work.identity, Date.now(), Date.now())
  seedStore.db.exec('PRAGMA user_version=9;')
  seedStore.db.close()
  const upgradedStore = new Store(v9DbPath)
  assert.equal(upgradedStore.row('PRAGMA user_version').user_version, 17)
  const backfilled = upgradedStore.row("SELECT branch, branch_base, branch_state FROM gc_reclaims WHERE id='v9-rec'")
  assert.equal(backfilled.branch, runV9.work.branch)
  assert.equal(backfilled.branch_state, 'pending')
  const recV9 = recoverGcReclaims(upgradedStore, cfgV9)
  assert.equal(recV9.restored, 1, 'Legacy v9 verified reclaim MUST recover cleanly!')
  assert.equal(existsSync(join(runV9.work.path, 'v9.txt')), true)
  upgradedStore.db.close()

  // P2-02: 512-file candidate commit build yields to event loop quickly and runs batched async Git import!
  const p512 = mkRepo('r7-512-files')
  const cfg512 = mkCfg(p512, 'f512')
  const db512 = new Store(':memory:')
  const router512 = new Router(cfg512)
  const run512 = runWriter(db512, cfg512, router512, 'f512', 'f512-1', (wp) => {
    mkdirSync(join(wp, 'src'), { recursive: true })
    for (let i = 0; i < 512; i++) {
      writeFileSync(join(wp, 'src', 'f' + i + '.js'), 'export const n = ' + i + ';\n')
    }
  })
  const tStart = performance.now()
  let firstYieldMs = Infinity
  const yieldPromise = new Promise((r) =>
    setImmediate(() => {
      firstYieldMs = performance.now() - tStart
      r()
    }),
  )
  const intPromise = integrateRun(db512, cfg512, run512.run, { configProvider: () => cfg512 })
  await yieldPromise
  const res512 = await intPromise
  assert.equal(res512.integrated, true)
  assert.equal(firstYieldMs < 200, true, 'First async yield must be non-blocking (<200ms), got ' + firstYieldMs.toFixed(1) + 'ms')
  assert.equal(git(p512, 'show', res512.commit + ':src/f511.js'), 'export const n = 511;\n')
  db512.db.close()
})

test('Round 8 P0-01..03, P1-01..07, P2-01..03: applyCopy origin identity, core.filemode=false exec-bit verify, legacy copy base check, re-entrant double-SIGKILL rollback, Window A & B recovery, restoring batch abort, atomic 2-writer delete commit, preflightVerify preserves ignored file, deleted .gitattributes isolation, O(N) apply journal, consistent target/ check, >4MiB tracked & file->dir GC, low max event-loop lag', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base-line\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init')
    return p
  }
  const mkCfg = (repoPath, key = 'r', verify = ['true']) => {
    const c = initial()
    c.sources.s1 = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.2-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, runKey, editFn) => {
    const sub = db.submit(
      requests.run.parse({ key: runKey, repo: repoKey, goal: runKey, access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(j, { answer: 'ok', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest }, cfg)
    return { ...sub, work: w, attempt: j.attempt, snap }
  }

  // P0-01: Copy recovery MUST verify originIdentity and NEVER unlink files in a replaced directory!
  const pOrigId = join(root, 'r8-origin-id')
  const pMovedAway = join(root, 'r8-origin-moved')
  mkdirSync(pOrigId, { recursive: true })
  const oldOrigIdentity = identity(pOrigId)
  renameSync(pOrigId, pMovedAway)
  mkdirSync(pOrigId, { recursive: true })
  const innocentFile = join(pOrigId, 'a')
  writeFileSync(innocentFile, 'new-content\n')
  const idTxId = 'r8-origin-mismatch-' + Date.now()
  const idTxDir = privateDir(join(privateDir(join(state, 'apply-backups')), idTxId))
  writeFileSync(
    join(idTxDir, 'manifest.json'),
    JSON.stringify({
      id: idTxId,
      origin: pOrigId,
      originIdentity: oldOrigIdentity,
      copyPath: '/tmp/unused',
      state: 'installed',
      durableBackupDir: join(idTxDir, 'orig'),
      createdDirs: [],
      entries: [
        {
          path: 'a',
          dest: innocentFile,
          tmp: null,
          bak: null,
          durableOrig: null,
          oldDigest: hash(Buffer.from('orig\n')),
          oldMode: 0o644,
          oldInode: null,
          oldSize: null,
          oldCtimeNs: null,
          oldMtimeNs: null,
          newDigest: hash(Buffer.from('new-content\n')),
          newMode: 0o644,
          step: 'installed',
        },
      ],
      updated: Date.now(),
    }),
  )
  const recOrigId = recoverCopyApplies()
  assert.ok(recOrigId.conflicts >= 1)
  assert.equal(existsSync(innocentFile), true, 'Unrelated directory file MUST NEVER be deleted on originIdentity mismatch!')
  assert.equal(JSON.parse(readFileSync(join(idTxDir, 'tx.json'), 'utf8')).state, 'conflict')

  // P0-02: `core.filemode=false` + pre-verify `chmod 755 a` MUST fail verification AND preserve worktree!
  const pFm = mkRepo('r8-filemode-verify')
  git(pFm, 'config', 'core.filemode', 'false')
  const cfgFm = mkCfg(pFm, 'fm', ['sh', '-c', 'test -x a'])
  const dbFm = new Store(':memory:')
  const routerFm = new Router(cfgFm)
  const runFm = runWriter(dbFm, cfgFm, routerFm, 'fm', 'fm-1', (wp) => {
    writeFileSync(join(wp, 'other.txt'), 'ok\n')
  })
  const origExecFm = dbFm.exec.bind(dbFm)
  let fmWtPath = null
  dbFm.exec = function (sql, ...args) {
    const out = origExecFm(sql, ...args)
    if (!fmWtPath && typeof sql === 'string' && sql.includes('UPDATE integration_artifacts SET command')) {
      const rRow = dbFm.row("SELECT path FROM integration_resources WHERE resource_kind='verify_exec_dir' ORDER BY created DESC LIMIT 1")
      if (rRow?.path) {
        fmWtPath = rRow.path
        chmodSync(join(fmWtPath, 'a'), 0o755)
      }
    }
    return out
  }
  const resFm = await integrateRun(dbFm, cfgFm, runFm.run, { configProvider: () => cfgFm })
  dbFm.exec = origExecFm
  assert.ok(fmWtPath)
  assert.equal(resFm.integrated, false, 'Exec-bit contamination under core.filemode=false MUST fail verification!')
  assert.equal(resFm.verified, false)
  assert.equal(existsSync(fmWtPath), true, 'Contaminated exec-bit sandbox MUST be preserved!')
  assert.equal(dbFm.row('SELECT cleanup_state FROM integrations WHERE id=?', resFm.integrationId).cleanup_state, 'preserved')
  rmSync(fmWtPath, { recursive: true, force: true })
  dbFm.db.close()

  // P0-03: Legacy v10 Copy manifest (no `baseGcInventory`) with extra file inside `base/` MUST block GC; untouched legacy v10 STILL reclaims!
  const pLegBase = join(root, 'r8-legacy-base')
  mkdirSync(pLegBase, { recursive: true })
  writeFileSync(join(pLegBase, 'f.txt'), 'orig\n')
  const cfgLeg = initial()
  cfgLeg.sources.s1 = cfgFm.sources.s1
  cfgLeg.repos.leg = { ...repository(cfgLeg, pLegBase, ['--write']), verify: [] }
  const dbLeg = new Store(':memory:')
  const routerLeg = new Router(cfgLeg)
  const subLeg1 = dbLeg.submit(requests.run.parse({ key: 'leg-1', repo: 'leg', goal: 'leg1', access: 'rw', role: 'core_coder' }), routerLeg)
  const wLeg1 = allocateCopy(cfgLeg.repos.leg, subLeg1.task)
  const [jLeg1] = dbLeg.admit([{ task: subLeg1.task, work: wLeg1, facts: resolveFacts(cfgLeg.repos.leg, true) }], routerLeg)
  privateDir(dir(jLeg1.attempt))
  const cLeg1 = checkpoint(jLeg1).digest
  dbLeg.finish(jLeg1, { answer: 'ok', verified: true, checkpoint: cLeg1, verifiedDigest: cLeg1 }, cfgLeg)
  dbLeg.control({ key: 'acc-leg1', target: subLeg1.run, epoch: 1, op: 'accept' })
  // Strip v11 baseGcInventory* to simulate legacy v10 manifest + drop human file inside `base/`:
  const leg1ManifestPath = join(state, 'copies', subLeg1.task, 'manifest')
  const leg1M = JSON.parse(readFileSync(leg1ManifestPath, 'utf8'))
  delete leg1M.baseGcInventoryState
  delete leg1M.baseGcInventory
  writeFileSync(leg1ManifestPath, JSON.stringify(leg1M))
  const extraBaseFile = join(state, 'copies', subLeg1.task, 'base', 'human-in-base.txt')
  writeFileSync(extraBaseFile, 'keep-me\n')
  dbLeg.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subLeg1.run)
  assert.equal(runGc(dbLeg, cfgLeg, { ttlHours: 168 }).quarantined, 0, 'Extra file in legacy copy base/ MUST block GC!')
  assert.equal(existsSync(extraBaseFile), true)
  // Remove the extra file -> untouched legacy v10 Copy workspace now cleanly reclaims!
  rmSync(extraBaseFile)
  assert.equal(runGc(dbLeg, cfgLeg, { ttlHours: 168 }).quarantined, 1)
  assert.equal(runGc(dbLeg, cfgLeg, { ttlHours: 168, quarantineGraceMs: 0 }).copiesRemoved, 1)
  dbLeg.db.close()

  // P1-01: Double-crash re-entrant rollback on mode-only change (`oldDigest === newDigest`) NEVER deletes already-restored original!
  const pModeRb = join(root, 'r8-mode-rb')
  mkdirSync(pModeRb, { recursive: true })
  const mDest = join(pModeRb, 'a')
  const mBak = join(pModeRb, '.omen-old-m')
  const mTmp = join(pModeRb, '.omen-new-m')
  const mTxId = 'r8-mode-tx-' + Date.now()
  const mTxDir = privateDir(join(privateDir(join(state, 'apply-backups')), mTxId))
  const mDurDir = privateDir(join(mTxDir, 'orig'))
  const mDur = join(mDurDir, 'a')
  writeFileSync(mDur, 'same-content\n', { mode: 0o644 })
  chmodSync(mDur, 0o644)
  writeFileSync(mBak, 'same-content\n', { mode: 0o644 })
  chmodSync(mBak, 0o644)
  writeFileSync(mTmp, 'same-content\n', { mode: 0o755 })
  chmodSync(mTmp, 0o755)
  const mTmpSt = statSync(mTmp, { bigint: true })
  const mBakSt = statSync(mBak, { bigint: true })
  // Link mTmp -> mDest (same content, mode 0o755)
  renameSync(mTmp, mDest)
  writeFileSync(
    join(mTxDir, 'manifest.json'),
    JSON.stringify({
      id: mTxId,
      origin: pModeRb,
      originIdentity: identity(pModeRb),
      copyPath: '/tmp/unused',
      state: 'installed',
      durableBackupDir: mDurDir,
      createdDirs: [],
      entries: [
        {
          path: 'a',
          dest: mDest,
          tmp: null,
          bak: mBak,
          durableOrig: mDur,
          oldDigest: hash(Buffer.from('same-content\n')),
          oldMode: 0o644,
          oldInode: mBakSt.dev + '-' + mBakSt.ino,
          oldSize: mBakSt.size.toString(),
          oldCtimeNs: null,
          oldMtimeNs: null,
          newDigest: hash(Buffer.from('same-content\n')),
          newMode: 0o755,
          tmpInode: mTmpSt.dev + '-' + mTmpSt.ino,
          step: 'installed',
        },
      ],
      updated: Date.now(),
    }),
  )
  assert.ok(recoverCopyApplies().rolledBack >= 1)
  assert.equal(statSync(mDest).mode & 0o777, 0o644)
  // Simulate second crash right after restoring `mDest` and unlinking `mBak` (wipe progress + summary back to `installed`)!
  rmSync(join(mTxDir, 'progress.ndjson'), { force: true })
  rmSync(join(mTxDir, 'tx.json'), { force: true })
  assert.ok(recoverCopyApplies().rolledBack >= 1)
  assert.equal(existsSync(mDest), true, 'Second recovery MUST NOT delete already-restored original file on mode-only edit!')
  assert.equal(statSync(mDest).mode & 0o777, 0o644)
  // Also verify `durableOrig` fallback if `mDest` & `mBak` are both missing on second crash:
  rmSync(mDest)
  rmSync(join(mTxDir, 'progress.ndjson'), { force: true })
  rmSync(join(mTxDir, 'tx.json'), { force: true })
  assert.ok(recoverCopyApplies().rolledBack >= 1)
  assert.equal(readFileSync(mDest, 'utf8'), 'same-content\n')

  // P1-02 Window A (`install_intent` crash after linkSync) & Window B (`committed` crash leaving `.omen-old-*` + missing `applied` event)!
  const pWin = join(root, 'r8-apply-windows')
  mkdirSync(pWin, { recursive: true })
  const waDest = join(pWin, 'a')
  const waBak = join(pWin, '.omen-old-wa')
  const waTmp = join(pWin, '.omen-new-wa')
  writeFileSync(waBak, 'orig-wa\n', { mode: 0o644 })
  chmodSync(waBak, 0o644)
  writeFileSync(waTmp, 'new-wa\n', { mode: 0o644 })
  chmodSync(waTmp, 0o644)
  const waTmpSt = statSync(waTmp, { bigint: true })
  const waBakSt = statSync(waBak, { bigint: true })
  // Hard-link waTmp -> waDest while manifest still says `install_intent`!
  const { linkSync: linkSyncLocal } = await import('node:fs')
  linkSyncLocal(waTmp, waDest)
  const waTxId = 'r8-wina-' + Date.now()
  const waTxDir = privateDir(join(privateDir(join(state, 'apply-backups')), waTxId))
  writeFileSync(
    join(waTxDir, 'manifest.json'),
    JSON.stringify({
      id: waTxId,
      origin: pWin,
      originIdentity: identity(pWin),
      copyPath: '/tmp/unused',
      state: 'installing',
      durableBackupDir: join(waTxDir, 'orig'),
      createdDirs: [],
      entries: [
        {
          path: 'a',
          dest: waDest,
          tmp: waTmp,
          bak: waBak,
          durableOrig: null,
          oldDigest: hash(Buffer.from('orig-wa\n')),
          oldMode: 0o644,
          oldInode: waBakSt.dev + '-' + waBakSt.ino,
          oldSize: waBakSt.size.toString(),
          oldCtimeNs: null,
          oldMtimeNs: null,
          newDigest: hash(Buffer.from('new-wa\n')),
          newMode: 0o644,
          tmpInode: waTmpSt.dev + '-' + waTmpSt.ino,
          step: 'install_intent',
        },
      ],
      updated: Date.now(),
    }),
  )
  assert.ok(recoverCopyApplies().rolledBack >= 1)
  assert.equal(readFileSync(waDest, 'utf8'), 'orig-wa\n', 'Window A crash MUST roll back cleanly without conflict!')
  assert.equal(existsSync(waBak), false)
  assert.equal(existsSync(waTmp), false)

  // Window B: `committed` crash leaving `.omen-old-*` + missing `applied` event in SQLite!
  const wbBak = join(pWin, '.omen-old-wb')
  writeFileSync(wbBak, 'old-wb\n', { mode: 0o644 })
  chmodSync(wbBak, 0o644)
  const wbBakSt = statSync(wbBak, { bigint: true })
  const dbWb = new Store(':memory:')
  const cfgWb = initial()
  cfgWb.sources.s1 = cfgFm.sources.s1
  cfgWb.repos.wb = { ...repository(cfgWb, pWin, ['--write']), verify: [] }
  const subWb = dbWb.submit(requests.run.parse({ key: 'wb-1', repo: 'wb', goal: 'wb', access: 'rw', role: 'core_coder' }), new Router(cfgWb))
  const wbTxId = 'r8-winb-' + Date.now()
  const wbTxDir = privateDir(join(privateDir(join(state, 'apply-backups')), wbTxId))
  writeFileSync(
    join(wbTxDir, 'manifest.json'),
    JSON.stringify({
      id: wbTxId,
      taskId: subWb.task,
      origin: pWin,
      originIdentity: identity(pWin),
      copyPath: '/tmp/unused',
      state: 'committed',
      durableBackupDir: join(wbTxDir, 'orig'),
      createdDirs: [],
      entries: [
        {
          path: 'a',
          dest: waDest,
          tmp: null,
          bak: wbBak,
          durableOrig: null,
          oldDigest: hash(Buffer.from('old-wb\n')),
          oldMode: 0o644,
          oldInode: wbBakSt.dev + '-' + wbBakSt.ino,
          oldSize: wbBakSt.size.toString(),
          oldCtimeNs: wbBakSt.ctimeNs.toString(),
          oldMtimeNs: wbBakSt.mtimeNs.toString(),
          newDigest: hash(Buffer.from('orig-wa\n')),
          newMode: 0o644,
          step: 'installed',
        },
      ],
      updated: Date.now(),
    }),
  )
  const recWb = recoverCopyApplies(dbWb)
  assert.ok(recWb.completed >= 1)
  assert.equal(existsSync(wbBak), false, 'Window B recovery MUST clean leftover .omen-old-* backup!')
  assert.equal(JSON.parse(readFileSync(join(wbTxDir, 'tx.json'), 'utf8')).state, 'completed')
  assert.ok(dbWb.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", subWb.task), 'Window B MUST compensate missing applied event!')
  dbWb.db.close()

  // P1-03: Batch marked `aborted` (or `restoring`) while `gc_reclaims` still `quarantined` MUST recover cleanly!
  const pAbr = mkRepo('r8-abort-recover')
  const cfgAbr = mkCfg(pAbr, 'abr')
  const dbAbr = new Store(':memory:')
  const routerAbr = new Router(cfgAbr)
  const runAbr = runWriter(dbAbr, cfgAbr, routerAbr, 'abr', 'abr-1', (wp) => {
    writeFileSync(join(wp, 'x.txt'), 'x\n')
  })
  dbAbr.control({ key: 'acc-abr', target: runAbr.run, epoch: 1, op: 'accept' })
  dbAbr.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, runAbr.run)
  assert.equal(runGc(dbAbr, cfgAbr, { ttlHours: 168 }).quarantined, 1)
  // Force abnormal `aborted` batch state while member is STILL `quarantined`:
  dbAbr.exec("UPDATE gc_batches SET state='aborted' WHERE run=?", runAbr.run)
  const recAbr = recoverGcReclaims(dbAbr, cfgAbr)
  assert.equal(recAbr.restored, 1, 'Abnormal aborted+quarantined batch MUST restore worktree cleanly!')
  assert.equal(existsSync(join(runAbr.work.path, 'x.txt')), true)
  dbAbr.db.close()

  // P1-04: Two-writer Cycle 2 open FD on Writer #2 when entering `deleting` MUST NOT delete Writer #1!
  const pAtom = mkRepo('r8-atomic-2w-gc')
  const cfgAtom = mkCfg(pAtom, 'atm')
  const dbAtom = new Store(':memory:')
  const routerAtom = new Router(cfgAtom)
  const subAtm = dbAtom.submit(
    requests.run.parse({
      key: 'atm-1',
      repo: 'atm',
      goal: 'two writers',
      access: 'rw',
      nodes: [
        { id: 'w1', role: 'core_coder', goal: 'w1', access: 'rw' },
        { id: 'w2', role: 'core_coder', goal: 'w2', access: 'rw' },
      ],
    }),
    routerAtom,
  )
  const atmTasks = dbAtom.all(subAtm.run)
  const aw1 = allocate(cfgAtom.repos.atm, atmTasks[0].id, true)
  const aw2 = allocate(cfgAtom.repos.atm, atmTasks[1].id, true)
  const [aj1, aj2] = dbAtom.admit(
    [
      { task: atmTasks[0].id, work: aw1, facts: resolveFacts(cfgAtom.repos.atm, true) },
      { task: atmTasks[1].id, work: aw2, facts: resolveFacts(cfgAtom.repos.atm, true) },
    ],
    routerAtom,
  )
  writeFileSync(join(aw1.path, 'w1.txt'), '1\n')
  writeFileSync(join(aw2.path, 'w2.txt'), '2\n')
  privateDir(dir(aj1.attempt))
  privateDir(dir(aj2.attempt))
  const caj1 = checkpoint(aj1).digest
  const caj2 = checkpoint(aj2).digest
  dbAtom.finish(aj1, { answer: 'ok', verified: true, checkpoint: caj1, verifiedDigest: caj1 }, cfgAtom)
  dbAtom.finish(aj2, { answer: 'ok', verified: true, checkpoint: caj2, verifiedDigest: caj2 }, cfgAtom)
  dbAtom.control({ key: 'acc-atm', target: subAtm.run, epoch: 1, op: 'accept' })
  dbAtom.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subAtm.run)
  assert.equal(runGc(dbAtom, cfgAtom, { ttlHours: 168 }).quarantined, 2)
  const origExecAtm = dbAtom.exec.bind(dbAtom)
  let w2Fd = -1
  dbAtom.exec = function (sql, ...args) {
    const out = origExecAtm(sql, ...args)
    if (w2Fd === -1 && typeof sql === 'string' && sql.includes("SET state='all_verified'")) {
      const q2 = dbAtom.row('SELECT quarantine_path FROM gc_reclaims WHERE task=?', atmTasks[1].id)
      w2Fd = openSync(join(q2.quarantine_path, 'w2.txt'), 'r+')
    }
    return out
  }
  try {
    const gcAtm2 = runGc(dbAtom, cfgAtom, { ttlHours: 168, quarantineGraceMs: 0 })
    dbAtom.exec = origExecAtm
    assert.equal(gcAtm2.worktreesRemoved, 0, 'Open FD on Writer #2 MUST block deletion of Writer #1 too!')
    assert.equal(gcAtm2.branchesDeleted, 0)
    assert.equal(dbAtom.task(atmTasks[0].id).workspaceReleasedAt, undefined)
    assert.equal(dbAtom.task(atmTasks[1].id).workspaceReleasedAt, undefined)
  } finally {
    dbAtom.exec = origExecAtm
    if (w2Fd !== -1) closeSync(w2Fd)
  }
  dbAtom.db.close()

  // P1-05: `preflightVerify` failure (`VERIFY_UNAVAILABLE`) MUST preserve pre-existing gitignored file in `tmpTree`!
  const pPreIgn = mkRepo('r8-preflight-ign')
  writeFileSync(join(pPreIgn, '.gitignore'), '*.local\n')
  git(pPreIgn, 'add', '.gitignore')
  git(pPreIgn, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'ign')
  const cfgPreIgn = mkCfg(pPreIgn, 'pign', ['/nonexistent-omen-verifier-bin-xyz'])
  const dbPreIgn = new Store(':memory:')
  const routerPreIgn = new Router(cfgPreIgn)
  const runPreIgn = runWriter(dbPreIgn, cfgPreIgn, routerPreIgn, 'pign', 'pign-1', (wp) => {
    writeFileSync(join(wp, 'p.txt'), 'p\n')
  })
  const origExecPign = dbPreIgn.exec.bind(dbPreIgn)
  let pignWt = null
  dbPreIgn.exec = function (sql, ...args) {
    const out = origExecPign(sql, ...args)
    if (!pignWt && typeof sql === 'string' && sql.includes('UPDATE integration_artifacts SET command')) {
      const rRow = dbPreIgn.row("SELECT path FROM integration_resources WHERE resource_kind='verify_exec_dir' ORDER BY created DESC LIMIT 1")
      if (rRow?.path) {
        pignWt = rRow.path
        writeFileSync(join(pignWt, 'a.local'), 'human-ignored-file\n')
      }
    }
    return out
  }
  const resPign = await integrateRun(dbPreIgn, cfgPreIgn, runPreIgn.run, { configProvider: () => cfgPreIgn })
  dbPreIgn.exec = origExecPign
  assert.equal(resPign.integrated, false)
  assert.equal(resPign.verified, false)
  assert.equal(existsSync(join(pignWt, 'a.local')), true, 'Preflight failure MUST preserve pre-existing gitignored file!')
  assert.equal(dbPreIgn.row('SELECT cleanup_state FROM integrations WHERE id=?', resPign.integrationId).cleanup_state, 'preserved')
  rmSync(pignWt, { recursive: true, force: true })
  dbPreIgn.db.close()

  // P1-06: Deleting `.gitattributes` containing `filter=deleted` in candidate MUST succeed without reading main repo index!
  const pDelAttr = mkRepo('r8-del-gitattr')
  writeFileSync(join(pDelAttr, '.gitattributes'), '*.txt filter=deleted\n')
  git(pDelAttr, 'add', '.gitattributes')
  git(pDelAttr, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'bad filter')
  const cfgDelAttr = mkCfg(pDelAttr, 'dattr')
  const dbDelAttr = new Store(':memory:')
  const routerDelAttr = new Router(cfgDelAttr)
  const runDelAttr = runWriter(dbDelAttr, cfgDelAttr, routerDelAttr, 'dattr', 'dattr-1', (wp) => {
    rmSync(join(wp, '.gitattributes'))
    writeFileSync(join(wp, 'b.txt'), 'plain text\n')
  })
  const resDelAttr = await integrateRun(dbDelAttr, cfgDelAttr, runDelAttr.run, { configProvider: () => cfgDelAttr })
  assert.equal(resDelAttr.integrated, true, 'Deleted .gitattributes MUST NOT fall back to main repo index!')
  assert.equal(git(pDelAttr, 'show', resDelAttr.commit + ':b.txt'), 'plain text\n')
  dbDelAttr.db.close()

  // P1-07: `applyCopy` journal writes O(N) total bytes (NOT O(N^2)!) on 64 modified files!
  const pOn = join(root, 'r8-apply-on')
  mkdirSync(pOn, { recursive: true })
  for (let i = 0; i < 64; i++) writeFileSync(join(pOn, 'f' + i + '.txt'), 'v1-' + i + '\n')
  const cfgOn = initial()
  cfgOn.sources.s1 = cfgFm.sources.s1
  cfgOn.repos.on = { ...repository(cfgOn, pOn, ['--write']), verify: [] }
  const dbOn = new Store(':memory:')
  const routerOn = new Router(cfgOn)
  const subOn = dbOn.submit(requests.run.parse({ key: 'on-1', repo: 'on', goal: 'on', access: 'rw', role: 'core_coder' }), routerOn)
  const wOn = allocateCopy(cfgOn.repos.on, subOn.task)
  const [jOn] = dbOn.admit([{ task: subOn.task, work: wOn, facts: resolveFacts(cfgOn.repos.on, true) }], routerOn)
  for (let i = 0; i < 64; i++) writeFileSync(join(wOn.path, 'f' + i + '.txt'), 'v2-' + i + '\n')
  privateDir(dir(jOn.attempt))
  const snapOn = checkpoint(jOn)
  dbOn.finish(
    jOn,
    { answer: 'ok', verified: true, checkpoint: snapOn.digest, verifiedDigest: snapOn.digest },
    cfgOn,
  )
  const beforeBackups = new Set(readdirSync(join(state, 'apply-backups')))
  const appliedOn = applyCopy(wOn, snapOn.digest, { taskId: subOn.task, db: dbOn })
  assert.equal(appliedOn.length, 64)
  const newTxId = readdirSync(join(state, 'apply-backups')).find((d) => !beforeBackups.has(d))
  const newTxDir = join(state, 'apply-backups', newTxId)
  const totalJournalBytes =
    statSync(join(newTxDir, 'manifest.json')).size +
    statSync(join(newTxDir, 'progress.ndjson')).size +
    statSync(join(newTxDir, 'tx.json')).size
  assert.equal(totalJournalBytes < 120_000, true, 'O(N) journal for 64 files must be <120KB, got ' + totalJournalBytes)
  assert.equal(JSON.parse(readFileSync(join(newTxDir, 'tx.json'), 'utf8')).state, 'completed')
  dbOn.db.close()

  // P2-01: Non-ignored `target/not-ignored.txt` created during verification MUST fail verification consistently!
  const pTgt = mkRepo('r8-target-not-ignored')
  const cfgTgt = mkCfg(pTgt, 'tgt', ['sh', '-c', 'mkdir -p target && echo hi > target/not-ignored.txt'])
  const dbTgt = new Store(':memory:')
  const routerTgt = new Router(cfgTgt)
  const runTgt = runWriter(dbTgt, cfgTgt, routerTgt, 'tgt', 'tgt-1', (wp) => {
    writeFileSync(join(wp, 'b.txt'), 'ok\n')
  })
  const resTgt = await integrateRun(dbTgt, cfgTgt, runTgt.run, { configProvider: () => cfgTgt })
  assert.equal(resTgt.integrated, false, 'Non-ignored target/ file MUST fail verification consistently!')
  assert.equal(resTgt.verified, false)
  const tgtWtRow = dbTgt.row('SELECT worktree, cleanup_state FROM integrations WHERE id=?', resTgt.integrationId)
  // P0-02 isolated verifier sandbox: verifier writes went to ephemeral verifyExecDir, so tmpTree stayed spotless & removed cleanly without --force!
  assert.equal(tgtWtRow.cleanup_state, 'removed')
  dbTgt.db.close()

  // P2-02: Tracked file >4 MiB AND legitimate `a -> a/new` file-to-dir replacement MUST both reclaim cleanly via GC!
  const pBigTrk = mkRepo('r8-big-tracked-gc')
  writeFileSync(join(pBigTrk, 'big.bin'), Buffer.alloc(4 * 1024 * 1024 + 1, 0x41))
  git(pBigTrk, 'add', 'big.bin')
  git(pBigTrk, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'big tracked')
  const cfgBigTrk = mkCfg(pBigTrk, 'btrk')
  const dbBigTrk = new Store(':memory:')
  const routerBigTrk = new Router(cfgBigTrk)
  const runBigTrk = runWriter(dbBigTrk, cfgBigTrk, routerBigTrk, 'btrk', 'btrk-1', (wp) => {
    writeFileSync(join(wp, 'small.txt'), 'ok\n')
  })
  const runF2dGc = runWriter(dbBigTrk, cfgBigTrk, routerBigTrk, 'btrk', 'f2dgc-1', (wp) => {
    rmSync(join(wp, 'a'))
    mkdirSync(join(wp, 'a'))
    writeFileSync(join(wp, 'a/new'), 'replaced\n')
  })
  for (const r of [runBigTrk, runF2dGc]) {
    dbBigTrk.control({ key: 'acc-' + r.run, target: r.run, epoch: 1, op: 'accept' })
    dbBigTrk.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, r.run)
  }
  const gcBigTrk1 = runGc(dbBigTrk, cfgBigTrk, { ttlHours: 168 })
  assert.equal(gcBigTrk1.quarantined, 2, 'Tracked >4MiB file AND file->dir MUST both quarantine cleanly: ' + JSON.stringify(gcBigTrk1))
  const gcBigTrk2 = runGc(dbBigTrk, cfgBigTrk, { ttlHours: 168, quarantineGraceMs: 0 })
  assert.equal(gcBigTrk2.worktreesRemoved, 2)
  dbBigTrk.db.close()

  // P2-03: Event-loop max timer gap during 512-file integration stays low (< 80ms)!
  const pLag = mkRepo('r8-event-loop-lag')
  const cfgLag = mkCfg(pLag, 'lag')
  const dbLag = new Store(':memory:')
  const routerLag = new Router(cfgLag)
  const runLag = runWriter(dbLag, cfgLag, routerLag, 'lag', 'lag-1', (wp) => {
    mkdirSync(join(wp, 'mod'), { recursive: true })
    for (let i = 0; i < 512; i++) writeFileSync(join(wp, 'mod', 'm' + i + '.js'), 'export const v = ' + i + ';\n')
  })
  let prevTick = performance.now()
  let maxGapMs = 0
  const lagTimer = setInterval(() => {
    const nowTick = performance.now()
    const gap = nowTick - prevTick
    if (gap > maxGapMs) maxGapMs = gap
    prevTick = nowTick
  }, 1)
  const resLag = await integrateRun(dbLag, cfgLag, runLag.run, { configProvider: () => cfgLag })
  clearInterval(lagTimer)
  assert.equal(resLag.integrated, true)
  assert.equal(maxGapMs < 80, true, 'Max event-loop timer gap during 512-file integrate must be <80ms, got ' + maxGapMs.toFixed(1) + 'ms')
  dbLag.db.close()
})

test('Round 9 P0-01..04, P1-01..04, P2-01: Phase 3 sync auth/epoch/cancel gate, isolated verifier sandbox vs personal.local, unignored target/ checkpoint, copy recovery post-commit & open-FD conflict, concurrent same-repo async git-admin lock, forward-only deletion_committed recovery, copy applied DB confirmation & backfill, strict async Git exit check, dir->file GC inventory', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true']) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, reqKey, editFn) => {
    const sub = db.submit(
      requests.run.parse({ key: reqKey, repo: repoKey, goal: 'w', access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(
      j,
      { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths },
      cfg,
    )
    return { run: sub.run, task: sub.task, work: w, attempt: j.attempt, snap }
  }

  // P0-01: Injecting `adopt`, `cancel`, OR `repo.write=false` DURING Phase 3 async `verifyWorkspaceAsync`
  // MUST prevent publishing & merging (0 Git ref mutations!), AND `control('adopt'/'cancel')` MUST be
  // refused while integration is in irreversible `publishing` state!
  for (const mode of ['adopt', 'cancel', 'revoke']) {
    const pAuth = mkRepo('r9-p001-' + mode)
    const baseOid = git(pAuth, 'rev-parse', 'HEAD').trim()
    const cfgAuth = mkCfg(pAuth, 'p1')
    const dbAuth = new Store(':memory:')
    const routerAuth = new Router(cfgAuth)
    const rAuth = runWriter(dbAuth, cfgAuth, routerAuth, 'p1', 'p1-' + mode, (wp) => {
      writeFileSync(join(wp, 'added.txt'), 'secret-' + mode + '\n')
    })
    let injected = false
    const origExec = dbAuth.exec.bind(dbAuth)
    dbAuth.exec = function (sql, ...args) {
      const out = origExec(sql, ...args)
      if (!injected && typeof sql === 'string' && sql.includes("state='ready_to_publish'")) {
        injected = true
        // Schedule mutation right during Phase 3A's `await verifyWorkspaceAsync(...)`!
        setImmediate(() => {
          if (mode === 'adopt') {
            dbAuth.control({ key: 'adopt-' + mode, target: rAuth.run, epoch: 1, op: 'adopt' })
          } else if (mode === 'cancel') {
            dbAuth.control({ key: 'cancel-' + mode, target: rAuth.run, epoch: 1, op: 'cancel' })
          } else {
            cfgAuth.repos.p1 = { ...cfgAuth.repos.p1, write: false }
          }
        })
      }
      return out
    }
    await assert.rejects(
      () => integrateRun(dbAuth, cfgAuth, rAuth.run, { merge: true, configProvider: () => cfgAuth }),
      /Run epoch changed|Run state changed|Repository write grant changed|Integration publish reservation rejected/,
      'Phase 3 async ' + mode + ' MUST block publish!',
    )
    dbAuth.exec = origExec
    assert.equal(git(pAuth, 'rev-parse', 'HEAD').trim(), baseOid, mode + ' MUST NOT advance main!')
    assert.equal(existsSync(join(pAuth, 'added.txt')), false, mode + ' MUST NOT leak file to main!')
    const refOut = git(pAuth, 'for-each-ref', 'refs/heads/omen/run-' + rAuth.run).trim()
    assert.equal(refOut, '', mode + ' MUST NOT publish omen/run branch!')
    assert.equal(dbAuth.row('SELECT state FROM integrations WHERE run=?', rAuth.run).state, 'failed')
    assert.equal(dbAuth.row('SELECT count(*) AS n FROM leases WHERE k=?', 'integrate:' + rAuth.run).n, 0)
    dbAuth.db.close()
  }
  {
    const pPubLock = mkRepo('r9-p001-pub-state')
    const cfgPubLock = mkCfg(pPubLock, 'pl')
    const dbPubLock = new Store(':memory:')
    const rPub = runWriter(dbPubLock, cfgPubLock, new Router(cfgPubLock), 'pl', 'pl-1', (wp) => {
      writeFileSync(join(wp, 'x.txt'), 'x\n')
    })
    const now = Date.now()
    dbPubLock.exec(
      "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,created,updated) VALUES('int-pub-1',?,1,'publishing','pl',?,?,?,?)",
      rPub.run,
      pPubLock,
      rPub.work.common,
      now,
      now,
    )
    assert.throws(
      () => dbPubLock.control({ key: 'k-adopt-pub', target: rPub.run, epoch: 1, op: 'adopt' }),
      /INTEGRATION_IN_PROGRESS/,
    )
    assert.throws(
      () => dbPubLock.control({ key: 'k-cancel-pub', target: rPub.run, epoch: 1, op: 'cancel' }),
      /INTEGRATION_IN_PROGRESS/,
    )
    dbPubLock.db.close()
  }

  // P0-02: Injecting gitignored `personal.local` into `tmpTree` (even AFTER pre-check!) MUST NOT
  // make `test -f personal.local` pass, MUST NOT publish, and MUST preserve `personal.local`!
  // Meanwhile legitimate verifier cache (`echo ok > build.local`) STILL passes and removes `tmpTree`!
  {
    const pIgn = mkRepo('r9-p002-personal-local')
    writeFileSync(join(pIgn, '.gitignore'), '*.local\n')
    git(pIgn, 'add', '.gitignore')
    git(pIgn, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'ign')
    const cfgIgn = mkCfg(pIgn, 'p2', ['sh', '-c', 'test -f personal.local'])
    const dbIgn = new Store(':memory:')
    const rIgn = runWriter(dbIgn, cfgIgn, new Router(cfgIgn), 'p2', 'p2-1', (wp) => {
      writeFileSync(join(wp, 'code.txt'), 'v1\n')
    })
    let injectedWt = null
    const origExec = dbIgn.exec.bind(dbIgn)
    dbIgn.exec = function (sql, ...args) {
      const out = origExec(sql, ...args)
      if (!injectedWt && typeof sql === 'string' && sql.includes('UPDATE integration_artifacts SET command')) {
        const rRow = dbIgn.row("SELECT path FROM integration_resources WHERE resource_kind='verify_exec_dir' ORDER BY created DESC LIMIT 1")
        if (rRow?.path) {
          injectedWt = rRow.path
          writeFileSync(join(injectedWt, 'personal.local'), 'human-secret\n')
        }
      }
      return out
    }
    const resIgn = await integrateRun(dbIgn, cfgIgn, rIgn.run, { configProvider: () => cfgIgn })
    dbIgn.exec = origExec
    assert.equal(resIgn.integrated, false, 'Injected personal.local MUST NOT pass verification!')
    assert.equal(resIgn.verified, false)
    assert.ok(injectedWt)
    assert.equal(existsSync(join(injectedWt, 'personal.local')), true, 'personal.local MUST be preserved!')
    assert.equal(readFileSync(join(injectedWt, 'personal.local'), 'utf8'), 'human-secret\n')
    assert.equal(
      dbIgn.row('SELECT cleanup_state FROM integrations WHERE id=?', resIgn.integrationId).cleanup_state,
      'preserved',
    )
    rmSync(injectedWt, { recursive: true, force: true })

    // Legitimate verifier writing gitignored build cache still passes cleanly without touching tmpTree!
    const cfgOkCache = mkCfg(pIgn, 'p2', ['sh', '-c', 'echo cache-ok > build.local'])
    const rOkCache = runWriter(dbIgn, cfgOkCache, new Router(cfgOkCache), 'p2', 'p2-cache-ok', (wp) => {
      writeFileSync(join(wp, 'cache-src.txt'), 'v1\n')
    })
    const resOkCache = await integrateRun(dbIgn, cfgOkCache, rOkCache.run, {
      configProvider: () => cfgOkCache,
    })
    assert.equal(resOkCache.integrated, true)
    assert.equal(resOkCache.verified, true)
    assert.equal(
      dbIgn.row('SELECT cleanup_state FROM integrations WHERE id=?', resOkCache.integrationId).cleanup_state,
      'removed',
    )
    dbIgn.db.close()
  }

  // P0-03: Unignored `target/program.py` in a repo WITHOUT `.gitignore` MUST enter checkpoint,
  // publish into candidate commit, AND cleanly reclaim via GC afterwards!
  {
    const pTgtSrc = mkRepo('r9-p003-target-src')
    const baseOid = git(pTgtSrc, 'rev-parse', 'HEAD').trim()
    const cfgTgtSrc = mkCfg(pTgtSrc, 'p3')
    const dbTgtSrc = new Store(':memory:')
    const rTgtSrc = runWriter(dbTgtSrc, cfgTgtSrc, new Router(cfgTgtSrc), 'p3', 'p3-1', (wp) => {
      mkdirSync(join(wp, 'target'), { recursive: true })
      writeFileSync(join(wp, 'target/program.py'), 'print("hello target")\n')
    })
    assert.ok(
      rTgtSrc.snap.paths.includes('target/program.py'),
      'Unignored target/program.py MUST enter checkpoint!',
    )
    const resTgtSrc = await integrateRun(dbTgtSrc, cfgTgtSrc, rTgtSrc.run, {
      configProvider: () => cfgTgtSrc,
    })
    assert.equal(resTgtSrc.integrated, true)
    assert.equal(resTgtSrc.verified, true)
    assert.notEqual(resTgtSrc.commit, baseOid)
    assert.equal(
      git(pTgtSrc, 'show', resTgtSrc.commit + ':target/program.py'),
      'print("hello target")\n',
    )
    dbTgtSrc.control({ key: 'acc-p3', target: rTgtSrc.run, epoch: 1, op: 'accept' })
    dbTgtSrc.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rTgtSrc.run)
    assert.equal(runGc(dbTgtSrc, cfgTgtSrc, { ttlHours: 168 }).quarantined, 1)
    assert.equal(runGc(dbTgtSrc, cfgTgtSrc, { ttlHours: 168, quarantineGraceMs: 0 }).worktreesRemoved, 1)
    dbTgtSrc.db.close()
  }

  // P0-04: Copy recovery MUST NOT delete post-commit human edits on `.omen-old-*` inode AND MUST NOT
  // unlink an installed destination held open by a writable FD during `installed` rollback!
  {
    const pCp4 = join(root, 'r9-p004-copy')
    mkdirSync(pCp4, { recursive: true })
    const destA = join(pCp4, 'a')
    writeFileSync(destA, 'new-v2\n', { mode: 0o644 })
    chmodSync(destA, 0o644)
    const bakA = join(pCp4, '.omen-old-p004')
    writeFileSync(bakA, 'old-v1\n', { mode: 0o644 })
    chmodSync(bakA, 0o644)
    const bakOrigSt = statSync(bakA, { bigint: true })
    // Simulate post-commit human edit written directly through the existing `.omen-old-*` inode!
    writeFileSync(bakA, 'human-post-commit-edit\n')
    const txIdA = 'r9-p004-postedit-' + Date.now()
    const txDirA = privateDir(join(privateDir(join(state, 'apply-backups')), txIdA))
    writeFileSync(
      join(txDirA, 'manifest.json'),
      JSON.stringify({
        id: txIdA,
        origin: pCp4,
        originIdentity: identity(pCp4),
        copyPath: '/tmp/unused',
        state: 'committed',
        durableBackupDir: join(txDirA, 'orig'),
        createdDirs: [],
        entries: [
          {
            path: 'a',
            dest: destA,
            tmp: null,
            bak: bakA,
            durableOrig: null,
            oldDigest: hash(Buffer.from('old-v1\n')),
            oldMode: 0o644,
            oldInode: bakOrigSt.dev + '-' + bakOrigSt.ino,
            oldSize: bakOrigSt.size.toString(),
            oldCtimeNs: bakOrigSt.ctimeNs.toString(),
            oldMtimeNs: bakOrigSt.mtimeNs.toString(),
            newDigest: hash(Buffer.from('new-v2\n')),
            newMode: 0o644,
            step: 'installed',
          },
        ],
        updated: Date.now(),
      }),
    )
    const recA = recoverCopyApplies()
    assert.equal(recA.completed, 0)
    assert.ok(recA.conflicts >= 1, 'Post-commit edit on .omen-old-* MUST raise conflict!')
    const preservedPath = destA + '.omen-conflict-' + txIdA.slice(0, 8)
    assert.equal(existsSync(preservedPath), true, 'Post-commit human edit MUST be preserved!')
    assert.equal(readFileSync(preservedPath, 'utf8'), 'human-post-commit-edit\n')
    assert.equal(JSON.parse(readFileSync(join(txDirA, 'tx.json'), 'utf8')).state, 'conflict')

    // Subtest B: `installed` rollback with open writable FD on destination MUST NOT unlink it!
    const pCp4b = join(root, 'r9-p004-openfd')
    mkdirSync(pCp4b, { recursive: true })
    const destB = join(pCp4b, 'b')
    writeFileSync(destB, 'installed-v2\n', { mode: 0o644 })
    chmodSync(destB, 0o644)
    const destBSt = statSync(destB, { bigint: true })
    const bakB = join(pCp4b, '.omen-old-p004b')
    writeFileSync(bakB, 'orig-v1\n', { mode: 0o644 })
    chmodSync(bakB, 0o644)
    const bakBSt = statSync(bakB, { bigint: true })
    const txIdB = 'r9-p004-openfd-' + Date.now()
    const txDirB = privateDir(join(privateDir(join(state, 'apply-backups')), txIdB))
    writeFileSync(
      join(txDirB, 'manifest.json'),
      JSON.stringify({
        id: txIdB,
        origin: pCp4b,
        originIdentity: identity(pCp4b),
        copyPath: '/tmp/unused',
        state: 'installed',
        durableBackupDir: join(txDirB, 'orig'),
        createdDirs: [],
        entries: [
          {
            path: 'b',
            dest: destB,
            tmp: null,
            bak: bakB,
            durableOrig: null,
            oldDigest: hash(Buffer.from('orig-v1\n')),
            oldMode: 0o644,
            oldInode: bakBSt.dev + '-' + bakBSt.ino,
            oldSize: bakBSt.size.toString(),
            oldCtimeNs: bakBSt.ctimeNs.toString(),
            oldMtimeNs: bakBSt.mtimeNs.toString(),
            newDigest: hash(Buffer.from('installed-v2\n')),
            newMode: 0o644,
            tmpInode: destBSt.dev + '-' + destBSt.ino,
            tmpSize: destBSt.size.toString(),
            tmpMtimeNs: destBSt.mtimeNs.toString(),
            step: 'installed',
          },
        ],
        updated: Date.now(),
      }),
    )
    const openFd = openSync(destB, 'r+')
    try {
      const recB = recoverCopyApplies()
      assert.ok(recB.conflicts >= 1, 'Open writable FD on installed dest MUST prevent rollback unlink!')
      assert.ok(fstatSync(openFd).nlink >= 1, 'Open writable destination MUST NOT be unlinked (nlink=0)!')
      assert.equal(existsSync(destB), true)
      assert.equal(JSON.parse(readFileSync(join(txDirB, 'tx.json'), 'utf8')).state, 'conflict')
    } finally {
      closeSync(openFd)
    }
  }

  // P1-01: Two concurrent `integrateRun()` calls on the SAME repository MUST BOTH succeed (2/2)
  // without 90s event-loop deadlock, AND sync `kernelLock` MUST fail fast when async lock is held!
  {
    const pConc = mkRepo('r9-p101-concurrent')
    const cfgConc = mkCfg(pConc, 'conc')
    const dbConc = new Store(':memory:')
    const routerConc = new Router(cfgConc)
    const rC1 = runWriter(dbConc, cfgConc, routerConc, 'conc', 'conc-1', (wp) => {
      writeFileSync(join(wp, 'c1.txt'), 'from-run-1\n')
    })
    const rC2 = runWriter(dbConc, cfgConc, routerConc, 'conc', 'conc-2', (wp) => {
      writeFileSync(join(wp, 'c2.txt'), 'from-run-2\n')
    })
    let prev = performance.now()
    let maxGap = 0
    const probe = setInterval(() => {
      const cur = performance.now()
      const gap = cur - prev
      if (gap > maxGap) maxGap = gap
      prev = cur
    }, 1)
    const t0 = performance.now()
    const [resC1, resC2] = await Promise.all([
      integrateRun(dbConc, cfgConc, rC1.run, { configProvider: () => cfgConc }),
      integrateRun(dbConc, cfgConc, rC2.run, { configProvider: () => cfgConc }),
    ])
    const elapsedMs = performance.now() - t0
    clearInterval(probe)
    assert.equal(resC1.integrated, true, 'Concurrent integrate #1 MUST succeed: ' + JSON.stringify(resC1))
    assert.equal(resC2.integrated, true, 'Concurrent integrate #2 MUST succeed: ' + JSON.stringify(resC2))
    assert.equal(elapsedMs < 20000, true, 'Concurrent integrates must not deadlock (took ' + elapsedMs.toFixed(0) + 'ms)')
    assert.equal(maxGap < 250, true, 'Event loop must remain responsive (maxGap=' + maxGap.toFixed(1) + 'ms)')

    // Verify sync kernelLock fails fast (no self-deadlock!) if async lock is held in same process:
    const sharedId = identity(common(pConc))
    const lockPath = join(state, 'lock-' + hash('git-admin:' + sharedId))
    await withGitAdminLockAsync(sharedId, async () => {
      assert.throws(() => kernelLock(lockPath, 30), /held by active async operation/)
    })
    dbConc.db.close()
  }

  // P1-02: Unidirectional `deletion_committed` recovery:
  // (A) 2-writer batch crashed after Writer 1 `released` & Writer 2 `deleting` -> forward deletes Writer 2 -> `completed`!
  // (B) 2-writer batch where Writer 2 was modified in quarantine -> preserves Writer 2 -> BOTH member & batch `reconcile`!
  // (C) 1-writer batch crashed in `deletion_committed` before rm -> forward deletes -> `completed` (NEVER `restored`)!
  {
    const pGcA = mkRepo('r9-p102-forward')
    const cfgGcA = mkCfg(pGcA, 'gca')
    const dbGcA = new Store(':memory:')
    const routerGcA = new Router(cfgGcA)
    const subA = dbGcA.submit(
      requests.run.parse({
        key: 'gca-1',
        repo: 'gca',
        goal: 'two',
        access: 'rw',
        nodes: [
          { id: 'w1', goal: '1', role: 'core_coder', access: 'rw' },
          { id: 'w2', goal: '2', role: 'core_coder', access: 'rw' },
        ],
      }),
      routerGcA,
    )
    const tasksA = dbGcA.all(subA.run)
    const wA1 = allocate(cfgGcA.repos.gca, tasksA[0].id, true)
    const wA2 = allocate(cfgGcA.repos.gca, tasksA[1].id, true)
    const jobsA = dbGcA.admit(
      [
        { task: tasksA[0].id, work: wA1, facts: resolveFacts(cfgGcA.repos.gca, true) },
        { task: tasksA[1].id, work: wA2, facts: resolveFacts(cfgGcA.repos.gca, true) },
      ],
      routerGcA,
    )
    writeFileSync(join(wA1.path, 'f1.txt'), '1\n')
    writeFileSync(join(wA2.path, 'f2.txt'), '2\n')
    for (const j of jobsA) {
      privateDir(dir(j.attempt))
      const sn = checkpoint(j)
      dbGcA.finish(j, { answer: 'ok', verified: true, checkpoint: sn.digest, verifiedDigest: sn.digest, changes: sn.paths }, cfgGcA)
    }
    dbGcA.control({ key: 'acc-gca', target: subA.run, epoch: 1, op: 'accept' })
    dbGcA.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subA.run)
    assert.equal(runGc(dbGcA, cfgGcA, { ttlHours: 168 }).quarantined, 2)
    // Simulate crash right after `deletion_committed` + Writer 1 deleted & marked `released`, Writer 2 still `deleting`!
    const batchA = dbGcA.row('SELECT id FROM gc_batches WHERE run=?', subA.run)
    const recsA = dbGcA.rows('SELECT * FROM gc_reclaims WHERE batch_id=? ORDER BY created', batchA.id)
    git(pGcA, 'worktree', 'remove', '--force', recsA[0].quarantine_path)
    dbGcA.markWorkspaceReleased(recsA[0].task)
    dbGcA.exec("UPDATE gc_reclaims SET state='released' WHERE id=?", recsA[0].id)
    dbGcA.exec("UPDATE gc_reclaims SET state='deleting' WHERE id=?", recsA[1].id)
    dbGcA.exec("UPDATE gc_batches SET state='deletion_committed' WHERE id=?", batchA.id)
    const recGcA = recoverGcReclaims(dbGcA, cfgGcA)
    assert.equal(recGcA.restored, 0, 'deletion_committed recovery MUST NEVER restore!')
    assert.equal(recGcA.finalized, 1)
    assert.equal(dbGcA.row('SELECT state FROM gc_batches WHERE id=?', batchA.id).state, 'completed')
    assert.equal(dbGcA.row('SELECT state FROM gc_reclaims WHERE id=?', recsA[1].id).state, 'released')
    assert.equal(existsSync(recsA[1].quarantine_path), false)
    assert.equal(existsSync(recsA[1].orig_path), false)
    assert.equal(git(pGcA, 'for-each-ref', 'refs/heads/' + recsA[0].branch).trim(), '')
    assert.equal(git(pGcA, 'for-each-ref', 'refs/heads/' + recsA[1].branch).trim(), '')
    dbGcA.db.close()

    // Subtest B: Post-commit modification inside Writer 2's quarantine -> preserve data & mark `reconcile` (NEVER `completed`!)
    const pGcB = mkRepo('r9-p102-reconcile')
    const cfgGcB = mkCfg(pGcB, 'gcb')
    const dbGcB = new Store(':memory:')
    const routerGcB = new Router(cfgGcB)
    const rB = runWriter(dbGcB, cfgGcB, routerGcB, 'gcb', 'gcb-1', (wp) => {
      writeFileSync(join(wp, 'b.txt'), 'b\n')
    })
    dbGcB.control({ key: 'acc-gcb', target: rB.run, epoch: 1, op: 'accept' })
    dbGcB.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rB.run)
    assert.equal(runGc(dbGcB, cfgGcB, { ttlHours: 168 }).quarantined, 1)
    const batchB = dbGcB.row('SELECT id FROM gc_batches WHERE run=?', rB.run)
    const recB = dbGcB.row('SELECT * FROM gc_reclaims WHERE batch_id=?', batchB.id)
    writeFileSync(join(recB.quarantine_path, 'human-late-save.txt'), 'keep-me\n')
    dbGcB.exec("UPDATE gc_reclaims SET state='deleting' WHERE id=?", recB.id)
    dbGcB.exec("UPDATE gc_batches SET state='deletion_committed' WHERE id=?", batchB.id)
    const resGcB = recoverGcReclaims(dbGcB, cfgGcB)
    assert.equal(resGcB.restored, 0)
    assert.equal(resGcB.conflicts, 1)
    assert.equal(dbGcB.row('SELECT state FROM gc_reclaims WHERE id=?', recB.id).state, 'reconcile')
    assert.equal(dbGcB.row('SELECT state FROM gc_batches WHERE id=?', batchB.id).state, 'reconcile')
    assert.equal(readFileSync(join(recB.quarantine_path, 'human-late-save.txt'), 'utf8'), 'keep-me\n')
    git(pGcB, 'worktree', 'remove', '--force', recB.quarantine_path)
    dbGcB.db.close()

    // Subtest C: 1-writer batch crashed right after `deletion_committed` before physical rm -> forward-completes!
    const pGcC = mkRepo('r9-p102-single')
    const cfgGcC = mkCfg(pGcC, 'gcc')
    const dbGcC = new Store(':memory:')
    const rC = runWriter(dbGcC, cfgGcC, new Router(cfgGcC), 'gcc', 'gcc-1', (wp) => {
      writeFileSync(join(wp, 'c.txt'), 'c\n')
    })
    dbGcC.control({ key: 'acc-gcc', target: rC.run, epoch: 1, op: 'accept' })
    dbGcC.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rC.run)
    assert.equal(runGc(dbGcC, cfgGcC, { ttlHours: 168 }).quarantined, 1)
    const batchC = dbGcC.row('SELECT id FROM gc_batches WHERE run=?', rC.run)
    const recC = dbGcC.row('SELECT * FROM gc_reclaims WHERE batch_id=?', batchC.id)
    dbGcC.exec("UPDATE gc_reclaims SET state='deleting' WHERE id=?", recC.id)
    dbGcC.exec("UPDATE gc_batches SET state='deletion_committed' WHERE id=?", batchC.id)
    const resGcC = recoverGcReclaims(dbGcC, cfgGcC)
    assert.equal(resGcC.restored, 0)
    assert.equal(resGcC.finalized, 1)
    assert.equal(dbGcC.row('SELECT state FROM gc_batches WHERE id=?', batchC.id).state, 'completed')
    assert.equal(dbGcC.row('SELECT state FROM gc_reclaims WHERE id=?', recC.id).state, 'released')
    assert.equal(existsSync(recC.quarantine_path), false)
    dbGcC.db.close()
  }

  // P1-03: Copy `applied` event durability:
  // (A) Historical `completed` tx with missing SQLite `applied` event is backfilled by `recoverCopyApplies(db)`!
  // (B) SQLite trigger error during recovery keeps `tx.state = 'files_finalized'` retryable; removing trigger succeeds!
  // (C) Live `applyCopy(..., { taskId, db })` writes `applied` event BEFORE marking `completed`!
  {
    const pCp3 = join(root, 'r9-p103-copy-db')
    mkdirSync(pCp3, { recursive: true })
    writeFileSync(join(pCp3, 'x.txt'), 'v1\n', { mode: 0o644 })
    chmodSync(join(pCp3, 'x.txt'), 0o644)
    const cfgCp3 = mkCfg(pCp3, 'cp3', [])
    const dbCp3 = new Store(':memory:')
    const routerCp3 = new Router(cfgCp3)

    // Subtest A: `completed` tx with 0 `applied` events -> backfilled!
    const subA = dbCp3.submit(
      requests.run.parse({ key: 'cp3-a', repo: 'cp3', goal: 'a', access: 'rw', role: 'core_coder' }),
      routerCp3,
    )
    const txA = 'r9-p103-comp-' + Date.now()
    const txDirA = privateDir(join(privateDir(join(state, 'apply-backups')), txA))
    writeFileSync(
      join(txDirA, 'manifest.json'),
      JSON.stringify({
        id: txA,
        taskId: subA.task,
        origin: pCp3,
        originIdentity: identity(pCp3),
        copyPath: '/tmp/unused',
        state: 'completed',
        durableBackupDir: join(txDirA, 'orig'),
        createdDirs: [],
        entries: [{ path: 'x.txt', dest: join(pCp3, 'x.txt'), tmp: null, bak: null, durableOrig: null, oldDigest: null, oldMode: null, oldInode: null, oldSize: null, oldCtimeNs: null, oldMtimeNs: null, newDigest: hash(Buffer.from('v1\n')), newMode: 0o644, step: 'installed' }],
        updated: Date.now(),
      }),
    )
    const rA = recoverCopyApplies(dbCp3)
    assert.ok(rA.completed >= 1)
    assert.equal(
      dbCp3.row("SELECT count(*) AS n FROM events WHERE task=? AND kind='applied'", subA.task).n,
      1,
      'Missing applied event on completed tx MUST be backfilled!',
    )

    // Subtest B: SQLite trigger blocks `applied` insert -> stays `files_finalized`, succeeds after trigger dropped!
    const subB = dbCp3.submit(
      requests.run.parse({ key: 'cp3-b', repo: 'cp3', goal: 'b', access: 'rw', role: 'core_coder' }),
      routerCp3,
    )
    const txB = 'r9-p103-trig-' + Date.now()
    const txDirB = privateDir(join(privateDir(join(state, 'apply-backups')), txB))
    writeFileSync(
      join(txDirB, 'manifest.json'),
      JSON.stringify({
        id: txB,
        taskId: subB.task,
        origin: pCp3,
        originIdentity: identity(pCp3),
        copyPath: '/tmp/unused',
        state: 'committed',
        durableBackupDir: join(txDirB, 'orig'),
        createdDirs: [],
        entries: [{ path: 'x.txt', dest: join(pCp3, 'x.txt'), tmp: null, bak: null, durableOrig: null, oldDigest: null, oldMode: null, oldInode: null, oldSize: null, oldCtimeNs: null, oldMtimeNs: null, newDigest: hash(Buffer.from('v1\n')), newMode: 0o644, step: 'installed' }],
        updated: Date.now(),
      }),
    )
    dbCp3.db.exec(
      "CREATE TRIGGER block_applied BEFORE INSERT ON events WHEN NEW.kind='applied' BEGIN SELECT RAISE(ABORT, 'injected_db_fail'); END",
    )
    const rB1 = recoverCopyApplies(dbCp3)
    assert.equal(rB1.completed, 0, 'DB failure MUST NOT mark tx completed!')
    assert.equal(JSON.parse(readFileSync(join(txDirB, 'tx.json'), 'utf8')).state, 'files_finalized')
    assert.equal(
      dbCp3.row("SELECT count(*) AS n FROM events WHERE task=? AND kind='applied'", subB.task).n,
      0,
    )
    dbCp3.db.exec('DROP TRIGGER block_applied')
    const rB2 = recoverCopyApplies(dbCp3)
    assert.ok(rB2.completed >= 1)
    assert.equal(JSON.parse(readFileSync(join(txDirB, 'tx.json'), 'utf8')).state, 'completed')
    assert.equal(
      dbCp3.row("SELECT count(*) AS n FROM events WHERE task=? AND kind='applied'", subB.task).n,
      1,
    )

    // Subtest C: Live `applyCopy(..., { taskId, db })` writes `applied` event before `completed`!
    const subC = dbCp3.submit(
      requests.run.parse({ key: 'cp3-c', repo: 'cp3', goal: 'c', access: 'rw', role: 'core_coder' }),
      routerCp3,
    )
    const wC = allocateCopy(cfgCp3.repos.cp3, subC.task)
    const [jC] = dbCp3.admit(
      [{ task: subC.task, work: wC, facts: resolveFacts(cfgCp3.repos.cp3, true) }],
      routerCp3,
    )
    writeFileSync(join(wC.path, 'x.txt'), 'v2-live\n')
    privateDir(dir(jC.attempt))
    const snapC = checkpoint(jC)
    dbCp3.finish(
      jC,
      { answer: 'ok', verified: true, checkpoint: snapC.digest, verifiedDigest: snapC.digest },
      cfgCp3,
    )
    const appliedPaths = applyCopy(wC, snapC.digest, {
      taskId: subC.task,
      db: dbCp3,
      verifiedDigest: snapC.digest,
    })
    assert.deepEqual(appliedPaths, ['x.txt'])
    assert.equal(
      dbCp3.row("SELECT count(*) AS n FROM events WHERE task=? AND kind='applied'", subC.task).n,
      1,
    )
    dbCp3.db.close()
  }

  // P1-04: Non-zero Git exit with empty stdout on `ls-files --others --exclude-standard` MUST fail
  // verification AND preserve worktree (NEVER mistake failed Git query for clean worktree)!
  {
    const pGitFail = mkRepo('r9-p104-gitfail')
    const cfgGitFail = mkCfg(pGitFail, 'gf', [
      'sh',
      '-c',
      'mkdir -p target && echo x > target/notignored',
    ])
    const dbGitFail = new Store(':memory:')
    const rGitFail = runWriter(dbGitFail, cfgGitFail, new Router(cfgGitFail), 'gf', 'gf-1', (wp) => {
      writeFileSync(join(wp, 'ok.txt'), 'ok\n')
    })
    const shimDir = join(root, 'r9-git-shim')
    mkdirSync(shimDir, { recursive: true })
    const realGit = '/usr/bin/git'
    const shimGit = join(shimDir, 'git')
    const failCountFile = join(root, 'r9-git-fail-count')
    writeFileSync(failCountFile, '')
    writeFileSync(
      shimGit,
      `#!/bin/sh
case " $* " in
  *"--work-tree="*"ls-files --others --exclude-standard"*)
    echo 1 >> "${failCountFile}"
    exit 128
    ;;
  *"integrate-"*"status --porcelain"*)
    if [ -s "${failCountFile}" ]; then
      echo 1 >> "${failCountFile}"
      exit 128
    fi
    ;;
esac
exec ${realGit} "$@"
`,
      { mode: 0o755 },
    )
    chmodSync(shimGit, 0o755)
    const origPath = process.env.PATH
    process.env.PATH = shimDir + ':' + origPath
    try {
      const resGf = await integrateRun(dbGitFail, cfgGitFail, rGitFail.run, {
        configProvider: () => cfgGitFail,
      })
      assert.equal(resGf.integrated, false, 'Failed Git inspection MUST fail integration!')
      assert.equal(resGf.verified, false)
      const failLines = readFileSync(failCountFile, 'utf8').trim().split('\n').filter(Boolean)
      assert.ok(failLines.length >= 1, 'Verification Git inspection failure MUST fire, got ' + failLines.length)
      const gfRow = dbGitFail.row('SELECT worktree, cleanup_state FROM integrations WHERE id=?', resGf.integrationId)
      assert.equal(gfRow.cleanup_state, 'preserved', 'Failed verification Git query MUST preserve sandbox!')
      const resDirs = dbGitFail.rows('SELECT path FROM integration_resources WHERE integration_id=?', resGf.integrationId)
      for (const rd of resDirs) {
        if (existsSync(rd.path)) rmSync(rd.path, { recursive: true, force: true })
      }
    } finally {
      process.env.PATH = origPath
    }
    dbGitFail.db.close()
  }

  // P2-01: Reverse tracked directory -> regular file (`x/y` & `x/sub/z` -> file `x`) full lifecycle
  // (`checkpoint -> integrate -> accept -> 2-cycle GC`) MUST produce `gcInventoryState === 'ready'` and reclaim!
  {
    const pD2f = mkRepo('r9-p201-dir2file')
    mkdirSync(join(pD2f, 'x/sub'), { recursive: true })
    writeFileSync(join(pD2f, 'x/y'), 'old-y\n')
    writeFileSync(join(pD2f, 'x/sub/z'), 'old-z\n')
    git(pD2f, 'add', 'x/y', 'x/sub/z')
    git(pD2f, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'add dir x')
    const cfgD2f = mkCfg(pD2f, 'd2f')
    const dbD2f = new Store(':memory:')
    const rD2f = runWriter(dbD2f, cfgD2f, new Router(cfgD2f), 'd2f', 'd2f-1', (wp) => {
      rmSync(join(wp, 'x'), { recursive: true, force: true })
      writeFileSync(join(wp, 'x'), 'now-a-regular-file\n')
    })
    const ckpt = JSON.parse(readFileSync(join(dir(rD2f.attempt), 'checkpoint'), 'utf8'))
    assert.equal(
      ckpt.gcInventoryState,
      'ready',
      'Dir->file replacement MUST produce ready GC inventory, got: ' + JSON.stringify(ckpt.gcInventoryReason),
    )
    const resD2f = await integrateRun(dbD2f, cfgD2f, rD2f.run, { configProvider: () => cfgD2f })
    assert.equal(resD2f.integrated, true)
    assert.equal(git(pD2f, 'show', resD2f.commit + ':x'), 'now-a-regular-file\n')
    dbD2f.control({ key: 'acc-d2f', target: rD2f.run, epoch: 1, op: 'accept' })
    dbD2f.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rD2f.run)
    assert.equal(runGc(dbD2f, cfgD2f, { ttlHours: 168 }).quarantined, 1)
    assert.equal(runGc(dbD2f, cfgD2f, { ttlHours: 168, quarantineGraceMs: 0 }).worktreesRemoved, 1)
    dbD2f.db.close()
  }
})

test('Round 10 P0-01..03, P1-01..04, P2-01..02: candidate-first dep mounts & VERIFY_DEPENDENCY_COLLISION, frozen gitViewFromCommit without mutable tmpTree, non-UTF-8 path protection, strict applyCopy tmp cleanup, live deletion_committed post-write guard, symlink-to-external-dir GC boundary, integration_resources crash recovery, non-blocking 2000-file runGcAsync', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true'], extraRepo = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify, ...extraRepo }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, reqKey, editFn) => {
    const sub = db.submit(
      requests.run.parse({ key: reqKey, repo: repoKey, goal: 'w', access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(
      j,
      { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths },
      cfg,
    )
    return { run: sub.run, task: sub.task, work: w, attempt: j.attempt, snap }
  }

  // P0-01: Host `node_modules` or explicit `--deps` MUST NEVER shadow tracked candidate files!
  // (A) Tracked `node_modules/version.txt` changed PASS -> FAIL: `grep -q PASS node_modules/version.txt` MUST FAIL!
  {
    const pDep = mkRepo('r10-p001-dep-shadow')
    mkdirSync(join(pDep, 'node_modules'), { recursive: true })
    writeFileSync(join(pDep, 'node_modules/version.txt'), 'PASS\n')
    git(pDep, 'add', 'node_modules/version.txt')
    git(pDep, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'track version')
    const cfgDep = mkCfg(pDep, 'dep', ['grep', '-q', 'PASS', 'node_modules/version.txt'])
    const dbDep = new Store(':memory:')
    const rDep = runWriter(dbDep, cfgDep, new Router(cfgDep), 'dep', 'dep-1', (wp) => {
      writeFileSync(join(wp, 'node_modules/version.txt'), 'FAIL\n')
    })
    const resDep = await integrateRun(dbDep, cfgDep, rDep.run, { configProvider: () => cfgDep })
    assert.equal(resDep.integrated, false, 'Host node_modules MUST NOT shadow candidate FAIL file!')
    assert.equal(resDep.verified, false)
    dbDep.db.close()

    // (B) Explicit `--deps vendor`: tracked `vendor/ver.txt` (candidate v2) + disjoint host `vendor/lib.txt` (lib-ok) BOTH visible!
    const pDepMerge = mkRepo('r10-p001-dep-merge')
    mkdirSync(join(pDepMerge, 'vendor'), { recursive: true })
    writeFileSync(join(pDepMerge, '.gitignore'), 'vendor/lib.txt\n')
    writeFileSync(join(pDepMerge, 'vendor/ver.txt'), 'v1\n')
    writeFileSync(join(pDepMerge, 'vendor/lib.txt'), 'lib-ok\n')
    git(pDepMerge, 'add', '.gitignore', 'vendor/ver.txt')
    git(pDepMerge, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init vendor')
    const cfgMerge = mkCfg(
      pDepMerge,
      'dm',
      ['sh', '-c', 'grep -q v2 vendor/ver.txt && grep -q lib-ok vendor/lib.txt'],
      { deps: ['vendor'] },
    )
    const dbMerge = new Store(':memory:')
    const rMerge = runWriter(dbMerge, cfgMerge, new Router(cfgMerge), 'dm', 'dm-1', (wp) => {
      writeFileSync(join(wp, 'vendor/ver.txt'), 'v2\n')
    })
    const resMerge = await integrateRun(dbMerge, cfgMerge, rMerge.run, {
      configProvider: () => cfgMerge,
    })
    assert.equal(resMerge.integrated, true, 'Candidate file + disjoint host dep sibling MUST both work: ' + JSON.stringify(resMerge))
    dbMerge.db.close()

    // (C) Recursive nested merge (`vendor/pkg/a.txt` tracked + `vendor/pkg/extra.txt` regular host dep)
    // merges cleanly without shadowing `a.txt`, while an unmergeable symlink inside overlapping `vendor/pkg/`
    // throws `VERIFY_DEPENDENCY_COLLISION`!
    const pDepCol = mkRepo('r10-p001-dep-collision')
    mkdirSync(join(pDepCol, 'vendor/pkg'), { recursive: true })
    writeFileSync(join(pDepCol, '.gitignore'), 'vendor/pkg/extra.txt\nvendor/pkg/badlink\n')
    writeFileSync(join(pDepCol, 'vendor/pkg/a.txt'), 'v1\n')
    writeFileSync(join(pDepCol, 'vendor/pkg/extra.txt'), 'host-only\n')
    git(pDepCol, 'add', '.gitignore', 'vendor/pkg/a.txt')
    git(pDepCol, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'init pkg')
    const cfgRecOk = mkCfg(
      pDepCol,
      'dc',
      ['sh', '-c', 'grep -q v2 vendor/pkg/a.txt && grep -q host-only vendor/pkg/extra.txt'],
      { deps: ['vendor'] },
    )
    const dbCol = new Store(':memory:')
    const rCol = runWriter(dbCol, cfgRecOk, new Router(cfgRecOk), 'dc', 'dc-1', (wp) => {
      writeFileSync(join(wp, 'vendor/pkg/a.txt'), 'v2\n')
    })
    const resRecOk = await integrateRun(dbCol, cfgRecOk, rCol.run, { configProvider: () => cfgRecOk })
    assert.equal(resRecOk.integrated, true, 'Regular nested sibling merge must succeed without shadowing: ' + resRecOk.reason)
    // Now add an unsafe symlink inside overlapping `vendor/pkg/` -> MUST fail with VERIFY_DEPENDENCY_COLLISION!
    symlinkSync('/etc/hosts', join(pDepCol, 'vendor/pkg/badlink'))
    const rCol2 = runWriter(dbCol, cfgRecOk, new Router(cfgRecOk), 'dc', 'dc-2', (wp) => {
      writeFileSync(join(wp, 'vendor/pkg/a.txt'), 'v3\n')
    })
    const resCol = await integrateRun(dbCol, cfgRecOk, rCol2.run, { configProvider: () => cfgRecOk })
    assert.equal(resCol.integrated, false)
    assert.match(resCol.reason ?? '', /VERIFY_DEPENDENCY_COLLISION/)
    dbCol.db.close()
  }

  // P0-02 & P1-02: Verifier uses frozen `gitViewFromCommit` (`mergedCommit`) with ZERO mutable
  // `tmpTree` / `integrate-*` worktrees created in `.git/worktrees/` or `state/worktrees/`!
  {
    const pFroz = mkRepo('r10-p002-frozen-git')
    const baseOid = git(pFroz, 'rev-parse', 'HEAD').trim()
    const cfgFrozFail = mkCfg(pFroz, 'fg1', ['sh', '-c', 'test "$(git rev-parse HEAD)" = "' + baseOid + '"'])
    const dbFroz = new Store(':memory:')
    const rF1 = runWriter(dbFroz, cfgFrozFail, new Router(cfgFrozFail), 'fg1', 'fg-1', (wp) => {
      writeFileSync(join(wp, 'new.txt'), 'candidate\n')
    })
    const resF1 = await integrateRun(dbFroz, cfgFrozFail, rF1.run, {
      configProvider: () => cfgFrozFail,
    })
    assert.equal(resF1.integrated, false, 'Verifier HEAD MUST be frozen mergedCommit, NOT baseOid!')

    const cfgFrozOk = mkCfg(pFroz, 'fg2', ['sh', '-c', 'test "$(git rev-parse HEAD)" != "' + baseOid + '" && test -z "$(git status --porcelain)"'])
    const rF2 = runWriter(dbFroz, cfgFrozOk, new Router(cfgFrozOk), 'fg2', 'fg-2', (wp) => {
      writeFileSync(join(wp, 'new2.txt'), 'candidate2\n')
    })
    const resF2 = await integrateRun(dbFroz, cfgFrozOk, rF2.run, {
      configProvider: () => cfgFrozOk,
    })
    assert.equal(resF2.integrated, true, 'Frozen gitViewFromCommit MUST present exact candidate HEAD: ' + JSON.stringify(resF2))
    const wtList = git(pFroz, 'worktree', 'list', '--porcelain')
    assert.equal(wtList.includes('integrate-'), false, 'Phase 2 MUST NOT create mutable integrate-* Git worktrees!')
    dbFroz.db.close()
  }

  // P0-03: Non-UTF-8 filename (`legacy-\xe9.txt`) MUST fail checkpoint with NON_UTF8_PATH,
  // return `gcInventoryState = 'unknown'`, and be preserved by BOTH `runGc` AND `runGcAsync`!
  {
    const pNonUtf = mkRepo('r10-p003-non-utf8')
    const cfgNonUtf = mkCfg(pNonUtf, 'nu')
    const dbNonUtf = new Store(':memory:')
    const routerNu = new Router(cfgNonUtf)
    const subNu = dbNonUtf.submit(
      requests.run.parse({ key: 'nu-1', repo: 'nu', goal: 'nonutf8', access: 'rw', role: 'core_coder' }),
      routerNu,
    )
    const wNu = allocate(cfgNonUtf.repos.nu, subNu.task, true)
    const [jNu] = dbNonUtf.admit(
      [{ task: subNu.task, work: wNu, facts: resolveFacts(cfgNonUtf.repos.nu, true) }],
      routerNu,
    )
    const rawFilePath = Buffer.concat([
      Buffer.from(wNu.path + '/'),
      Buffer.from('6c65676163792de92e747874', 'hex'),
    ])
    writeFileSync(rawFilePath, 'precious-non-utf8\n')
    privateDir(dir(jNu.attempt))
    assert.throws(() => checkpoint(jNu), /NON_UTF8_PATH/, 'Checkpoint MUST fail on non-UTF-8 filename!')
    assert.equal(computeGitGcInventory(wNu.path).state, 'unknown')
    assert.equal((await computeGitGcInventoryAsync(wNu.path)).state, 'unknown')
    dbNonUtf.finish(jNu, { answer: '', fault: 'task', reason: 'non-utf8' }, cfgNonUtf)
    dbNonUtf.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subNu.run)
    assert.equal(runGc(dbNonUtf, cfgNonUtf, { ttlHours: 168 }).quarantined, 0)
    assert.equal((await runGcAsync(dbNonUtf, cfgNonUtf, { ttlHours: 168 })).quarantined, 0)
    assert.equal(readFileSync(rawFilePath, 'utf8'), 'precious-non-utf8\n')
    dbNonUtf.db.close()
  }

  // P1-01: Copy `cleaning` recovery MUST NOT unlink a replaced/open-FD `.omen-new-*` temp file!
  {
    const pTmp1 = join(root, 'r10-p101-tmp-clean')
    mkdirSync(pTmp1, { recursive: true })
    const destT = join(pTmp1, 'a')
    writeFileSync(destT, 'new-v2\n', { mode: 0o644 })
    chmodSync(destT, 0o644)
    const tmpT = join(pTmp1, '.omen-new-p101')
    writeFileSync(tmpT, 'replaced-foreign-file\n', { mode: 0o644 })
    chmodSync(tmpT, 0o644)
    const txTmpId = 'r10-p101-' + Date.now()
    const txTmpDir = privateDir(join(privateDir(join(state, 'apply-backups')), txTmpId))
    writeFileSync(
      join(txTmpDir, 'manifest.json'),
      JSON.stringify({
        id: txTmpId,
        origin: pTmp1,
        originIdentity: identity(pTmp1),
        copyPath: '/tmp/unused',
        state: 'committed',
        durableBackupDir: join(txTmpDir, 'orig'),
        createdDirs: [],
        entries: [
          {
            path: 'a',
            dest: destT,
            tmp: tmpT,
            bak: null,
            durableOrig: null,
            oldDigest: null,
            oldMode: null,
            oldInode: null,
            oldSize: null,
            oldCtimeNs: null,
            oldMtimeNs: null,
            newDigest: hash(Buffer.from('new-v2\n')),
            newMode: 0o644,
            tmpInode: '0-999999999',
            tmpSize: '7',
            tmpMtimeNs: '1',
            step: 'installed',
          },
        ],
        updated: Date.now(),
      }),
    )
    const fdTmp = openSync(tmpT, 'r+')
    try {
      const recTmp = recoverCopyApplies()
      assert.equal(recTmp.completed, 0)
      assert.ok(recTmp.conflicts >= 1)
      assert.ok(fstatSync(fdTmp).nlink >= 1, 'Replaced temp file with open FD MUST NOT be unlinked!')
      const preservedTmp = destT + '.omen-conflict-' + txTmpId.slice(0, 8)
      assert.equal(readFileSync(preservedTmp, 'utf8'), 'replaced-foreign-file\n')
    } finally {
      closeSync(fdTmp)
    }
  }

  // P1-03: Live GC `runGc()` AND `runGcAsync()` MUST re-verify safety per member AFTER
  // `deletion_committed` via unified `finalizeCommittedMember` — preserving late human writes & open FDs!
  for (const useAsync of [false, true]) {
    const pLate = mkRepo('r10-p103-late-' + (useAsync ? 'async' : 'sync'))
    const cfgLate = mkCfg(pLate, 'lt')
    const dbLate = new Store(':memory:')
    const rLate = runWriter(dbLate, cfgLate, new Router(cfgLate), 'lt', 'lt-1', (wp) => {
      writeFileSync(join(wp, 'src.txt'), 'v1\n')
    })
    dbLate.control({ key: 'acc-lt', target: rLate.run, epoch: 1, op: 'accept' })
    dbLate.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rLate.run)
    if (useAsync) {
      assert.equal((await runGcAsync(dbLate, cfgLate, { ttlHours: 168 })).quarantined, 1)
    } else {
      assert.equal(runGc(dbLate, cfgLate, { ttlHours: 168 }).quarantined, 1)
    }
    const qRow = dbLate.row('SELECT * FROM gc_reclaims WHERE task=?', rLate.task)
    let lateFd = -1
    const origExecLate = dbLate.exec.bind(dbLate)
    dbLate.exec = function (sql, ...args) {
      const out = origExecLate(sql, ...args)
      if (lateFd === -1 && typeof sql === 'string' && sql.includes("state='deletion_committed'")) {
        const target = join(qRow.quarantine_path, 'src.txt')
        lateFd = openSync(target, 'r+')
        writeSync(lateFd, 'late-human-save\n', 0, 'utf8')
        fsyncSync(lateFd)
      }
      return out
    }
    try {
      const gcRes = useAsync
        ? await runGcAsync(dbLate, cfgLate, { ttlHours: 168, quarantineGraceMs: 0 })
        : runGc(dbLate, cfgLate, { ttlHours: 168, quarantineGraceMs: 0 })
      dbLate.exec = origExecLate
      assert.ok(lateFd !== -1, 'Hook MUST have injected write right after deletion_committed!')
      assert.equal(gcRes.worktreesRemoved, 0, 'Post-commit write MUST block live deletion!')
      assert.equal(gcRes.branchesDeleted, 0)
      assert.ok(fstatSync(lateFd).nlink >= 1, 'Open writable file MUST NOT be unlinked!')
      assert.equal(dbLate.row('SELECT state FROM gc_reclaims WHERE id=?', qRow.id).state, 'reconcile')
      assert.equal(dbLate.row('SELECT state FROM gc_batches WHERE id=?', qRow.batch_id).state, 'reconcile')
      assert.ok(readFileSync(join(qRow.quarantine_path, 'src.txt'), 'utf8').startsWith('late-human-save'))
    } finally {
      dbLate.exec = origExecLate
      if (lateFd !== -1) closeSync(lateFd)
      if (existsSync(qRow.quarantine_path)) git(pLate, 'worktree', 'remove', '--force', qRow.quarantine_path)
      dbLate.db.close()
    }
  }

  // P1-04: Replacing tracked directory `dir/` with a symlink to an external directory MUST NOT
  // read or hash files outside the worktree boundary!
  {
    const pSymDir = mkRepo('r10-p104-symdir')
    mkdirSync(join(pSymDir, 'dir'), { recursive: true })
    writeFileSync(join(pSymDir, 'dir/test'), 'tracked-in-repo\n')
    git(pSymDir, 'add', 'dir/test')
    git(pSymDir, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'add dir/test')
    const outsideDir = join(root, 'r10-p104-outside')
    mkdirSync(outsideDir, { recursive: true })
    writeFileSync(join(outsideDir, 'test'), 'external-v1\n')
    const cfgSym = mkCfg(pSymDir, 'sd')
    const dbSym = new Store(':memory:')
    const rSym = runWriter(dbSym, cfgSym, new Router(cfgSym), 'sd', 'sd-1', (wp) => {
      rmSync(join(wp, 'dir'), { recursive: true, force: true })
      symlinkSync(outsideDir, join(wp, 'dir'))
    })
    const inv1 = computeGitGcInventory(rSym.work.path)
    const inv1Async = await computeGitGcInventoryAsync(rSym.work.path)
    assert.equal(inv1.state, 'ready')
    assert.equal(inv1Async.state, 'ready')
    assert.equal(inv1Async.digest, inv1.digest)
    // Mutate external file WITHOUT touching the worktree:
    writeFileSync(join(outsideDir, 'test'), 'external-v2-completely-different\n')
    const inv2 = computeGitGcInventory(rSym.work.path)
    const inv2Async = await computeGitGcInventoryAsync(rSym.work.path)
    assert.equal(inv2.state, 'ready')
    assert.equal(inv2.digest, inv1.digest, 'GC inventory MUST NOT depend on external symlink target contents!')
    assert.equal(inv2Async.digest, inv1.digest)
    dbSym.control({ key: 'acc-sd', target: rSym.run, epoch: 1, op: 'accept' })
    dbSym.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rSym.run)
    assert.equal((await runGcAsync(dbSym, cfgSym, { ttlHours: 168 })).quarantined, 1)
    assert.equal((await runGcAsync(dbSym, cfgSym, { ttlHours: 168, quarantineGraceMs: 0 })).worktreesRemoved, 1)
    assert.equal(readFileSync(join(outsideDir, 'test'), 'utf8'), 'external-v2-completely-different\n')
    dbSym.db.close()
  }

  // P2-01: Persisted `integration_resources` (`vexec-*` & `vidx-*`) MUST be cleaned on SIGKILL recovery & GC!
  {
    const pRes = mkRepo('r10-p201-res-cleanup')
    const cfgRes = mkCfg(pRes, 'rc')
    const dbRes = new Store(':memory:')
    const rRes = runWriter(dbRes, cfgRes, new Router(cfgRes), 'rc', 'rc-1', (wp) => {
      writeFileSync(join(wp, 'r.txt'), 'r\n')
    })
    const tmpRoot = privateDir(join(state, 'tmp'))
    const fakeVexec = join(tmpRoot, 'vexec-crash-' + Date.now())
    const fakeVidx = join(tmpRoot, 'vidx-crash-' + Date.now())
    mkdirSync(fakeVexec, { recursive: true, mode: 0o700 })
    writeFileSync(join(fakeVexec, 'a'), 'snapshot\n')
    writeFileSync(fakeVidx, 'fake-index\n')
    const now10 = Date.now()
    dbRes.exec(
      "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,cleanup_state,created,updated) VALUES('int-res-1',?,1,'verifying','rc',?,?,'active',?,?)",
      rRes.run,
      pRes,
      rRes.work.common,
      now10,
      now10,
    )
    dbRes.exec(
      "INSERT INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,'int-res-1','v-1','verify_exec_dir',?,'active',?,?)",
      fakeVexec,
      identity(fakeVexec),
      now10,
      now10,
    )
    dbRes.exec(
      "INSERT INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,'int-res-1','v-1','verify_index_file',?,'active',?,?)",
      fakeVidx,
      identity(fakeVidx),
      now10,
      now10,
    )
    recoverIntegrations(dbRes, cfgRes)
    assert.equal(existsSync(fakeVexec), false, 'Crashed vexec-* dir MUST be cleaned by recovery!')
    assert.equal(existsSync(fakeVidx), false, 'Crashed vidx-* file MUST be cleaned by recovery!')
    assert.equal(dbRes.row("SELECT cleanup_state FROM integrations WHERE id='int-res-1'").cleanup_state, 'removed')
    assert.equal(
      dbRes.row("SELECT count(*) AS n FROM integration_resources WHERE integration_id='int-res-1' AND cleanup_state='removed'").n,
      2,
    )
    dbRes.db.close()
  }

  // P2-02: `runGcAsync()` on a 2,000-file tracked repository MUST NOT block the event loop
  // (max 1ms timer lag < 80ms across BOTH Cycle 1 and Cycle 2) AND MUST NOT wait on unrelated repos!
  {
    const p2k = mkRepo('r10-p202-2000-files')
    const pOther = mkRepo('r10-p202-unrelated')
    mkdirSync(join(p2k, 'pkg'), { recursive: true })
    for (let i = 0; i < 2000; i++) {
      writeFileSync(join(p2k, 'pkg', 'f' + i + '.txt'), 'line-' + i + '\n')
    }
    git(p2k, 'add', 'pkg')
    git(p2k, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'add 2000 files')
    const cfg2k = mkCfg(p2k, 'big2k')
    const db2k = new Store(':memory:')
    const r2k = runWriter(db2k, cfg2k, new Router(cfg2k), 'big2k', 'big2k-1', (wp) => {
      writeFileSync(join(wp, 'touched.txt'), 'ok\n')
    })
    db2k.control({ key: 'acc-2k', target: r2k.run, epoch: 1, op: 'accept' })
    db2k.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, r2k.run)

    const measureMaxLag = async (fn) => {
      let prev = performance.now()
      let maxGap = 0
      const iv = setInterval(() => {
        const cur = performance.now()
        const g = cur - prev
        if (g > maxGap) maxGap = g
        prev = cur
      }, 1)
      const out = await fn()
      clearInterval(iv)
      return { out, maxGap }
    }

    // Hold git-admin lock on UNRELATED repo while running `runGcAsync` on `big2k` -> MUST complete immediately!
    const otherSharedId = identity(common(pOther))
    let releaseOther
    const otherDone = new Promise((r) => {
      releaseOther = r
    })
    const otherLockPromise = withGitAdminLockAsync(otherSharedId, () => otherDone, 30)
    await new Promise((r) => setTimeout(r, 20))
    try {
      const c1 = await measureMaxLag(() => runGcAsync(db2k, cfg2k, { ttlHours: 168 }))
      assert.equal(c1.out.quarantined, 1)
      assert.equal(
        c1.maxGap < 80,
        true,
        'Cycle 1 runGcAsync max timer lag on 2000 files must be <80ms, got ' + c1.maxGap.toFixed(1) + 'ms',
      )
      const c2 = await measureMaxLag(() =>
        runGcAsync(db2k, cfg2k, { ttlHours: 168, quarantineGraceMs: 0 }),
      )
      assert.equal(c2.out.worktreesRemoved, 1)
      assert.equal(
        c2.maxGap < 80,
        true,
        'Cycle 2 runGcAsync max timer lag on 2000 files must be <80ms, got ' + c2.maxGap.toFixed(1) + 'ms',
      )
    } finally {
      releaseOther()
      await otherLockPromise
      db2k.db.close()
    }
  }
})

test('Round 11 P0-01..03, P1-01..05, P2-01..02: BOM filename preservation, deleted dep non-resurrection, null-identity resource preservation, atomic deletion_committed vs adopt, concurrent GC runs, fresh socket pruning, two-phase CAS prune vs checkpoint, ordinary writer cache overlay, idempotent retry replay, Phase 1 stage/idx ownership', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true'], extraRepo = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify, ...extraRepo }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, reqKey, editFn, outcome = {}) => {
    const sub = db.submit(
      requests.run.parse({ key: reqKey, repo: repoKey, goal: 'w', access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(
      j,
      { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths, ...outcome },
      cfg,
    )
    return { run: sub.run, task: sub.task, work: w, attempt: j.attempt, snap, job: j }
  }

  // P0-01: Leading UTF-8 BOM filename (`\ufefflegacy.txt`) MUST round-trip losslessly (NEVER stripped!)
  {
    const pBom = mkRepo('r11-p001-bom-path')
    const cfgBom = mkCfg(pBom, 'bom')
    const dbBom = new Store(':memory:')
    const rBom = runWriter(dbBom, cfgBom, new Router(cfgBom), 'bom', 'bom-1', (wp) => {
      writeFileSync(join(wp, '\ufefflegacy.txt'), 'important-bom-data\n')
    })
    const changes = JSON.parse(readFileSync(join(dir(rBom.attempt), 'changes'), 'utf8'))
    const bomEntry = changes.find((f) => f.path === '\ufefflegacy.txt')
    assert.ok(bomEntry && !bomEntry.deleted && typeof bomEntry.digest === 'string', 'BOM file MUST be captured intact!')
    const intBom = await integrateRun(dbBom, cfgBom, rBom.run, { configProvider: () => cfgBom })
    assert.equal(intBom.integrated, true, 'Integration of BOM filename must succeed: ' + intBom.reason)
    assert.notEqual(intBom.commit, rBom.work.base, 'Published commit MUST NOT drop BOM file!')
    const treeFiles = decodeStrictUtf8Records(
      gitRaw(pBom, 'ls-tree', '-r', '-z', '--name-only', intBom.commit),
    )
    assert.ok(treeFiles.includes('\ufefflegacy.txt'), 'Published Git tree MUST contain exact BOM filename!')
    const content = gitRaw(pBom, 'cat-file', 'blob', intBom.commit + ':\ufefflegacy.txt').toString('utf8')
    assert.equal(content, 'important-bom-data\n')
    dbBom.db.close()
  }

  // P0-02: Candidate-deleted tracked file under `node_modules/` MUST NEVER be resurrected by host mounts!
  // Both (A) entire dep dir becomes empty in candidate AND (B) another tracked sibling remains!
  for (const keepSibling of [false, true]) {
    const pDel = mkRepo('r11-p002-del-dep-' + (keepSibling ? 'sib' : 'empty'))
    mkdirSync(join(pDel, 'node_modules'), { recursive: true })
    writeFileSync(join(pDel, 'node_modules/obsolete.txt'), 'OK\n')
    if (keepSibling) writeFileSync(join(pDel, 'node_modules/keep.txt'), 'KEEP\n')
    git(pDel, 'add', 'node_modules')
    git(pDel, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'track dep files')
    // Also add an untracked external host dep sibling so merge path is exercised!
    writeFileSync(join(pDel, 'node_modules/ext-dep.txt'), 'EXT\n')

    const cfgDel = mkCfg(pDel, 'del', ['grep', '-q', 'OK', 'node_modules/obsolete.txt'])
    const dbDel = new Store(':memory:')
    const rDel = runWriter(dbDel, cfgDel, new Router(cfgDel), 'del', 'del-1', (wp) => {
      rmSync(join(wp, 'node_modules/obsolete.txt'))
    })
    const resDel = await integrateRun(dbDel, cfgDel, rDel.run, { configProvider: () => cfgDel })
    assert.equal(
      resDel.verified,
      false,
      'Deleted tracked dep file MUST NOT be resurrected from host (keepSibling=' + keepSibling + ')!',
    )
    assert.equal(resDel.integrated, false)
    dbDel.db.close()
  }

  // P0-03: Resource persisted as `planned` with `resource_identity IS NULL` (SIGKILL before identity
  // capture) MUST NEVER delete an existing directory (especially a replaced dir with a new inode)!
  {
    const pNull = mkRepo('r11-p003-null-id')
    const cfgNull = mkCfg(pNull, 'nullid')
    const dbNull = new Store(':memory:')
    const rNull = runWriter(dbNull, cfgNull, new Router(cfgNull), 'nullid', 'nullid-1', (wp) => {
      writeFileSync(join(wp, 'x.txt'), 'x\n')
    })
    const tmpRoot = privateDir(join(state, 'tmp'))
    const replacedDir = join(tmpRoot, 'vexec-null-id-' + Date.now())
    mkdirSync(replacedDir, { recursive: true, mode: 0o700 })
    writeFileSync(join(replacedDir, 'precious.txt'), 'do-not-delete\n')
    const now11 = Date.now()
    dbNull.exec(
      "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,cleanup_state,created,updated) VALUES('int-null-1',?,1,'verifying','nullid',?,?,'active',?,?)",
      rNull.run,
      pNull,
      rNull.work.common,
      now11,
      now11,
    )
    dbNull.exec(
      "INSERT INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,'int-null-1','v-null','verify_exec_dir',NULL,'planned',?,?)",
      replacedDir,
      now11,
      now11,
    )
    recoverIntegrations(dbNull, cfgNull)
    assert.equal(existsSync(join(replacedDir, 'precious.txt')), true, 'Null-identity dir MUST NEVER be deleted!')
    assert.equal(
      dbNull.row("SELECT cleanup_state FROM integration_resources WHERE path=?", replacedDir).cleanup_state,
      'preserved',
    )
    assert.equal(
      dbNull.row("SELECT cleanup_state FROM integrations WHERE id='int-null-1'").cleanup_state,
      'preserved',
    )
    // Also verify GC Step 2B preserves null-identity `planned` resources on already-failed integrations!
    const replacedDir2 = join(tmpRoot, 'stage-null-id-' + Date.now())
    mkdirSync(replacedDir2, { recursive: true, mode: 0o700 })
    writeFileSync(join(replacedDir2, 'keep.txt'), 'keep\n')
    dbNull.exec(
      "INSERT INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,'int-null-1','','candidate_stage_dir',NULL,'planned',?,?)",
      replacedDir2,
      now11,
      now11,
    )
    await runGcAsync(dbNull, cfgNull, { ttlHours: 168 })
    assert.equal(existsSync(join(replacedDir2, 'keep.txt')), true, 'GC MUST NOT delete null-identity planned resource!')
    assert.equal(
      dbNull.row("SELECT cleanup_state FROM integration_resources WHERE path=?", replacedDir2).cleanup_state,
      'preserved',
    )
    rmSync(replacedDir, { recursive: true, force: true })
    rmSync(replacedDir2, { recursive: true, force: true })
    dbNull.db.close()
  }

  // P1-01: Concurrent `Store.control({ op: 'adopt' })` AFTER `all_verified` MUST block conditional
  // `deletion_committed` and restore the quarantined workspace instead of deleting it!
  {
    const pAdopt = mkRepo('r11-p101-adopt-race')
    const cfgAdopt = mkCfg(pAdopt, 'adopt')
    const dbAdopt = new Store(':memory:')
    const rAdopt = runWriter(dbAdopt, cfgAdopt, new Router(cfgAdopt), 'adopt', 'adopt-1', (wp) => {
      writeFileSync(join(wp, 'important.txt'), 'survive\n')
    })
    dbAdopt.control({ key: 'acc-adopt', target: rAdopt.run, epoch: 1, op: 'accept' })
    dbAdopt.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rAdopt.run)
    const c1 = await runGcAsync(dbAdopt, cfgAdopt, { ttlHours: 168 })
    assert.equal(c1.quarantined, 1)

    // Hook `dbAdopt.exec` to fire real `adopt` right after `all_verified` commits!
    const origExec = dbAdopt.exec.bind(dbAdopt)
    let adoptedDuringWindow = false
    dbAdopt.exec = (sql, ...args) => {
      const out = origExec(sql, ...args)
      if (!adoptedDuringWindow && typeof sql === 'string' && sql.includes("state='all_verified'")) {
        adoptedDuringWindow = true
        setImmediate(() => {
          dbAdopt.control({ key: 'adopt-live-1', target: rAdopt.run, epoch: 1, op: 'adopt' })
        })
      }
      return out
    }
    try {
      const c2 = await runGcAsync(dbAdopt, cfgAdopt, { ttlHours: 168, quarantineGraceMs: 0 })
      assert.equal(adoptedDuringWindow, true, 'Adopt hook MUST have fired right after all_verified!')
      assert.equal(c2.worktreesRemoved, 0, 'Adopted run workspace MUST NOT be deleted!')
      assert.equal(c2.branchesDeleted, 0)
      assert.equal(dbAdopt.row('SELECT epoch FROM runs WHERE id=?', rAdopt.run).epoch, 2)
      assert.equal(existsSync(join(rAdopt.work.path, 'important.txt')), true, 'Adopted workspace MUST be restored!')
      assert.equal(
        dbAdopt.row('SELECT state FROM gc_batches WHERE run=?', rAdopt.run).state,
        'aborted',
      )
    } finally {
      dbAdopt.exec = origExec
      dbAdopt.db.close()
    }
  }

  // P1-02: Concurrent `Promise.all([runGcAsync(...), runGcAsync(...)])` on the SAME quarantined batch
  // MUST cleanly complete ONCE without flipping batch to `aborted` or member to `reconcile`!
  {
    const pConc = mkRepo('r11-p102-concurrent-gc')
    const cfgConc = mkCfg(pConc, 'conc')
    const dbConc = new Store(':memory:')
    const rConc = runWriter(dbConc, cfgConc, new Router(cfgConc), 'conc', 'conc-1', (wp) => {
      writeFileSync(join(wp, 'c.txt'), 'c\n')
    })
    dbConc.control({ key: 'acc-conc', target: rConc.run, epoch: 1, op: 'accept' })
    dbConc.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rConc.run)
    assert.equal((await runGcAsync(dbConc, cfgConc, { ttlHours: 168 })).quarantined, 1)

    const [g1, g2] = await Promise.all([
      runGcAsync(dbConc, cfgConc, { ttlHours: 168, quarantineGraceMs: 0 }),
      runGcAsync(dbConc, cfgConc, { ttlHours: 168, quarantineGraceMs: 0 }),
    ])
    assert.equal(g1.worktreesRemoved + g2.worktreesRemoved, 1, 'Exactly one GC removes the worktree!')
    assert.equal(g1.branchesDeleted + g2.branchesDeleted, 1)
    assert.equal(
      dbConc.row('SELECT state FROM gc_batches WHERE run=?', rConc.run).state,
      'completed',
      'Completed batch MUST NOT be corrupted to aborted!',
    )
    assert.equal(
      dbConc.row('SELECT state FROM gc_reclaims WHERE task=?', rConc.task).state,
      'released',
      'Released member MUST NOT be corrupted to reconcile!',
    )
    dbConc.db.close()
  }

  // P1-03: Async GC MUST NOT delete a newly-created `starting` Host's live Unix socket!
  {
    const pSock = mkRepo('r11-p103-live-sock')
    const cfgSock = mkCfg(pSock, 'sock')
    const dbSock = new Store(':memory:')
    const rSock = runWriter(dbSock, cfgSock, new Router(cfgSock), 'sock', 'sock-1', (wp) => {
      writeFileSync(join(wp, 's.txt'), 's\n')
    })
    dbSock.control({ key: 'acc-sock', target: rSock.run, epoch: 1, op: 'accept' })
    dbSock.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rSock.run)

    const newHostId = '11111111-2222-4333-8444-555555555555'
    const sockPath = join(state, 'h-' + newHostId + '.sock')
    const srv = createNetServer()
    // Register & start listening on socket midway during `runGcAsync` (after GC starts)!
    let createdMidGc = false
    const origRows = dbSock.rows.bind(dbSock)
    dbSock.rows = (sql, ...args) => {
      if (!createdMidGc && typeof sql === 'string' && sql.includes('FROM integration_resources')) {
        createdMidGc = true
        dbSock.exec(
          "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created) VALUES(?,'dom','starting',1,100,0,0,?)",
          newHostId,
          Date.now(),
        )
        srv.listen(sockPath)
      }
      return origRows(sql, ...args)
    }
    try {
      const gcRes = await runGcAsync(dbSock, cfgSock, { ttlHours: 168 })
      assert.equal(createdMidGc, true)
      assert.equal(gcRes.socketsRemoved, 0, 'Active starting host socket MUST NOT be deleted!')
      assert.equal(existsSync(sockPath), true, 'Live Unix socket file MUST survive GC!')
    } finally {
      dbSock.rows = origRows
      await new Promise((r) => srv.close(() => r()))
      unlinkSyncSafe(sockPath)
      dbSock.db.close()
    }
  }

  // P1-04: `--prune-objects` concurrent with `checkpoint()` reusing an old unreferenced CAS digest
  // MUST preserve the object so `integrateRun()` succeeds!
  {
    const pCas = mkRepo('r11-p104-cas-race')
    const cfgCas = mkCfg(pCas, 'cas')
    const casDbPath = join(state, 'omen.db')
    const dbCas = new Store(casDbPath)
    const objDir = privateDir(join(state, 'objects'))
    const payload = Buffer.from('reused-cas-payload-round11\n')
    const reusedDigest = hash(payload)
    const objFile = join(objDir, reusedDigest)
    writeFileSync(objFile, payload)
    const oldSec = Math.floor((Date.now() - 200 * 3600 * 1000) / 1000)
    utimesSync(objFile, oldSec, oldSec)

    const routerCas = new Router(cfgCas)
    const subCas = dbCas.submit(
      requests.run.parse({ key: 'cas-1', repo: 'cas', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCas,
    )
    const wCas = allocate(cfgCas.repos['cas'], subCas.task, true)
    const [jCas] = dbCas.admit(
      [{ task: subCas.task, work: wCas, facts: resolveFacts(cfgCas.repos['cas'], true) }],
      routerCas,
    )
    writeFileSync(join(wCas.path, 'b'), payload)
    privateDir(dir(jCas.attempt))

    // Hook `dbCas.exec`: fire real `checkpoint(jCas)` + `dbCas.finish()` RIGHT AFTER GC marks `pending_delete`!
    const origExecCas = dbCas.exec.bind(dbCas)
    let checkpointFiredMidPrune = false
    dbCas.exec = (sql, ...args) => {
      const out = origExecCas(sql, ...args)
      if (
        !checkpointFiredMidPrune &&
        typeof sql === 'string' &&
        sql.includes("SET state='pending_delete'") &&
        out.changes === 1
      ) {
        checkpointFiredMidPrune = true
        const snap = checkpoint(jCas)
        dbCas.finish(
          jCas,
          { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths },
          cfgCas,
        )
      }
      return out
    }
    try {
      const gcCas = await runGcAsync(dbCas, cfgCas, { ttlHours: 168, pruneObjects: true })
      assert.equal(checkpointFiredMidPrune, true, 'checkpoint MUST have fired after pending_delete mark!')
      assert.equal(gcCas.objectsRemoved, 0, 'Newly-referenced CAS object MUST NOT be deleted!')
      assert.equal(existsSync(objFile), true, 'CAS object file MUST still exist on disk!')
      const intCas = await integrateRun(dbCas, cfgCas, subCas.run, { configProvider: () => cfgCas })
      assert.equal(intCas.integrated, true, 'Integration using reused CAS object MUST succeed: ' + intCas.reason)
    } finally {
      dbCas.exec = origExecCas
      dbCas.db.close()
    }
  }

  // P1-05: Ordinary Git Writer `sandbox()` MUST NOT shadow tracked `node_modules/.cache/checked`
  // with `--tmpfs /work/node_modules/.cache`, AND enumeration failure MUST throw `MOUNT_PREPARE_FAILED`!
  {
    const pCache = mkRepo('r11-p105-writer-cache')
    mkdirSync(join(pCache, 'node_modules/.cache'), { recursive: true })
    writeFileSync(join(pCache, 'node_modules/.cache/checked'), 'TRACKED_CACHE\n')
    git(pCache, 'add', '-f', 'node_modules/.cache/checked')
    git(pCache, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'track cache file')
    const cfgCache = mkCfg(pCache, 'cache', ['test', '-f', 'node_modules/.cache/checked'])
    const dbCache = new Store(':memory:')
    const routerCache = new Router(cfgCache)
    const subCache = dbCache.submit(
      requests.run.parse({ key: 'cache-1', repo: 'cache', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCache,
    )
    const wCache = allocate(cfgCache.repos['cache'], subCache.task, true)
    const [jCache] = dbCache.admit(
      [{ task: subCache.task, work: wCache, facts: resolveFacts(cfgCache.repos['cache'], true) }],
      routerCache,
    )
    const args = sandbox(jCache, true)
    let hasCacheTmpfs = false
    for (let i = 0; i + 1 < args.length; i++) {
      if (args[i] === '--tmpfs' && args[i + 1] === '/work/node_modules/.cache') {
        hasCacheTmpfs = true
      }
    }
    assert.equal(hasCacheTmpfs, false, 'Ordinary Git Writer MUST NOT overlay --tmpfs over tracked node_modules/.cache!')
    // Also verify real `execute()` succeeds inside bwrap (tracked file is visible, exit 0)!
    privateDir(dir(jCache.attempt))
    const verified = await execute(jCache, true, new AbortController().signal)
    assert.equal(verified.verified, true, 'bwrap verifier MUST see tracked node_modules/.cache/checked: ' + verified.reason)
    // Inject raw non-UTF-8 filename directly with Buffer path:
    writeFileSync(Buffer.concat([Buffer.from(wCache.path + '/node_modules/'), Buffer.from([0x62, 0xe9, 0x2e, 0x74, 0x78, 0x74])]), 'x')
    assert.throws(
      () => sandbox(jCache, true),
      /MOUNT_PREPARE_FAILED/,
      'Git enumeration failure in sandbox() MUST throw explicit MOUNT_PREPARE_FAILED!',
    )
    dbCache.db.close()
  }

  // P2-01: Replaying a completed `retry` idempotency key K MUST return cached response WITHOUT
  // restoring quarantined workspace or aborting a newer GC batch!
  {
    const pRep = mkRepo('r11-p201-retry-replay')
    const cfgRep = mkCfg(pRep, 'rep')
    const dbRep = new Store(':memory:')
    const rRep = runWriter(
      dbRep,
      cfgRep,
      new Router(cfgRep),
      'rep',
      'rep-1',
      (wp) => writeFileSync(join(wp, 'f.txt'), 'v1\n'),
      { verified: false, fault: 'task', reason: 'fail-1' },
    )
    // First retry with key K succeeds:
    const req1 = { key: 'retry-K', target: rRep.run, epoch: 1, op: 'retry' }
    const slot1 = dbRep.reserveRequest('control:retry-K', req1)
    assert.equal(slot1.reserved, true)
    await restoreQuarantinedForRetryAsync(dbRep, req1.target, req1.epoch)
    const res1 = dbRep.control(req1, { key: 'control:retry-K', digest: slot1.digest })
    assert.equal(res1.op, 'retry')

    // Task fails again and gets quarantined in a NEW GC batch:
    const [j2] = dbRep.admit(
      [{ task: rRep.task, work: rRep.work, facts: resolveFacts(cfgRep.repos['rep'], true) }],
      new Router(cfgRep),
    )
    privateDir(dir(j2.attempt))
    const snap2 = checkpoint(j2)
    dbRep.finish(
      j2,
      { answer: 'fail2', verified: false, fault: 'task', reason: 'fail-2', checkpoint: snap2.digest, changes: snap2.paths },
      cfgRep,
    )
    dbRep.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rRep.run)
    const qRes = await runGcAsync(dbRep, cfgRep, { ttlHours: 168 })
    assert.equal(qRes.quarantined, 1)
    assert.equal(existsSync(rRep.work.path), false)
    const batchBefore = dbRep.row("SELECT id, state FROM gc_batches WHERE run=? ORDER BY created DESC LIMIT 1", rRep.run)
    assert.equal(batchBefore.state, 'quarantined')

    // Replay EXACT same key K (both via scheduler `reserveRequest` flow AND direct `db.control`!):
    const slotReplay = dbRep.reserveRequest('control:retry-K', req1)
    assert.ok('cached' in slotReplay, 'Replayed key K MUST return cached slot BEFORE restore!')
    assert.deepEqual(slotReplay.cached, res1)
    const directReplay = dbRep.control(req1)
    assert.deepEqual(directReplay, res1)
    assert.equal(existsSync(rRep.work.path), false, 'Replayed retry MUST NOT restore quarantined workspace!')
    assert.equal(
      dbRep.row('SELECT state FROM gc_batches WHERE id=?', batchBefore.id).state,
      'quarantined',
      'Replayed retry MUST NOT abort newer GC batch!',
    )
    dbRep.db.close()
  }

  // P2-02: Phase 1 `candidate_stage_dir` (`stage-*`) and `candidate_index_file` (`idx-*`) MUST be
  // persisted in `integration_resources` with identities and cleaned on crash recovery & GC!
  {
    const pP1 = mkRepo('r11-p202-phase1-res')
    const cfgP1 = mkCfg(pP1, 'p1res')
    const dbP1 = new Store(':memory:')
    const rP1 = runWriter(dbP1, cfgP1, new Router(cfgP1), 'p1res', 'p1res-1', (wp) => {
      writeFileSync(join(wp, 'p1.txt'), 'phase1\n')
    })
    const tmpRoot = privateDir(join(state, 'tmp'))
    const fakeStage = join(tmpRoot, 'stage-crash-' + Date.now())
    const fakeIdx = join(tmpRoot, 'idx-crash-' + Date.now())
    mkdirSync(fakeStage, { recursive: true, mode: 0o700 })
    writeFileSync(join(fakeStage, 'p1.txt'), 'phase1\n')
    writeFileSync(fakeIdx, 'fake-idx\n')
    const nowP1 = Date.now()
    dbP1.exec(
      "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,cleanup_state,created,updated) VALUES('int-p1-1',?,1,'preparing','p1res',?,?,'active',?,?)",
      rP1.run,
      pP1,
      rP1.work.common,
      nowP1,
      nowP1,
    )
    dbP1.exec(
      "INSERT INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,'int-p1-1','','candidate_stage_dir',?,'active',?,?)",
      fakeStage,
      identity(fakeStage),
      nowP1,
      nowP1,
    )
    dbP1.exec(
      "INSERT INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,'int-p1-1','','candidate_index_file',?,'active',?,?)",
      fakeIdx,
      identity(fakeIdx),
      nowP1,
      nowP1,
    )
    recoverIntegrations(dbP1, cfgP1)
    assert.equal(existsSync(fakeStage), false, 'Crashed Phase 1 stage-* MUST be cleaned by recovery!')
    assert.equal(existsSync(fakeIdx), false, 'Crashed Phase 1 idx-* MUST be cleaned by recovery!')
    assert.equal(dbP1.row("SELECT cleanup_state FROM integrations WHERE id='int-p1-1'").cleanup_state, 'removed')
    // Also verify a live integration registers & cleans Phase 1 + Phase 2 resources cleanly (0 leftovers)!
    const intP1 = await integrateRun(dbP1, cfgP1, rP1.run, { configProvider: () => cfgP1 })
    assert.equal(intP1.integrated, true)
    const kinds = dbP1
      .rows(
        'SELECT resource_kind, cleanup_state, resource_identity FROM integration_resources WHERE integration_id=?',
        intP1.integrationId,
      )
    assert.ok(kinds.some((k) => k.resource_kind === 'candidate_stage_dir' && k.cleanup_state === 'removed' && k.resource_identity))
    assert.ok(kinds.some((k) => k.resource_kind === 'candidate_index_dir' && k.cleanup_state === 'removed' && k.resource_identity))
    assert.ok(kinds.some((k) => k.resource_kind === 'verify_exec_dir' && k.cleanup_state === 'removed' && k.resource_identity))
    assert.ok(kinds.some((k) => k.resource_kind === 'verify_index_dir' && k.cleanup_state === 'removed' && k.resource_identity))
    // F4: Crash-leftover `index.lock` inside `candidate_index_dir` (`idx-*`) is cleaned atomically with stable dir identity!
    const fakeIdxDir = join(tmpRoot, 'idx-dir-crash-' + Date.now())
    mkdirSync(fakeIdxDir, { recursive: true, mode: 0o700 })
    writeFileSync(join(fakeIdxDir, 'index'), 'idx\n')
    writeFileSync(join(fakeIdxDir, 'index.lock'), 'lock\n')
    dbP1.exec(
      "INSERT INTO integrations(id,run,epoch,state,repo_key,repo_path,repo_common,cleanup_state,created,updated) VALUES('int-p1-dir',?,1,'preparing','p1res',?,?,'active',?,?)",
      rP1.run,
      pP1,
      rP1.work.common,
      nowP1,
      nowP1,
    )
    dbP1.exec(
      "INSERT INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,'int-p1-dir','','candidate_index_dir',?,'active',?,?)",
      fakeIdxDir,
      identity(fakeIdxDir),
      nowP1,
      nowP1,
    )
    recoverIntegrations(dbP1, cfgP1)
    assert.equal(existsSync(fakeIdxDir), false, 'Crashed candidate_index_dir + index.lock MUST be cleaned!')
    dbP1.db.close()
  }

  // Opus 5.5 Co-Review F1, F2, F3:
  // (F1) Retry concurrent with active GC Cycle 2 throws retryable WORKSPACE_RECLAIM_BUSY (never corrupts member to reconcile)!
  {
    const pF1 = mkRepo('r11-f1-retry-vs-gc')
    const cfgF1 = mkCfg(pF1, 'f1')
    const dbF1 = new Store(':memory:')
    const rF1 = runWriter(
      dbF1,
      cfgF1,
      new Router(cfgF1),
      'f1',
      'f1-1',
      (wp) => writeFileSync(join(wp, 'f1.txt'), 'v1\n'),
      { verified: false, fault: 'task', reason: 'fail' },
    )
    dbF1.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, rF1.run)
    assert.equal((await runGcAsync(dbF1, cfgF1, { ttlHours: 168 })).quarantined, 1)

    const origExecF1 = dbF1.exec.bind(dbF1)
    let retryErr = null
    let hookFired = false
    dbF1.exec = (sql, ...args) => {
      const out = origExecF1(sql, ...args)
      if (!hookFired && typeof sql === 'string' && sql.includes("state='all_verified'")) {
        hookFired = true
        void restoreQuarantinedForRetryAsync(dbF1, rF1.run, 1).catch((e) => {
          retryErr = e
        })
      }
      return out
    }
    try {
      const c2 = await runGcAsync(dbF1, cfgF1, { ttlHours: 168, quarantineGraceMs: 0 })
      await new Promise((r) => setImmediate(r))
      assert.equal(hookFired, true)
      assert.ok(retryErr && /WORKSPACE_RECLAIM_BUSY/.test(String(retryErr)), 'Concurrent retry MUST get WORKSPACE_RECLAIM_BUSY, got: ' + String(retryErr))
      assert.equal(c2.worktreesRemoved, 1)
      assert.equal(dbF1.row('SELECT state FROM gc_reclaims WHERE task=?', rF1.task).state, 'released')
    } finally {
      dbF1.exec = origExecF1
      dbF1.db.close()
    }
  }

  // (F2) Concurrent `retry` during failed Reader run Step 1B artifact cleanup MUST NOT delete new live attempt dir!
  {
    const pF2 = mkRepo('r11-f2-reader-retry-rm')
    const cfgF2 = mkCfg(pF2, 'f2')
    const dbF2 = new Store(':memory:')
    const routerF2 = new Router(cfgF2)
    const subF2 = dbF2.submit(
      requests.run.parse({ key: 'f2-1', repo: 'f2', goal: 'read', access: 'ro', role: 'core_coder' }),
      routerF2,
    )
    const [jOld] = dbF2.admit(
      [{ task: subF2.task, work: { kind: 'reader', writer: false, path: pF2, identity: identity(pF2) }, facts: resolveFacts(cfgF2.repos['f2'], false) }],
      routerF2,
    )
    privateDir(dir(jOld.attempt))
    writeFileSync(join(dir(jOld.attempt), 'answer'), 'old\n')
    dbF2.finish(jOld, { answer: '', verified: false, fault: 'task', reason: 'fail-old' }, cfgF2)
    dbF2.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subF2.run)

    // Hook `tx` (right after first attempt's `verifyRunSafeForArtifactCleanupTx` commits) to simulate concurrent retry admitting new live attempt!
    const origTx = dbF2.tx.bind(dbF2)
    let newAttemptId = null
    dbF2.tx = (fn) => {
      const res = origTx(fn)
      if (!newAttemptId && res === true) {
        dbF2.tx = origTx
        dbF2.control({ key: 'f2-retry-live', target: subF2.run, epoch: 1, op: 'retry' })
        const [jNew] = dbF2.admit(
          [{ task: subF2.task, work: { kind: 'reader', writer: false, path: pF2, identity: identity(pF2) }, facts: resolveFacts(cfgF2.repos['f2'], false) }],
          routerF2,
        )
        newAttemptId = jNew.attempt
        privateDir(dir(newAttemptId))
        writeFileSync(join(dir(newAttemptId), 'job'), '{"live":true}')
      }
      return res
    }
    try {
      await runGcAsync(dbF2, cfgF2, { ttlHours: 168 })
      assert.ok(newAttemptId, 'Retry hook MUST have admitted new live attempt!')
      assert.equal(existsSync(join(dir(newAttemptId), 'job')), true, 'Live attempt dir admitted during GC MUST survive!')
    } finally {
      dbF2.tx = origTx
      dbF2.db.close()
    }
  }

  // (F3) Ordinary Git Writer MUST NOT mount unignored non-existent host file sibling as 0-byte stub into worktree!
  {
    const pF3 = mkRepo('r11-f3-writer-stub')
    mkdirSync(join(pF3, 'vendor'), { recursive: true })
    writeFileSync(join(pF3, 'vendor/keep.txt'), 'KEEP\n')
    git(pF3, 'add', 'vendor/keep.txt')
    git(pF3, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'track vendor keep')
    // Unignored, untracked host sibling file:
    writeFileSync(join(pF3, 'vendor/extra.js'), 'HOST_EXTRA\n')
    const cfgF3 = mkCfg(pF3, 'f3', ['true'], { deps: ['vendor'] })
    const dbF3 = new Store(':memory:')
    const routerF3 = new Router(cfgF3)
    const subF3 = dbF3.submit(
      requests.run.parse({ key: 'f3-1', repo: 'f3', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerF3,
    )
    const wF3 = allocate(cfgF3.repos['f3'], subF3.task, true)
    const [jF3] = dbF3.admit(
      [{ task: subF3.task, work: wF3, facts: resolveFacts(cfgF3.repos['f3'], true) }],
      routerF3,
    )
    const writerArgs = sandbox(jF3, false)
    assert.equal(
      writerArgs.includes('/work/vendor/extra.js'),
      false,
      'Writer sandbox MUST NOT bind unignored non-existent file sibling that leaves 0-byte stub in worktree!',
    )
    dbF3.db.close()
  }
})

test('Round 12 P0-01..03, P1-01..04, P2-01: Copy non-UTF-8 collision protection, CAS staging tamper verification, exclusive mkdir resource ownership, Writer test & linked Reader non-polluting dep overlays, Copy Reader isolated dep view, socket type check, self-healing corrupt CAS reuse, cas_pending SIGKILL cleanup', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true'], extraRepo = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify, ...extraRepo }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, reqKey, editFn, outcome = {}) => {
    const sub = db.submit(
      requests.run.parse({ key: reqKey, repo: repoKey, goal: 'w', access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(
      j,
      { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths, ...outcome },
      cfg,
    )
    return { run: sub.run, task: sub.task, work: w, attempt: j.attempt, snap, job: j }
  }

  // P0-01: Copy workspace with both valid UTF-8 `U+FFFD` (`EF BF BD`) AND raw invalid byte `E9`
  // MUST fail checkpoint with `NON_UTF8_PATH`, report `unknown` inventory, and NEVER be auto-deleted by GC!
  {
    const pCopy = join(root, 'r12-p001-copy-utf8')
    mkdirSync(pCopy, { recursive: true })
    writeFileSync(join(pCopy, 'hello.txt'), 'hi\n')
    const cfgCopy = mkCfg(pCopy, 'cp1')
    const dbCopy = new Store(':memory:')
    const routerCopy = new Router(cfgCopy)
    const subCopy = dbCopy.submit(
      requests.run.parse({ key: 'cp-utf8-1', repo: 'cp1', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCopy,
    )
    const wCopy = allocateCopy(cfgCopy.repos['cp1'], subCopy.task)
    const [jCopy] = dbCopy.admit(
      [{ task: subCopy.task, work: wCopy, facts: resolveFacts(cfgCopy.repos['cp1'], true) }],
      routerCopy,
    )
    // File A: valid UTF-8 EF BF BD (replacement char), File B: raw non-UTF-8 byte E9
    const pathA = Buffer.concat([Buffer.from(wCopy.path + '/report-'), Buffer.from([0xef, 0xbf, 0xbd]), Buffer.from('.txt')])
    const pathB = Buffer.concat([Buffer.from(wCopy.path + '/report-'), Buffer.from([0xe9]), Buffer.from('.txt')])
    writeFileSync(pathA, 'valid display name')
    writeFileSync(pathB, 'independent data')
    assert.throws(() => copySnapshot(wCopy), /NON_UTF8_PATH/, 'Copy snapshot MUST reject non-UTF-8 filename!')
    assert.throws(() => copyCheckpoint(jCopy), /NON_UTF8_PATH/, 'Copy checkpoint MUST reject non-UTF-8 filename!')
    assert.equal(computeCopyGcInventory(wCopy.path).state, 'unknown')
    assert.equal((await computeCopyGcInventoryAsync(wCopy.path)).state, 'unknown')
    // Even if task finishes failed and ages past TTL, GC MUST preserve the workspace!
    dbCopy.finish(jCopy, { answer: 'fail', verified: false, fault: 'task', reason: 'fail' }, cfgCopy)
    dbCopy.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subCopy.run)
    const gcCopy = await runGcAsync(dbCopy, cfgCopy, { ttlHours: 168, quarantineGraceMs: 0 })
    assert.equal(gcCopy.quarantined, 0)
    assert.equal(gcCopy.copiesRemoved, 0)
    assert.equal(readFileSync(pathB, 'utf8'), 'independent data')
    dbCopy.db.close()
  }

  // P0-02: Tampering with `stage-*` file before `git hash-object --stdin-paths` MUST be caught
  // cryptographically (`STAGING_TAMPER_DETECTED`), refuse integration, and preserve `stage-*` evidence!
  {
    const pStg = mkRepo('r12-p002-stage-tamper')
    const cfgStg = mkCfg(pStg, 'stg')
    const dbStg = new Store(':memory:')
    const rStg = runWriter(dbStg, cfgStg, new Router(cfgStg), 'stg', 'stg-1', (wp) => {
      writeFileSync(join(wp, 'b'), 'from-omen\n')
    })
    // Wait until `stageDir` has `b` written (hook `dbStg.exec` on `candidate_index_dir` active -> watch for stage/b)
    // Actually hook `dbStg.exec` when `candidate_stage_dir` becomes `active`, then poll microtask until `b` is written
    // right before `hash-object`: simpler — replace `stageDir/b` via `dbStg.exec` hook or watch `stageDir`!
    // Even cleaner: use a tiny `fs.watch` on `stageDir` as soon as `candidate_stage_dir` becomes `active`!
    let watchedStage = null
    let tampered = false
    const origExecStg = dbStg.exec.bind(dbStg)
    dbStg.exec = (sql, ...args) => {
      const out = origExecStg(sql, ...args)
      if (
        !watchedStage &&
        typeof sql === 'string' &&
        sql.includes('SET resource_identity=?,cleanup_state=?') &&
        typeof args[3] === 'string' &&
        args[3].includes('/stage-')
      ) {
        watchedStage = args[3]
        // Synchronously pre-create `b` or intercept right before `git check-attr`/`hash-object` via a tiny polling timer:
        const iv = setInterval(() => {
          const bf = join(watchedStage, 'b')
          if (!tampered && existsSync(bf)) {
            try {
              if (readFileSync(bf, 'utf8') === 'from-omen\n') {
                writeFileSync(bf, 'draft-tampered\n')
                tampered = true
                clearInterval(iv)
              }
            } catch {}
          }
        }, 1)
        iv.unref()
      }
      return out
    }
    try {
      let caughtErr = null
      try {
        await integrateRun(dbStg, cfgStg, rStg.run, { configProvider: () => cfgStg })
      } catch (e) {
        caughtErr = e
      }
      if (!tampered) {
        const rStg2 = runWriter(dbStg, cfgStg, new Router(cfgStg), 'stg', 'stg-2', (wp) => {
          for (let i = 0; i < 40; i++) writeFileSync(join(wp, 'f' + i + '.txt'), 'from-omen-' + i + '\n')
          writeFileSync(join(wp, 'b'), 'from-omen\n')
        })
        watchedStage = null
        caughtErr = null
        try {
          await integrateRun(dbStg, cfgStg, rStg2.run, { configProvider: () => cfgStg })
        } catch (e) {
          caughtErr = e
        }
      }
      assert.equal(tampered, true, 'Staging tamper hook MUST have modified stageDir/b before hash-object!')
      assert.ok(caughtErr && /STAGING_TAMPER_DETECTED/.test(String(caughtErr)), 'Tampered staging MUST reject with STAGING_TAMPER_DETECTED, got: ' + String(caughtErr))
      assert.equal(existsSync(watchedStage), true, 'Tampered stageDir MUST be preserved as evidence!')
      rmSync(watchedStage, { recursive: true, force: true })
    } finally {
      dbStg.exec = origExecStg
      dbStg.db.close()
    }
  }

  // P0-03: Pre-existing directory at planned `stage-*` path BEFORE exclusive `mkdir` MUST NOT be
  // claimed or deleted (`RESOURCE_COLLISION`, original file survives, row stays `preserved` with NULL identity)!
  {
    const pEx = mkRepo('r12-p003-exclusive-mkdir')
    const cfgEx = mkCfg(pEx, 'ex')
    const dbEx = new Store(':memory:')
    const rEx = runWriter(dbEx, cfgEx, new Router(cfgEx), 'ex', 'ex-1', (wp) => {
      writeFileSync(join(wp, 'x.txt'), 'ok\n')
    })
    let hijackedPath = null
    const origExecEx = dbEx.exec.bind(dbEx)
    dbEx.exec = (sql, ...args) => {
      const out = origExecEx(sql, ...args)
      if (!hijackedPath && typeof sql === 'string' && sql.includes("'candidate_stage_dir',NULL,'planned'")) {
        hijackedPath = args[0]
        mkdirSync(hijackedPath, { recursive: false, mode: 0o700 })
        writeFileSync(join(hijackedPath, 'independent.txt'), 'preexisting-user-data\n')
      }
      return out
    }
    try {
      await assert.rejects(
        () => integrateRun(dbEx, cfgEx, rEx.run, { configProvider: () => cfgEx }),
        /RESOURCE_COLLISION/,
        'Pre-existing directory collision MUST reject with RESOURCE_COLLISION!',
      )
      assert.ok(hijackedPath)
      assert.equal(
        readFileSync(join(hijackedPath, 'independent.txt'), 'utf8'),
        'preexisting-user-data\n',
        'Pre-existing directory MUST NEVER be deleted!',
      )
      const rowEx = dbEx.row('SELECT resource_identity, cleanup_state FROM integration_resources WHERE path=?', hijackedPath)
      assert.equal(rowEx.resource_identity, null, 'Collided pre-existing dir MUST NOT have identity claimed!')
      assert.equal(rowEx.cleanup_state, 'preserved')
      // Subsequent recovery & GC must STILL preserve it!
      recoverIntegrations(dbEx, cfgEx)
      await runGcAsync(dbEx, cfgEx, { ttlHours: 168 })
      assert.equal(existsSync(join(hijackedPath, 'independent.txt')), true)
      rmSync(hijackedPath, { recursive: true, force: true })
    } finally {
      dbEx.exec = origExecEx
      dbEx.db.close()
    }
  }

  // P1-01: Writer verification (`test=true`) AND linked Git Reader MUST both succeed cleanly with
  // tracked `vendor/keep` + unignored host `vendor/extra.js` (ZERO 0-byte stubs in host worktree, ZERO EROFS)!
  {
    const pDep = mkRepo('r12-p101-writer-verify-reader')
    mkdirSync(join(pDep, 'vendor'), { recursive: true })
    writeFileSync(join(pDep, 'vendor/keep'), 'TRACKED_KEEP\n')
    git(pDep, 'add', 'vendor/keep')
    git(pDep, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'track vendor keep')
    // Unignored untracked host dep sibling:
    writeFileSync(join(pDep, 'vendor/extra.js'), 'HOST_EXTRA_JS\n')
    const cfgDep = mkCfg(
      pDep,
      'p101',
      ['sh', '-c', 'grep -q WRITER_EDIT vendor/keep && grep -q HOST_EXTRA_JS vendor/extra.js'],
      { deps: ['vendor'] },
    )
    const dbDep = new Store(':memory:')
    const routerDep = new Router(cfgDep)
    const subW = dbDep.submit(
      requests.run.parse({ key: 'p101-w', repo: 'p101', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerDep,
    )
    const wDep = allocate(cfgDep.repos['p101'], subW.task, true)
    const [jW] = dbDep.admit(
      [{ task: subW.task, work: wDep, facts: resolveFacts(cfgDep.repos['p101'], true) }],
      routerDep,
    )
    writeFileSync(join(wDep.path, 'vendor/keep'), 'WRITER_EDIT\n')
    privateDir(dir(jW.attempt))
    // (A) Ordinary Writer verification (`test=true`): MUST pass AND leave ZERO `vendor/extra.js` stub in `wDep.path`!
    const vRes = await execute(jW, true, new AbortController().signal)
    assert.equal(vRes.verified, true, 'Writer test=true verification MUST see both keep & extra.js: ' + vRes.reason)
    assert.equal(
      existsSync(join(wDep.path, 'vendor/extra.js')),
      false,
      'Writer test=true MUST NOT leave 0-byte vendor/extra.js stub in real worktree!',
    )
    // (B) Linked Git Reader inspecting `wDep.path` inside real `bwrap`: MUST pass `verifyWorkspace*` (N1!)
    // AND exit 0 (ZERO EROFS) & see both files!
    const rWork = inspect(cfgDep.repos['p101'], wDep.path, false, '', { originKind: 'git', sourceTask: subW.task })
    const rJob = {
      ...jW,
      attempt: 'r12-linked-reader-' + Date.now(),
      workspace: rWork,
      facts: {
        ...jW.facts,
        verify: ['sh', '-c', 'grep -q WRITER_EDIT /work/vendor/keep && grep -q HOST_EXTRA_JS /work/vendor/extra.js'],
        scopedVerify: undefined,
      },
    }
    verifyWorkspace({ ...rJob, expected: undefined })
    await verifyWorkspaceAsync({ ...rJob, expected: undefined })
    privateDir(dir(rJob.attempt))
    const rOut = await execute(rJob, true, new AbortController().signal)
    assert.equal(rOut.verified, true, 'Linked Git Reader MUST NOT fail with EROFS: ' + rOut.reason)
    assert.equal(existsSync(join(wDep.path, 'vendor/extra.js')), false)
    dbDep.db.close()
  }

  // P1-02: Downstream Reader of a Copy Writer MUST see Copy Writer's CHANGED file under `deps: ['vendor']`
  // (NOT host's ORIGINAL file!) and run cleanly without EROFS!
  {
    const pCpR = join(root, 'r12-p102-copy-reader')
    mkdirSync(join(pCpR, 'vendor'), { recursive: true })
    writeFileSync(join(pCpR, 'vendor/item.txt'), 'ORIGINAL\n')
    writeFileSync(join(pCpR, 'vendor/extra.txt'), 'HOST_SIBLING\n')
    const cfgCpR = mkCfg(pCpR, 'cpr', ['true'], { deps: ['vendor'] })
    const dbCpR = new Store(':memory:')
    const routerCpR = new Router(cfgCpR)
    const subCpW = dbCpR.submit(
      requests.run.parse({ key: 'cpr-w', repo: 'cpr', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCpR,
    )
    const wCp = allocateCopy(cfgCpR.repos['cpr'], subCpW.task)
    const [jCpW] = dbCpR.admit(
      [{ task: subCpW.task, work: wCp, facts: resolveFacts(cfgCpR.repos['cpr'], true) }],
      routerCpR,
    )
    writeFileSync(join(wCp.path, 'vendor/item.txt'), 'CHANGED\n')
    // Remove extra.txt in Copy workdir so Reader also verifies deleted Copy file is NOT resurrected from host!
    rmSync(join(wCp.path, 'vendor/extra.txt'))

    const cpReaderWork = inspect(cfgCpR.repos['cpr'], wCp.path, false, '', {
      originKind: 'copy',
      sourceTask: subCpW.task,
    })
    assert.equal(cpReaderWork.originKind, 'copy')
    assert.equal(inspect(cfgCpR.repos['cpr'], wCp.path, false).originKind, 'copy')
    const cpReaderJob = {
      ...jCpW,
      attempt: 'r12-copy-reader-' + Date.now(),
      workspace: cpReaderWork,
      facts: {
        ...jCpW.facts,
        verify: ['sh', '-c', 'test "$(cat /work/vendor/item.txt)" = "CHANGED" && test ! -e /work/vendor/extra.txt'],
        scopedVerify: undefined,
      },
    }
    verifyWorkspace({ ...cpReaderJob, expected: undefined })
    await verifyWorkspaceAsync({ ...cpReaderJob, expected: undefined })
    privateDir(dir(cpReaderJob.attempt))
    const cpROut = await execute(cpReaderJob, true, new AbortController().signal)
    assert.equal(
      cpROut.verified,
      true,
      'Copy Reader MUST read CHANGED copy file (never host ORIGINAL) and NOT resurrect deleted file: ' + cpROut.reason,
    )
    dbCpR.db.close()
  }

  // P1-03: Socket GC MUST verify `st.isSocket()` — NEVER delete a regular text file named `h-<uuid>.sock`!
  {
    const pSk = mkRepo('r12-p103-sock-type')
    const cfgSk = mkCfg(pSk, 'skt')
    const dbSk = new Store(':memory:')
    const fakeSockFile = join(state, 'h-01234567-89ab-4cde-8abc-123456789abc.sock')
    writeFileSync(fakeSockFile, 'plain-text-not-a-socket\n')
    const oldSec = Math.floor((Date.now() - 200 * 3600 * 1000) / 1000)
    utimesSync(fakeSockFile, oldSec, oldSec)
    const gcSk = await runGcAsync(dbSk, cfgSk, { ttlHours: 168 })
    assert.equal(gcSk.socketsRemoved, 0, 'Regular file named h-*.sock MUST NOT be deleted!')
    assert.equal(readFileSync(fakeSockFile, 'utf8'), 'plain-text-not-a-socket\n')
    rmSync(fakeSockFile, { force: true })
    dbSk.db.close()
  }

  // P1-04 & P2-01:
  // (A) Pre-existing corrupt CAS object (`bad` stored at `objects/<hash("good")>`) MUST be atomically
  //     self-healed during `checkpoint()` so `integrateRun()` succeeds!
  // (B) Crash-leftover `cas_pending` `.pending-<uuid>` temp file MUST be reclaimed by recovery & `--prune-objects`!
  {
    const pCas12 = mkRepo('r12-p104-cas-heal')
    const cfgCas12 = mkCfg(pCas12, 'cas12')
    const dbCas12 = new Store(join(state, 'omen.db'))
    const objDir = privateDir(join(state, 'objects'))
    const goodBytes = Buffer.from('good-verified-cas-content-r12\n')
    const goodDigest = hash(goodBytes)
    const targetObj = join(objDir, goodDigest)
    // Plant a CORRUPT object at `objects/<hash("good")>`:
    writeFileSync(targetObj, 'bad-corrupted-bytes')

    const rHeal = runWriter(dbCas12, cfgCas12, new Router(cfgCas12), 'cas12', 'cas12-1', (wp) => {
      writeFileSync(join(wp, 'b'), goodBytes)
    })
    assert.equal(
      readFileSync(targetObj, 'utf8'),
      'good-verified-cas-content-r12\n',
      'checkpoint() MUST atomically self-heal corrupt existing CAS object!',
    )
    const intHeal = await integrateRun(dbCas12, cfgCas12, rHeal.run, { configProvider: () => cfgCas12 })
    assert.equal(intHeal.integrated, true, 'Integration after CAS self-heal MUST succeed: ' + intHeal.reason)

    // (B) P2-01, N6 & N7: Simulate SIGKILL leftover `.pending-<uuid>` (active, null-identity planned, AND untracked expired):
    const pendTracked = join(objDir, '.pending-cf74a6b4-284d-42fe-923d-09474ef8ba08')
    const pendPlannedNull = join(objDir, '.pending-ef74a6b4-284d-42fe-923d-09474ef8ba07')
    const pendUntracked = join(objDir, '.pending-df74a6b4-284d-42fe-923d-09474ef8ba09')
    writeFileSync(pendTracked, Buffer.alloc(64 * 1024, 0x42))
    writeFileSync(pendPlannedNull, Buffer.alloc(16 * 1024, 0x44))
    writeFileSync(pendUntracked, Buffer.alloc(64 * 1024, 0x43))
    const oldSec = Math.floor((Date.now() - 2 * 3600 * 1000) / 1000)
    utimesSync(pendTracked, oldSec, oldSec)
    utimesSync(pendPlannedNull, oldSec, oldSec)
    utimesSync(pendUntracked, oldSec, oldSec)
    const nowP = Date.now()
    dbCas12.exec(
      "INSERT OR REPLACE INTO cas_pending(path,attempt,file_identity,state,created,updated) VALUES(?,?,?,'active',?,?)",
      pendTracked,
      rHeal.attempt,
      identity(pendTracked),
      nowP,
      nowP,
    )
    dbCas12.exec(
      "INSERT OR REPLACE INTO cas_pending(path,attempt,file_identity,state,created,updated) VALUES(?,?,NULL,'planned',?,?)",
      pendPlannedNull,
      rHeal.attempt,
      nowP,
      nowP,
    )
    const gcPend = await runGcAsync(dbCas12, cfgCas12, { ttlHours: 1, pruneObjects: true })
    assert.equal(existsSync(pendTracked), false, 'Tracked SIGKILL .pending-* MUST be reclaimed!')
    assert.equal(existsSync(pendPlannedNull), false, 'Null-identity expired planned .pending-* MUST be reclaimed (N7)!')
    assert.equal(existsSync(pendUntracked), false, 'Expired untracked .pending-* MUST be reclaimed!')
    assert.ok(gcPend.objectsRemoved >= 3, 'objectsRemoved must reflect reclaimed pending files, got ' + gcPend.objectsRemoved)
    assert.equal(dbCas12.row('SELECT 1 FROM cas_pending WHERE path=?', pendTracked), undefined, 'Cleaned cas_pending rows MUST be deleted (N6)!')
    assert.equal(dbCas12.row('SELECT 1 FROM cas_pending WHERE path=?', pendPlannedNull), undefined)
    dbCas12.db.close()
  }

  // N2: Rogue `.gitattributes` (`* text eol=lf`) injected into `stageDir` MUST be completely ignored
  // because `git --attr-source=<attrTree>` resolves attributes exclusively from immutable `attrTree`!
  {
    const pAttr = mkRepo('r12-n2-attr-source')
    const cfgAttr = mkCfg(pAttr, 'attrn2')
    const dbAttr = new Store(':memory:')
    const rAttr = runWriter(dbAttr, cfgAttr, new Router(cfgAttr), 'attrn2', 'attrn2-1', (wp) => {
      writeFileSync(join(wp, 'crlf.bin'), Buffer.from('row1\r\nrow2\r\n'))
    })
    let injectedRogueAttr = false
    const origExecAttr = dbAttr.exec.bind(dbAttr)
    dbAttr.exec = (sql, ...args) => {
      const out = origExecAttr(sql, ...args)
      if (
        !injectedRogueAttr &&
        typeof sql === 'string' &&
        sql.includes('SET resource_identity=?,cleanup_state=?') &&
        typeof args[3] === 'string' &&
        args[3].includes('/stage-')
      ) {
        injectedRogueAttr = true
        writeFileSync(join(args[3], '.gitattributes'), '* text eol=lf\n')
      }
      return out
    }
    try {
      const intAttr = await integrateRun(dbAttr, cfgAttr, rAttr.run, { configProvider: () => cfgAttr })
      assert.equal(injectedRogueAttr, true)
      assert.equal(intAttr.integrated, true, 'Rogue stageDir .gitattributes MUST NOT affect --attr-source integration!')
      const blob = gitRaw(pAttr, 'cat-file', 'blob', intAttr.commit + ':crlf.bin')
      assert.equal(blob.equals(Buffer.from('row1\r\nrow2\r\n')), true, 'CRLF bytes MUST remain 100% intact!')
    } finally {
      dbAttr.exec = origExecAttr
      dbAttr.db.close()
    }
  }
})

test('Round 13 P0-01..02, P1-01..05, P2-01..03: Complete candidate tree & submodule/attrTree verification, replaced cas_pending ownership protection, post-fsync CAS verify & lock-free Store.finish self-heal/block, v14 Reader upgrade retry, strict Copy manifest validation, dir->file dep mount boundary, batched text=auto/CRLF/UTF-16 integration, strict host dep UTF-8 enumeration', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base-a\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true'], extraRepo = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify, ...extraRepo }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, reqKey, editFn, outcome = {}) => {
    const sub = db.submit(
      requests.run.parse({ key: reqKey, repo: repoKey, goal: 'w', access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(
      j,
      { answer: 'done', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest, changes: snap.paths, ...outcome },
      cfg,
    )
    return { run: sub.run, task: sub.task, work: w, attempt: j.attempt, snap, job: j }
  }

  // P0-01: Tampering with `tmpIdx` to drop baseline file `a` (when checkpoint only added `b`) MUST
  // be caught by complete `ls-tree -r -z` verification (`CANDIDATE_TREE_MISMATCH`), refuse publish,
  // and preserve BOTH `candidate_index_dir` AND `candidate_stage_dir`!
  {
    const pTree = mkRepo('r13-p001-tree-mismatch')
    const cfgTree = mkCfg(pTree, 'tr13')
    const dbTree = new Store(':memory:')
    const rTree = runWriter(dbTree, cfgTree, new Router(cfgTree), 'tr13', 'tr13-1', (wp) => {
      for (let i = 0; i < 30; i++) writeFileSync(join(wp, 'f' + i + '.txt'), 'ok-' + i + '\n')
      writeFileSync(join(wp, 'b'), 'only-added-b\n')
    })
    let trackedIdxDir = null
    let trackedStageDir = null
    let tamperedIdx = false
    const origExec = dbTree.exec.bind(dbTree)
    dbTree.exec = (sql, ...args) => {
      const out = origExec(sql, ...args)
      if (typeof sql === 'string' && sql.includes('SET resource_identity=?,cleanup_state=?')) {
        if (typeof args[3] === 'string' && args[3].includes('/stage-')) trackedStageDir = args[3]
        if (typeof args[3] === 'string' && args[3].includes('/idx-')) {
          trackedIdxDir = args[3]
          const idxFile = join(trackedIdxDir, 'index')
          const iv = setInterval(() => {
            if (!tamperedIdx && existsSync(idxFile)) {
              const res = spawnSync(
                'git',
                ['-C', pTree, 'update-index', '--force-remove', 'a'],
                { env: { ...process.env, GIT_INDEX_FILE: idxFile } },
              )
              if (res.status === 0) {
                tamperedIdx = true
                clearInterval(iv)
              }
            }
          }, 1)
          iv.unref()
        }
      }
      return out
    }
    try {
      await assert.rejects(
        () => integrateRun(dbTree, cfgTree, rTree.run, { configProvider: () => cfgTree }),
        /CANDIDATE_TREE_MISMATCH/,
        'Tampered tmpIdx missing baseline file `a` MUST reject with CANDIDATE_TREE_MISMATCH!',
      )
      assert.equal(tamperedIdx, true, 'Hook MUST have removed `a` from tmpIdx before write-tree')
      assert.ok(trackedIdxDir && trackedStageDir)
      assert.equal(existsSync(trackedIdxDir), true, 'Tampered tmpIdxDir MUST be preserved as evidence!')
      assert.equal(existsSync(trackedStageDir), true, 'Tampered stageDir MUST be preserved as evidence!')
      const idxRow = dbTree.row('SELECT cleanup_state FROM integration_resources WHERE path=?', trackedIdxDir)
      const stgRow = dbTree.row('SELECT cleanup_state FROM integration_resources WHERE path=?', trackedStageDir)
      assert.equal(idxRow.cleanup_state, 'preserved')
      assert.equal(stgRow.cleanup_state, 'preserved')
      rmSync(trackedIdxDir, { recursive: true, force: true })
      rmSync(trackedStageDir, { recursive: true, force: true })
    } finally {
      dbTree.exec = origExec
      dbTree.db.close()
    }
  }

  // A1 (P0-01): Dirty submodule gitlink (`160000 commit`) MUST reject with `UNSUPPORTED_SUBMODULE_CHANGE`
  // instead of silently deleting the submodule from the published commit!
  {
    const pSub = mkRepo('r13-a1-submodule')
    const subSrc = mkRepo('r13-a1-submodule-origin')
    const subBaseOid = git(subSrc, 'rev-parse', 'HEAD').trim()
    git(pSub, 'update-index', '--add', '--cacheinfo', '160000,' + subBaseOid + ',sub')
    git(pSub, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'add gitlink sub')
    const cfgSub = mkCfg(pSub, 'sub13')
    const dbSub = new Store(':memory:')
    const rSub = runWriter(dbSub, cfgSub, new Router(cfgSub), 'sub13', 'sub13-1', (wp) => {
      mkdirSync(join(wp, 'sub'), { recursive: true })
      git(join(wp, 'sub'), 'init', '-q', '-b', 'main')
      writeFileSync(join(wp, 'sub/dirty.txt'), 'dirty\n')
      git(join(wp, 'sub'), 'add', 'dirty.txt')
      git(join(wp, 'sub'), '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'sub change')
      writeFileSync(join(wp, 'ok.txt'), 'ok\n')
    })
    const ckptFile = join(dir(rSub.attempt), 'checkpoint')
    const ckptData = JSON.parse(readFileSync(ckptFile, 'utf8'))
    const hasSubDir = ckptData.files.some((f) => f.path === 'sub' && f.directory)
    assert.equal(hasSubDir, true, 'Dirty submodule worktree should report directory entry for `sub`')
    await assert.rejects(
      () => integrateRun(dbSub, cfgSub, rSub.run, { configProvider: () => cfgSub }),
      /UNSUPPORTED_SUBMODULE_CHANGE/,
      'Submodule gitlink MUST NOT be silently deleted during integration!',
    )
    dbSub.db.close()
  }

  // P0-02: Replaced `.pending-<uuid>` (different inode from recorded `file_identity`) MUST NEVER
  // be deleted by GC even past TTL with `pruneObjects: true`!
  {
    const pPend = mkRepo('r13-p002-pending-replace')
    const cfgPend = mkCfg(pPend, 'pnd13')
    const dbPend = new Store(':memory:')
    const objDir = privateDir(join(state, 'objects'))
    const pendPath = join(objDir, '.pending-11111111-2222-4333-8444-555555555555')
    writeFileSync(pendPath, 'original-temp')
    const origId = identity(pendPath)
    // Move original away and plant a DIFFERENT-inode replacement file at the exact same path:
    const movedOrig = join(root, 'r13-moved-orig')
    renameSync(pendPath, movedOrig)
    writeFileSync(pendPath, 'independent-replacement-data\n')
    const newId = identity(pendPath)
    assert.notEqual(newId, origId)
    const oldSec = Math.floor((Date.now() - 200 * 3600 * 1000) / 1000)
    utimesSync(pendPath, oldSec, oldSec)
    const nowP = Date.now()
    dbPend.exec(
      "INSERT OR REPLACE INTO cas_pending(path,attempt,file_identity,state,created,updated) VALUES(?,?,?,'active',?,?)",
      pendPath,
      'closed-attempt-id',
      origId,
      nowP,
      nowP,
    )
    const gcRes = await runGcAsync(dbPend, cfgPend, { ttlHours: 1, pruneObjects: true })
    assert.equal(
      existsSync(pendPath),
      true,
      'Replaced file at cas_pending path MUST NEVER be deleted even past TTL with pruneObjects!',
    )
    assert.equal(readFileSync(pendPath, 'utf8'), 'independent-replacement-data\n')
    const pRow = dbPend.row('SELECT state FROM cas_pending WHERE path=?', pendPath)
    assert.equal(pRow.state, 'preserved')
    assert.equal(gcRes.objectsRemoved, 0)
    rmSync(pendPath, { force: true })
    dbPend.db.close()
  }

  // P1-01, P1-02 & P2-01:
  // (A) Corrupt CAS object after `checkpoint()` with intact workspace -> `Store.finish()` self-heals & succeeds!
  // (B) Corrupt CAS object after `checkpoint()` AND workspace modified -> `Store.finish()` MUST refuse `succeeded`,
  //     transition to `blocked` with `CAS_INTEGRITY_FAILED`, clear `expected`, and preserve workspace!
  // (C) Touched mtime on 16 MiB CAS object -> `Store.finish()` verifies 100% OUTSIDE `BEGIN IMMEDIATE` (zero lock contention)!
  {
    const pCas = mkRepo('r13-p102-finish-cas')
    const cfgCas = mkCfg(pCas, 'cas13')
    const dbCas = new Store(join(state, 'omen.db'))
    const routerCas = new Router(cfgCas)

    // (A) Self-heal from verified workspace during `finish()`
    const subA = dbCas.submit(
      requests.run.parse({ key: 'cas13-heal', repo: 'cas13', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCas,
    )
    const wA = allocate(cfgCas.repos['cas13'], subA.task, true)
    const [jA] = dbCas.admit(
      [{ task: subA.task, work: wA, facts: resolveFacts(cfgCas.repos['cas13'], true) }],
      routerCas,
    )
    const bytesA = Buffer.from('good-healable-content-r13\n')
    writeFileSync(join(wA.path, 'b'), bytesA)
    privateDir(dir(jA.attempt))
    const snapA = checkpoint(jA)
    const objA = join(state, 'objects', hash(bytesA))
    // Verify P1-01 recorded trusted `verified_*` metadata after post-fsync FD verification:
    const casRowA = dbCas.row('SELECT verified_identity, verified_size FROM cas_objects WHERE digest=?', hash(bytesA))
    assert.ok(casRowA && casRowA.verified_identity && casRowA.verified_size === bytesA.length)
    // Corrupt CAS object on disk BEFORE `finish()` while workspace is still intact:
    writeFileSync(objA, 'CORRUPTED_BEFORE_FINISH!')
    assert.equal(
      dbCas.finish(jA, { answer: 'done', verified: true, checkpoint: snapA.digest, verifiedDigest: snapA.digest, changes: snapA.paths }, cfgCas),
      true,
    )
    assert.equal(dbCas.task(subA.task).phase, 'succeeded')
    assert.equal(readFileSync(objA, 'utf8'), 'good-healable-content-r13\n', 'Store.finish MUST self-heal corrupt CAS object from intact workspace!')
    const intA = await integrateRun(dbCas, cfgCas, subA.run, { configProvider: () => cfgCas })
    assert.equal(intA.integrated, true)

    // (B) Unrecoverable CAS corruption (both CAS and workspace altered) -> MUST NOT enter `succeeded`!
    const subB = dbCas.submit(
      requests.run.parse({ key: 'cas13-block', repo: 'cas13', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCas,
    )
    const wB = allocate(cfgCas.repos['cas13'], subB.task, true)
    const [jB] = dbCas.admit(
      [{ task: subB.task, work: wB, facts: resolveFacts(cfgCas.repos['cas13'], true) }],
      routerCas,
    )
    const bytesB = Buffer.from('unrecoverable-content-r13\n')
    writeFileSync(join(wB.path, 'c'), bytesB)
    privateDir(dir(jB.attempt))
    const snapB = checkpoint(jB)
    const objB = join(state, 'objects', hash(bytesB))
    writeFileSync(objB, 'CORRUPTED_CAS_B')
    writeFileSync(join(wB.path, 'c'), 'DIFFERENT_WORKSPACE_CONTENT_B')
    assert.equal(
      dbCas.finish(jB, { answer: 'done', verified: true, checkpoint: snapB.digest, verifiedDigest: snapB.digest, changes: snapB.paths }, cfgCas),
      true,
    )
    const tB = dbCas.task(subB.task)
    assert.equal(tB.phase, 'blocked', 'Unrecoverable CAS corruption MUST block task instead of succeeded!')
    assert.match(String(tB.reason), /CAS_INTEGRITY_FAILED/)
    assert.equal(tB.expected, undefined)
    assert.equal(existsSync(wB.path), true, 'Blocked writer workspace MUST be preserved!')

    // (C) P2-01: 16 MiB CAS object with touched mtime MUST be hashed 100% OUTSIDE `BEGIN IMMEDIATE`!
    const subC = dbCas.submit(
      requests.run.parse({ key: 'cas13-lockfree', repo: 'cas13', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCas,
    )
    const wC = allocate(cfgCas.repos['cas13'], subC.task, true)
    const [jC] = dbCas.admit(
      [{ task: subC.task, work: wC, facts: resolveFacts(cfgCas.repos['cas13'], true) }],
      routerCas,
    )
    const bigBuf = Buffer.alloc(16 * 1024 * 1024, 0x5a)
    writeFileSync(join(wC.path, 'big.bin'), bigBuf)
    privateDir(dir(jC.attempt))
    const snapC = checkpoint(jC)
    const objC = join(state, 'objects', hash(bigBuf))
    const touchedSec = Math.floor((Date.now() - 3600 * 1000) / 1000)
    utimesSync(objC, touchedSec, touchedSec)
    let txMs = -1
    const origTx = dbCas.tx.bind(dbCas)
    dbCas.tx = (fn) => {
      const t0 = performance.now()
      try {
        return origTx(fn)
      } finally {
        txMs = performance.now() - t0
      }
    }
    try {
      assert.equal(
        dbCas.finish(jC, { answer: 'done', verified: true, checkpoint: snapC.digest, verifiedDigest: snapC.digest, changes: snapC.paths }, cfgCas),
        true,
      )
      assert.equal(dbCas.task(subC.task).phase, 'succeeded')
      assert.ok(txMs >= 0 && txMs < 50, 'BEGIN IMMEDIATE duration MUST NOT hash 16 MiB CAS object inside write lock! got ' + txMs.toFixed(1) + 'ms')
    } finally {
      dbCas.tx = origTx
    }
    // Second connection confirms DB is completely unlocked:
    const secondConn = new DatabaseSync(join(state, 'omen.db'))
    try {
      secondConn.exec('BEGIN IMMEDIATE; ROLLBACK;')
    } finally {
      secondConn.close()
    }
    dbCas.db.close()
  }

  // P1-03: Real Schema v14 -> v15 upgrade MUST normalize legacy Reader workspaces (missing `originKind`)
  // so retry + admit + `verifyWorkspace` + `verifyWorkspaceAsync` ALL succeed cleanly!
  {
    const pMig = mkRepo('r13-p103-v14-reader')
    const cfgMig = mkCfg(pMig, 'mig13')
    const migDbPath = join(root, 'r13-v14-upgrade.db')
    const initDb = new Store(migDbPath)
    const routerMig = new Router(cfgMig)
    const subM = initDb.submit(
      requests.run.parse({ key: 'mig13-r', repo: 'mig13', goal: 'read', access: 'ro', role: 'core_coder' }),
      routerMig,
    )
    const wM = inspect(cfgMig.repos['mig13'], pMig, false)
    const [jM] = initDb.admit(
      [{ task: subM.task, work: wM, facts: resolveFacts(cfgMig.repos['mig13'], false) }],
      routerMig,
    )
    initDb.finish(jM, { answer: 'failed', fault: 'task', reason: 'transient' }, cfgMig)
    // Downgrade DB back to exact Schema v14 state (strip `originKind` from `tasks.data.work` & `dispatch_outbox.job`,
    // recreate v14 `cas_objects` without `verified_*`, set `PRAGMA user_version=14`):
    const tRaw = JSON.parse(initDb.row('SELECT data FROM tasks WHERE id=?', subM.task).data)
    delete tRaw.work.originKind
    initDb.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(tRaw), subM.task)
    const oRaw = JSON.parse(initDb.row('SELECT job FROM dispatch_outbox WHERE attempt_id=?', jM.attempt).job)
    delete oRaw.workspace.originKind
    initDb.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(oRaw), jM.attempt)
    initDb.db.exec(
      "DROP TABLE cas_objects; CREATE TABLE cas_objects(digest TEXT PRIMARY KEY,state TEXT NOT NULL DEFAULT 'live',created INTEGER NOT NULL,updated INTEGER NOT NULL,pending_since INTEGER); PRAGMA user_version=14;",
    )
    initDb.db.close()

    // Reopen with current Store -> triggers real v14 -> v15 migration!
    const upDb = new Store(migDbPath)
    assert.equal(upDb.row('PRAGMA user_version').user_version, 17)
    const migratedTask = upDb.task(subM.task)
    assert.equal(migratedTask.work.originKind, 'repo')
    const runEpoch = upDb.row('SELECT epoch FROM runs WHERE id=?', subM.run).epoch
    upDb.control(
      requests.control.parse({ op: 'retry', target: subM.run, epoch: runEpoch, key: 'retry-mig13' }),
    )
    const [jRetry] = upDb.admit(
      [{ task: subM.task, work: upDb.task(subM.task).work, facts: resolveFacts(cfgMig.repos['mig13'], false) }],
      routerMig,
    )
    verifyWorkspace(jRetry)
    await verifyWorkspaceAsync(jRetry)
    // B4: Even an unmigrated raw v14 Reader lease object (without `originKind`) passes `verifyWorkspace*`!
    const rawLegacyJob = {
      ...jRetry,
      workspace: { kind: 'reader', path: pMig, identity: identity(pMig), writer: false },
    }
    verifyWorkspace(rawLegacyJob)
    await verifyWorkspaceAsync(rawLegacyJob)
    upDb.db.close()
  }

  // P1-04 & B5: Corrupt OR deleted Copy manifest MUST throw `MOUNT_PREPARE_FAILED` (NEVER fall back to host deps!)
  {
    const pCpM = join(root, 'r13-p104-corrupt-manifest')
    mkdirSync(join(pCpM, 'vendor'), { recursive: true })
    writeFileSync(join(pCpM, 'vendor/item.txt'), 'ORIGINAL\n')
    const cfgCpM = mkCfg(pCpM, 'cpm13', ['true'], { deps: ['vendor'] })
    const dbCpM = new Store(':memory:')
    const routerCpM = new Router(cfgCpM)
    const subCpM = dbCpM.submit(
      requests.run.parse({ key: 'cpm13-w', repo: 'cpm13', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCpM,
    )
    const wCpM = allocateCopy(cfgCpM.repos['cpm13'], subCpM.task)
    const [jCpM] = dbCpM.admit(
      [{ task: subCpM.task, work: wCpM, facts: resolveFacts(cfgCpM.repos['cpm13'], true) }],
      routerCpM,
    )
    rmSync(join(wCpM.path, 'vendor/item.txt'))
    const rCpWork = inspect(cfgCpM.repos['cpm13'], wCpM.path, false, '', {
      originKind: 'copy',
      sourceTask: subCpM.task,
      copyBaseline: wCpM.baseline,
      copyOriginIdentity: wCpM.originIdentity,
    })
    const rCpJob = { ...jCpM, attempt: 'r13-cpm-reader-' + Date.now(), workspace: rCpWork }
    // Corrupt manifest JSON:
    const mPath = join(wCpM.path, '..', 'manifest')
    const savedManifest = readFileSync(mPath)
    writeFileSync(mPath, '{corrupt-json')
    assert.throws(
      () => sandbox(rCpJob, false),
      /MOUNT_PREPARE_FAILED/,
      'Corrupt Copy manifest MUST fail closed with MOUNT_PREPARE_FAILED!',
    )
    // Delete manifest completely (even without originKind on Reader!):
    rmSync(mPath)
    assert.throws(
      () =>
        sandbox(
          {
            ...rCpJob,
            workspace: { kind: 'reader', path: wCpM.path, identity: wCpM.identity, writer: false },
          },
          false,
        ),
      /MOUNT_PREPARE_FAILED/,
      'Deleted Copy manifest MUST fail closed even for legacy Reader without originKind!',
    )
    writeFileSync(mPath, savedManifest)
    dbCpM.db.close()
  }

  // P1-05 & B6: Replacing tracked `vendor/pkg/old` directory with regular file `vendor/pkg` under
  // `deps: ['vendor']` MUST NOT throw `ENOTDIR` in `sandbox(job, false)` OR `sandbox(job, true)`!
  {
    const pDF = mkRepo('r13-p105-dir-to-file')
    mkdirSync(join(pDF, 'vendor/pkg'), { recursive: true })
    writeFileSync(join(pDF, 'vendor/pkg/old'), 'old-val\n')
    git(pDF, 'add', 'vendor/pkg/old')
    git(pDF, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'add vendor/pkg/old')
    writeFileSync(join(pDF, 'vendor/sibling.js'), 'HOST_SIB\n')
    const cfgDF = mkCfg(
      pDF,
      'df13',
      ['sh', '-c', 'test -f vendor/pkg && grep -q FILE_NOW vendor/pkg && grep -q HOST_SIB vendor/sibling.js'],
      { deps: ['vendor'] },
    )
    const dbDF = new Store(':memory:')
    const routerDF = new Router(cfgDF)
    const subDF = dbDF.submit(
      requests.run.parse({ key: 'df13-w', repo: 'df13', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerDF,
    )
    const wDF = allocate(cfgDF.repos['df13'], subDF.task, true)
    const [jDF] = dbDF.admit(
      [{ task: subDF.task, work: wDF, facts: resolveFacts(cfgDF.repos['df13'], true) }],
      routerDF,
    )
    rmSync(join(wDF.path, 'vendor/pkg'), { recursive: true, force: true })
    writeFileSync(join(wDF.path, 'vendor/pkg'), 'FILE_NOW\n')
    assert.doesNotThrow(() => sandbox(jDF, false))
    assert.doesNotThrow(() => sandbox(jDF, true))
    privateDir(dir(jDF.attempt))
    const vDF = await execute(jDF, true, new AbortController().signal)
    assert.equal(vDF.verified, true, 'Writer verification after dir->file inside dep dir MUST pass: ' + vDF.reason)
    dbDF.db.close()
  }

  // P2-02 & A3: Batched `* text=auto` (256 LF files), CRLF (64 files), and `working-tree-encoding=UTF-16LE-BOM`
  // (32 files) MUST all integrate cleanly without O(N) git hash-object explosion!
  {
    const pBatch = mkRepo('r13-p202-attr-batch')
    writeFileSync(
      join(pBatch, '.gitattributes'),
      '* text=auto\n*.u16 working-tree-encoding=UTF-16LE-BOM\n',
    )
    git(pBatch, 'add', '.gitattributes')
    git(pBatch, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'add gitattributes')
    const cfgBatch = mkCfg(pBatch, 'bat13')
    const dbBatch = new Store(':memory:')
    const routerBatch = new Router(cfgBatch)

    const rBatch = runWriter(dbBatch, cfgBatch, routerBatch, 'bat13', 'bat13-1', (wp) => {
      mkdirSync(join(wp, 'lf'), { recursive: true })
      mkdirSync(join(wp, 'crlf'), { recursive: true })
      mkdirSync(join(wp, 'u16'), { recursive: true })
      for (let i = 0; i < 256; i++) {
        writeFileSync(join(wp, 'lf', `f${i}.txt`), `line-${i}\nsecond-${i}\n`)
      }
      for (let i = 0; i < 64; i++) {
        writeFileSync(join(wp, 'crlf', `c${i}.txt`), Buffer.from(`row1-${i}\r\nrow2-${i}\r\n`))
      }
      for (let i = 0; i < 32; i++) {
        const bom = Buffer.from([0xff, 0xfe])
        const body = Buffer.from(`utf16-hello-${i}\n`, 'utf16le')
        writeFileSync(join(wp, 'u16', `u${i}.u16`), Buffer.concat([bom, body]))
      }
    })
    const t0 = performance.now()
    const intBatch = await integrateRun(dbBatch, cfgBatch, rBatch.run, { configProvider: () => cfgBatch })
    const elapsedMs = performance.now() - t0
    assert.equal(intBatch.integrated, true, 'Batched text=auto + CRLF + UTF-16 integration MUST succeed: ' + intBatch.reason)
    // Verify LF normalization for CRLF files and UTF-8 conversion for UTF-16LE-BOM files:
    const crlfBlob = gitRaw(pBatch, 'cat-file', 'blob', intBatch.commit + ':crlf/c0.txt')
    assert.equal(crlfBlob.toString('utf8'), 'row1-0\nrow2-0\n')
    const u16Blob = gitRaw(pBatch, 'cat-file', 'blob', intBatch.commit + ':u16/u0.u16')
    assert.equal(u16Blob.toString('utf8'), 'utf16-hello-0\n')
    assert.ok(elapsedMs < 5000, '352-file batched normalized integration MUST stay fast (O(1) git hash-object), got ' + elapsedMs.toFixed(0) + 'ms')
    dbBatch.db.close()
  }

  // P2-03: Host dependency directory containing raw non-UTF-8 byte filename (0xE9) MUST fail
  // cleanly with `MOUNT_PREPARE_FAILED` / `NON_UTF8_PATH` BEFORE invoking `bwrap`!
  {
    const pUtf = mkRepo('r13-p203-host-dep-utf8')
    mkdirSync(join(pUtf, 'vendor'), { recursive: true })
    writeFileSync(join(pUtf, 'vendor/keep'), 'tracked\n')
    git(pUtf, 'add', 'vendor/keep')
    git(pUtf, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'track vendor/keep')
    const badHostDep = Buffer.concat([Buffer.from(join(pUtf, 'vendor') + '/bad-'), Buffer.from([0xe9]), Buffer.from('.txt')])
    writeFileSync(badHostDep, 'non-utf8-host-dep\n')
    const cfgUtf = mkCfg(pUtf, 'utf13', ['true'], { deps: ['vendor'] })
    const dbUtf = new Store(':memory:')
    const routerUtf = new Router(cfgUtf)
    const subUtf = dbUtf.submit(
      requests.run.parse({ key: 'utf13-w', repo: 'utf13', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerUtf,
    )
    const wUtf = allocate(cfgUtf.repos['utf13'], subUtf.task, true)
    const [jUtf] = dbUtf.admit(
      [{ task: subUtf.task, work: wUtf, facts: resolveFacts(cfgUtf.repos['utf13'], true) }],
      routerUtf,
    )
    assert.throws(
      () => sandbox(jUtf, false),
      /MOUNT_PREPARE_FAILED.*NON_UTF8_PATH/,
      'Non-UTF-8 filename in host dependency dir MUST fail with MOUNT_PREPARE_FAILED + NON_UTF8_PATH!',
    )
    dbUtf.db.close()
  }
})

test('Round 14 P0-01..02, P1-01..02, P2-01: Uninitialized gitlink submodule file protection in checkpoint & GC, verifiedDigest binding across verifyResult/checkpoint/finish/applyCopy, strict Store.finish checkpoint validation, crash-safe integration_resources claim_path recovery (Schema v16), O(1) batched --no-filters for .gitattributes & symlinks', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'base-a\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true'], extraRepo = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify, ...extraRepo }
    return c
  }
  const runWriter = (db, cfg, router, repoKey, reqKey, editFn, outcome = {}) => {
    const sub = db.submit(
      requests.run.parse({ key: reqKey, repo: repoKey, goal: 'w', access: 'rw', role: 'core_coder' }),
      router,
    )
    const w = allocate(cfg.repos[repoKey], sub.task, true)
    const [j] = db.admit(
      [{ task: sub.task, work: w, facts: resolveFacts(cfg.repos[repoKey], true) }],
      router,
    )
    editFn(w.path)
    privateDir(dir(j.attempt))
    const snap = checkpoint(j)
    db.finish(
      j,
      {
        answer: 'done',
        verified: true,
        checkpoint: snap.digest,
        verifiedDigest: snap.digest,
        changes: snap.paths,
        ...outcome,
      },
      cfg,
    )
    return { run: sub.run, task: sub.task, work: w, attempt: j.attempt, snap, job: j }
  }

  // P0-01: Uninitialized submodule gitlink (`160000`) directory:
  // (A) Empty uninitialized gitlink -> checkpoint succeeds, GC inventory is `ready`, integration preserves gitlink!
  // (B) Uninitialized gitlink containing `sub/new.txt` (both with & without `.gitmodules`) ->
  //     checkpoint throws `UNSUPPORTED_SUBMODULE_CHANGE`, GC inventory returns `unknown`, GC preserves `sub/new.txt`!
  for (const withGitmodules of [false, true]) {
    const tag = withGitmodules ? 'with-gm' : 'no-gm'
    const pGl = mkRepo('r14-p001-gitlink-' + tag)
    const fakeSubOid = git(pGl, 'rev-parse', 'HEAD').trim()
    git(pGl, 'update-index', '--add', '--cacheinfo', '160000,' + fakeSubOid + ',sub')
    if (withGitmodules) {
      writeFileSync(join(pGl, '.gitmodules'), '[submodule "sub"]\n\tpath = sub\n\turl = https://example.invalid/sub.git\n')
      git(pGl, 'add', '.gitmodules')
    }
    git(pGl, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'add uninit gitlink')
    const cfgGl = mkCfg(pGl, 'gl-' + tag)
    const dbGl = new Store(':memory:')
    const routerGl = new Router(cfgGl)

    // (A) Empty uninitialized gitlink:
    const rEmpty = runWriter(dbGl, cfgGl, routerGl, 'gl-' + tag, 'gl-empty-' + tag, (wp) => {
      writeFileSync(join(wp, 'b'), 'normal-file\n')
    })
    assert.equal(computeGitGcInventory(rEmpty.work.path).state, 'ready')
    assert.equal((await computeGitGcInventoryAsync(rEmpty.work.path)).state, 'ready')
    const intEmpty = await integrateRun(dbGl, cfgGl, rEmpty.run, { configProvider: () => cfgGl })
    assert.equal(intEmpty.integrated, true)
    assert.match(git(pGl, 'ls-tree', intEmpty.commit, 'sub'), /^160000 commit /)

    // (B) Uninitialized gitlink containing a real file `sub/new.txt`:
    const subDirty = dbGl.submit(
      requests.run.parse({ key: 'gl-dirty-' + tag, repo: 'gl-' + tag, goal: 'w', access: 'rw', role: 'core_coder' }),
      routerGl,
    )
    const wDirty = allocate(cfgGl.repos['gl-' + tag], subDirty.task, true)
    const [jDirty] = dbGl.admit(
      [{ task: subDirty.task, work: wDirty, facts: resolveFacts(cfgGl.repos['gl-' + tag], true) }],
      routerGl,
    )
    mkdirSync(join(wDirty.path, 'sub'), { recursive: true })
    writeFileSync(join(wDirty.path, 'sub/new.txt'), 'human-sub-file\n')
    writeFileSync(join(wDirty.path, 'c'), 'normal-c\n')
    privateDir(dir(jDirty.attempt))
    assert.throws(
      () => checkpoint(jDirty),
      /UNSUPPORTED_SUBMODULE_CHANGE/,
      'Non-empty uninitialized gitlink MUST reject checkpoint with UNSUPPORTED_SUBMODULE_CHANGE!',
    )
    assert.equal(computeGitGcInventory(wDirty.path).state, 'unknown')
    assert.equal((await computeGitGcInventoryAsync(wDirty.path)).state, 'unknown')
    dbGl.finish(jDirty, { answer: 'fail', verified: false, fault: 'task', reason: 'sub' }, cfgGl)
    dbGl.exec('UPDATE events SET at=? WHERE run=?', Date.now() - 200 * 3600 * 1000, subDirty.run)
    const gcGl = await runGcAsync(dbGl, cfgGl, { ttlHours: 168, quarantineGraceMs: 0 })
    assert.equal(gcGl.worktreesRemoved, 0)
    assert.equal(readFileSync(join(wDirty.path, 'sub/new.txt'), 'utf8'), 'human-sub-file\n')
    dbGl.db.close()
  }

  // P0-02: Copy Writer `verifiedDigest` binding across `verifyResult()` -> `checkpoint()` -> `Store.finish()` -> `applyCopy()`!
  // Mutating Copy workspace between `verifyResult()` (`PASS`) and `checkpoint()` (`FAIL`) MUST NEVER enter `succeeded`
  // or write `FAIL` back to the user's origin directory!
  {
    const pCpV = join(root, 'r14-p002-copy-verify-bind')
    mkdirSync(pCpV, { recursive: true })
    writeFileSync(join(pCpV, 'a'), 'INIT\n')
    const cfgCpV = mkCfg(pCpV, 'cpv14', ['sh', '-c', 'grep -q PASS a'])
    const dbCpV = new Store(':memory:')
    const routerCpV = new Router(cfgCpV)
    const subV = dbCpV.submit(
      requests.run.parse({ key: 'cpv14-1', repo: 'cpv14', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCpV,
    )
    const wV = allocateCopy(cfgCpV.repos['cpv14'], subV.task)
    const [jV] = dbCpV.admit(
      [{ task: subV.task, work: wV, facts: resolveFacts(cfgCpV.repos['cpv14'], true) }],
      routerCpV,
    )
    writeFileSync(join(wV.path, 'a'), 'PASS\n')
    privateDir(dir(jV.attempt))
    mkdirSync(join(process.env.XDG_CONFIG_HOME, 'omen'), { recursive: true })
    writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgCpV))
    const verifiedOut = await verifyResult(jV, { answer: 'ok' }, new AbortController())
    assert.equal(verifiedOut.verified, true)
    assert.match(String(verifiedOut.verifiedDigest), /^[0-9a-f]{64}$/)
    // Now mutate Copy workspace to `FAIL` AFTER `verifyResult()` and BEFORE `checkpoint()`!
    writeFileSync(join(wV.path, 'a'), 'FAIL\n')
    const badSnap = checkpoint(jV)
    assert.notEqual(badSnap.digest, verifiedOut.verifiedDigest)
    dbCpV.finish(
      jV,
      { ...verifiedOut, checkpoint: badSnap.digest, changes: badSnap.paths },
      cfgCpV,
    )
    const tBad = dbCpV.task(subV.task)
    assert.equal(tBad.phase, 'blocked', 'Mutated copy after verifyResult MUST NOT enter succeeded!')
    assert.match(String(tBad.reason), /WORKSPACE_CHANGED_AFTER_VERIFICATION/)
    assert.equal(tBad.expected, undefined)
    assert.throws(
      () => applyCopy(wV, badSnap.digest, { taskId: subV.task, db: dbCpV, verifiedDigest: verifiedOut.verifiedDigest }),
      /APPLY_UNAUTHORIZED|WORKSPACE_CHANGED_AFTER_VERIFICATION/,
    )
    assert.equal(readFileSync(join(pCpV, 'a'), 'utf8'), 'INIT\n', 'Origin file MUST remain untouched!')

    // Untampered flow: `verifyResult()` -> `checkpoint()` -> `Store.finish()` -> `applyCopy()` succeeds cleanly!
    // P1-02: Zero manual SQL lease cleanup — blocked Copy task MUST already have released origin leases!
    const subOk = dbCpV.submit(
      requests.run.parse({ key: 'cpv14-2', repo: 'cpv14', goal: 'w2', access: 'rw', role: 'core_coder' }),
      routerCpV,
    )
    const wOk = allocateCopy(cfgCpV.repos['cpv14'], subOk.task)
    const [jOk] = dbCpV.admit(
      [{ task: subOk.task, work: wOk, facts: resolveFacts(cfgCpV.repos['cpv14'], true) }],
      routerCpV,
    )
    assert.ok(jOk, 'Second Copy Writer MUST admit cleanly without manual lease deletion after mismatch!')
    writeFileSync(join(wOk.path, 'a'), 'PASS\n')
    privateDir(dir(jOk.attempt))
    const okOut = await verifyResult(jOk, { answer: 'ok' }, new AbortController())
    assert.equal(okOut.verified, true)
    const okSnap = checkpoint(jOk)
    assert.equal(okOut.verifiedDigest, okSnap.digest)
    dbCpV.finish(jOk, { ...okOut, checkpoint: okSnap.digest, changes: okSnap.paths }, cfgCpV)
    assert.equal(dbCpV.task(subOk.task).phase, 'succeeded')
    assert.deepEqual(applyCopy(wOk, okSnap.digest, { taskId: subOk.task, db: dbCpV }), ['a'])
    assert.equal(readFileSync(join(pCpV, 'a'), 'utf8'), 'PASS\n')
    dbCpV.db.close()
  }

  // P1-01: Strict validation in `Store.finish()` for missing `checkpoint`, empty mismatched `changes`, or non-SHA checkpoint!
  {
    const pCk = mkRepo('r14-p101-finish-strict-ckpt')
    const cfgCk = mkCfg(pCk, 'ck14')
    const dbCk = new Store(':memory:')
    const routerCk = new Router(cfgCk)
    const cases = [
      {
        key: 'ck14-missing-ckpt',
        mutate: (attempt) => rmSync(join(dir(attempt), 'checkpoint')),
        ckptOverride: (d) => d,
        wantReason: /CAS_INTEGRITY_FAILED/,
      },
      {
        key: 'ck14-missing-ckpt-empty-changes',
        mutate: (attempt) => {
          rmSync(join(dir(attempt), 'checkpoint'))
          writeFileSync(join(dir(attempt), 'changes'), '[]')
        },
        ckptOverride: (d) => d,
        wantReason: /CAS_INTEGRITY_FAILED/,
      },
      {
        key: 'ck14-invalid-digest',
        mutate: (attempt) => {
          rmSync(join(dir(attempt), 'checkpoint'))
          rmSync(join(dir(attempt), 'changes'))
        },
        ckptOverride: () => 'invalid',
        wantReason: /WORKSPACE_CHANGED_AFTER_VERIFICATION|CAS_INTEGRITY_FAILED/,
      },
    ]
    for (const tc of cases) {
      const sub = dbCk.submit(
        requests.run.parse({ key: tc.key, repo: 'ck14', goal: 'w', access: 'rw', role: 'core_coder' }),
        routerCk,
      )
      const w = allocate(cfgCk.repos['ck14'], sub.task, true)
      const [j] = dbCk.admit(
        [{ task: sub.task, work: w, facts: resolveFacts(cfgCk.repos['ck14'], true) }],
        routerCk,
      )
      writeFileSync(join(w.path, 'x.txt'), tc.key + '\n')
      privateDir(dir(j.attempt))
      const snap = checkpoint(j)
      tc.mutate(j.attempt)
      const ckptVal = tc.ckptOverride(snap.digest)
      dbCk.finish(
        j,
        { answer: 'done', verified: true, checkpoint: ckptVal, verifiedDigest: ckptVal },
        cfgCk,
      )
      const t = dbCk.task(sub.task)
      assert.equal(t.phase, 'blocked', tc.key + ' MUST NOT enter succeeded!')
      assert.match(String(t.reason), tc.wantReason)
      dbCk.exec('DELETE FROM leases WHERE holder=?', sub.task)
    }
    dbCk.db.close()
  }

  // P1-02: Crash-safe persistent `claim_path` (`claiming` / `claimed`) recovery for `integration_resources` (Schema v15 -> v16)!
  {
    const pCl = mkRepo('r14-p102-claim-recovery')
    const cfgCl = mkCfg(pCl, 'cl14')
    const clDbPath = join(root, 'r14-v15-to-v16.db')
    const seedDb = new Store(clDbPath)
    // Downgrade to exact Schema v15 shape (without `claim_path` column) and reopen to prove real v15 -> v16 upgrade!
    seedDb.db.exec(
      "DROP TABLE integration_resources; CREATE TABLE integration_resources(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,verify_id TEXT NOT NULL,resource_kind TEXT NOT NULL,resource_identity TEXT,cleanup_state TEXT NOT NULL DEFAULT 'active',created INTEGER NOT NULL,updated INTEGER NOT NULL); PRAGMA user_version=15;",
    )
    seedDb.db.close()

    const dbCl = new Store(clDbPath)
    assert.equal(dbCl.row('PRAGMA user_version').user_version, 17)
    const tmpRoot = privateDir(join(state, 'tmp'))
    const origStage = join(tmpRoot, 'stage-r14-crash')
    const claimDir = join(tmpRoot, '.rm-250c2898-2662-4c09-bdec-07a1b332328d')
    mkdirSync(claimDir, { recursive: false, mode: 0o700 })
    writeFileSync(join(claimDir, 'leaked.txt'), 'candidate-src\n')
    const claimId = identity(claimDir)
    const nowC = Date.now()
    dbCl.exec("INSERT INTO runs(id,epoch,created,paused,access) VALUES('run-r14',1,?,0,'rw')", nowC)
    dbCl.exec(
      "INSERT INTO integrations(id,run,epoch,state,repo_key,cleanup_state,created,updated) VALUES('int-r14-claim','run-r14',1,'failed','cl14','active',?,?)",
      nowC,
      nowC,
    )
    dbCl.exec(
      "INSERT INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated,claim_path) VALUES(?,'int-r14-claim','','candidate_stage_dir',?,'claimed',?,?,?)",
      origStage,
      claimId,
      nowC,
      nowC,
      claimDir,
    )
    // Recovery via `runGcAsync` MUST locate & remove `.rm-*` by persisted `claim_path` + matching identity!
    await runGcAsync(dbCl, cfgCl, { ttlHours: 1, pruneObjects: true })
    assert.equal(existsSync(claimDir), false, 'Interrupted .rm-* claim directory MUST be removed by recovery/GC!')
    const resRow = dbCl.row('SELECT cleanup_state, claim_path FROM integration_resources WHERE path=?', origStage)
    assert.equal(resRow.cleanup_state, 'removed')
    assert.equal(resRow.claim_path, null)
    const intRow = dbCl.row("SELECT cleanup_state FROM integrations WHERE id='int-r14-claim'")
    assert.equal(intRow.cleanup_state, 'removed')
    dbCl.db.close()
  }

  // P2-01: O(1)-process batched `--no-filters` import for 128 `.gitattributes` files AND 128 symlinks!
  {
    const pRaw = mkRepo('r14-p201-batched-raw-blobs')
    const cfgRaw = mkCfg(pRaw, 'raw14')
    const dbRaw = new Store(':memory:')
    const routerRaw = new Router(cfgRaw)
    const rRaw = runWriter(dbRaw, cfgRaw, routerRaw, 'raw14', 'raw14-1', (wp) => {
      for (let i = 0; i < 128; i++) {
        const dA = join(wp, 'attr', `d${i}`)
        mkdirSync(dA, { recursive: true })
        writeFileSync(join(dA, '.gitattributes'), `* text=auto\n`)
        const dS = join(wp, 'sym', `s${i}`)
        mkdirSync(dS, { recursive: true })
        symlinkSync(`../target-${i}.txt`, join(dS, 'link'))
      }
    })
    const t0 = performance.now()
    const intRaw = await integrateRun(dbRaw, cfgRaw, rRaw.run, { configProvider: () => cfgRaw })
    const elapsedMs = performance.now() - t0
    assert.equal(intRaw.integrated, true, '128 .gitattributes + 128 symlinks MUST integrate cleanly: ' + intRaw.reason)
    assert.equal(
      gitRaw(pRaw, 'cat-file', 'blob', intRaw.commit + ':sym/s127/link').toString('utf8'),
      '../target-127.txt',
    )
    assert.equal(
      gitRaw(pRaw, 'cat-file', 'blob', intRaw.commit + ':attr/d127/.gitattributes').toString('utf8'),
      '* text=auto\n',
    )
    assert.ok(elapsedMs < 4000, '128 .gitattributes + 128 symlinks batched integration MUST stay fast, got ' + elapsedMs.toFixed(0) + 'ms')
    dbRaw.db.close()
  }
})

test('Round 15 P0-01 & P1-01..05: Frozen-snapshot concurrent-modification-proof verification (Copy & Git), strict applyCopy DB credential check, unified Scheduler/Store verification_mismatch & origin lease release, full checkpoint staged+files digest recomputation, atomic finalizeDb preservation & inspection_pending crash guard, v15->v16 historical Copy Writer reverify-only recovery', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true'], extraRepo = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify, ...extraRepo }
    return c
  }

  // P0-01: Concurrent workspace edits during `verifyResult()` on BOTH Copy Writer AND Git Writer!
  // Initial `a = FAIL`; concurrent background timers flip `w.path/a` to `PASS` mid-verify and back to `FAIL` before verify exits.
  // Frozen-snapshot verification MUST ONLY see `FAIL` and return `verified: false`!
  {
    const abaCmd = ['sh', '-c', 'sleep 0.3; grep -q PASS a; rc=$?; sleep 0.4; exit "$rc"']

    // (A) Copy Writer ABA test
    const pAbaCp = join(root, 'r15-p001-aba-copy')
    mkdirSync(pAbaCp, { recursive: true })
    writeFileSync(join(pAbaCp, 'a'), 'INIT\n')
    const cfgAbaCp = mkCfg(pAbaCp, 'abacp', abaCmd)
    mkdirSync(join(process.env.XDG_CONFIG_HOME, 'omen'), { recursive: true })
    writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgAbaCp))
    const dbAbaCp = new Store(':memory:')
    const routerAbaCp = new Router(cfgAbaCp)
    const subAbaCp = dbAbaCp.submit(
      requests.run.parse({ key: 'aba-cp-1', repo: 'abacp', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerAbaCp,
    )
    const wAbaCp = allocateCopy(cfgAbaCp.repos['abacp'], subAbaCp.task)
    const [jAbaCp] = dbAbaCp.admit(
      [{ task: subAbaCp.task, work: wAbaCp, facts: resolveFacts(cfgAbaCp.repos['abacp'], true) }],
      routerAbaCp,
    )
    writeFileSync(join(wAbaCp.path, 'a'), 'FAIL\n')
    privateDir(dir(jAbaCp.attempt))
    const tFlip1 = setTimeout(() => writeFileSync(join(wAbaCp.path, 'a'), 'PASS\n'), 120)
    const tFlip2 = setTimeout(() => writeFileSync(join(wAbaCp.path, 'a'), 'FAIL\n'), 500)
    try {
      const outAbaCp = await verifyResult(jAbaCp, { answer: 'ok' }, new AbortController())
      assert.equal(outAbaCp.verified, false, 'Copy Writer ABA flip during verifyResult MUST NOT pass!')
      assert.equal(outAbaCp.verifiedDigest, undefined)
    } finally {
      clearTimeout(tFlip1)
      clearTimeout(tFlip2)
    }
    assert.equal(readFileSync(join(pAbaCp, 'a'), 'utf8'), 'INIT\n')
    dbAbaCp.db.close()

    // (B) Git Writer ABA test
    const pAbaGit = mkRepo('r15-p001-aba-git')
    const cfgAbaGit = mkCfg(pAbaGit, 'abagit', abaCmd)
    writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgAbaGit))
    const dbAbaGit = new Store(':memory:')
    const routerAbaGit = new Router(cfgAbaGit)
    const subAbaGit = dbAbaGit.submit(
      requests.run.parse({ key: 'aba-git-1', repo: 'abagit', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerAbaGit,
    )
    const wAbaGit = allocate(cfgAbaGit.repos['abagit'], subAbaGit.task, true)
    const [jAbaGit] = dbAbaGit.admit(
      [{ task: subAbaGit.task, work: wAbaGit, facts: resolveFacts(cfgAbaGit.repos['abagit'], true) }],
      routerAbaGit,
    )
    writeFileSync(join(wAbaGit.path, 'a'), 'FAIL\n')
    privateDir(dir(jAbaGit.attempt))
    const gFlip1 = setTimeout(() => writeFileSync(join(wAbaGit.path, 'a'), 'PASS\n'), 120)
    const gFlip2 = setTimeout(() => writeFileSync(join(wAbaGit.path, 'a'), 'FAIL\n'), 500)
    try {
      const outAbaGit = await verifyResult(jAbaGit, { answer: 'ok' }, new AbortController())
      assert.equal(outAbaGit.verified, false, 'Git Writer ABA flip during verifyResult MUST NOT pass!')
      assert.equal(outAbaGit.verifiedDigest, undefined)
    } finally {
      clearTimeout(gFlip1)
      clearTimeout(gFlip2)
    }
    dbAbaGit.db.close()
  }

  // P1-01: `applyCopy()` MUST reject missing DB context, mismatched caller `verifiedDigest`, and blocked tasks!
  {
    const pAp = join(root, 'r15-p101-apply-lockdown')
    mkdirSync(pAp, { recursive: true })
    writeFileSync(join(pAp, 'a'), 'ORIG\n')
    const cfgAp = mkCfg(pAp, 'ap15', ['sh', '-c', 'grep -q PASS a'])
    const dbAp = new Store(':memory:')
    const routerAp = new Router(cfgAp)
    const subAp = dbAp.submit(
      requests.run.parse({ key: 'ap15-1', repo: 'ap15', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerAp,
    )
    const wAp = allocateCopy(cfgAp.repos['ap15'], subAp.task)
    const [jAp] = dbAp.admit(
      [{ task: subAp.task, work: wAp, facts: resolveFacts(cfgAp.repos['ap15'], true) }],
      routerAp,
    )
    writeFileSync(join(wAp.path, 'a'), 'PASS\n')
    privateDir(dir(jAp.attempt))
    const goodSnap = checkpoint(jAp)
    dbAp.finish(
      jAp,
      { answer: 'ok', verified: true, checkpoint: goodSnap.digest, verifiedDigest: goodSnap.digest },
      cfgAp,
    )
    // Mutate copy AFTER finish and recompute live digest:
    writeFileSync(join(wAp.path, 'a'), 'MISMATCHED_FAIL\n')
    const mismatchedDigest = copySnapshot(wAp).digest
    assert.throws(() => applyCopy(wAp, mismatchedDigest), /APPLY_UNAUTHORIZED/)
    assert.throws(
      () => applyCopy(wAp, mismatchedDigest, { taskId: subAp.task, db: dbAp, verifiedDigest: mismatchedDigest }),
      /WORKSPACE_CHANGED_AFTER_VERIFICATION/,
    )
    assert.throws(
      () => applyCopy(wAp, mismatchedDigest, { taskId: subAp.task, db: dbAp }),
      /WORKSPACE_CHANGED_AFTER_VERIFICATION/,
    )
    assert.equal(readFileSync(join(pAp, 'a'), 'utf8'), 'ORIG\n')
    dbAp.db.close()
  }

  // P1-02: Unified Scheduler (`verificationMismatch: true`) AND direct `Store.finish()` produce
  // IDENTICAL `verification_mismatch` outcome, clear `expected`/`verifiedDigest`, and release Copy origin leases!
  {
    const pMis = join(root, 'r15-p102-unified-mismatch')
    mkdirSync(pMis, { recursive: true })
    writeFileSync(join(pMis, 'a'), 'ORIG\n')
    const cfgMis = mkCfg(pMis, 'mis15', ['true'])
    const dbMis = new Store(':memory:')
    const routerMis = new Router(cfgMis)
    const sub1 = dbMis.submit(
      requests.run.parse({ key: 'mis15-1', repo: 'mis15', goal: 'w1', access: 'rw', role: 'core_coder' }),
      routerMis,
    )
    const w1 = allocateCopy(cfgMis.repos['mis15'], sub1.task)
    const [j1] = dbMis.admit(
      [{ task: sub1.task, work: w1, facts: resolveFacts(cfgMis.repos['mis15'], true) }],
      routerMis,
    )
    writeFileSync(join(w1.path, 'a'), 'V1\n')
    privateDir(dir(j1.attempt))
    const vDig = copySnapshot(w1).digest
    writeFileSync(join(w1.path, 'a'), 'V2\n')
    const cSnap = checkpoint(j1)
    // Scheduler-style finish with `verificationMismatch: true`:
    dbMis.finish(
      j1,
      {
        answer: 'ok',
        verified: true,
        verifiedDigest: vDig,
        verificationMismatch: true,
        reason: 'WORKSPACE_CHANGED_AFTER_VERIFICATION: scheduler mismatch',
        checkpoint: cSnap.digest,
        changes: cSnap.paths,
      },
      cfgMis,
    )
    const t1 = dbMis.task(sub1.task)
    assert.equal(t1.phase, 'blocked')
    assert.match(String(t1.reason), /WORKSPACE_CHANGED_AFTER_VERIFICATION/)
    assert.equal(t1.expected, undefined)
    assert.equal(t1.verifiedDigest, undefined)
    assert.equal(dbMis.row('SELECT outcome FROM attempts WHERE id=?', j1.attempt).outcome, 'verification_mismatch')
    // Origin path/inode leases MUST be released while isolated copy lease stays intact:
    assert.equal(dbMis.row('SELECT 1 FROM leases WHERE k=?', 'path:' + w1.origin), undefined)
    assert.equal(dbMis.row('SELECT 1 FROM leases WHERE k=?', 'inode:' + w1.originIdentity), undefined)
    assert.ok(dbMis.row('SELECT 1 FROM leases WHERE k=?', 'path:' + w1.path))
    // 2nd Copy Writer on the SAME origin repo MUST admit immediately with zero manual SQL cleanup!
    const sub2 = dbMis.submit(
      requests.run.parse({ key: 'mis15-2', repo: 'mis15', goal: 'w2', access: 'rw', role: 'core_coder' }),
      routerMis,
    )
    const w2 = allocateCopy(cfgMis.repos['mis15'], sub2.task)
    const admitted2 = dbMis.admit(
      [{ task: sub2.task, work: w2, facts: resolveFacts(cfgMis.repos['mis15'], true) }],
      routerMis,
    )
    assert.equal(admitted2.length, 1, 'Second Copy Writer MUST admit cleanly after first blocked on mismatch!')
    dbMis.db.close()
  }

  // P1-03: Mutating `checkpoint.files = []`, `changes = []`, AND updating `filesDigest = hash(stable([]))`
  // while keeping `checkpoint.digest` & `verifiedDigest` MUST be caught by full `hash(stable([workspace, staged, files]))` recomputation!
  {
    const pCk3 = mkRepo('r15-p103-full-digest-bind')
    const cfgCk3 = mkCfg(pCk3, 'ck315')
    const dbCk3 = new Store(':memory:')
    const routerCk3 = new Router(cfgCk3)
    const subCk3 = dbCk3.submit(
      requests.run.parse({ key: 'ck315-1', repo: 'ck315', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCk3,
    )
    const wCk3 = allocate(cfgCk3.repos['ck315'], subCk3.task, true)
    const [jCk3] = dbCk3.admit(
      [{ task: subCk3.task, work: wCk3, facts: resolveFacts(cfgCk3.repos['ck315'], true) }],
      routerCk3,
    )
    const bContent = Buffer.from('p103-real-file\n')
    writeFileSync(join(wCk3.path, 'b'), bContent)
    privateDir(dir(jCk3.attempt))
    const snapCk3 = checkpoint(jCk3)
    // Rewrite `checkpoint` + `changes` to empty arrays with matching `filesDigest` AND delete CAS object!
    const ckPath = join(dir(jCk3.attempt), 'checkpoint')
    const ckJson = JSON.parse(readFileSync(ckPath, 'utf8'))
    assert.equal(typeof ckJson.staged, 'string', 'checkpoint MUST persist staged string for full digest recomputation!')
    ckJson.files = []
    ckJson.filesDigest = hash('[]')
    writeFileSync(ckPath, JSON.stringify(ckJson))
    writeFileSync(join(dir(jCk3.attempt), 'changes'), '[]')
    rmSync(join(state, 'objects', hash(bContent)), { force: true })
    dbCk3.finish(
      jCk3,
      {
        answer: 'done',
        verified: true,
        checkpoint: snapCk3.digest,
        verifiedDigest: snapCk3.digest,
        changes: snapCk3.paths,
      },
      cfgCk3,
    )
    const tCk3 = dbCk3.task(subCk3.task)
    assert.equal(tCk3.phase, 'blocked', 'Modified checkpoint.files MUST be caught by full digest recomputation!')
    assert.match(String(tCk3.reason), /CAS_INTEGRITY_FAILED/)
    dbCk3.db.close()
  }

  // P1-04: Pre-verify contamination preservation MUST commit atomically inside `finalizeDb`, AND
  // crashed `'inspection_pending'` `verify_exec_dir` containing `manual.txt` MUST NEVER be deleted by recovery/GC!
  {
    const pCon = mkRepo('r15-p104-atomic-preserve')
    const cfgCon = mkCfg(pCon, 'con15', ['true'])
    const dbCon = new Store(':memory:')
    const routerCon = new Router(cfgCon)
    const subCon = dbCon.submit(
      requests.run.parse({ key: 'con15-1', repo: 'con15', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerCon,
    )
    const wCon = allocate(cfgCon.repos['con15'], subCon.task, true)
    const [jCon] = dbCon.admit(
      [{ task: subCon.task, work: wCon, facts: resolveFacts(cfgCon.repos['con15'], true) }],
      routerCon,
    )
    writeFileSync(join(wCon.path, 'b'), 'ok\n')
    privateDir(dir(jCon.attempt))
    const snapCon = checkpoint(jCon)
    dbCon.finish(
      jCon,
      {
        answer: 'done',
        verified: true,
        checkpoint: snapCon.digest,
        verifiedDigest: snapCon.digest,
        changes: snapCon.paths,
      },
      cfgCon,
    )
    // Inject `manual.txt` into `vexec-*` as soon as `verify_exec_dir` is created (`inspection_pending`),
    // AND assert that AT THE MOMENT `integrations.state='failed'` commits inside `finalizeDb`,
    // `integration_resources.cleanup_state` is ALREADY `'preserved'` atomically!
    let injectedExecDir = null
    let sawAtomicPreservedOnFailed = false
    const origExecCon = dbCon.exec.bind(dbCon)
    dbCon.exec = (sql, ...args) => {
      const out = origExecCon(sql, ...args)
      if (
        !injectedExecDir &&
        typeof sql === 'string' &&
        sql.includes('UPDATE integration_resources SET resource_identity=?,cleanup_state=?') &&
        typeof args[3] === 'string' &&
        args[3].includes('/vexec-')
      ) {
        injectedExecDir = args[3]
        assert.equal(args[1], 'inspection_pending', 'verify_exec_dir MUST start in inspection_pending!')
        writeFileSync(join(injectedExecDir, 'manual.txt'), 'human-evidence\n')
      }
      if (
        injectedExecDir &&
        typeof sql === 'string' &&
        sql.includes('UPDATE integrations SET state=?') &&
        args[0] === 'failed'
      ) {
        const rr = dbCon.row('SELECT cleanup_state FROM integration_resources WHERE path=?', injectedExecDir)
        sawAtomicPreservedOnFailed = rr?.cleanup_state === 'preserved'
      }
      return out
    }
    try {
      const resCon = await integrateRun(dbCon, cfgCon, subCon.run, { configProvider: () => cfgCon })
      assert.equal(resCon.integrated, false)
      assert.equal(sawAtomicPreservedOnFailed, true, 'verify_exec_dir MUST be preserved ATOMICALLY inside finalizeDb failed tx!')
      assert.ok(injectedExecDir)
      assert.equal(readFileSync(join(injectedExecDir, 'manual.txt'), 'utf8'), 'human-evidence\n')
      // Subsequent recovery + GC MUST preserve `manual.txt`!
      recoverIntegrations(dbCon, cfgCon)
      await runGcAsync(dbCon, cfgCon, { ttlHours: 1 })
      assert.equal(readFileSync(join(injectedExecDir, 'manual.txt'), 'utf8'), 'human-evidence\n')
      // Even if a crash happened BEFORE `finalizeDb` (row still `inspection_pending`), GC MUST inspect and preserve `manual.txt`!
      origExecCon("UPDATE integration_resources SET cleanup_state='inspection_pending' WHERE path=?", injectedExecDir)
      await runGcAsync(dbCon, cfgCon, { ttlHours: 1 })
      assert.equal(readFileSync(join(injectedExecDir, 'manual.txt'), 'utf8'), 'human-evidence\n')
      assert.equal(
        dbCon.row('SELECT cleanup_state FROM integration_resources WHERE path=?', injectedExecDir).cleanup_state,
        'preserved',
      )
      rmSync(injectedExecDir, { recursive: true, force: true })
    } finally {
      dbCon.exec = origExecCon
      dbCon.db.close()
    }
  }

  // P1-05: Real Schema v15 -> v16 upgrade of an unapplied historical succeeded Copy Writer (missing `verifiedDigest`):
  // Migration MUST mark `needsReverify: true` & `phase: 'blocked'` (NEVER fake `verifiedDigest = expected`),
  // then `reverifyCopyTask()` re-verifies frozen snapshot WITHOUT model calls, and `applyCopy()` succeeds cleanly!
  {
    const pUp = join(root, 'r15-p105-v15-copy-reverify')
    mkdirSync(pUp, { recursive: true })
    writeFileSync(join(pUp, 'a'), 'OLD\n')
    const cfgUp = mkCfg(pUp, 'up15', ['sh', '-c', 'grep -q GOOD a'])
    mkdirSync(join(process.env.XDG_CONFIG_HOME, 'omen'), { recursive: true })
    writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgUp))
    const upDbPath = join(root, 'r15-v15-copy-upgrade.db')
    const seedUp = new Store(upDbPath)
    const routerUp = new Router(cfgUp)
    const subUp = seedUp.submit(
      requests.run.parse({ key: 'up15-1', repo: 'up15', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerUp,
    )
    const wUp = allocateCopy(cfgUp.repos['up15'], subUp.task)
    const [jUp] = seedUp.admit(
      [{ task: subUp.task, work: wUp, facts: resolveFacts(cfgUp.repos['up15'], true) }],
      routerUp,
    )
    writeFileSync(join(wUp.path, 'a'), 'GOOD\n')
    privateDir(dir(jUp.attempt))
    const snapUp = checkpoint(jUp)
    seedUp.finish(
      jUp,
      { answer: 'done', verified: true, checkpoint: snapUp.digest, verifiedDigest: snapUp.digest },
      cfgUp,
    )
    // Downgrade DB back to exact v15 state (strip `verifiedDigest`, drop `claim_path`, set `user_version=15`):
    const tData = JSON.parse(seedUp.row('SELECT data FROM tasks WHERE id=?', subUp.task).data)
    delete tData.verifiedDigest
    seedUp.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(tData), subUp.task)
    seedUp.db.exec(
      "DROP TABLE integration_resources; CREATE TABLE integration_resources(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,verify_id TEXT NOT NULL,resource_kind TEXT NOT NULL,resource_identity TEXT,cleanup_state TEXT NOT NULL DEFAULT 'active',created INTEGER NOT NULL,updated INTEGER NOT NULL); PRAGMA user_version=15;",
    )
    seedUp.db.close()

    // Reopen -> triggers v15 -> v16 migration!
    const upDb = new Store(upDbPath)
    assert.equal(upDb.row('PRAGMA user_version').user_version, 17)
    const tMigrated = upDb.task(subUp.task)
    assert.equal(tMigrated.phase, 'blocked', 'Unverified v15 Copy Writer MUST be flagged for reverify, not blindly trusted!')
    assert.equal(tMigrated.needsReverify, true)
    assert.equal(tMigrated.verifiedDigest, undefined)
    assert.equal(tMigrated.expected, snapUp.digest)
    assert.throws(
      () => applyCopy(wUp, snapUp.digest, { taskId: subUp.task, db: upDb }),
      /APPLY_UNAUTHORIZED|WORKSPACE_CHANGED_AFTER_VERIFICATION/,
    )
    // Migrated `needsReverify` Copy Writer MUST be protected from auto-GC even past TTL!
    upDb.exec('UPDATE events SET at=0 WHERE run=?', subUp.run)
    const gcProt1 = await runGcAsync(upDb, cfgUp, { ttlHours: 1, quarantineGraceMs: 0 })
    assert.equal(gcProt1.quarantined, 0, 'needsReverify Copy Writer MUST NEVER be quarantined by GC!')
    assert.equal(gcProt1.copiesRemoved, 0, 'needsReverify Copy Writer MUST NEVER be deleted by GC!')
    assert.equal(existsSync(wUp.path), true)
    // Verify-only recovery (ZERO model calls!):
    const revRes = await reverifyCopyTask(upDb, cfgUp, subUp.task)
    assert.equal(revRes.verified, true, 'reverifyCopyTask MUST verify preserved Copy workspace cleanly: ' + revRes.reason)
    assert.equal(revRes.verifiedDigest, snapUp.digest)
    const tAfterRev = upDb.task(subUp.task)
    assert.equal(tAfterRev.phase, 'succeeded')
    assert.equal(tAfterRev.verifiedDigest, snapUp.digest)
    assert.equal(tAfterRev.needsReverify, undefined)
    // Now `applyCopy` succeeds cleanly and writes preserved `GOOD` to origin!
    assert.deepEqual(applyCopy(wUp, snapUp.digest, { taskId: subUp.task, db: upDb }), ['a'])
    assert.equal(readFileSync(join(pUp, 'a'), 'utf8'), 'GOOD\n')

    // Policy-blocked Copy Writer MUST NEVER be promoted by `reverifyCopyTask()`!
    const subPol = upDb.submit(
      requests.run.parse({ key: 'up15-pol', repo: 'up15', goal: 'pol', access: 'rw', role: 'core_coder' }),
      routerUp,
    )
    const wPol = allocateCopy(cfgUp.repos['up15'], subPol.task)
    const [jPol] = upDb.admit(
      [{ task: subPol.task, work: wPol, facts: resolveFacts(cfgUp.repos['up15'], true) }],
      routerUp,
    )
    writeFileSync(join(wPol.path, 'a'), 'GOOD\n')
    privateDir(dir(jPol.attempt))
    const snapPol = checkpoint(jPol)
    upDb.finish(
      jPol,
      { answer: 'denied', verified: false, fault: 'policy', deniedOps: 1, checkpoint: snapPol.digest },
      cfgUp,
    )
    assert.equal(upDb.task(subPol.task).phase, 'blocked')
    await assert.rejects(
      () => reverifyCopyTask(upDb, cfgUp, subPol.task),
      /does not require schema-upgrade reverification/,
      'Policy-blocked Copy Writer MUST NEVER be promoted via reverifyCopyTask!',
    )

    // Concurrent `retry` or `cancel` during slow `reverifyCopyTask()` MUST fence & reject without overwriting state!
    for (const raceOp of ['retry', 'cancel']) {
      const cfgSlow = mkCfg(pUp, 'up15', ['sh', '-c', 'sleep 0.25; grep -q GOOD a'])
      writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgSlow))
      const subRace = upDb.submit(
        requests.run.parse({ key: 'up15-race-' + raceOp, repo: 'up15', goal: 'r', access: 'rw', role: 'core_coder' }),
        new Router(cfgSlow),
      )
      const wRace = allocateCopy(cfgSlow.repos['up15'], subRace.task)
      const [jRace] = upDb.admit(
        [{ task: subRace.task, work: wRace, facts: resolveFacts(cfgSlow.repos['up15'], true) }],
        new Router(cfgSlow),
      )
      writeFileSync(join(wRace.path, 'a'), 'GOOD\n')
      privateDir(dir(jRace.attempt))
      const snapRace = checkpoint(jRace)
      upDb.finish(
        jRace,
        { answer: 'ok', verified: true, checkpoint: snapRace.digest, verifiedDigest: snapRace.digest },
        cfgSlow,
      )
      // Simulate upgraded v15 `needsReverify` state:
      const tRaceData = JSON.parse(upDb.row('SELECT data FROM tasks WHERE id=?', subRace.task).data)
      delete tRaceData.verifiedDigest
      tRaceData.needsReverify = true
      tRaceData.phase = 'blocked'
      upDb.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify(tRaceData), subRace.task)

      const revPromise = reverifyCopyTask(upDb, cfgSlow, subRace.task)
      let j2 = null
      const tTimer = setTimeout(() => {
        upDb.control(requests.control.parse({ key: 'ctrl-' + raceOp, op: raceOp, target: subRace.run, epoch: 1 }))
        if (raceOp === 'retry') {
          ;[j2] = upDb.admit(
            [{ task: subRace.task, work: wRace, facts: resolveFacts(cfgSlow.repos['up15'], true) }],
            new Router(cfgSlow),
          )
        }
      }, 60)
      try {
        await assert.rejects(
          () => revPromise,
          /Task state changed during reverification/,
          'Concurrent ' + raceOp + ' MUST fence reverifyCopyTask!',
        )
      } finally {
        clearTimeout(tTimer)
      }
      if (raceOp === 'cancel') {
        assert.equal(upDb.task(subRace.task).phase, 'cancelled')
      } else {
        assert.equal(upDb.task(subRace.task).phase, 'running')
        assert.ok(j2)
        assert.equal(
          upDb.finish(j2, { answer: 'fail2', fault: 'task', checkpoint: snapRace.digest }, cfgSlow),
          true,
          'Active retried attempt MUST still finish cleanly!',
        )
      }
    }

    // Expired orphaned `state/tmp/vfy-<uuid>` frozen verify dir MUST be reclaimed by GC!
    const orphanVfy = join(privateDir(join(state, 'tmp')), 'vfy-aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee')
    mkdirSync(orphanVfy, { recursive: false, mode: 0o700 })
    writeFileSync(join(orphanVfy, 'f.txt'), 'temp\n')
    const oldVfySec = Math.floor((Date.now() - 200 * 3600 * 1000) / 1000)
    utimesSync(orphanVfy, oldVfySec, oldVfySec)
    await runGcAsync(upDb, cfgUp, { ttlHours: 1 })
    assert.equal(existsSync(orphanVfy), false, 'Expired orphaned vfy-* frozen dir MUST be reclaimed by GC!')
    upDb.db.close()
  }
})

test('Round 16 recovery & verification regressions: verifyFrozenGitVerifyDir rejects recreated deleted tracked files (while allowing file->dir replacement), recoverCopyApplies unblocks v15->v16 migrated tasks with committed apply-backups so accept succeeds, and runGc/runGcAsync protect session archives needed by queued/running/non-expired resume tasks', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'baseline'), 'orig\n')
    writeFileSync(join(p, 'replace_me'), 'was-file\n')
    git(p, 'add', 'baseline', 'replace_me')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true']) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify }
    return c
  }

  // 1. `verifyFrozenGitVerifyDir` MUST reject verifier recreating a deleted tracked file,
  //    AND MUST allow a legitimate Writer file->directory replacement (`replace_me` -> `replace_me/child.txt`)!
  {
    const pDel = mkRepo('r16-git-deleted-recreate')
    const cfgDel = mkCfg(pDel, 'del16')
    const dbDel = new Store(':memory:')
    const routerDel = new Router(cfgDel)
    const subDel = dbDel.submit(
      requests.run.parse({ key: 'del16-1', repo: 'del16', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerDel,
    )
    const wDel = allocate(cfgDel.repos['del16'], subDel.task, true)
    // Writer deletes `baseline` AND replaces file `replace_me` with directory `replace_me/child.txt`!
    rmSync(join(wDel.path, 'baseline'))
    rmSync(join(wDel.path, 'replace_me'))
    mkdirSync(join(wDel.path, 'replace_me'), { recursive: true })
    writeFileSync(join(wDel.path, 'replace_me', 'child.txt'), 'now-dir\n')
    const snapDel = snapshot(wDel, false)
    const vdir = join(privateDir(join(state, 'tmp')), 'vfy-11111111-2222-4333-8444-555555555555')
    const vidxDir = join(privateDir(join(state, 'tmp')), 'vfyidx-11111111-2222-4333-8444-555555555555')
    try {
      const ctx = materializeFrozenGitVerifyDir(wDel, snapDel.files, vdir, vidxDir)
      assert.equal(ctx.policy.deletedPaths.has('baseline'), true)
      assert.equal(ctx.policy.deletedPaths.has('replace_me'), true)
      // Untouched frozen dir (including legitimate file->dir replacement `replace_me/child.txt`) passes!
      assert.equal(verifyFrozenGitVerifyDir(vdir, ctx), true)
      // Verifier recreating deleted tracked file `baseline` MUST be rejected!
      writeFileSync(join(vdir, 'baseline'), 'recreated-by-verifier\n')
      assert.equal(
        verifyFrozenGitVerifyDir(vdir, ctx),
        false,
        'verifyFrozenGitVerifyDir MUST reject verifier recreating a deleted tracked file!',
      )
      // Even recreating `baseline` as an empty directory MUST be rejected!
      rmSync(join(vdir, 'baseline'))
      mkdirSync(join(vdir, 'baseline'))
      assert.equal(
        verifyFrozenGitVerifyDir(vdir, ctx),
        false,
        'verifyFrozenGitVerifyDir MUST reject verifier creating an empty dir at deleted tracked path!',
      )
    } finally {
      rmSync(vdir, { recursive: true, force: true })
      rmSync(vidxDir, { recursive: true, force: true })
      dbDel.db.close()
    }
  }

  // 2. Schema v15->v16 upgraded Copy Writer whose `apply-backups` already has a `completed` tx:
  //    `recoverCopyApplies(db)` MUST backfill `'applied'`, clear `needsReverify`, restore `phase='succeeded'`,
  //    and allow `control({ op: 'accept' })` cleanly!
  {
    const pRec = join(root, 'r16-copy-recover-unblock')
    mkdirSync(pRec, { recursive: true })
    writeFileSync(join(pRec, 'a'), 'BASE\n')
    const cfgRec = mkCfg(pRec, 'rec16', ['true'])
    const recDbPath = join(root, 'r16-v15-applied-recover.db')
    const seedRec = new Store(recDbPath)
    const routerRec = new Router(cfgRec)
    const subRec = seedRec.submit(
      requests.run.parse({ key: 'rec16-1', repo: 'rec16', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerRec,
    )
    const wRec = allocateCopy(cfgRec.repos['rec16'], subRec.task)
    const [jRec] = seedRec.admit(
      [{ task: subRec.task, work: wRec, facts: resolveFacts(cfgRec.repos['rec16'], true) }],
      routerRec,
    )
    writeFileSync(join(wRec.path, 'a'), 'APPLIED\n')
    privateDir(dir(jRec.attempt))
    const snapRec = checkpoint(jRec)
    seedRec.finish(
      jRec,
      { answer: 'ok', verified: true, checkpoint: snapRec.digest, verifiedDigest: snapRec.digest },
      cfgRec,
    )
    // Simulate Schema v15 state where disk apply completed (`apply-backups/<tx>/tx.json`) before `'applied'` hit SQLite!
    const tRecData = JSON.parse(seedRec.row('SELECT data FROM tasks WHERE id=?', subRec.task).data)
    delete tRecData.verifiedDigest
    seedRec.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(tRecData), subRec.task)
    seedRec.db.exec(
      "DROP TABLE integration_resources; CREATE TABLE integration_resources(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,verify_id TEXT NOT NULL,resource_kind TEXT NOT NULL,resource_identity TEXT,cleanup_state TEXT NOT NULL DEFAULT 'active',created INTEGER NOT NULL,updated INTEGER NOT NULL); PRAGMA user_version=15;",
    )
    seedRec.db.close()

    const txDir = join(privateDir(join(state, 'apply-backups')), 'r16-tx-' + subRec.task)
    mkdirSync(txDir, { recursive: true, mode: 0o700 })
    writeFileSync(
      join(txDir, 'tx.json'),
      JSON.stringify({
        id: 'r16-tx-' + subRec.task,
        taskId: subRec.task,
        origin: pRec,
        originIdentity: wRec.originIdentity,
        durableBackupDir: txDir,
        state: 'completed',
        committedDisk: true,
        created: Date.now(),
        updated: Date.now(),
        entries: [{ path: 'a', dest: join(pRec, 'a') }],
      }),
    )
    try {
      const dbRec = new Store(recDbPath)
      assert.equal(dbRec.task(subRec.task).phase, 'blocked')
      assert.equal(dbRec.task(subRec.task).needsReverify, true)
      const rec = recoverCopyApplies(dbRec)
      assert.equal(rec.completed, 1)
      const tUnblocked = dbRec.task(subRec.task)
      assert.equal(tUnblocked.phase, 'succeeded', 'Recovered committed Copy apply MUST restore phase=succeeded!')
      assert.equal(tUnblocked.needsReverify, undefined, 'Recovered committed Copy apply MUST clear needsReverify!')
      assert.ok(dbRec.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", subRec.task))
      // Now `accept` MUST succeed cleanly!
      dbRec.control(requests.control.parse({ key: 'acc-r16', op: 'accept', epoch: 1, target: subRec.run }))
      assert.equal(dbRec.task(subRec.task).phase, 'accepted')
      dbRec.db.close()
    } finally {
      rmSync(txDir, { recursive: true, force: true })
    }
  }

  // 3. BOTH `runGc` AND `runGcAsync` (dryRun AND real) MUST protect an expired accepted task's
  //    `native-session` archive while another task with `spec.resume === first.task` is `queued`!
  //    Once the resuming task is cancelled, GC reclaims the archive and atomically blocks new resumes!
  {
    const pRes = mkRepo('r16-gc-resume-protect')
    const cfgRes = mkCfg(pRes, 'res16', ['true'])
    const dbRes = new Store(':memory:')
    const routerRes = new Router(cfgRes)
    const first = dbRes.submit(
      requests.run.parse({ key: 'res16-1', repo: 'res16', goal: 'read1', access: 'ro', role: 'core_coder' }),
      routerRes,
    )
    const w1 = inspect(cfgRes.repos['res16'], pRes, false)
    const [j1] = dbRes.admit(
      [{ task: first.task, work: w1, facts: resolveFacts(cfgRes.repos['res16'], false) }],
      routerRes,
    )
    const attDir = privateDir(dir(j1.attempt))
    writeFileSync(join(attDir, 'native-session'), 'saved-session-bytes\n')
    dbRes.finish(
      j1,
      { answer: 'ok', verified: true, session: 'sess-r16', resumable: true },
      cfgRes,
    )
    dbRes.control(requests.control.parse({ key: 'res16-acc', op: 'accept', epoch: 1, target: first.run }))
    // Age `first` well past TTL!
    dbRes.exec('UPDATE events SET at=0 WHERE run=?', first.run)
    // Queue `second` resuming `first.task`!
    const second = dbRes.submit(
      requests.run.parse({
        key: 'res16-2',
        repo: 'res16',
        goal: 'read2',
        access: 'ro',
        role: 'core_coder',
        resume: first.task,
      }),
      routerRes,
    )
    assert.equal(dbRes.task(second.task).phase, 'queued')

    // Neither `runGc` nor `runGcAsync` (dryRun OR real) may touch `attDir`!
    const dSync = runGc(dbRes, cfgRes, { dryRun: true, ttlHours: 1 })
    assert.equal(dSync.runsCleaned, 0, 'runGc dryRun MUST protect archive needed by queued resume!')
    const dAsync = await runGcAsync(dbRes, cfgRes, { dryRun: true, ttlHours: 1 })
    assert.equal(dAsync.runsCleaned, 0, 'runGcAsync dryRun MUST protect archive needed by queued resume!')
    const rSync = runGc(dbRes, cfgRes, { ttlHours: 1 })
    assert.equal(rSync.runsCleaned, 0, 'runGc MUST NOT delete archive needed by queued resume!')
    const rAsync = await runGcAsync(dbRes, cfgRes, { ttlHours: 1 })
    assert.equal(rAsync.runsCleaned, 0, 'runGcAsync MUST NOT delete archive needed by queued resume!')
    assert.equal(existsSync(join(attDir, 'native-session')), true)
    assert.equal(dbRes.task(first.task).resumable, true)

    // After cancelling `second`, GC MUST clean `attDir` and mark `first.resumable = false`!
    dbRes.control(requests.control.parse({ key: 'res16-can', op: 'cancel', epoch: 1, target: second.run }))
    const rClean = await runGcAsync(dbRes, cfgRes, { ttlHours: 1 })
    assert.equal(rClean.runsCleaned, 1, 'Once resume dependent is cancelled, GC MUST reclaim expired archive!')
    assert.equal(existsSync(attDir), false)
    assert.equal(dbRes.task(first.task).resumable, false)
    assert.throws(
      () =>
        dbRes.submit(
          requests.run.parse({
            key: 'res16-3',
            repo: 'res16',
            goal: 'read3',
            access: 'ro',
            role: 'core_coder',
            resume: first.task,
          }),
          routerRes,
        ),
      /SESSION_ARCHIVE_UNAVAILABLE/,
    )
    dbRes.db.close()
  }
})

test('Round 17 P1-01..03 & P2-04..08: GC protects waiting/preparing resume tasks, adopt preserves needsReverify (while still fencing concurrent reverify), reverifyCopyTask enforces cfg.timeoutMs & releases permit, retry rejects reclaimed resume archive, legacy tx.json materializes manifest.json before summary overwrite, committed apply with changed origin backfills on first recovery, verifyFrozenGitVerifyDir allows dir->symlink replacement, verifyResult releases permit on tmp init failure', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true'], extra = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify }
    Object.assign(c, extra)
    return c
  }

  // Finding #1 (P1) & #4 (P2): GC MUST protect archive for `waiting` (and `preparing`) resume tasks;
  // AND retrying an expired failed resume task after prior archive GC MUST reject with `SESSION_ARCHIVE_UNAVAILABLE`!
  {
    const pW = mkRepo('r17-wait-and-retry-resume')
    const cfgW = mkCfg(pW, 'w17')
    const dbW = new Store(':memory:')
    const routerW = new Router(cfgW)
    const first = dbW.submit(
      requests.run.parse({ key: 'w17-1', repo: 'w17', goal: 'r1', access: 'ro', role: 'core_coder' }),
      routerW,
    )
    const w1 = inspect(cfgW.repos['w17'], pW, false)
    const [j1] = dbW.admit(
      [{ task: first.task, work: w1, facts: resolveFacts(cfgW.repos['w17'], false) }],
      routerW,
    )
    const attDir = privateDir(dir(j1.attempt))
    writeFileSync(join(attDir, 'native-session'), 'session-payload\n')
    dbW.finish(j1, { answer: 'ok', verified: true, session: 's-w17', resumable: true }, cfgW)
    dbW.control(requests.control.parse({ key: 'w17-acc', op: 'accept', epoch: 1, target: first.run }))
    dbW.exec('UPDATE events SET at=0 WHERE run=?', first.run)

    const dep = dbW.submit(
      requests.run.parse({
        key: 'w17-2',
        repo: 'w17',
        goal: 'r2',
        access: 'ro',
        role: 'core_coder',
        resume: first.task,
      }),
      routerW,
    )
    // Transition dependent task to `waiting` (as scheduler does during provider cooldown) and `preparing`:
    for (const livePhase of ['waiting', 'preparing']) {
      dbW.persist(dbW.task(dep.task), livePhase)
      assert.equal(runGc(dbW, cfgW, { dryRun: true, ttlHours: 1 }).runsCleaned, 0, 'runGc MUST protect ' + livePhase)
      assert.equal((await runGcAsync(dbW, cfgW, { dryRun: true, ttlHours: 1 })).runsCleaned, 0, 'runGcAsync MUST protect ' + livePhase)
      assert.equal(runGc(dbW, cfgW, { ttlHours: 1 }).runsCleaned, 0)
      assert.equal(existsSync(join(attDir, 'native-session')), true)
    }

    // Finding #4: Fail dependent task, expire BOTH runs, reclaim prior archive, then verify retry rejects!
    dbW.persist(dbW.task(dep.task), 'failed', 'transient fail')
    dbW.exec('UPDATE events SET at=0 WHERE run=?', dep.run)
    const cleaned = await runGcAsync(dbW, cfgW, { ttlHours: 1 })
    assert.equal(cleaned.runsCleaned, 1)
    assert.equal(dbW.task(first.task).resumable, false)
    assert.throws(
      () => dbW.control(requests.control.parse({ key: 'w17-retry', op: 'retry', epoch: 1, target: dep.run })),
      /SESSION_ARCHIVE_UNAVAILABLE/,
      'Retrying expired resume task whose prior archive was reclaimed MUST fail with SESSION_ARCHIVE_UNAVAILABLE!',
    )
    assert.equal(dbW.task(dep.task).phase, 'failed')
    assert.equal(dbW.rows('SELECT * FROM leases WHERE holder=?', dep.task).length, 0)
    dbW.db.close()
  }

  // Finding #2 (P1) & #3 (P1) & #8 (P2):
  // - `adopt` preserves `needsReverify` & GC protection, while epoch bump still fences concurrent reverify
  // - `reverifyCopyTask` enforces `cfg.timeoutMs` and releases its verifier permit promptly
  // - `verifyResult` releases its verifier permit if `state/tmp` init throws!
  {
    const pAd = join(root, 'r17-adopt-timeout-permit')
    mkdirSync(pAd, { recursive: true })
    writeFileSync(join(pAd, 'a'), 'BASE\n')
    const cfgAd = mkCfg(pAd, 'ad17', ['sh', '-c', 'grep -q PASS a'], { timeoutMs: 1200 })
    cfgAd.admission.maxVerifiers = 1
    mkdirSync(join(process.env.XDG_CONFIG_HOME, 'omen'), { recursive: true })
    writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgAd))
    const adDbPath = join(root, 'r17-adopt.db')
    const seedAd = new Store(adDbPath)
    const routerAd = new Router(cfgAd)
    const subAd = seedAd.submit(
      requests.run.parse({ key: 'ad17-1', repo: 'ad17', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerAd,
    )
    const wAd = allocateCopy(cfgAd.repos['ad17'], subAd.task)
    const [jAd] = seedAd.admit(
      [{ task: subAd.task, work: wAd, facts: resolveFacts(cfgAd.repos['ad17'], true) }],
      routerAd,
    )
    writeFileSync(join(wAd.path, 'a'), 'PASS\n')
    privateDir(dir(jAd.attempt))
    const snapAd = checkpoint(jAd)
    seedAd.finish(
      jAd,
      { answer: 'ok', verified: true, checkpoint: snapAd.digest, verifiedDigest: snapAd.digest },
      cfgAd,
    )
    const td = JSON.parse(seedAd.row('SELECT data FROM tasks WHERE id=?', subAd.task).data)
    delete td.verifiedDigest
    seedAd.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(td), subAd.task)
    seedAd.db.exec(
      "DROP TABLE integration_resources; CREATE TABLE integration_resources(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,verify_id TEXT NOT NULL,resource_kind TEXT NOT NULL,resource_identity TEXT,cleanup_state TEXT NOT NULL DEFAULT 'active',created INTEGER NOT NULL,updated INTEGER NOT NULL); PRAGMA user_version=15;",
    )
    seedAd.db.close()

    const dbAd = new Store(adDbPath)
    assert.equal(dbAd.task(subAd.task).needsReverify, true)
    // Finding #2: `adopt` MUST keep `needsReverify === true` AND preserve GC protection!
    dbAd.control(requests.control.parse({ key: 'ad17-adopt', op: 'adopt', epoch: 1, target: subAd.run }))
    assert.equal(dbAd.task(subAd.task).phase, 'blocked')
    assert.equal(dbAd.task(subAd.task).needsReverify, true, 'adopt MUST preserve needsReverify!')
    dbAd.exec('UPDATE events SET at=0 WHERE run=?', subAd.run)
    const gcAd = await runGcAsync(dbAd, cfgAd, { ttlHours: 1, quarantineGraceMs: 0 })
    assert.equal(gcAd.quarantined, 0, 'Adopted needsReverify workspace MUST stay protected from GC!')

    // Finding #8: Corrupt `state/tmp` into a regular file so `privateDir(join(state, 'tmp'))` throws;
    // `verifyResult` MUST release its single verifier permit (`maxVerifiers = 1`)!
    const tmpDirPath = join(state, 'tmp')
    rmSync(tmpDirPath, { recursive: true, force: true })
    writeFileSync(tmpDirPath, 'not-a-directory\n')
    await assert.rejects(
      () => reverifyCopyTask(dbAd, cfgAd, subAd.task),
      /.+/,
      'Corrupt state/tmp MUST throw during reverification',
    )
    rmSync(tmpDirPath, { force: true })

    // Finding #3: Hanging verifier (`sleep 30`) with `cfg.timeoutMs = 1000` MUST abort promptly and release permit!
    const cfgHang = mkCfg(pAd, 'ad17', ['sh', '-c', 'sleep 30; grep -q PASS a'], { timeoutMs: 1000 })
    cfgHang.admission.maxVerifiers = 1
    writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgHang))
    const tHang0 = Date.now()
    const hangRes = await reverifyCopyTask(dbAd, cfgHang, subAd.task)
    const hangElapsed = Date.now() - tHang0
    assert.equal(hangRes.verified, false, 'Timed-out reverification MUST NOT succeed!')
    assert.ok(hangElapsed < 5000, 'Reverification MUST abort near cfg.timeoutMs, took ' + hangElapsed + 'ms')
    assert.equal(dbAd.task(subAd.task).phase, 'blocked')
    assert.equal(dbAd.task(subAd.task).needsReverify, true)

    // Now normal reverification with `maxVerifiers = 1` MUST acquire the released permit and succeed!
    writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgAd))
    const okRev = await reverifyCopyTask(dbAd, cfgAd, subAd.task)
    assert.equal(okRev.verified, true, 'Released permit MUST allow subsequent reverifyCopyTask to succeed!')
    assert.equal(dbAd.task(subAd.task).phase, 'succeeded')
    assert.deepEqual(applyCopy(wAd, snapAd.digest, { taskId: subAd.task, db: dbAd }), ['a'])
    assert.equal(readFileSync(join(pAd, 'a'), 'utf8'), 'PASS\n')
    dbAd.db.close()
  }

  // Finding #5 (P2) & #6 (P2):
  // - Legacy `tx.json`-only committed apply survives transient SQLite error across 2 recoveries by materializing `manifest.json`
  // - Committed apply with changed origin identity records `applied` + restores `succeeded` on FIRST recovery!
  {
    const mkMigratedCopy = (tag) => {
      const p = join(root, 'r17-' + tag)
      mkdirSync(p, { recursive: true })
      writeFileSync(join(p, 'a'), 'OLD\n')
      const c = mkCfg(p, tag, ['true'])
      const dbPath = join(root, 'r17-' + tag + '.db')
      const seed = new Store(dbPath)
      const router = new Router(c)
      const sub = seed.submit(
        requests.run.parse({ key: tag + '-1', repo: tag, goal: 'w', access: 'rw', role: 'core_coder' }),
        router,
      )
      const w = allocateCopy(c.repos[tag], sub.task)
      const [j] = seed.admit(
        [{ task: sub.task, work: w, facts: resolveFacts(c.repos[tag], true) }],
        router,
      )
      writeFileSync(join(w.path, 'a'), 'NEW\n')
      privateDir(dir(j.attempt))
      const snap = checkpoint(j)
      seed.finish(j, { answer: 'ok', verified: true, checkpoint: snap.digest, verifiedDigest: snap.digest }, c)
      const td = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', sub.task).data)
      delete td.verifiedDigest
      seed.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(td), sub.task)
      seed.db.exec(
        "DROP TABLE integration_resources; CREATE TABLE integration_resources(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,verify_id TEXT NOT NULL,resource_kind TEXT NOT NULL,resource_identity TEXT,cleanup_state TEXT NOT NULL DEFAULT 'active',created INTEGER NOT NULL,updated INTEGER NOT NULL); PRAGMA user_version=15;",
      )
      seed.db.close()
      return { p, w, sub, db: new Store(dbPath) }
    }

    // #5: Legacy `tx.json` (no `manifest.json`), transient SQLite failure on recovery #1, succeeds on recovery #2!
    const leg = mkMigratedCopy('legacy-retry')
    const legTxDir = join(privateDir(join(state, 'apply-backups')), 'r17-legacy-' + leg.sub.task)
    mkdirSync(legTxDir, { recursive: true, mode: 0o700 })
    writeFileSync(
      join(legTxDir, 'tx.json'),
      JSON.stringify({
        id: 'r17-legacy-' + leg.sub.task,
        taskId: leg.sub.task,
        origin: leg.p,
        originIdentity: leg.w.originIdentity,
        copyPath: leg.w.path,
        durableBackupDir: legTxDir,
        state: 'committed',
        committedDisk: true,
        createdDirs: [],
        updated: Date.now(),
        entries: [{ path: 'a', dest: join(leg.p, 'a') }],
      }),
    )
    const origEv = leg.db.event.bind(leg.db)
    let failOnce = true
    leg.db.event = (t, kind, detail) => {
      if (failOnce && kind === 'applied') {
        failOnce = false
        throw Error('transient sqlite busy')
      }
      return origEv(t, kind, detail)
    }
    try {
      const r1 = recoverCopyApplies(leg.db)
      assert.equal(r1.completed, 0)
      assert.equal(existsSync(join(legTxDir, 'manifest.json')), true, 'Legacy recovery MUST materialize manifest.json!')
      const r2 = recoverCopyApplies(leg.db)
      assert.equal(r2.completed, 1, 'Second recovery MUST complete legacy tx using materialized manifest.json!')
      assert.equal(leg.db.task(leg.sub.task).phase, 'succeeded')
      assert.equal(leg.db.task(leg.sub.task).needsReverify, undefined)
      assert.ok(leg.db.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", leg.sub.task))
    } finally {
      leg.db.event = origEv
      rmSync(legTxDir, { recursive: true, force: true })
      leg.db.db.close()
    }

    // #6: Committed apply with changed origin identity backfills on FIRST `recoverCopyApplies(db)` call!
    const chg = mkMigratedCopy('origin-changed')
    const chgTxDir = join(privateDir(join(state, 'apply-backups')), 'r17-chg-' + chg.sub.task)
    mkdirSync(chgTxDir, { recursive: true, mode: 0o700 })
    writeFileSync(
      join(chgTxDir, 'tx.json'),
      JSON.stringify({
        id: 'r17-chg-' + chg.sub.task,
        taskId: chg.sub.task,
        origin: chg.p,
        originIdentity: '0-0', // deliberately mismatched origin identity!
        copyPath: chg.w.path,
        durableBackupDir: chgTxDir,
        state: 'committed',
        committedDisk: true,
        createdDirs: [],
        updated: Date.now(),
        entries: [{ path: 'a', dest: join(chg.p, 'a') }],
      }),
    )
    try {
      const rFirst = recoverCopyApplies(chg.db)
      assert.equal(rFirst.conflicts, 1, 'Changed origin MUST still record filesystem conflict without mutating origin!')
      assert.equal(chg.db.task(chg.sub.task).phase, 'succeeded', 'Committed apply MUST unblock task on FIRST recovery!')
      assert.equal(chg.db.task(chg.sub.task).needsReverify, undefined)
      assert.ok(chg.db.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", chg.sub.task))
    } finally {
      rmSync(chgTxDir, { recursive: true, force: true })
      chg.db.db.close()
    }
  }

  // Finding #7 (P2): `verifyFrozenGitVerifyDir` MUST accept legitimate directory-to-symlink replacement
  // (`old/a.txt` + `new/a.txt`, writer replaces `old/` with symlink `old -> new`),
  // while still rejecting unauthorized symlink creation by the verifier!
  {
    const pSym = mkRepo('r17-git-dir-to-symlink')
    mkdirSync(join(pSym, 'old'), { recursive: true })
    mkdirSync(join(pSym, 'new'), { recursive: true })
    writeFileSync(join(pSym, 'old/a.txt'), 'old-a\n')
    writeFileSync(join(pSym, 'new/a.txt'), 'new-a\n')
    git(pSym, 'add', 'old/a.txt', 'new/a.txt')
    git(pSym, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'add old and new dirs')
    const cfgSym = mkCfg(pSym, 'sym17')
    const dbSym = new Store(':memory:')
    const routerSym = new Router(cfgSym)
    const subSym = dbSym.submit(
      requests.run.parse({ key: 'sym17-1', repo: 'sym17', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerSym,
    )
    const wSym = allocate(cfgSym.repos['sym17'], subSym.task, true)
    // Writer replaces directory `old/` with symlink `old -> new`:
    rmSync(join(wSym.path, 'old'), { recursive: true, force: true })
    symlinkSync('new', join(wSym.path, 'old'))
    const snapSym = snapshot(wSym, false)
    const vdir = join(privateDir(join(state, 'tmp')), 'vfy-22222222-3333-4444-8555-666666666666')
    const vidxDir = join(privateDir(join(state, 'tmp')), 'vfyidx-22222222-3333-4444-8555-666666666666')
    try {
      const ctx = materializeFrozenGitVerifyDir(wSym, snapSym.files, vdir, vidxDir)
      assert.equal(ctx.policy.deletedPaths.has('old/a.txt'), true)
      assert.equal(
        verifyFrozenGitVerifyDir(vdir, ctx),
        true,
        'Legitimate dir->symlink replacement (old -> new) MUST pass verifyFrozenGitVerifyDir!',
      )
      // Verifier changing symlink target MUST fail!
      rmSync(join(vdir, 'old'))
      symlinkSync('other', join(vdir, 'old'))
      assert.equal(verifyFrozenGitVerifyDir(vdir, ctx), false)
    } finally {
      rmSync(vdir, { recursive: true, force: true })
      rmSync(vidxDir, { recursive: true, force: true })
      dbSym.db.close()
    }
  }
})

test('Round 18 P1-01..02 & P2-01..04: Reject resume with plan workflow, immutable resumeFrom/resumeSession snapshot survives coordinator revision & GC protects original archive, Schema v15->v16 migration rolls back on SQLite write error, reverifyCopyTask enforces memory admission, registers GC-managed integration_artifacts, and returns structured timeout on permit contention', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, verify = ['true'], extra = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.sources['sPlan'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.3-astra',
      pool: 'astra',
      tier: 4,
      caps: ['read', 'review', 'code', 'plan'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify }
    Object.assign(c, extra)
    return c
  }

  // P1-01 & P1-02: Reject `resume` with `workflow: 'plan'`; AND bind `resumeFrom`/`resumeSession`
  // immutably at submit time so coordinator revision NEVER switches the dependent's attempt and GC protects `rev1`!
  {
    const pRes18 = mkRepo('r18-resume-immutability')
    const cfgRes18 = mkCfg(pRes18, 'res18')
    const dbRes18 = new Store(':memory:')
    const routerRes18 = new Router(cfgRes18)

    // 1. Seed a plan run whose planner delegates a read-only worker `w1`:
    const planSub = dbRes18.submit(
      requests.run.parse({
        key: 'res18-plan',
        repo: 'res18',
        goal: 'plan work',
        workflow: 'plan',
        access: 'rw',
        role: 'coordinator',
      }),
      routerRes18,
    )
    const wPlan = inspect(cfgRes18.repos['res18'], pRes18, false)
    const [jPlanner] = dbRes18.admit(
      [{ task: planSub.task, work: wPlan, facts: resolveFacts(cfgRes18.repos['res18'], false) }],
      routerRes18,
    )
    const plannerDir = privateDir(dir(jPlanner.attempt))
    writeFileSync(join(plannerDir, 'native-session'), 'planner-sess\n')
    dbRes18.finish(
      jPlanner,
      {
        answer: JSON.stringify({
          nodes: [{ id: 'w1', goal: 'inspect', role: 'core_coder', access: 'ro', deps: [] }],
        }),
        verified: true,
        session: 'planner-s1',
        resumable: true,
      },
      cfgRes18,
    )

    // P1-01: Resuming completed coordinator with `workflow: 'plan'` (whether `rw` or `ro`) MUST reject!
    for (const acc of ['rw', 'ro']) {
      assert.throws(
        () =>
          dbRes18.submit(
            requests.run.parse({
              key: 'res18-bad-plan-' + acc,
              repo: 'res18',
              goal: 'bad plan resume',
              workflow: 'plan',
              access: acc,
              role: 'coordinator',
              resume: planSub.task,
            }),
            routerRes18,
          ),
        /Resume requires single read-only workflow/,
        'Resuming with workflow=plan (' + acc + ') MUST be rejected!',
      )
    }

    // 2. Complete worker `w1` with attempt `rev1` + session `w1-s1`:
    const planTasks = dbRes18.all(planSub.run)
    const w1Task = planTasks.find((t) => t.node.id === 'w1')
    const revNodeTask = planTasks.find((t) => t.node.id === 'coordinator_review')
    assert.ok(w1Task && revNodeTask)
    const [jW1Rev1] = dbRes18.admit(
      [{ task: w1Task.id, work: wPlan, facts: resolveFacts(cfgRes18.repos['res18'], false) }],
      routerRes18,
    )
    const rev1Dir = privateDir(dir(jW1Rev1.attempt))
    writeFileSync(join(rev1Dir, 'native-session'), 'w1-rev1-archive\n')
    dbRes18.finish(
      jW1Rev1,
      { answer: 'v1 ok', verified: true, session: 'w1-s1', resumable: true },
      cfgRes18,
    )

    // 3. Submit & pause a separate single read-only run resuming `w1`:
    const depSub = dbRes18.submit(
      requests.run.parse({
        key: 'res18-dep',
        repo: 'res18',
        goal: 'follow up',
        workflow: 'single',
        access: 'ro',
        role: 'core_coder',
        resume: w1Task.id,
      }),
      routerRes18,
    )
    const depTaskBefore = dbRes18.task(depSub.task)
    assert.equal(depTaskBefore.resumeFrom, jW1Rev1.attempt)
    assert.equal(depTaskBefore.resumeSession, 'w1-s1')
    dbRes18.control(requests.control.parse({ key: 'res18-pause', op: 'pause', epoch: 1, target: depSub.run }))

    // 4. Coordinator requests revision of `w1`, and `w1` completes a NEW attempt `rev2`!
    const [jRevAsk] = dbRes18.admit(
      [{ task: revNodeTask.id, work: wPlan, facts: resolveFacts(cfgRes18.repos['res18'], false) }],
      routerRes18,
    )
    dbRes18.finish(
      jRevAsk,
      {
        answer: JSON.stringify({ decision: 'revise', summary: 'redo w1', fixes: { w1: 'check again' } }),
        verified: true,
      },
      cfgRes18,
    )
    const [jW1Rev2] = dbRes18.admit(
      [{ task: w1Task.id, work: wPlan, facts: resolveFacts(cfgRes18.repos['res18'], false) }],
      routerRes18,
    )
    assert.notEqual(jW1Rev2.attempt, jW1Rev1.attempt)
    const rev2Dir = privateDir(dir(jW1Rev2.attempt))
    writeFileSync(join(rev2Dir, 'native-session'), 'w1-rev2-archive\n')
    dbRes18.finish(
      jW1Rev2,
      { answer: 'v2 ok', verified: true, session: 'w1-s2', resumable: true },
      cfgRes18,
    )
    assert.equal(dbRes18.task(w1Task.id).ref, jW1Rev2.attempt)

    // 5. Unpause & admit `depSub`: MUST bind to IMMUTABLE `rev1` + `w1-s1` (NOT `rev2`)!
    dbRes18.control(requests.control.parse({ key: 'res18-unpause', op: 'resume', epoch: 1, target: depSub.run }))
    const [jDep] = dbRes18.admit(
      [{ task: depSub.task, work: wPlan, facts: resolveFacts(cfgRes18.repos['res18'], false) }],
      routerRes18,
    )
    assert.equal(jDep.resumeFrom, jW1Rev1.attempt, 'Admitted resume job MUST keep immutable original attempt ref!')
    assert.equal(jDep.session, 'w1-s1', 'Admitted resume job MUST keep immutable original session!')

    // 6. Approve & accept planRun and expire it past TTL while `jDep` is STILL active (outstanding):
    //    BOTH `runGc` and `runGcAsync` MUST preserve `rev1Dir` (`jDep.resumeFrom`)!
    const [jRevOk] = dbRes18.admit(
      [{ task: revNodeTask.id, work: wPlan, facts: resolveFacts(cfgRes18.repos['res18'], false) }],
      routerRes18,
    )
    dbRes18.finish(
      jRevOk,
      { answer: JSON.stringify({ decision: 'approve', summary: 'approved' }), verified: true },
      cfgRes18,
    )
    dbRes18.control(requests.control.parse({ key: 'res18-acc', op: 'accept', epoch: 1, target: planSub.run }))
    dbRes18.exec('UPDATE events SET at=0 WHERE run=?', planSub.run)
    runGc(dbRes18, cfgRes18, { ttlHours: 1 })
    assert.equal(existsSync(join(rev1Dir, 'native-session')), true, 'Sync GC MUST protect original rev1 archive for active resume!')
    await runGcAsync(dbRes18, cfgRes18, { ttlHours: 1 })
    assert.equal(existsSync(join(rev1Dir, 'native-session')), true, 'Async GC MUST protect original rev1 archive for active resume!')
    // Finish & cancel/accept `depSub` -> now `rev1Dir` can be reclaimed!
    dbRes18.finish(jDep, { answer: 'dep done', verified: true }, cfgRes18)
    dbRes18.control(requests.control.parse({ key: 'res18-dep-acc', op: 'accept', epoch: 1, target: depSub.run }))
    await runGcAsync(dbRes18, cfgRes18, { ttlHours: 1 })
    assert.equal(existsSync(rev1Dir), false, 'Once dependent completes, expired rev1 archive MUST be reclaimed!')
    dbRes18.db.close()
  }

  // P2-01: Schema v15 -> v16 migration MUST roll back cleanly on SQLite write errors (NEVER silently commit v16)!
  {
    const pMig = join(root, 'r18-p201-mig-rollback')
    mkdirSync(pMig, { recursive: true })
    writeFileSync(join(pMig, 'a'), 'BASE\n')
    const cfgMig = mkCfg(pMig, 'mig18', ['true'])
    const migDbPath = join(root, 'r18-mig-rollback.db')
    const seedMig = new Store(migDbPath)
    const routerMig = new Router(cfgMig)
    const subMig = seedMig.submit(
      requests.run.parse({ key: 'mig18-1', repo: 'mig18', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerMig,
    )
    const wMig = allocateCopy(cfgMig.repos['mig18'], subMig.task)
    const [jMig] = seedMig.admit(
      [{ task: subMig.task, work: wMig, facts: resolveFacts(cfgMig.repos['mig18'], true) }],
      routerMig,
    )
    writeFileSync(join(wMig.path, 'a'), 'PASS\n')
    privateDir(dir(jMig.attempt))
    const snapMig = checkpoint(jMig)
    seedMig.finish(
      jMig,
      { answer: 'ok', verified: true, checkpoint: snapMig.digest, verifiedDigest: snapMig.digest },
      cfgMig,
    )
    const tdMig = JSON.parse(seedMig.row('SELECT data FROM tasks WHERE id=?', subMig.task).data)
    delete tdMig.verifiedDigest
    seedMig.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(tdMig), subMig.task)
    seedMig.db.exec(
      "DROP TABLE integration_resources; CREATE TABLE integration_resources(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,verify_id TEXT NOT NULL,resource_kind TEXT NOT NULL,resource_identity TEXT,cleanup_state TEXT NOT NULL DEFAULT 'active',created INTEGER NOT NULL,updated INTEGER NOT NULL); CREATE TRIGGER fail_mig_upd BEFORE UPDATE ON tasks BEGIN SELECT RAISE(ABORT, 'injected_mig_failure'); END; PRAGMA user_version=15;",
    )
    seedMig.db.close()

    assert.throws(() => new Store(migDbPath), /injected_mig_failure/, 'Migration SQLite write error MUST propagate!')
    // Verify entire transaction rolled back: `user_version` is STILL 15 and task is untouched!
    const rawMig = new DatabaseSync(migDbPath)
    assert.equal(rawMig.prepare('PRAGMA user_version').get().user_version, 15, 'Failed migration MUST roll back user_version to 15!')
    rawMig.exec('DROP TRIGGER fail_mig_upd')
    rawMig.close()

    // Reopening after trigger removal migrates cleanly to 16!
    const okMig = new Store(migDbPath)
    assert.equal(okMig.row('PRAGMA user_version').user_version, 17)
    assert.equal(okMig.task(subMig.task).phase, 'blocked')
    assert.equal(okMig.task(subMig.task).needsReverify, true)
    okMig.db.close()
  }

  // P2-02, P2-03 & P2-04:
  // - `reverifyCopyTask` reserves & releases memory via `reserveVerifyMemory(writerMiB, signal)`
  // - `reverify-*` artifact dirs are registered in `integration_artifacts`, accepted by `artifactDir()`, and cleaned by GC!
  // - Timeout during verifier permit acquisition returns structured `{ verified: false, reason }` (not uncaught AbortError)!
  {
    const pRev = join(root, 'r18-reverify-mem-gc-timeout')
    mkdirSync(pRev, { recursive: true })
    writeFileSync(join(pRev, 'a'), 'BASE\n')
    const cfgRev = mkCfg(pRev, 'rev18', ['sh', '-c', 'grep -q PASS a'], { timeoutMs: 1000 })
    cfgRev.admission.maxVerifiers = 1
    mkdirSync(join(process.env.XDG_CONFIG_HOME, 'omen'), { recursive: true })
    writeFileSync(join(process.env.XDG_CONFIG_HOME, 'omen', 'models.jsonc'), JSON.stringify(cfgRev))
    const revDbPath = join(root, 'r18-reverify.db')
    const seedRev = new Store(revDbPath)
    const routerRev = new Router(cfgRev)
    const subRev = seedRev.submit(
      requests.run.parse({ key: 'rev18-1', repo: 'rev18', goal: 'w', access: 'rw', role: 'core_coder' }),
      routerRev,
    )
    const wRev = allocateCopy(cfgRev.repos['rev18'], subRev.task)
    const [jRev] = seedRev.admit(
      [{ task: subRev.task, work: wRev, facts: resolveFacts(cfgRev.repos['rev18'], true) }],
      routerRev,
    )
    writeFileSync(join(wRev.path, 'a'), 'PASS\n')
    privateDir(dir(jRev.attempt))
    const snapRev = checkpoint(jRev)
    seedRev.finish(
      jRev,
      { answer: 'ok', verified: true, checkpoint: snapRev.digest, verifiedDigest: snapRev.digest },
      cfgRev,
    )
    const tdRev = JSON.parse(seedRev.row('SELECT data FROM tasks WHERE id=?', subRev.task).data)
    delete tdRev.verifiedDigest
    seedRev.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(tdRev), subRev.task)
    seedRev.db.exec(
      "DROP TABLE integration_resources; CREATE TABLE integration_resources(path TEXT PRIMARY KEY,integration_id TEXT NOT NULL,verify_id TEXT NOT NULL,resource_kind TEXT NOT NULL,resource_identity TEXT,cleanup_state TEXT NOT NULL DEFAULT 'active',created INTEGER NOT NULL,updated INTEGER NOT NULL); PRAGMA user_version=15;",
    )
    seedRev.db.close()

    const dbRev = new Store(revDbPath)

    // P2-02: Memory admission rejection MUST prevent verification from starting!
    let memCalls = 0
    await assert.rejects(
      () =>
        reverifyCopyTask(dbRev, cfgRev, subRev.task, {
          reserveVerifyMemory: async (miB) => {
            memCalls++
            assert.equal(miB, cfgRev.admission.writerMiB)
            throw Error('Insufficient host memory headroom')
          },
        }),
      /Insufficient host memory headroom/,
    )
    assert.equal(memCalls, 1)

    // P2-04: Occupying the sole verifier permit (`maxVerifiers=1`) during `reverifyCopyTask` timeout
    // MUST return structured `{ verified: false, reason }` (NOT throw AbortError) AND release reserved memory!
    let memReserved = 0
    const heldPermit = await verifier(() => 1, new AbortController().signal)
    try {
      const permitTimeoutRes = await reverifyCopyTask(dbRev, cfgRev, subRev.task, {
        reserveVerifyMemory: async () => {
          memReserved++
          return () => {
            memReserved--
          }
        },
      })
      assert.equal(permitTimeoutRes.verified, false, 'Permit-wait timeout MUST return structured verified=false!')
      assert.match(String(permitTimeoutRes.reason), /timed out/i)
      assert.equal(memReserved, 0, 'Reserved memory MUST be released in finally after permit-wait timeout!')
    } finally {
      heldPermit.release()
    }

    // Successful reverify MUST reserve & release memory AND register GC-managed `integration_artifacts`!
    let sawMemReserve = false
    const okRev18 = await reverifyCopyTask(dbRev, cfgRev, subRev.task, {
      reserveVerifyMemory: async (miB) => {
        sawMemReserve = true
        assert.equal(miB, cfgRev.admission.writerMiB)
        memReserved++
        return () => {
          memReserved--
        }
      },
    })
    assert.equal(okRev18.verified, true)
    assert.equal(sawMemReserve, true)
    assert.equal(memReserved, 0)

    // P2-03: All created `reverify-*` dirs MUST be in `integration_artifacts`, accepted by `artifactDir()`,
    // and cleaned up by GC once run is accepted + workspace released + expired!
    const revArts = dbRev.rows('SELECT id FROM integration_artifacts WHERE run=?', subRev.run)
    assert.ok(revArts.length >= 3, 'Expected all reverify attempts registered in integration_artifacts, got ' + revArts.length)
    for (const a of revArts) {
      assert.equal(dbRev.artifactDir(a.id), dir(a.id))
      assert.equal(existsSync(dir(a.id)), true)
    }
    dbRev.control(requests.control.parse({ key: 'rev18-acc', op: 'accept', epoch: 1, target: subRev.run }))
    dbRev.markWorkspaceReleased(subRev.task)
    dbRev.exec('UPDATE events SET at=0 WHERE run=?', subRev.run)
    const dryRevGc = runGc(dbRev, cfgRev, { dryRun: true, ttlHours: 1 })
    assert.ok(dryRevGc.runsCleaned >= revArts.length, 'Sync dryRun GC MUST include all reverify-* artifacts!')
    const realRevGc = await runGcAsync(dbRev, cfgRev, { ttlHours: 1 })
    assert.ok(realRevGc.runsCleaned >= revArts.length, 'Async GC MUST reclaim all reverify-* artifacts!')
    for (const a of revArts) {
      assert.equal(existsSync(dir(a.id)), false, 'Reverify artifact dir MUST be removed by GC: ' + a.id)
    }
    dbRev.db.close()
  }
})

test('Round 19 P1-01 & P1-02: Schema v16->v17 transactional repair & runtime admission block historical planned resumes and recover immutable legacy resume snapshots from dispatch_outbox (preserving GC protection and retry session/usage after revision) while blocking ambiguous un-dispatched legacy resumes', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.sources['sPlan'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.3-astra',
      pool: 'astra',
      tier: 4,
      caps: ['read', 'review', 'code', 'plan'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify: ['true'] }
    return c
  }

  // P1-01: Historical pre-v17 `plan` run with `spec.resume` (both queued planner AND already-delegated
  // child writer) MUST be blocked on Schema v16->v17 upgrade AND blocked at runtime admission/delegation!
  {
    const pPlan = mkRepo('r19-p101-historical-plan-resume')
    const cfgPlan = mkCfg(pPlan, 'plan19')
    const planDbPath = join(root, 'r19-p101.db')
    const seed = new Store(planDbPath)
    const router = new Router(cfgPlan)

    // Seed a completed read-only coordinator task:
    const coordSub = seed.submit(
      requests.run.parse({
        key: 'p19-coord',
        repo: 'plan19',
        goal: 'coord seed',
        workflow: 'single',
        access: 'ro',
        role: 'coordinator',
      }),
      router,
    )
    const wRo = inspect(cfgPlan.repos['plan19'], pPlan, false)
    const [jCoord] = seed.admit(
      [{ task: coordSub.task, work: wRo, facts: resolveFacts(cfgPlan.repos['plan19'], false) }],
      router,
    )
    writeFileSync(join(privateDir(dir(jCoord.attempt)), 'native-session'), 'coord-sess\n')
    seed.finish(
      jCoord,
      { answer: 'done', verified: true, session: 'coord-s1', resumable: true },
      cfgPlan,
    )

    // Inject a pre-v17 historical `plan` run with `resume: coordSub.task` (both a queued planner AND a queued child writer):
    const histRun = 'run-hist-plan-19'
    const histSpec = {
      key: 'hist-plan-19',
      repo: 'plan19',
      goal: 'historical plan resume',
      workflow: 'plan',
      access: 'rw',
      role: 'coordinator',
      resume: coordSub.task,
    }
    seed.exec("INSERT INTO runs(id,epoch,created,paused,access) VALUES(?,1,?,0,'rw')", histRun, Date.now())
    seed.exec('INSERT INTO run_specs(run,spec) VALUES(?,?)', histRun, JSON.stringify(histSpec))
    const plannerNode = { id: 'planner', role: 'coordinator', goal: 'plan', access: 'ro', deps: [] }
    const childNode = { id: 'w1', role: 'core_coder', goal: 'code', access: 'rw', deps: [] }
    seed.exec(
      "INSERT INTO tasks(id,run,name,phase,data) VALUES(?,?,?,'queued',?)",
      't-hist-planner',
      histRun,
      'planner',
      JSON.stringify({ id: 't-hist-planner', run: histRun, node: plannerNode, phase: 'queued', epoch: 0, tries: 0, floor: 0, upgrades: 0 }),
    )
    seed.exec(
      "INSERT INTO tasks(id,run,name,phase,data) VALUES(?,?,?,'queued',?)",
      't-hist-child',
      histRun,
      'w1',
      JSON.stringify({ id: 't-hist-child', run: histRun, node: childNode, parent: 't-hist-planner', phase: 'queued', epoch: 0, tries: 0, floor: 0, upgrades: 0 }),
    )
    // Downgrade user_version to 16 and reopen -> triggers v16->v17 repair!
    seed.db.exec('PRAGMA user_version=16')
    seed.db.close()

    const up = new Store(planDbPath)
    assert.equal(up.row('PRAGMA user_version').user_version, 17)
    assert.equal(up.task('t-hist-planner').phase, 'blocked')
    assert.match(String(up.task('t-hist-planner').reason), /RESUME_INCOMPATIBLE/)
    assert.equal(up.task('t-hist-child').phase, 'blocked')
    assert.match(String(up.task('t-hist-child').reason), /RESUME_INCOMPATIBLE/)
    assert.throws(
      () => up.control(requests.control.parse({ key: 'retry-hist', op: 'retry', epoch: 1, target: histRun })),
      /RESUME_INCOMPATIBLE/,
    )

    // Even if a historical child writer is inserted directly into an already-v17 DB without reopening,
    // `Store.admit()` MUST block it BEFORE reserving any session lease or dispatching!
    const wDirect = allocate(cfgPlan.repos['plan19'], 't-direct-child', true)
    up.exec(
      "INSERT INTO tasks(id,run,name,phase,data) VALUES(?,?,?,'queued',?)",
      't-direct-child',
      histRun,
      'w2',
      JSON.stringify({ id: 't-direct-child', run: histRun, node: { id: 'w2', role: 'core_coder', goal: 'code', access: 'rw', deps: [] }, parent: 't-hist-planner', phase: 'queued', epoch: 0, tries: 0, floor: 0, upgrades: 0 }),
    )
    const admitted = up.admit(
      [{ task: 't-direct-child', work: wDirect, facts: resolveFacts(cfgPlan.repos['plan19'], true) }],
      router,
    )
    assert.equal(admitted.length, 0, 'Incompatible resume child writer MUST NEVER be admitted!')
    assert.equal(up.task('t-direct-child').phase, 'blocked')
    assert.equal(up.rows("SELECT * FROM leases WHERE k LIKE 'session:%'").length, 0)
    up.db.close()
  }

  // P1-02: Legacy dispatched resume task (stripped of `resumeFrom`/`resumeSession`/`resumeSource` on v16 DB):
  // - Reopening DB at v17 backfills exact `resumeFrom=A`, `resumeSession='v1'`, `resumeUsage={total:10}` from `dispatch_outbox.job`
  // - After coordinator revises prior worker to attempt `B` (`v2`, usage `88`), GC protects `A` (0 cleanup) and retry binds `A`/`v1`/usage `10`!
  // - Never-dispatched legacy resume task whose prior WAS already revised to `B` is blocked as `AMBIGUOUS_LEGACY_RESUME`!
  {
    const pLeg = mkRepo('r19-p102-legacy-resume-backfill')
    const cfgLeg = mkCfg(pLeg, 'leg19')
    const legDbPath = join(root, 'r19-p102.db')
    const seed = new Store(legDbPath)
    const router = new Router(cfgLeg)

    // 1. Create a plan run with read-only worker `w1`, complete attempt A (session `v1`, usage `{ input: 10 }`):
    const planSub = seed.submit(
      requests.run.parse({
        key: 'leg19-plan',
        repo: 'leg19',
        goal: 'plan',
        workflow: 'plan',
        access: 'ro',
        role: 'coordinator',
      }),
      router,
    )
    const wRo = inspect(cfgLeg.repos['leg19'], pLeg, false)
    const [jPl] = seed.admit(
      [{ task: planSub.task, work: wRo, facts: resolveFacts(cfgLeg.repos['leg19'], false) }],
      router,
    )
    seed.finish(
      jPl,
      {
        answer: JSON.stringify({
          nodes: [{ id: 'w1', goal: 'inspect', role: 'core_coder', access: 'ro', deps: [] }],
        }),
        verified: true,
      },
      cfgLeg,
    )
    const planTasks = seed.all(planSub.run)
    const w1 = planTasks.find((t) => t.node.id === 'w1')
    const revNode = planTasks.find((t) => t.node.id === 'coordinator_review')
    const [jA] = seed.admit(
      [{ task: w1.id, work: wRo, facts: resolveFacts(cfgLeg.repos['leg19'], false) }],
      router,
    )
    const dirA = privateDir(dir(jA.attempt))
    writeFileSync(join(dirA, 'native-session'), 'archive-A\n')
    seed.finish(
      jA,
      { answer: 'a ok', verified: true, session: 'v1', resumable: true, usageCumulative: { input: 10 } },
      cfgLeg,
    )

    // 2. Submit & admit dependent resume task `dep`, then strip v16+ snapshot fields to simulate pre-fix legacy DB!
    const depSub = seed.submit(
      requests.run.parse({
        key: 'leg19-dep',
        repo: 'leg19',
        goal: 'resume w1',
        workflow: 'single',
        access: 'ro',
        role: 'core_coder',
        resume: w1.id,
      }),
      router,
    )
    const [jDep1] = seed.admit(
      [{ task: depSub.task, work: wRo, facts: resolveFacts(cfgLeg.repos['leg19'], false) }],
      router,
    )
    assert.equal(jDep1.resumeFrom, jA.attempt)
    assert.equal(jDep1.session, 'v1')
    assert.deepEqual(jDep1.previousUsage, { input: 10 })
    // Fail `dep` so it has a closed `dispatch_outbox` record and is retryable:
    seed.finish(jDep1, { answer: '', fault: 'task', reason: 'transient' }, cfgLeg)
    // Also submit a NEVER-dispatched legacy resume task `ambSub` and strip its snapshot fields:
    const ambSub = seed.submit(
      requests.run.parse({
        key: 'leg19-amb',
        repo: 'leg19',
        goal: 'never dispatched',
        workflow: 'single',
        access: 'ro',
        role: 'core_coder',
        resume: w1.id,
      }),
      router,
    )
    seed.control(requests.control.parse({ key: 'leg19-amb-pause', op: 'pause', epoch: 1, target: ambSub.run }))

    // Coordinator revises `w1` into attempt B (`v2`, usage `{ input: 88 }`), then approves & accepts planRun:
    const [jAsk] = seed.admit(
      [{ task: revNode.id, work: wRo, facts: resolveFacts(cfgLeg.repos['leg19'], false) }],
      router,
    )
    seed.finish(
      jAsk,
      { answer: JSON.stringify({ decision: 'revise', summary: 'redo', fixes: { w1: 'again' } }), verified: true },
      cfgLeg,
    )
    const [jB] = seed.admit(
      [{ task: w1.id, work: wRo, facts: resolveFacts(cfgLeg.repos['leg19'], false) }],
      router,
    )
    const dirB = privateDir(dir(jB.attempt))
    writeFileSync(join(dirB, 'native-session'), 'archive-B\n')
    seed.finish(
      jB,
      { answer: 'b ok', verified: true, session: 'v2', resumable: true, usageCumulative: { input: 88 } },
      cfgLeg,
    )
    const [jApp] = seed.admit(
      [{ task: revNode.id, work: wRo, facts: resolveFacts(cfgLeg.repos['leg19'], false) }],
      router,
    )
    seed.finish(
      jApp,
      { answer: JSON.stringify({ decision: 'approve', summary: 'ok' }), verified: true },
      cfgLeg,
    )
    seed.control(requests.control.parse({ key: 'leg19-acc', op: 'accept', epoch: 1, target: planSub.run }))
    seed.exec('UPDATE events SET at=0 WHERE run=?', planSub.run)

    // Strip immutable snapshot fields from BOTH `dep` and `amb` and downgrade to Schema v16!
    for (const tid of [depSub.task, ambSub.task]) {
      const td = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', tid).data)
      delete td.resumeFrom
      delete td.resumeSession
      delete td.resumeSource
      delete td.resumeUsage
      seed.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(td), tid)
    }
    seed.db.exec('PRAGMA user_version=16')
    seed.db.close()

    // Reopen -> Schema v16 -> v17 transactional repair!
    const up = new Store(legDbPath)
    assert.equal(up.row('PRAGMA user_version').user_version, 17)
    // 1. Dispatched legacy `dep` MUST have recovered exact `A`, `v1`, `{ input: 10 }` from `dispatch_outbox.job`!
    const depRepaired = up.task(depSub.task)
    assert.equal(depRepaired.resumeFrom, jA.attempt)
    assert.equal(depRepaired.resumeSession, 'v1')
    assert.deepEqual(depRepaired.resumeUsage, { input: 10 })
    // 2. Never-dispatched legacy `amb` MUST be blocked as `AMBIGUOUS_LEGACY_RESUME` (prior had 2 attempts A & B)!
    const ambBlocked = up.task(ambSub.task)
    assert.equal(ambBlocked.phase, 'blocked')
    assert.match(String(ambBlocked.reason), /AMBIGUOUS_LEGACY_RESUME/)
    // 3. BOTH `runGc` AND `runGcAsync` MUST protect `dirA` while unexpired `dep` is failed!
    runGc(up, cfgLeg, { ttlHours: 1 })
    assert.equal(existsSync(join(dirA, 'native-session')), true, 'Sync GC MUST protect original attempt A for legacy dep!')
    await runGcAsync(up, cfgLeg, { ttlHours: 1 })
    assert.equal(existsSync(join(dirA, 'native-session')), true, 'Async GC MUST protect original attempt A for legacy dep!')
    // 4. Retrying `dep` MUST admit with immutable `A`, session `v1`, and `previousUsage: { input: 10 }` (NEVER `B`/`v2`/`88`)!
    up.control(requests.control.parse({ key: 'leg19-retry', op: 'retry', epoch: 1, target: depSub.run }))
    const [jDep2] = up.admit(
      [{ task: depSub.task, work: wRo, facts: resolveFacts(cfgLeg.repos['leg19'], false) }],
      router,
    )
    assert.equal(jDep2.resumeFrom, jA.attempt)
    assert.equal(jDep2.session, 'v1')
    assert.deepEqual(jDep2.previousUsage, { input: 10 })
    up.db.close()
  }
})

test('Round 20 P1-01..02 & P2-01: v17 migration & runtime recovery atomically close/refund proven unstarted incompatible preparing/pending resume writers (leaving uncertain attempts for reconcile), and Store.admit rejects reclaimed legacy resume archives without reserving leases or budget', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.sources['sPlan'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.3-astra',
      pool: 'astra',
      tier: 4,
      caps: ['read', 'review', 'code', 'plan'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify: ['true'] }
    return c
  }

  // P1-01 & P1-02: Seed v16 DB with historical incompatible planned-resume writers in:
  //   (a) `preparing` (proven unstarted)
  //   (b) `running` + `pending` outbox, no claimed/job/result (proven unstarted)
  //   (c) `running` + `sent` outbox (uncertain — MUST NOT be silently closed by migration!)
  {
    const pInc = mkRepo('r20-incompatible-admitted')
    const cfgInc = mkCfg(pInc, 'inc20')
    const incDbPath = join(root, 'r20-p101-p102.db')
    const seed = new Store(incDbPath)
    const now = Date.now()
    const seedIncompat = (runId, taskId, attemptId, taskPhase, outboxState) => {
      const spec = {
        key: 'k-' + runId,
        repo: 'inc20',
        goal: 'legacy plan',
        workflow: 'plan',
        access: 'rw',
        role: 'coordinator',
        resume: 'prior-coord',
      }
      const node = { id: 'w1', role: 'core_coder', goal: 'code', access: 'rw', deps: [] }
      const work = { kind: 'preparing', writer: true, path: pInc, identity: identity(pInc) }
      const taskData = {
        id: taskId,
        run: runId,
        node,
        parent: 'planner-' + runId,
        phase: taskPhase,
        epoch: 1,
        tries: 1,
        floor: 0,
        upgrades: 0,
        work,
        ref: attemptId,
      }
      const job = {
        run: runId,
        task: taskId,
        epoch: 1,
        attempt: attemptId,
        source: 's1',
        endpoint: cfgInc.sources['s1'],
        repo: cfgInc.repos['inc20'],
        repoKey: 'inc20',
        workspace: work,
        goal: 'code',
        timeout: 60000,
        hostId: 'h-' + attemptId,
        session: 'coord-sess',
        resumeFrom: 'coord-att',
      }
      seed.exec("INSERT INTO runs(id,epoch,created,paused,access) VALUES(?,1,?,0,'rw')", runId, now)
      seed.exec('INSERT INTO run_specs(run,spec) VALUES(?,?)', runId, JSON.stringify(spec))
      seed.exec('INSERT INTO tasks(id,run,name,phase,data) VALUES(?,?,?,?,?)', taskId, runId, 'w1', taskPhase, JSON.stringify(taskData))
      seed.exec("INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES(?,?,1,'s1',1,0)", attemptId, taskId)
      seed.exec("INSERT INTO hosts(id,domain,state,width,base,extra,writer,created) VALUES(?,'dom','running',1,384,12,1,?)", 'h-' + attemptId, now)
      seed.exec('INSERT INTO host_attempts(attempt,host,closed) VALUES(?,?,0)', attemptId, 'h-' + attemptId)
      seed.exec('INSERT INTO dispatch_outbox(attempt_id,job,state,created) VALUES(?,?,?,?)', attemptId, JSON.stringify(job), outboxState, now)
      seed.exec("INSERT INTO actions(attempt,state,detail,at) VALUES(?,'admitted','',?)", attemptId, now)
      seed.exec("INSERT OR IGNORE INTO funds(k,spent,held) VALUES('day:test',0,0)")
      seed.exec("UPDATE funds SET held=held+1 WHERE k='day:test'")
      seed.exec("INSERT INTO reserved(attempt,k,amount) VALUES(?,'day:test',1)", attemptId)
      seed.exec("INSERT INTO leases(k,holder,bucket) VALUES(?,'"+attemptId+"','slot:')", 'slot:' + attemptId)
      seed.exec("INSERT INTO leases(k,holder,bucket) VALUES(?,'"+attemptId+"',NULL)", 'session:s1:coord-sess:' + attemptId)
      seed.exec('INSERT INTO leases(k,holder,bucket) VALUES(?,?,NULL)', 'path:' + taskId, taskId)
    }

    seedIncompat('r20-prep', 't20-prep', 'a20-prep', 'preparing', 'preparing')
    seedIncompat('r20-pend', 't20-pend', 'a20-pend', 'running', 'pending')
    seedIncompat('r20-sent', 't20-sent', 'a20-sent', 'running', 'sent')
    seed.db.exec('PRAGMA user_version=16')
    seed.db.close()

    const up = new Store(incDbPath)
    assert.equal(up.row('PRAGMA user_version').user_version, 17)

    // (a) `preparing` & (b) unstarted `pending`: BOTH MUST be closed, refunded, and completely released!
    for (const [tid, aid] of [
      ['t20-prep', 'a20-prep'],
      ['t20-pend', 'a20-pend'],
    ]) {
      assert.equal(up.task(tid).phase, 'blocked', tid + ' MUST be blocked after v17 migration!')
      assert.match(String(up.task(tid).reason), /RESUME_INCOMPATIBLE/)
      assert.equal(up.row('SELECT closed, outcome FROM attempts WHERE id=?', aid).closed, 1)
      assert.equal(up.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', aid).state, 'closed')
      assert.equal(up.row('SELECT closed FROM host_attempts WHERE attempt=?', aid).closed, 1)
      assert.equal(up.rows('SELECT * FROM leases WHERE holder IN (?,?)', tid, aid).length, 0)
    }
    // Budget held MUST be 1 (ONLY the uncertain `sent` attempt remains held; both unstarted were refunded!):
    assert.equal(up.row("SELECT held FROM funds WHERE k='day:test'").held, 1)
    // (c) `sent` attempt MUST remain active for scheduler stop/reconcile (NEVER silently closed)!
    assert.equal(up.task('t20-sent').phase, 'running')
    assert.equal(up.row("SELECT closed FROM attempts WHERE id='a20-sent'").closed, 0)
    assert.equal(up.outstanding().length, 1)
    assert.equal(up.outstanding()[0].job.attempt, 'a20-sent')
    assert.equal(up.isResumeAllowedForJob(up.task('t20-sent'), up.outstanding()[0].job), false)
    assert.equal(
      up.blockIncompatibleAttempt(up.outstanding()[0].job, 'should not close sent'),
      false,
      'blockIncompatibleAttempt MUST refuse to close an already-sent/uncertain attempt!',
    )

    // Direct runtime recovery on an already-v17 DB (`blockIncompatibleAttempt` for unstarted pending writer):
    const now2 = Date.now()
    up.exec("INSERT INTO runs(id,epoch,created,paused,access) VALUES('r20-rt',1,?,0,'rw')", now2)
    up.exec(
      'INSERT INTO run_specs(run,spec) VALUES(?,?)',
      'r20-rt',
      JSON.stringify({ key: 'k-rt', repo: 'inc20', goal: 'rt', workflow: 'plan', access: 'rw', role: 'coordinator', resume: 'prior-coord' }),
    )
    const rtWork = { kind: 'preparing', writer: true, path: pInc, identity: identity(pInc) }
    up.exec(
      "INSERT INTO tasks(id,run,name,phase,data) VALUES('t20-rt','r20-rt','w1','running',?)",
      JSON.stringify({ id: 't20-rt', run: 'r20-rt', node: { id: 'w1', role: 'core_coder', goal: 'code', access: 'rw', deps: [] }, parent: 'pl', phase: 'running', epoch: 1, tries: 1, floor: 0, upgrades: 0, work: rtWork, ref: 'a20-rt' }),
    )
    up.exec("INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES('a20-rt','t20-rt',1,'s1',1,0)")
    const rtJob = { run: 'r20-rt', task: 't20-rt', epoch: 1, attempt: 'a20-rt', source: 's1', endpoint: cfgInc.sources['s1'], repo: cfgInc.repos['inc20'], repoKey: 'inc20', workspace: rtWork, goal: 'code', timeout: 60000, hostId: 'h-a20-rt', session: 'coord-sess', resumeFrom: 'coord-att' }
    up.exec("INSERT INTO hosts(id,domain,state,width,base,extra,writer,created) VALUES('h-a20-rt','dom','running',1,384,12,1,?)", now2)
    up.exec("INSERT INTO host_attempts(attempt,host,closed) VALUES('a20-rt','h-a20-rt',0)")
    up.exec("INSERT INTO dispatch_outbox(attempt_id,job,state,created) VALUES('a20-rt',?,'pending',?)", JSON.stringify(rtJob), now2)
    up.exec("INSERT INTO actions(attempt,state,detail,at) VALUES('a20-rt','admitted','',?)", now2)
    up.exec("UPDATE funds SET held=held+1 WHERE k='day:test'")
    up.exec("INSERT INTO reserved(attempt,k,amount) VALUES('a20-rt','day:test',1)")
    up.exec("INSERT INTO leases(k,holder,bucket) VALUES('slot:a20-rt','a20-rt','slot:')")
    assert.equal(up.isResumeAllowedForJob(up.task('t20-rt'), rtJob), false)
    assert.equal(up.blockIncompatibleAttempt(rtJob, 'RESUME_INCOMPATIBLE: runtime'), true)
    assert.equal(up.task('t20-rt').phase, 'blocked')
    assert.equal(up.row("SELECT closed FROM attempts WHERE id='a20-rt'").closed, 1)
    assert.equal(up.row("SELECT closed FROM host_attempts WHERE attempt='a20-rt'").closed, 1)
    assert.equal(up.row("SELECT held FROM funds WHERE k='day:test'").held, 1)
    assert.equal(up.rows("SELECT * FROM leases WHERE holder IN ('t20-rt','a20-rt')").length, 0)
    up.db.close()
  }

  // P2-01: Legacy waiting resume whose prior archive was already reclaimed MUST be blocked by
  // `Store.admit()` with `SESSION_ARCHIVE_UNAVAILABLE` BEFORE reserving any leases or budget!
  {
    const pArc = mkRepo('r20-p201-reclaimed-waiting')
    const cfgArc = mkCfg(pArc, 'arc20')
    const arcDbPath = join(root, 'r20-p201.db')
    const seed = new Store(arcDbPath)
    const router = new Router(cfgArc)

    const first = seed.submit(
      requests.run.parse({ key: 'arc20-1', repo: 'arc20', goal: 'r1', access: 'ro', role: 'core_coder' }),
      router,
    )
    const wRo = inspect(cfgArc.repos['arc20'], pArc, false)
    const [j1] = seed.admit(
      [{ task: first.task, work: wRo, facts: resolveFacts(cfgArc.repos['arc20'], false) }],
      router,
    )
    const attDir = privateDir(dir(j1.attempt))
    writeFileSync(join(attDir, 'native-session'), 'temp-sess\n')
    seed.finish(j1, { answer: 'ok', verified: true, session: 'arc-s1', resumable: true }, cfgArc)
    seed.control(requests.control.parse({ key: 'arc20-acc', op: 'accept', epoch: 1, target: first.run }))

    const dep = seed.submit(
      requests.run.parse({
        key: 'arc20-2',
        repo: 'arc20',
        goal: 'r2',
        access: 'ro',
        role: 'core_coder',
        resume: first.task,
      }),
      router,
    )
    // Simulate historical v16 state: dep is `waiting` without snapshot fields, and prior archive was reclaimed!
    const depData = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', dep.task).data)
    delete depData.resumeFrom
    delete depData.resumeSession
    delete depData.resumeSource
    depData.phase = 'waiting'
    seed.exec("UPDATE tasks SET phase='waiting', data=? WHERE id=?", JSON.stringify(depData), dep.task)
    seed.markAttemptArtifactsCleaned(j1.attempt)
    rmSync(attDir, { recursive: true, force: true })
    seed.db.exec('PRAGMA user_version=16')
    seed.db.close()

    const up = new Store(arcDbPath)
    assert.equal(up.row('PRAGMA user_version').user_version, 17)
    assert.equal(up.task(dep.task).phase, 'waiting')
    const admitted = up.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgArc.repos['arc20'], false) }],
      router,
    )
    assert.equal(admitted.length, 0, 'Waiting resume with reclaimed archive MUST NOT be admitted!')
    assert.equal(up.task(dep.task).phase, 'blocked')
    assert.match(String(up.task(dep.task).reason), /SESSION_ARCHIVE_UNAVAILABLE/)
    assert.equal(up.rows('SELECT * FROM leases').length, 0, 'Zero leases may be reserved for unavailable archive!')
    assert.equal(up.rows('SELECT * FROM funds WHERE held > 0').length, 0, 'Zero budget may be held!')
    up.db.close()
  }
})

test('Round 21 P1-01..04 & P2-01: cancelOnly & Store.finish fence already-executing incompatible writers, job-written pre-launch crash window closes cleanly, already-v17 stranded preparing attempts self-repair on startup, mismatched pending resume retry closes & re-admits with repaired binding, and pending resume with reclaimed archive blocks & refunds before dispatch', async () => {
  const { HostManager } = await import('../dist/host-manager.js')
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.sources['sPlan'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.3-astra',
      pool: 'astra',
      tier: 4,
      caps: ['read', 'review', 'code', 'plan'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify: ['true'] }
    return c
  }

  // P1-01: `HostManager.cancelOnly(j)` sends ONLY `cancel` (never `submit`), AND `Store.finish()`
  // fences an already-executing incompatible writer with `verified: true` into `blocked` (never `succeeded`)!
  {
    const pC = mkRepo('r21-p101-cancel-only-and-finish-fence')
    const cfgC = mkCfg(pC, 'c21')
    const dbC = new Store(':memory:')
    const now = Date.now()
    const hostId = '11111111-1111-4111-8111-111111111111'
    const attId = '22222222-2222-4222-8222-222222222222'
    const wC = allocate(cfgC.repos['c21'], 't21-sent', true)
    writeFileSync(join(wC.path, 'b'), 'written\n')
    const jSent = {
      run: 'r21-sent',
      task: 't21-sent',
      epoch: 1,
      attempt: attId,
      source: 's1',
      endpoint: cfgC.sources['s1'],
      repo: cfgC.repos['c21'],
      repoKey: 'c21',
      workspace: wC,
      goal: 'code',
      timeout: 60000,
      hostId,
      session: 'coord-s',
      resumeFrom: 'coord-att',
    }
    dbC.exec("INSERT INTO runs(id,epoch,created,paused,access) VALUES('r21-sent',1,?,0,'rw')", now)
    dbC.exec(
      'INSERT INTO run_specs(run,spec) VALUES(?,?)',
      'r21-sent',
      JSON.stringify({ key: 'k21-sent', repo: 'c21', goal: 'plan', workflow: 'plan', access: 'rw', role: 'coordinator', resume: 'prior-coord' }),
    )
    dbC.exec(
      "INSERT INTO tasks(id,run,name,phase,data) VALUES('t21-sent','r21-sent','w1','running',?)",
      JSON.stringify({ id: 't21-sent', run: 'r21-sent', node: { id: 'w1', role: 'core_coder', goal: 'code', access: 'rw', deps: [] }, parent: 'pl', phase: 'running', epoch: 1, tries: 1, floor: 0, upgrades: 0, work: wC, ref: attId }),
    )
    dbC.exec("INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES(?,'t21-sent',1,'s1',1,0)", attId)
    dbC.exec("INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,group_id) VALUES(?,'dom','running',1,384,12,1,?,'process:999999:'+ ?)", hostId, now, hostId)
    dbC.exec('INSERT INTO host_attempts(attempt,host,closed) VALUES(?,?,0)', attId, hostId)
    dbC.exec("INSERT INTO dispatch_outbox(attempt_id,job,state,created) VALUES(?,?,'sent',?)", attId, JSON.stringify(jSent), now)
    dbC.exec("INSERT INTO actions(attempt,state,detail,at) VALUES(?,'dispatched','',?)", attId, now)

    // Test `HostManager.cancelOnly` on a real Unix socket link:
    const sockPath = join(state, 'h-' + hostId + '.sock')
    rmSync(sockPath, { force: true })
    const received = []
    const conns = new Set()
    const srv = createNetServer((conn) => {
      conns.add(conn)
      conn.on('close', () => conns.delete(conn))
      let buf = ''
      conn.on('data', (chunk) => {
        buf += chunk.toString('utf8')
        for (const line of buf.split('\n')) {
          if (!line.trim()) continue
          const msg = JSON.parse(line)
          received.push(msg)
          if (msg.op === 'attach') conn.write('{"sync":0}\n')
        }
        buf = ''
      })
    })
    await new Promise((r) => srv.listen(sockPath, r))
    const hm = new HostManager(dbC, () => {})
    try {
      hm.connect(hostId, 0)
      await new Promise((r) => setTimeout(r, 80))
      assert.equal(hm.cancelOnly(jSent), true)
      await new Promise((r) => setTimeout(r, 50))
      assert.equal(received.some((m) => m.op === 'cancel' && m.attempt === attId), true, 'cancelOnly MUST send cancel!')
      assert.equal(received.some((m) => m.op === 'submit'), false, 'cancelOnly MUST NEVER send submit!')
    } finally {
      for (const l of hm.links.values()) l.socket.destroy()
      hm.links.clear()
      clearTimeout(hm.retry)
      hm.stateWatcher?.close()
      for (const c of conns) c.destroy()
      srv.close()
      rmSync(sockPath, { force: true })
    }

    // Even if a `verified: true` result with valid checkpoint arrives, `Store.finish()` MUST fence it to `blocked`!
    privateDir(dir(attId))
    const snapC = checkpoint(jSent)
    assert.equal(
      dbC.finish(
        jSent,
        { answer: 'done', verified: true, checkpoint: snapC.digest, verifiedDigest: snapC.digest, changes: snapC.paths },
        cfgC,
      ),
      true,
    )
    assert.equal(dbC.task('t21-sent').phase, 'blocked', 'Incompatible writer result MUST NEVER enter succeeded!')
    assert.match(String(dbC.task('t21-sent').reason), /RESUME_INCOMPATIBLE/)
    dbC.db.close()
  }

  // P1-02 & P1-03:
  // - Crash after writing `dir(attempt)/job` before supervisor launch (no `owner`/`group_id`/`claimed`/`cgroup`/`result`)
  //   MUST be proven unstarted & atomically closed/refunded on startup (zero `reconcile` deadlock!)
  // - Already-v17 DB with a `blocked` task + stranded `preparing` attempt MUST self-repair on startup!
  {
    const pStr = mkRepo('r21-p102-p103-unstarted-repair')
    const cfgStr = mkCfg(pStr, 'str21')
    const strDbPath = join(root, 'r21-p102-p103.db')
    const seed = new Store(strDbPath)
    const now = Date.now()

    // (A) P1-02: `job` written on disk, host never launched (`group_id=NULL`, no `owner`, no `claimed`/`cgroup`/`result`):
    const jobAtt = 'a21-job-only'
    const jobHost = 'h21-job-only'
    const workA = { kind: 'preparing', writer: true, path: pStr, identity: identity(pStr) }
    const jobObjA = { run: 'r21-job', task: 't21-job', epoch: 1, attempt: jobAtt, source: 's1', endpoint: cfgStr.sources['s1'], repo: cfgStr.repos['str21'], repoKey: 'str21', workspace: workA, goal: 'code', timeout: 60000, hostId: jobHost, session: 's', resumeFrom: 'p' }
    privateDir(dir(jobAtt))
    writeFileSync(join(dir(jobAtt), 'job'), JSON.stringify(jobObjA))
    seed.exec("INSERT INTO runs(id,epoch,created,paused,access) VALUES('r21-job',1,?,0,'rw')", now)
    seed.exec('INSERT INTO run_specs(run,spec) VALUES(?,?)', 'r21-job', JSON.stringify({ key: 'k21-job', repo: 'str21', goal: 'g', workflow: 'plan', access: 'rw', role: 'coordinator', resume: 'p' }))
    seed.exec("INSERT INTO tasks(id,run,name,phase,data) VALUES('t21-job','r21-job','w1','running',?)", JSON.stringify({ id: 't21-job', run: 'r21-job', node: { id: 'w1', role: 'core_coder', goal: 'code', access: 'rw', deps: [] }, parent: 'pl', phase: 'running', epoch: 1, tries: 1, floor: 0, upgrades: 0, work: workA }))
    seed.exec("INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES(?,'t21-job',1,'s1',1,0)", jobAtt)
    seed.exec("INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,group_id) VALUES(?,'dom','starting',1,384,12,1,?,NULL)", jobHost, now)
    seed.exec('INSERT INTO host_attempts(attempt,host,closed) VALUES(?,?,0)', jobAtt, jobHost)
    seed.exec("INSERT INTO dispatch_outbox(attempt_id,job,state,created) VALUES(?,?,'pending',?)", jobAtt, JSON.stringify(jobObjA), now)
    seed.exec("INSERT INTO actions(attempt,state,detail,at) VALUES(?,'admitted','',?)", jobAtt, now)
    seed.exec("INSERT OR IGNORE INTO funds(k,spent,held) VALUES('day:r21',0,0)")
    seed.exec("UPDATE funds SET held=held+2 WHERE k='day:r21'")
    seed.exec("INSERT INTO reserved(attempt,k,amount) VALUES(?,'day:r21',2)", jobAtt)
    seed.exec("INSERT INTO leases(k,holder,bucket) VALUES('slot:a21-job',?,'slot:')", jobAtt)

    // (B) P1-03: ALREADY-v17 DB with `phase='blocked'` task + stranded open `preparing` attempt!
    const strAtt = 'a21-stranded'
    const strHost = 'h21-stranded'
    const jobObjB = { run: 'r21-str', task: 't21-str', epoch: 1, attempt: strAtt, source: 's1', endpoint: cfgStr.sources['s1'], repo: cfgStr.repos['str21'], repoKey: 'str21', workspace: workA, goal: 'code', timeout: 60000, hostId: strHost }
    seed.exec("INSERT INTO runs(id,epoch,created,paused,access) VALUES('r21-str',1,?,0,'rw')", now)
    seed.exec('INSERT INTO run_specs(run,spec) VALUES(?,?)', 'r21-str', JSON.stringify({ key: 'k21-str', repo: 'str21', goal: 'g', workflow: 'plan', access: 'rw', role: 'coordinator', resume: 'p' }))
    seed.exec("INSERT INTO tasks(id,run,name,phase,data) VALUES('t21-str','r21-str','w1','blocked',?)", JSON.stringify({ id: 't21-str', run: 'r21-str', node: { id: 'w1', role: 'core_coder', goal: 'code', access: 'rw', deps: [] }, parent: 'pl', phase: 'blocked', reason: 'RESUME_INCOMPATIBLE: prior v17', epoch: 1, tries: 1, floor: 0, upgrades: 0, work: workA }))
    seed.exec("INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES(?,'t21-str',1,'s1',1,0)", strAtt)
    seed.exec("INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,group_id) VALUES(?,'dom','starting',1,384,12,1,?,NULL)", strHost, now)
    seed.exec('INSERT INTO host_attempts(attempt,host,closed) VALUES(?,?,0)', strAtt, strHost)
    seed.exec("INSERT INTO dispatch_outbox(attempt_id,job,state,created) VALUES(?,?,'preparing',?)", strAtt, JSON.stringify(jobObjB), now)
    seed.exec("INSERT INTO actions(attempt,state,detail,at) VALUES(?,'admitted','',?)", strAtt, now)
    seed.exec("UPDATE funds SET held=held+3 WHERE k='day:r21'")
    seed.exec("INSERT INTO reserved(attempt,k,amount) VALUES(?,'day:r21',3)", strAtt)
    seed.exec("INSERT INTO leases(k,holder,bucket) VALUES('slot:a21-str',?,'slot:')", strAtt)
    // Keep `user_version=17` (proving repair runs even on ALREADY-v17 databases!)
    assert.equal(seed.row('PRAGMA user_version').user_version, 17)
    seed.db.close()

    const reopened = new Store(strDbPath)
    assert.equal(reopened.task('t21-job').phase, 'blocked')
    assert.equal(reopened.row('SELECT closed FROM attempts WHERE id=?', jobAtt).closed, 1)
    assert.equal(reopened.row('SELECT closed FROM host_attempts WHERE attempt=?', jobAtt).closed, 1)
    assert.equal(reopened.task('t21-str').phase, 'blocked')
    assert.equal(reopened.row('SELECT closed FROM attempts WHERE id=?', strAtt).closed, 1)
    assert.equal(reopened.row('SELECT closed FROM host_attempts WHERE attempt=?', strAtt).closed, 1)
    assert.equal(reopened.row("SELECT held FROM funds WHERE k='day:r21'").held, 0, 'ALL stranded & pre-launch held budget MUST be refunded!')
    assert.equal(reopened.rows('SELECT * FROM leases').length, 0, 'Zero leases may remain!')
    assert.equal(reopened.outstanding().length, 0)
    reopened.db.close()
  }

  // P1-04 & P2-01:
  // - P1-04: Pending retry outbox job with stale `(B, v2, 88)` while repaired task has `(A, v1, 10)` ->
  //   startup repair closes & refunds stale attempt, re-queues task, and fresh admit dispatches `(A, v1, 10)`!
  // - P2-01: Pending read-only resume whose prior archive was reclaimed -> startup repair blocks & refunds BEFORE dispatch!
  {
    const pM = mkRepo('r21-p104-p201-pending-resumes')
    const cfgM = mkCfg(pM, 'm21')
    const mDbPath = join(root, 'r21-p104-p201.db')
    const seed = new Store(mDbPath)
    const router = new Router(cfgM)
    const wRo = inspect(cfgM.repos['m21'], pM, false)

    // Seed prior task `w1` with completed attempt A (`v1`, usage 10):
    const first = seed.submit(
      requests.run.parse({ key: 'm21-first', repo: 'm21', goal: 'r1', access: 'ro', role: 'core_coder' }),
      router,
    )
    const [jA] = seed.admit(
      [{ task: first.task, work: wRo, facts: resolveFacts(cfgM.repos['m21'], false) }],
      router,
    )
    const dirA = privateDir(dir(jA.attempt))
    writeFileSync(join(dirA, 'native-session'), 'archive-A-live\n')
    seed.finish(
      jA,
      { answer: 'okA', verified: true, session: 'v1', resumable: true, usageCumulative: { input: 10 } },
      cfgM,
    )

    // (A) P1-04: Dependent `depMismatch` runs attempt 1 with (A, v1, 10), fails, then gets a stale pending retry job (B, v2, 88)!
    const depM = seed.submit(
      requests.run.parse({ key: 'm21-dep', repo: 'm21', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    const [jDep1] = seed.admit(
      [{ task: depM.task, work: wRo, facts: resolveFacts(cfgM.repos['m21'], false) }],
      router,
    )
    seed.finish(jDep1, { answer: '', fault: 'task', reason: 'retry me' }, cfgM)
    seed.control(requests.control.parse({ key: 'm21-dep-retry', op: 'retry', epoch: 1, target: depM.run }))
    const [jDep2] = seed.admit(
      [{ task: depM.task, work: wRo, facts: resolveFacts(cfgM.repos['m21'], false) }],
      router,
    )
    // Mutate `jDep2` in `dispatch_outbox` to stale `(B, v2, 88)` and strip snapshot fields on `depM.task` (simulating legacy v16 retry!):
    const staleJob = { ...jDep2, resumeFrom: 'stale-attempt-B', session: 'v2', previousUsage: { input: 88 } }
    seed.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(staleJob), jDep2.attempt)
    const depTd = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', depM.task).data)
    delete depTd.resumeFrom
    delete depTd.resumeSession
    delete depTd.resumeSource
    delete depTd.resumeUsage
    seed.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(depTd), depM.task)

    // (B) P2-01: Seed a second prior task `first2` + pending resume `depDead` whose archive was reclaimed!
    const first2 = seed.submit(
      requests.run.parse({ key: 'm21-first2', repo: 'm21', goal: 'r1b', access: 'ro', role: 'core_coder' }),
      router,
    )
    const [jA2] = seed.admit(
      [{ task: first2.task, work: wRo, facts: resolveFacts(cfgM.repos['m21'], false) }],
      router,
    )
    const dirA2 = privateDir(dir(jA2.attempt))
    writeFileSync(join(dirA2, 'native-session'), 'archive-A2\n')
    seed.finish(jA2, { answer: 'ok2', verified: true, session: 'v2a', resumable: true }, cfgM)
    const depDead = seed.submit(
      requests.run.parse({ key: 'm21-dead', repo: 'm21', goal: 'r2b', access: 'ro', role: 'core_coder', resume: first2.task }),
      router,
    )
    const [jDead] = seed.admit(
      [{ task: depDead.task, work: wRo, facts: resolveFacts(cfgM.repos['m21'], false) }],
      router,
    )
    seed.markAttemptArtifactsCleaned(jA2.attempt)
    rmSync(dirA2, { recursive: true, force: true })

    seed.db.exec('PRAGMA user_version=16')
    seed.db.close()

    // Reopen -> v16->v17 migration + idempotent startup repair!
    const up = new Store(mDbPath)
    // P1-04: Stale attempt `jDep2` MUST be closed & refunded, `depM` re-queued with repaired `(A, v1, 10)`!
    assert.equal(up.row('SELECT closed, outcome FROM attempts WHERE id=?', jDep2.attempt).closed, 1)
    assert.equal(up.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', jDep2.attempt).state, 'closed')
    const repM = up.task(depM.task)
    assert.equal(repM.phase, 'queued', 'Mismatched pending retry MUST be re-queued for fresh admission!')
    assert.equal(repM.resumeFrom, jA.attempt)
    assert.equal(repM.resumeSession, 'v1')
    assert.deepEqual(repM.resumeUsage, { input: 10 })
    // Fresh admit dispatches with repaired `(A, v1, 10)`!
    const [jDep3] = up.admit(
      [{ task: depM.task, work: wRo, facts: resolveFacts(cfgM.repos['m21'], false) }],
      router,
    )
    assert.equal(jDep3.resumeFrom, jA.attempt)
    assert.equal(jDep3.session, 'v1')
    assert.deepEqual(jDep3.previousUsage, { input: 10 })

    // P2-01: Pending resume `depDead` with reclaimed archive MUST be closed, refunded, and blocked (`SESSION_ARCHIVE_UNAVAILABLE`)!
    assert.equal(up.row('SELECT closed FROM attempts WHERE id=?', jDead.attempt).closed, 1)
    assert.equal(up.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', jDead.attempt).state, 'closed')
    assert.equal(up.task(depDead.task).phase, 'blocked')
    assert.match(String(up.task(depDead.task).reason), /SESSION_ARCHIVE_UNAVAILABLE/)
    assert.equal(up.rows('SELECT * FROM leases WHERE holder IN (?,?)', depDead.task, jDead.attempt).length, 0)
    up.db.close()
  }
})

test('Round 22 P1-01 & P2-01: Cancellation takes precedence over mismatched resume requeue (startup & runtime), and refunded stale cross-source/higher-tier retry restores preceding routing constraints (prev/floor/switches/upgrades) while preserving monotonic attemptSeq & epoch', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, opts = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.sources['s2'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.3-astra',
      pool: 'sol',
      tier: opts.s2Tier ?? 4,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify: ['true'] }
    if (opts.maxSwitches !== undefined) c.maxSwitches = opts.maxSwitches
    return c
  }

  // P1-01: Cancelled (`cancelling`) mismatched pending retry MUST transition to `cancelled`
  // on BOTH startup repair AND runtime `requeueMismatchedResumeAttempt()` — NEVER back to `queued`!
  for (const mode of ['startup', 'runtime']) {
    const pCan = mkRepo('r22-p101-cancel-' + mode)
    const cfgCan = mkCfg(pCan, 'can22')
    const canDbPath = join(root, 'r22-p101-' + mode + '.db')
    const seed = new Store(canDbPath)
    const router = new Router(cfgCan)
    const wRo = inspect(cfgCan.repos['can22'], pCan, false)

    const first = seed.submit(
      requests.run.parse({ key: 'c22-1', repo: 'can22', goal: 'r1', access: 'ro', role: 'core_coder', model: 's1' }),
      router,
    )
    const [jA] = seed.admit(
      [{ task: first.task, work: wRo, facts: resolveFacts(cfgCan.repos['can22'], false) }],
      router,
    )
    writeFileSync(join(privateDir(dir(jA.attempt)), 'native-session'), 'sess-A\n')
    seed.finish(jA, { answer: 'ok', verified: true, session: 'v1', resumable: true, usageCumulative: { input: 10 } }, cfgCan)

    const dep = seed.submit(
      requests.run.parse({ key: 'c22-dep', repo: 'can22', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    const [j1] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgCan.repos['can22'], false) }],
      router,
    )
    seed.finish(j1, { answer: '', fault: 'task', reason: 'transient' }, cfgCan)
    seed.control(requests.control.parse({ key: 'c22-retry', op: 'retry', epoch: 1, target: dep.run }))
    const [j2] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgCan.repos['can22'], false) }],
      router,
    )
    // Corrupt `j2` in outbox to stale binding `v2`, then explicitly CANCEL `dep.run`!
    const stale2 = { ...j2, resumeFrom: 'stale-B', session: 'v2', previousUsage: { input: 88 } }
    seed.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(stale2), j2.attempt)
    seed.control(requests.control.parse({ key: 'c22-cancel', op: 'cancel', epoch: 1, target: dep.run }))
    assert.equal(seed.task(dep.task).phase, 'cancelling')

    if (mode === 'startup') {
      const td = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', dep.task).data)
      delete td.resumeFrom
      delete td.resumeSession
      delete td.resumeSource
      delete td.resumeUsage
      seed.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(td), dep.task)
      seed.db.exec('PRAGMA user_version=16')
      seed.db.close()

      const up = new Store(canDbPath)
      assert.equal(up.task(dep.task).phase, 'cancelled', 'Startup repair MUST cancel, never resurrect to queued!')
      assert.equal(up.row('SELECT closed, outcome FROM attempts WHERE id=?', j2.attempt).closed, 1)
      assert.equal(up.rows('SELECT * FROM leases WHERE holder IN (?,?)', dep.task, j2.attempt).length, 0)
      assert.equal(up.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgCan.repos['can22'], false) }], router).length, 0)
      up.db.close()
    } else {
      assert.equal(seed.requeueMismatchedResumeAttempt(stale2, 'RESUME_BINDING_MISMATCH'), true)
      assert.equal(seed.task(dep.task).phase, 'cancelled', 'Runtime mismatch cleanup MUST cancel, never resurrect to queued!')
      assert.equal(seed.row('SELECT closed, outcome FROM attempts WHERE id=?', j2.attempt).closed, 1)
      assert.equal(seed.rows('SELECT * FROM leases WHERE holder IN (?,?)', dep.task, j2.attempt).length, 0)
      assert.equal(seed.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgCan.repos['can22'], false) }], router).length, 0)
      seed.db.close()
    }
  }

  // P2-01: Cross-tier (`s1` tier 3 -> stale `s2` tier 4) AND equal-tier (`maxSwitches=1`) mismatch requeue
  // MUST restore `prev='s1'`, `floor=3`, `switches=0`, `upgrades=0` while keeping monotonic `attemptSeq` & `epoch`!
  for (const scenario of [
    { name: 'cross-tier', s2Tier: 4, maxSwitches: 2 },
    { name: 'equal-tier-maxswitches', s2Tier: 3, maxSwitches: 1 },
  ]) {
    const pRt = mkRepo('r22-p201-' + scenario.name)
    const cfgRt = mkCfg(pRt, 'rt22', { s2Tier: scenario.s2Tier, maxSwitches: scenario.maxSwitches })
    const rtDbPath = join(root, 'r22-p201-' + scenario.name + '.db')
    const seed = new Store(rtDbPath)
    const router = new Router(cfgRt)
    const wRo = inspect(cfgRt.repos['rt22'], pRt, false)

    const first = seed.submit(
      requests.run.parse({ key: 'rt22-1', repo: 'rt22', goal: 'r1', access: 'ro', role: 'core_coder', model: 's1' }),
      router,
    )
    const [jA] = seed.admit(
      [{ task: first.task, work: wRo, facts: resolveFacts(cfgRt.repos['rt22'], false) }],
      router,
    )
    writeFileSync(join(privateDir(dir(jA.attempt)), 'native-session'), 'sess-A\n')
    seed.finish(jA, { answer: 'ok', verified: true, session: 'v1', resumable: true, usageCumulative: { input: 10 } }, cfgRt)

    const dep = seed.submit(
      requests.run.parse({ key: 'rt22-dep', repo: 'rt22', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    const [j1] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgRt.repos['rt22'], false) }],
      router,
    )
    assert.equal(j1.source, 's1')
    seed.finish(j1, { answer: '', fault: 'task', reason: 'transient' }, cfgRt)
    seed.control(requests.control.parse({ key: 'rt22-retry', op: 'retry', epoch: 1, target: dep.run }))
    const [j2] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgRt.repos['rt22'], false) }],
      router,
    )
    // Simulate legacy v16 pending retry admitted on higher-tier / switched `s2`:
    const staleJobS2 = {
      ...j2,
      source: 's2',
      endpoint: cfgRt.sources['s2'],
      resumeFrom: 'stale-B',
      session: 'v2',
      previousUsage: { input: 88 },
    }
    seed.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(staleJobS2), j2.attempt)
    seed.exec("UPDATE attempts SET endpoint='s2' WHERE id=?", j2.attempt)
    const td = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', dep.task).data)
    delete td.resumeFrom
    delete td.resumeSession
    delete td.resumeSource
    delete td.resumeUsage
    td.prev = 's2'
    td.floor = scenario.s2Tier
    td.switches = 1
    td.upgrades = scenario.s2Tier > 3 ? 1 : 0
    const prevSeq = td.attemptSeq
    const prevEpoch = td.epoch
    seed.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(td), dep.task)
    seed.db.exec('PRAGMA user_version=16')
    seed.db.close()

    const up = new Store(rtDbPath)
    const rep = up.task(dep.task)
    assert.equal(rep.phase, 'queued')
    assert.equal(rep.resumeSource, 's1')
    assert.equal(rep.prev, 's1', scenario.name + ': prev MUST restore to s1!')
    assert.equal(rep.floor, 3, scenario.name + ': floor MUST restore to 3!')
    assert.equal(rep.switches, 0, scenario.name + ': switches MUST restore to 0!')
    assert.equal(rep.upgrades, 0, scenario.name + ': upgrades MUST restore to 0!')
    assert.equal(rep.attemptSeq, prevSeq, 'attemptSeq MUST stay monotonic!')
    assert.equal(rep.epoch, prevEpoch, 'epoch MUST stay monotonic!')

    const [j3] = up.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgRt.repos['rt22'], false) }],
      router,
    )
    assert.ok(j3, scenario.name + ': Repaired task MUST admit cleanly on s1!')
    assert.equal(j3.source, 's1')
    assert.equal(j3.resumeFrom, jA.attempt)
    assert.equal(j3.session, 'v1')
    assert.deepEqual(j3.previousUsage, { input: 10 })
    assert.equal(up.task(dep.task).attemptSeq, prevSeq + 1)
    assert.equal(up.task(dep.task).epoch, prevEpoch + 1)
    up.db.close()
  }
})

test('Round 23 P1-01 & P2-01: Startup repair restores cancelled on previously resurrected v17 mismatch recoveries without double-refunding, and routing replay excludes earlier mismatched pre-dispatch prepare failures (cross-tier & equal-tier maxSwitches=1)', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, opts = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.sources['s2'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.3-astra',
      pool: 'sol',
      tier: opts.s2Tier ?? 4,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify: ['true'] }
    if (opts.maxSwitches !== undefined) c.maxSwitches = opts.maxSwitches
    return c
  }

  // P1-01: Previously resurrected v17 task (`running -> cancelling -> cancel -> queued (RESUME_BINDING_MISMATCH)`)
  // with closed `resume_binding_mismatch` attempt MUST be restored to `cancelled` on startup without double-refund!
  {
    const pRes = mkRepo('r23-p101-resurrected-cancel')
    const cfgRes = mkCfg(pRes, 'res23')
    const resDbPath = join(root, 'r23-p101.db')
    const seed = new Store(resDbPath)
    const router = new Router(cfgRes)
    const wRo = inspect(cfgRes.repos['res23'], pRes, false)

    const first = seed.submit(
      requests.run.parse({ key: 'r23-1', repo: 'res23', goal: 'r1', access: 'ro', role: 'core_coder', model: 's1' }),
      router,
    )
    const [jA] = seed.admit(
      [{ task: first.task, work: wRo, facts: resolveFacts(cfgRes.repos['res23'], false) }],
      router,
    )
    writeFileSync(join(privateDir(dir(jA.attempt)), 'native-session'), 'sess-A\n')
    seed.finish(jA, { answer: 'ok', verified: true, session: 'v1', resumable: true }, cfgRes)

    const dep = seed.submit(
      requests.run.parse({ key: 'r23-dep', repo: 'res23', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    const [j1] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgRes.repos['res23'], false) }],
      router,
    )
    seed.finish(j1, { answer: '', fault: 'task', reason: 'transient' }, cfgRes)
    seed.control(requests.control.parse({ key: 'r23-retry', op: 'retry', epoch: 1, target: dep.run }))
    const [j2] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgRes.repos['res23'], false) }],
      router,
    )
    seed.control(requests.control.parse({ key: 'r23-cancel', op: 'cancel', epoch: 1, target: dep.run }))
    // Simulate the historical Round 21 bug state on ALREADY-v17 DB:
    // `j2` already closed with `resume_binding_mismatch` & refunded, task persisted as `queued` with `RESUME_BINDING_MISMATCH` event!
    seed.exec("UPDATE attempts SET closed=1, outcome='resume_binding_mismatch' WHERE id=?", j2.attempt)
    seed.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", j2.attempt)
    for (const b of seed.rows('SELECT * FROM reserved WHERE attempt=?', j2.attempt)) {
      seed.exec('UPDATE funds SET held=held-? WHERE k=?', b.amount, b.k)
    }
    seed.exec('DELETE FROM leases WHERE holder IN (?,?)', dep.task, j2.attempt)
    const td = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', dep.task).data)
    td.phase = 'queued'
    td.reason = 'RESUME_BINDING_MISMATCH: historical requeue'
    seed.exec("UPDATE tasks SET phase='queued', data=? WHERE id=?", JSON.stringify(td), dep.task)
    seed.exec(
      "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'queued','RESUME_BINDING_MISMATCH: historical requeue',?)",
      dep.run,
      dep.task,
      Date.now(),
    )
    const heldBefore = seed.rows('SELECT k, held FROM funds ORDER BY k')
    assert.equal(seed.row('PRAGMA user_version').user_version, 17)
    seed.db.close()

    // Reopen #1 -> MUST restore `cancelled`, 0 pending tasks, ZERO double-refund!
    const up1 = new Store(resDbPath)
    assert.equal(up1.task(dep.task).phase, 'cancelled', 'Resurrected v17 cancellation MUST be restored to cancelled!')
    assert.equal(up1.pending().length, 0)
    assert.deepEqual(up1.rows('SELECT k, held FROM funds ORDER BY k'), heldBefore, 'Must NEVER double-refund already-closed attempt!')
    const evCount1 = up1.row('SELECT count(*) AS n FROM events WHERE task=?', dep.task).n
    up1.db.close()

    // Reopen #2 -> strictly idempotent (zero duplicate events)!
    const up2 = new Store(resDbPath)
    assert.equal(up2.task(dep.task).phase, 'cancelled')
    assert.equal(up2.row('SELECT count(*) AS n FROM events WHERE task=?', dep.task).n, evCount1)
    up2.db.close()
  }

  // P2-01: 3-attempt history (`s1/A failed`, `s2/B prepare_failed`, `s2/B pending`) across BOTH
  // cross-tier (`s2` tier 4) and equal-tier (`maxSwitches=1`) MUST exclude attempt 2's mismatched
  // pre-dispatch failure and restore `prev='s1', floor=3, switches=0, upgrades=0, tries=1`!
  for (const scenario of [
    { name: 'cross-tier', s2Tier: 4, maxSwitches: 2 },
    { name: 'equal-tier-maxswitches', s2Tier: 3, maxSwitches: 1 },
  ]) {
    const pP = mkRepo('r23-p201-' + scenario.name)
    const cfgP = mkCfg(pP, 'p23', { s2Tier: scenario.s2Tier, maxSwitches: scenario.maxSwitches })
    const pDbPath = join(root, 'r23-p201-' + scenario.name + '.db')
    const seed = new Store(pDbPath)
    const router = new Router(cfgP)
    const wRo = inspect(cfgP.repos['p23'], pP, false)

    const first = seed.submit(
      requests.run.parse({ key: 'p23-1', repo: 'p23', goal: 'r1', access: 'ro', role: 'core_coder', model: 's1' }),
      router,
    )
    const [jA] = seed.admit(
      [{ task: first.task, work: wRo, facts: resolveFacts(cfgP.repos['p23'], false) }],
      router,
    )
    writeFileSync(join(privateDir(dir(jA.attempt)), 'native-session'), 'sess-A\n')
    seed.finish(jA, { answer: 'ok', verified: true, session: 'v1', resumable: true, usageCumulative: { input: 10 } }, cfgP)

    const dep = seed.submit(
      requests.run.parse({ key: 'p23-dep', repo: 'p23', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    // Attempt 1: s1 / original A -> failed
    const [j1] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgP.repos['p23'], false) }],
      router,
    )
    seed.finish(j1, { answer: '', fault: 'task', reason: 'fail1' }, cfgP)
    // Attempt 2: simulated stale s2 / revised B -> pre-dispatch `prepare` failure!
    seed.control(requests.control.parse({ key: 'p23-r2', op: 'retry', epoch: 1, target: dep.run }))
    const [j2] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgP.repos['p23'], false) }],
      router,
    )
    const staleJob2 = { ...j2, source: 's2', endpoint: cfgP.sources['s2'], resumeFrom: 'stale-B', session: 'v2', previousUsage: { input: 88 } }
    seed.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(staleJob2), j2.attempt)
    seed.exec("UPDATE attempts SET endpoint='s2' WHERE id=?", j2.attempt)
    seed.finish(staleJob2, { answer: '', fault: 'prepare', prepareFailed: true, reason: 'missing archive B' }, cfgP)

    // Attempt 3: simulated stale s2 / revised B -> pending!
    seed.control(requests.control.parse({ key: 'p23-r3', op: 'retry', epoch: 1, target: dep.run }))
    const [j3] = seed.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgP.repos['p23'], false) }],
      router,
    )
    const staleJob3 = { ...j3, source: 's2', endpoint: cfgP.sources['s2'], resumeFrom: 'stale-B', session: 'v2', previousUsage: { input: 88 } }
    seed.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(staleJob3), j3.attempt)
    seed.exec("UPDATE attempts SET endpoint='s2' WHERE id=?", j3.attempt)
    const td = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', dep.task).data)
    delete td.resumeFrom
    delete td.resumeSession
    delete td.resumeSource
    delete td.resumeUsage
    td.prev = 's2'
    td.floor = scenario.s2Tier
    td.switches = 1
    td.upgrades = scenario.s2Tier > 3 ? 1 : 0
    const prevSeq = td.attemptSeq
    const prevEpoch = td.epoch
    seed.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(td), dep.task)
    seed.db.exec('PRAGMA user_version=16')
    seed.db.close()

    const up = new Store(pDbPath)
    const rep = up.task(dep.task)
    assert.equal(rep.phase, 'queued')
    assert.equal(rep.resumeSource, 's1')
    assert.equal(rep.prev, 's1', scenario.name + ': prev MUST ignore attempt 2 stale prepare failure!')
    assert.equal(rep.floor, 3, scenario.name + ': floor MUST restore to 3!')
    assert.equal(rep.switches, 0, scenario.name + ': switches MUST restore to 0!')
    assert.equal(rep.upgrades, 0, scenario.name + ': upgrades MUST restore to 0!')
    assert.equal(rep.tries, 1, scenario.name + ': legitimate attempt 1 try MUST be preserved!')
    assert.equal(rep.attemptSeq, prevSeq, 'attemptSeq MUST stay monotonic!')
    assert.equal(rep.epoch, prevEpoch, 'epoch MUST stay monotonic!')

    const [j4] = up.admit(
      [{ task: dep.task, work: wRo, facts: resolveFacts(cfgP.repos['p23'], false) }],
      router,
    )
    assert.ok(j4, scenario.name + ': MUST admit cleanly on s1 after skipping attempt 2 stale prepare failure!')
    assert.equal(j4.source, 's1')
    assert.equal(j4.resumeFrom, jA.attempt)
    assert.equal(j4.session, 'v1')
    assert.deepEqual(j4.previousUsage, { input: 10 })
    up.db.close()
  }
})

test('Round 24 P1-01 & P2-01..02: Historical cancellation recovery survives intervening adopt/pause/resume events, already-v17 records with closed mismatch history repair stale routing on startup, and Store.finish(prepareFailed & environment_changed) restores routing for mismatched historical resumes', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'a'), 'INIT\n')
    git(p, 'add', 'a')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key, opts = {}) => {
    const c = initial()
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.sources['s2'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.3-astra',
      pool: 'sol',
      tier: opts.s2Tier ?? 4,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify: ['true'] }
    if (opts.maxSwitches !== undefined) c.maxSwitches = opts.maxSwitches
    return c
  }

  // P1-01: Intervening administrative events (`adopt`, `pause`+`resume`) between `cancel` and
  // `queued (RESUME_BINDING_MISMATCH)` MUST NOT suppress restoring `cancelled`!
  for (const adminSeq of [['adopt'], ['pause', 'resume']]) {
    const tag = adminSeq.join('-')
    const pAdm = mkRepo('r24-p101-' + tag)
    const cfgAdm = mkCfg(pAdm, 'adm24')
    const dbPath = join(root, 'r24-p101-' + tag + '.db')
    const seed = new Store(dbPath)
    const router = new Router(cfgAdm)
    const wRo = inspect(cfgAdm.repos['adm24'], pAdm, false)

    const first = seed.submit(
      requests.run.parse({ key: 'a24-1', repo: 'adm24', goal: 'r1', access: 'ro', role: 'core_coder', model: 's1' }),
      router,
    )
    const [jA] = seed.admit([{ task: first.task, work: wRo, facts: resolveFacts(cfgAdm.repos['adm24'], false) }], router)
    writeFileSync(join(privateDir(dir(jA.attempt)), 'native-session'), 'sess-A\n')
    seed.finish(jA, { answer: 'ok', verified: true, session: 'v1', resumable: true }, cfgAdm)

    const dep = seed.submit(
      requests.run.parse({ key: 'a24-dep', repo: 'adm24', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    const [j1] = seed.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgAdm.repos['adm24'], false) }], router)
    seed.control(requests.control.parse({ key: 'a24-can', op: 'cancel', epoch: 1, target: dep.run }))
    let ep = 1
    for (const op of adminSeq) {
      seed.control(requests.control.parse({ key: 'a24-' + op, op, epoch: ep, target: dep.run }))
      if (op === 'adopt') ep++
    }
    seed.exec("UPDATE attempts SET closed=1, outcome='resume_binding_mismatch' WHERE id=?", j1.attempt)
    seed.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", j1.attempt)
    seed.exec('DELETE FROM leases WHERE holder IN (?,?)', dep.task, j1.attempt)
    const td = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', dep.task).data)
    td.phase = 'queued'
    td.reason = 'RESUME_BINDING_MISMATCH: resurrected'
    seed.exec("UPDATE tasks SET phase='queued', data=? WHERE id=?", JSON.stringify(td), dep.task)
    seed.exec(
      "INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,'queued','RESUME_BINDING_MISMATCH: resurrected',?)",
      dep.run,
      dep.task,
      Date.now(),
    )
    seed.db.close()

    const up = new Store(dbPath)
    assert.equal(up.task(dep.task).phase, 'cancelled', tag + ': intervening admin event MUST NOT suppress cancellation recovery!')
    assert.equal(up.pending().length, 0)
    up.db.close()
  }

  // P2-01: Already-v17 DB with closed `resume_binding_mismatch` + stale `s2` `prepare_failed` and
  // retained `prev='s2', floor=4` MUST repair routing on startup without double-refunding!
  {
    const pV17 = mkRepo('r24-p201-v17-routing')
    const cfgV17 = mkCfg(pV17, 'v17r', { s2Tier: 4, maxSwitches: 1 })
    const dbPath = join(root, 'r24-p201.db')
    const seed = new Store(dbPath)
    const router = new Router(cfgV17)
    const wRo = inspect(cfgV17.repos['v17r'], pV17, false)

    const first = seed.submit(
      requests.run.parse({ key: 'v17-1', repo: 'v17r', goal: 'r1', access: 'ro', role: 'core_coder', model: 's1' }),
      router,
    )
    const [jA] = seed.admit([{ task: first.task, work: wRo, facts: resolveFacts(cfgV17.repos['v17r'], false) }], router)
    writeFileSync(join(privateDir(dir(jA.attempt)), 'native-session'), 'sess-A\n')
    seed.finish(jA, { answer: 'ok', verified: true, session: 'v1', resumable: true, usageCumulative: { input: 10 } }, cfgV17)

    const dep = seed.submit(
      requests.run.parse({ key: 'v17-dep', repo: 'v17r', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    const [j1] = seed.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgV17.repos['v17r'], false) }], router)
    seed.finish(j1, { answer: '', fault: 'task', reason: 'f1' }, cfgV17)
    seed.control(requests.control.parse({ key: 'v17-r2', op: 'retry', epoch: 1, target: dep.run }))
    const [j2] = seed.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgV17.repos['v17r'], false) }], router)
    const stale2 = { ...j2, source: 's2', endpoint: cfgV17.sources['s2'], resumeFrom: 'stale-B', session: 'v2', previousUsage: { input: 88 } }
    seed.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(stale2), j2.attempt)
    seed.exec("UPDATE attempts SET endpoint='s2' WHERE id=?", j2.attempt)
    seed.finish(stale2, { answer: '', fault: 'prepare', prepareFailed: true, reason: 'missing B' }, cfgV17)
    // Simulate already-v17 queued task that had retained `prev='s2', floor=4, switches=1` from previous build:
    const td = JSON.parse(seed.row('SELECT data FROM tasks WHERE id=?', dep.task).data)
    td.phase = 'queued'
    td.prev = 's2'
    td.floor = 4
    td.switches = 1
    td.upgrades = 1
    seed.exec("UPDATE tasks SET phase='queued', data=? WHERE id=?", JSON.stringify(td), dep.task)
    assert.equal(seed.row('PRAGMA user_version').user_version, 17)
    seed.db.close()

    const up = new Store(dbPath)
    const rep = up.task(dep.task)
    assert.equal(rep.prev, 's1', 'Already-v17 startup repair MUST restore prev=s1!')
    assert.equal(rep.floor, 3)
    assert.equal(rep.switches, 0)
    assert.equal(rep.upgrades, 0)
    const [jOk] = up.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgV17.repos['v17r'], false) }], router)
    assert.ok(jOk && jOk.source === 's1' && jOk.resumeFrom === jA.attempt)
    up.db.close()
  }

  // P2-02: `Store.finish()` early-return `prepareFailed` AND `environment_changed` on a mismatched
  // historical `s2` retry MUST reconstruct routing state back to `s1` (`floor=3, switches=0, tries=1`)!
  for (const finishKind of ['prepareFailed', 'environment_changed']) {
    const pFin = mkRepo('r24-p202-' + finishKind)
    const cfgFin = mkCfg(pFin, 'fin24', { s2Tier: 4, maxSwitches: 1 })
    const db = new Store(':memory:')
    const router = new Router(cfgFin)
    const wRo = inspect(cfgFin.repos['fin24'], pFin, false)

    const first = db.submit(
      requests.run.parse({ key: 'f24-1', repo: 'fin24', goal: 'r1', access: 'ro', role: 'core_coder', model: 's1' }),
      router,
    )
    const [jA] = db.admit([{ task: first.task, work: wRo, facts: resolveFacts(cfgFin.repos['fin24'], false) }], router)
    writeFileSync(join(privateDir(dir(jA.attempt)), 'native-session'), 'sess-A\n')
    db.finish(jA, { answer: 'ok', verified: true, session: 'v1', resumable: true, usageCumulative: { input: 10 } }, cfgFin)

    const dep = db.submit(
      requests.run.parse({ key: 'f24-dep', repo: 'fin24', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    const [j1] = db.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgFin.repos['fin24'], false) }], router)
    db.finish(j1, { answer: '', fault: 'task', reason: 'f1' }, cfgFin)
    db.control(requests.control.parse({ key: 'f24-r2', op: 'retry', epoch: 1, target: dep.run }))
    const [j2] = db.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgFin.repos['fin24'], false) }], router)
    const stale2 = { ...j2, source: 's2', endpoint: cfgFin.sources['s2'], resumeFrom: 'stale-B', session: 'v2', previousUsage: { input: 88 } }
    db.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(stale2), j2.attempt)
    db.exec("UPDATE attempts SET endpoint='s2' WHERE id=?", j2.attempt)
    const td = JSON.parse(db.row('SELECT data FROM tasks WHERE id=?', dep.task).data)
    td.prev = 's2'
    td.floor = 4
    td.switches = 1
    td.upgrades = 1
    db.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(td), dep.task)

    const outcome =
      finishKind === 'prepareFailed'
        ? { answer: '', fault: 'prepare', prepareFailed: true, reason: 'missing B' }
        : { answer: '', fault: 'environment_changed', reason: 'env drift' }
    assert.equal(db.finish(stale2, outcome, cfgFin), true)
    const after = db.task(dep.task)
    assert.equal(after.prev, 's1', finishKind + ': MUST restore prev=s1!')
    assert.equal(after.floor, 3, finishKind + ': MUST restore floor=3!')
    assert.equal(after.switches, 0, finishKind + ': MUST restore switches=0!')
    assert.equal(after.tries, 1, finishKind + ': MUST preserve tries=1 without double-decrement!')
    if (finishKind === 'prepareFailed') {
      db.control(requests.control.parse({ key: 'f24-r3', op: 'retry', epoch: 1, target: dep.run }))
    }
    const [j3] = db.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgFin.repos['fin24'], false) }], router)
    assert.ok(j3 && j3.source === 's1' && j3.resumeFrom === jA.attempt && j3.session === 'v1')
    db.db.close()
  }

  // Round 25 P2-01: 4 consecutive `environment_changed` outcomes MUST yield IDENTICAL logical `tries`
  // live AND after DB restart (pre-dispatch environment changes never consume logical `tries`)!
  {
    const pEnv = mkRepo('r25-p201-env-tries-parity')
    const cfgEnv = mkCfg(pEnv, 'env25')
    cfgEnv.maxAttempts = 2
    const envDbPath = join(root, 'r25-p201.db')
    const db = new Store(envDbPath)
    const router = new Router(cfgEnv)
    const wRo = inspect(cfgEnv.repos['env25'], pEnv, false)

    const first = db.submit(
      requests.run.parse({ key: 'e25-1', repo: 'env25', goal: 'r1', access: 'ro', role: 'core_coder', model: 's1' }),
      router,
    )
    const [jA] = db.admit([{ task: first.task, work: wRo, facts: resolveFacts(cfgEnv.repos['env25'], false) }], router)
    writeFileSync(join(privateDir(dir(jA.attempt)), 'native-session'), 'sess-A\n')
    db.finish(jA, { answer: 'ok', verified: true, session: 'v1', resumable: true }, cfgEnv)

    const dep = db.submit(
      requests.run.parse({ key: 'e25-dep', repo: 'env25', goal: 'r2', access: 'ro', role: 'core_coder', resume: first.task }),
      router,
    )
    for (let i = 0; i < 4; i++) {
      const [ji] = db.admit([{ task: dep.task, work: wRo, facts: resolveFacts(cfgEnv.repos['env25'], false) }], router)
      assert.ok(ji)
      db.finish(ji, { answer: '', fault: 'environment_changed', reason: 'drift-' + i }, cfgEnv)
    }
    const liveTask = db.task(dep.task)
    assert.equal(liveTask.phase, 'blocked')
    assert.equal(liveTask.envRetries, 4)
    assert.equal(liveTask.tries, 0, '4th pre-dispatch environment_changed MUST NOT consume logical tries!')
    assert.equal(liveTask.attemptSeq, 4)
    db.db.close()

    const reopened = new Store(envDbPath)
    const afterRestart = reopened.task(dep.task)
    assert.equal(afterRestart.tries, liveTask.tries, 'tries MUST match identically across restart!')
    assert.equal(afterRestart.attemptSeq, 4)
    reopened.db.close()
  }
})

test('Omen Core 3.0.1 Phase-1 Performance & Correctness: Bounded CAS batching + zero-write trusted reuse + eviction/corruption fallback + mid-batch crash injection, SQLite 4 index query plans, indexed frozen Git prefix D/F replacements, lean Reader import graph', async () => {
  const mkRepo = (name) => {
    const p = join(root, name)
    mkdirSync(p, { recursive: true })
    git(p, 'init', '-q', '-b', 'main')
    writeFileSync(join(p, 'base.txt'), 'base\n')
    git(p, 'add', 'base.txt')
    git(p, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'base')
    return p
  }
  const mkCfg = (repoPath, key) => {
    const c = initial()
    c.capacity = 32
    c.daily = 100000
    c.sources['s1'] = endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-6.1-sol',
      pool: 'sol',
      tier: 3,
      caps: ['read', 'code'],
      groups: ['codex'],
      enabled: true,
      limit: 32,
    })
    c.repos[key] = { ...repository(c, repoPath, ['--write']), verify: ['true'] }
    return c
  }

  // 1. Bounded CAS batching (40 files across >2 batches of 16: unique, duplicates, empty, symlinks, >1MiB streaming)
  //    + zero-write reuse of trusted CAS objects + concurrent corruption/deletion fallback + mid-batch crash injection!
  {
    const casDbPath = join(state, 'omen.db')
    for (const f of [casDbPath, casDbPath + '-wal', casDbPath + '-shm']) rmSync(f, { force: true })
    const pCas = mkRepo('v301-cas-batch')
    const cfgCas = mkCfg(pCas, 'cas301')
    const db = new Store(casDbPath)
    const router = new Router(cfgCas)
    try {
      // (A) Attempt 1: 30 unique regular files + 5 duplicate-digest files + 3 symlinks + 1 empty file + 1 >1MiB file
      const sub1 = db.submit(
        requests.run.parse({ key: 'c301-1', repo: 'cas301', goal: 'batch', access: 'rw', role: 'core_coder' }),
        router,
      )
      const w1 = allocate(cfgCas.repos['cas301'], sub1.task, true)
      const [j1] = db.admit(
        [{ task: sub1.task, work: w1, facts: resolveFacts(cfgCas.repos['cas301'], true) }],
        router,
      )
      const expectedDigests = new Set()
      for (let i = 0; i < 30; i++) {
        const buf = Buffer.from(`unique-file-${i}-payload\n`)
        writeFileSync(join(w1.path, `u_${i}.txt`), buf)
        expectedDigests.add(hash(buf))
      }
      const dupBuf = Buffer.from('shared-duplicate-payload\n')
      for (let i = 0; i < 5; i++) writeFileSync(join(w1.path, `dup_${i}.txt`), dupBuf)
      expectedDigests.add(hash(dupBuf))
      for (let i = 0; i < 3; i++) {
        const target = `u_${i}.txt`
        symlinkSync(target, join(w1.path, `sym_${i}`))
        expectedDigests.add(hash(Buffer.from(target)))
      }
      writeFileSync(join(w1.path, 'empty.txt'), '')
      expectedDigests.add(hash(Buffer.alloc(0)))
      const bigBuf = Buffer.alloc(1200 * 1024, 0x61)
      writeFileSync(join(w1.path, 'large.bin'), bigBuf)
      expectedDigests.add(hash(bigBuf))

      privateDir(dir(j1.attempt))
      const ck1 = checkpoint(j1)
      assert.equal(db.rows('SELECT * FROM cas_pending').length, 0, 'Zero leftover cas_pending rows after batch checkpoint!')
      for (const d of expectedDigests) {
        const objPath = join(state, 'objects', d)
        assert.equal(existsSync(objPath), true, 'Missing CAS object: ' + d)
        assert.equal(hash(readFileSync(objPath)), d, 'Corrupt CAS object digest: ' + d)
        const objRow = db.row('SELECT * FROM cas_objects WHERE digest=?', d)
        assert.ok(objRow && objRow.state === 'live' && objRow.verified_identity && objRow.verified_mtime_ns)
        const refRow = db.row('SELECT 1 FROM cas_refs WHERE attempt=? AND digest=?', j1.attempt, d)
        assert.ok(refRow, 'Missing cas_refs row for digest: ' + d)
      }
      db.finish(
        j1,
        { answer: 'ok', verified: true, checkpoint: ck1.digest, verifiedDigest: ck1.digest, changes: ck1.paths },
        cfgCas,
      )
      assert.equal(db.task(sub1.task).phase, 'succeeded')
      const intRes = await integrateRun(db, cfgCas, sub1.run, { configProvider: () => cfgCas })
      assert.equal(intRes.integrated, true, 'Batched CAS run MUST integrate cleanly: ' + intRes.reason)
      assert.equal(gitRaw(pCas, 'cat-file', 'blob', intRes.commit + ':large.bin').length, bigBuf.length)
      assert.equal(gitRaw(pCas, 'cat-file', 'blob', intRes.commit + ':sym_2').toString('utf8'), 'u_2.txt')

      // (B) Attempt 2: Zero-write trusted reuse! Same 20 file payloads MUST NOT rewrite existing CAS files!
      const beforeStats = new Map()
      for (let i = 0; i < 20; i++) {
        const d = hash(Buffer.from(`unique-file-${i}-payload\n`))
        const st = statSync(join(state, 'objects', d), { bigint: true })
        beforeStats.set(d, `${st.dev}-${st.ino}-${st.mtimeNs}`)
      }
      const sub2 = db.submit(
        requests.run.parse({ key: 'c301-2', repo: 'cas301', goal: 'reuse', access: 'rw', role: 'core_coder' }),
        router,
      )
      const w2 = allocate(cfgCas.repos['cas301'], sub2.task, true)
      const [j2] = db.admit(
        [{ task: sub2.task, work: w2, facts: resolveFacts(cfgCas.repos['cas301'], true) }],
        router,
      )
      for (let i = 0; i < 20; i++) {
        writeFileSync(join(w2.path, `u_${i}.txt`), `unique-file-${i}-payload\n`)
      }
      privateDir(dir(j2.attempt))
      const ck2 = checkpoint(j2)
      for (const [d, prevKey] of beforeStats) {
        const st = statSync(join(state, 'objects', d), { bigint: true })
        assert.equal(
          `${st.dev}-${st.ino}-${st.mtimeNs}`,
          prevKey,
          'Trusted CAS object MUST be reused in-place with zero temp write / overwrite!',
        )
        assert.ok(db.row('SELECT 1 FROM cas_refs WHERE attempt=? AND digest=?', j2.attempt, d))
      }
      assert.equal(db.rows('SELECT * FROM cas_pending').length, 0)
      db.finish(
        j2,
        { answer: 'ok', verified: true, checkpoint: ck2.digest, verifiedDigest: ck2.digest, changes: ck2.paths },
        cfgCas,
      )
      assert.equal(db.task(sub2.task).phase, 'succeeded')

      // (C) Attempt 3: Corruption & deletion fallback! Corrupt one CAS object and delete another before checkpoint;
      //     batched CAS MUST detect both, fall back to verified write+fsync, and self-heal!
      const dCorrupt = hash(Buffer.from('unique-file-0-payload\n'))
      const dDeleted = hash(Buffer.from('unique-file-1-payload\n'))
      writeFileSync(join(state, 'objects', dCorrupt), 'CORRUPTED-BYTES!\n')
      rmSync(join(state, 'objects', dDeleted), { force: true })
      const sub3 = db.submit(
        requests.run.parse({ key: 'c301-3', repo: 'cas301', goal: 'heal', access: 'rw', role: 'core_coder' }),
        router,
      )
      const w3 = allocate(cfgCas.repos['cas301'], sub3.task, true)
      const [j3] = db.admit(
        [{ task: sub3.task, work: w3, facts: resolveFacts(cfgCas.repos['cas301'], true) }],
        router,
      )
      for (let i = 0; i < 5; i++) {
        writeFileSync(join(w3.path, `u_${i}.txt`), `unique-file-${i}-payload\n`)
      }
      privateDir(dir(j3.attempt))
      const ck3 = checkpoint(j3)
      assert.equal(hash(readFileSync(join(state, 'objects', dCorrupt))), dCorrupt, 'Corrupted CAS object MUST self-heal!')
      assert.equal(hash(readFileSync(join(state, 'objects', dDeleted))), dDeleted, 'Deleted CAS object MUST self-heal!')
      db.finish(
        j3,
        { answer: 'ok', verified: true, checkpoint: ck3.digest, verifiedDigest: ck3.digest, changes: ck3.paths },
        cfgCas,
      )
      assert.equal(db.task(sub3.task).phase, 'succeeded')

      // (D) Crash-injection #1: Pre-commit directory collision mid-batch (16-file full batch) MUST
      //     throw CAS_REPAIR_FAILED, close ALL 16 opened FDs (zero FD leak — Astra P2!),
      //     roll back the entire batch atomically, and leave ZERO leaked `.pending-*` or `cas_pending` rows!
      const sub4 = db.submit(
        requests.run.parse({ key: 'c301-4', repo: 'cas301', goal: 'crash', access: 'rw', role: 'core_coder' }),
        router,
      )
      const w4 = allocate(cfgCas.repos['cas301'], sub4.task, true)
      const [j4] = db.admit(
        [{ task: sub4.task, work: w4, facts: resolveFacts(cfgCas.repos['cas301'], true) }],
        router,
      )
      const crashDigests = []
      for (let i = 0; i < 16; i++) {
        const b = Buffer.from(`crash-batch-item-${i}\n`)
        writeFileSync(join(w4.path, `cb_${i}.txt`), b)
        crashDigests.push(hash(b))
      }
      const dirCollisionPath = join(state, 'objects', crashDigests[7])
      mkdirSync(dirCollisionPath, { recursive: true })
      privateDir(dir(j4.attempt))
      const fdsBefore = readdirSync('/proc/self/fd').length
      assert.throws(
        () => checkpoint(j4),
        /CAS_REPAIR_FAILED: target CAS object path is a directory/,
        'Mid-batch directory collision MUST fail cleanly with CAS_REPAIR_FAILED!',
      )
      const fdsAfter = readdirSync('/proc/self/fd').length
      assert.equal(fdsAfter, fdsBefore, 'Failed 16-file CAS batch MUST close ALL opened descriptors (0 FD leak)!')
      const leakedPending = readdirSync(join(state, 'objects')).filter((n) => n.startsWith('.pending-'))
      assert.deepEqual(leakedPending, [], 'Zero .pending-* temp files may leak after failed batch!')
      assert.equal(db.rows('SELECT * FROM cas_pending').length, 0, 'Zero cas_pending rows may remain after failed batch!')
      assert.equal(
        db.rows('SELECT * FROM cas_refs WHERE attempt=?', j4.attempt).length,
        0,
        'Failed batch MUST NOT partially commit cas_refs!',
      )
      assert.equal(statSync(dirCollisionPath).isDirectory(), true, 'Collision directory MUST remain untouched!')
      rmSync(dirCollisionPath, { recursive: true, force: true })

      // (D2) Astra P1 zero-gap B2 ownership check on concurrent/existing CAS reuse:
      //      When a >1MiB streaming blob hits `reused === true` inside `commitCasObject()`, its
      //      `cas_pending` row MUST NOT be deleted inside COMMIT (it remains durably protected
      //      across COMMIT until after proven unlink in `finally`, so SIGKILL or SQLITE_BUSY
      //      between COMMIT and `finally` NEVER creates an untracked ownership gap!).
      const sub5 = db.submit(
        requests.run.parse({ key: 'c301-5', repo: 'cas301', goal: 'reuse-gap', access: 'rw', role: 'core_coder' }),
        router,
      )
      const w5 = allocate(cfgCas.repos['cas301'], sub5.task, true)
      const [j5] = db.admit(
        [{ task: sub5.task, work: w5, facts: resolveFacts(cfgCas.repos['cas301'], true) }],
        router,
      )
      writeFileSync(join(w5.path, 'large.bin'), bigBuf)
      privateDir(dir(j5.attempt))
      // Record how many active `cas_pending` rows exist at the EXACT moment `cas_objects` is updated
      // inside `COMMIT`, and fail `DELETE FROM cas_pending` (simulating SQLITE_BUSY in `finally`)!
      db.db.exec(`
        CREATE TABLE IF NOT EXISTS _p1_audit(pending_at_commit INTEGER);
        CREATE TRIGGER _p1_check_commit AFTER UPDATE ON cas_objects
        WHEN NEW.digest = '${hash(bigBuf)}'
        BEGIN
          INSERT INTO _p1_audit VALUES((SELECT count(*) FROM cas_pending WHERE state='active'));
        END;
        CREATE TRIGGER _p1_block_del BEFORE DELETE ON cas_pending
        BEGIN
          SELECT RAISE(ABORT, 'simulated SQLITE_BUSY in finally');
        END;
      `)
      try {
        checkpoint(j5)
        const auditRow = db.row('SELECT pending_at_commit FROM _p1_audit')
        assert.equal(
          auditRow?.pending_at_commit,
          1,
          'cas_pending MUST stay durably registered across COMMIT when existing CAS object is reused (zero ownership gap)!',
        )
        // Because `finally`'s delete was blocked (simulated SQLITE_BUSY), the durable row MUST still exist in `cas_pending`!
        const retained = db.rows("SELECT * FROM cas_pending WHERE state='active'")
        assert.equal(retained.length, 1, 'Durable cas_pending ownership MUST survive failed finally DB cleanup!')
      } finally {
        db.db.exec('DROP TRIGGER IF EXISTS _p1_check_commit; DROP TRIGGER IF EXISTS _p1_block_del; DROP TABLE IF EXISTS _p1_audit;')
        db.exec('DELETE FROM cas_pending')
      }

      // (E) Crash-injection #2: Simulated SIGKILL leaving active `cas_pending` rows + B2 external inode replacement!
      const objRoot = join(state, 'objects')
      const ownedPending = join(objRoot, '.pending-11111111-1111-4111-8111-111111111111')
      const replacedPending = join(objRoot, '.pending-22222222-2222-4222-8222-222222222222')
      writeFileSync(ownedPending, 'abandoned-partial-write\n')
      const ownedId = identity(ownedPending)
      writeFileSync(replacedPending, 'original-temp\n')
      const origReplacedId = identity(replacedPending)
      const replacementSrc = join(root, 'replacement-distinct-inode.txt')
      writeFileSync(replacementSrc, 'externally-replaced-user-file\n')
      renameSync(replacementSrc, replacedPending)
      assert.notEqual(identity(replacedPending), origReplacedId, 'Test setup requires a distinct inode!')
      const oldTs = Date.now() - 2 * 3600 * 1000
      utimesSync(ownedPending, new Date(oldTs), new Date(oldTs))
      utimesSync(replacedPending, new Date(oldTs), new Date(oldTs))
      db.exec(
        "INSERT INTO cas_pending(path,attempt,file_identity,state,created,updated) VALUES(?,?,?,'active',?,?)",
        ownedPending,
        'closed-attempt-1',
        ownedId,
        oldTs,
        oldTs,
      )
      db.exec(
        "INSERT INTO cas_pending(path,attempt,file_identity,state,created,updated) VALUES(?,?,?,'active',?,?)",
        replacedPending,
        'closed-attempt-1',
        origReplacedId,
        oldTs,
        oldTs,
      )
      await runGcAsync(db, cfgCas, { ttlHours: 1, pruneObjects: true })
      assert.equal(existsSync(ownedPending), false, 'GC MUST reclaim abandoned owned .pending-* file!')
      assert.equal(existsSync(replacedPending), true, 'GC MUST NEVER delete externally replaced inode (B2)!')
      assert.equal(readFileSync(replacedPending, 'utf8'), 'externally-replaced-user-file\n')
      assert.equal(
        db.row('SELECT state FROM cas_pending WHERE path=?', replacedPending)?.state,
        'preserved',
      )
      rmSync(replacedPending, { force: true })

      // (F) Interrupted rename-claim (`path` absent, `claim_path` `.rm-*` holds distinct-inode replacement):
      //     BOTH sync `runGc` AND async `runGcAsync` MUST preserve `claim_path` and NEVER treat it as untracked!
      const missingOrigPending = join(objRoot, '.pending-33333333-3333-4333-8333-333333333333')
      const interruptedClaim = join(objRoot, '.rm-44444444-4444-4444-8444-444444444444')
      writeFileSync(interruptedClaim, 'replacement-moved-into-rm-claim\n')
      const claimLiveId = identity(interruptedClaim)
      utimesSync(interruptedClaim, new Date(oldTs), new Date(oldTs))
      db.exec(
        "INSERT INTO cas_pending(path,attempt,file_identity,state,created,updated,claim_path) VALUES(?,?,?,'active',?,?,?)",
        missingOrigPending,
        'closed-attempt-2',
        '0-999999999999', // distinct original identity
        oldTs,
        oldTs,
        interruptedClaim,
      )
      assert.notEqual(claimLiveId, '0-999999999999')
      runGc(db, cfgCas, { ttlHours: 1, pruneObjects: true })
      assert.equal(existsSync(interruptedClaim), true, 'Sync GC MUST preserve distinct-inode file at persisted claim_path!')
      assert.equal(readFileSync(interruptedClaim, 'utf8'), 'replacement-moved-into-rm-claim\n')
      assert.equal(
        db.row('SELECT state, claim_path FROM cas_pending WHERE path=?', missingOrigPending)?.state,
        'preserved',
      )
      await runGcAsync(db, cfgCas, { ttlHours: 1, pruneObjects: true })
      assert.equal(existsSync(interruptedClaim), true, 'Async GC MUST preserve distinct-inode file at persisted claim_path!')
      assert.equal(readFileSync(interruptedClaim, 'utf8'), 'replacement-moved-into-rm-claim\n')
      rmSync(interruptedClaim, { force: true })
      db.exec('DELETE FROM cas_pending WHERE path=?', missingOrigPending)

      // (H) Astra R3 P1: Recovering an initially-matching interrupted claim `.rm-A` when `.rm-A` is
      //     externally replaced right before rename to `.rm-B`, rolled back to `.rm-A`, AND SQLite fails
      //     to clear `claim_path=.rm-B` MUST keep `.rm-A` durably covered by `cas_pending.path` so a
      //     subsequent GC pass (both sync & async) NEVER deletes `.rm-A` as untracked!
      for (const mode of ['sync', 'async']) {
        const origMiss = join(objRoot, `.pending-77777777-7777-4777-8777-77777777777${mode === 'sync' ? '1' : '2'}`)
        const claimA = join(objRoot, `.rm-88888888-8888-4888-8888-88888888888${mode === 'sync' ? '1' : '2'}`)
        writeFileSync(claimA, 'orig-matching-claim-A\n')
        const claimAOrigId = identity(claimA)
        utimesSync(claimA, new Date(oldTs), new Date(oldTs))
        db.exec(
          "INSERT INTO cas_pending(path,attempt,file_identity,state,created,updated,claim_path) VALUES(?,?,?,'active',?,?,?)",
          origMiss,
          'closed-attempt-h-' + mode,
          claimAOrigId,
          oldTs,
          oldTs,
          claimA,
        )
        // Hook: right after `promoteClaimRowForReclaim` promotes `claimA` to `path` and `atomicClaimAndUnlinkPending`
        // sets `claim_path = .rm-B`, replace `claimA` with a distinct-inode file AND fail SQLite claim rollback!
        const replTmp = join(root, 'r3-repl-' + mode)
        writeFileSync(replTmp, 'r3-external-replacement-' + mode + '\n')
        let replacedDuringClaim = false
        const origExecH = db.exec.bind(db)
        db.exec = (sql, ...args) => {
          if (
            replacedDuringClaim &&
            typeof sql === 'string' &&
            sql.includes('UPDATE cas_pending SET claim_path=?,updated=? WHERE path=? AND claim_path=?')
          ) {
            throw Error('simulated SQLITE_BUSY on claim rollback')
          }
          const out = origExecH(sql, ...args)
          if (
            !replacedDuringClaim &&
            typeof sql === 'string' &&
            sql.includes("UPDATE cas_pending SET claim_path=?,updated=? WHERE path=? AND (state!='preserved'")
          ) {
            replacedDuringClaim = true
            renameSync(replTmp, claimA)
            utimesSync(claimA, new Date(oldTs), new Date(oldTs))
            assert.notEqual(identity(claimA), claimAOrigId)
          }
          return out
        }
        try {
          if (mode === 'sync') runGc(db, cfgCas, { ttlHours: 1, pruneObjects: true })
          else await runGcAsync(db, cfgCas, { ttlHours: 1, pruneObjects: true })
        } finally {
          db.exec = origExecH
        }
        assert.equal(replacedDuringClaim, true)
        assert.equal(existsSync(claimA), true, mode + ' pass 1 MUST preserve rolled-back replacement at claimA!')
        // Now run a SECOND GC pass (both sync & async) — MUST STILL preserve `claimA`!
        const gc2 =
          mode === 'sync'
            ? runGc(db, cfgCas, { ttlHours: 1, pruneObjects: true })
            : await runGcAsync(db, cfgCas, { ttlHours: 1, pruneObjects: true })
        assert.equal(gc2.objectsRemoved, 0, mode + ' pass 2 MUST remove 0 objects!')
        assert.equal(existsSync(claimA), true, mode + ' pass 2 MUST STILL preserve replacement at claimA!')
        assert.equal(readFileSync(claimA, 'utf8'), 'r3-external-replacement-' + mode + '\n')
        assert.equal(db.row('SELECT state FROM cas_pending WHERE path=?', claimA)?.state, 'preserved')
        rmSync(claimA, { force: true })
        db.exec('DELETE FROM cas_pending WHERE path IN (?,?)', origMiss, claimA)
      }

      // (G) Concurrent GC overlap: even if a `preserved` or `active` `cas_pending` row is inserted
      //     AFTER `runGcAsync` reads its initial `cas_pending` snapshot (during an async yield),
      //     the untracked expired sweep MUST re-query SQLite inside `BEGIN IMMEDIATE` and preserve it!
      const concurrentPending = join(objRoot, '.pending-55555555-5555-4555-8555-555555555555')
      const dummyRow = join(objRoot, '.pending-66666666-6666-4666-8666-666666666666')
      writeFileSync(dummyRow, 'dummy-to-trigger-yield\n')
      const dummyId = identity(dummyRow)
      utimesSync(dummyRow, new Date(oldTs), new Date(oldTs))
      db.exec(
        "INSERT INTO cas_pending(path,attempt,file_identity,state,created,updated) VALUES(?,?,?,'active',?,?)",
        dummyRow,
        'closed-attempt-3',
        dummyId,
        oldTs,
        oldTs,
      )
      let injectedConcurrent = false
      const origRowsGc = db.rows.bind(db)
      db.rows = (sql, ...args) => {
        const res = origRowsGc(sql, ...args)
        if (
          !injectedConcurrent &&
          typeof sql === 'string' &&
          sql.includes('FROM cas_pending WHERE state IN')
        ) {
          injectedConcurrent = true
          // Simulate concurrent checkpoint creating + preserving a distinct-inode replacement
          // with expired mtime AFTER `recoverCasPendingAsync` already took its initial `rows` snapshot!
          writeFileSync(concurrentPending, 'concurrently-registered-preserved\n')
          utimesSync(concurrentPending, new Date(oldTs), new Date(oldTs))
          db.exec(
            "INSERT INTO cas_pending(path,attempt,file_identity,state,created,updated) VALUES(?,?,?,'preserved',?,?)",
            concurrentPending,
            'closed-attempt-4',
            '0-888888888888',
            oldTs,
            oldTs,
          )
        }
        return res
      }
      try {
        await runGcAsync(db, cfgCas, { ttlHours: 1, pruneObjects: true })
        assert.equal(injectedConcurrent, true)
        assert.equal(
          existsSync(concurrentPending),
          true,
          'Concurrent async GC untracked sweep MUST NOT delete concurrently registered preserved replacement!',
        )
        assert.equal(readFileSync(concurrentPending, 'utf8'), 'concurrently-registered-preserved\n')
      } finally {
        db.rows = origRowsGc
        rmSync(concurrentPending, { force: true })
        rmSync(dummyRow, { force: true })
        db.exec('DELETE FROM cas_pending WHERE path IN (?,?)', concurrentPending, dummyRow)
      }
    } finally {
      db.db.close()
      for (const f of [casDbPath, casDbPath + '-wal', casDbPath + '-shm']) rmSync(f, { force: true })
    }
  }

  // 2. Verify ALL 4 fixed SQLite query plans use dedicated indexes (zero full table scans!)
  {
    const db = new Store(':memory:')
    const planText = (sql) =>
      db.db
        .prepare('EXPLAIN QUERY PLAN ' + sql)
        .all()
        .map((r) => String(r.detail))
        .join(' | ')
    const liveHostPlan = planText(
      `SELECT id FROM hosts h WHERE domain=? AND state!='dead' AND state IN ('starting','running')
       AND (? OR EXISTS(SELECT 1 FROM host_attempts a WHERE a.host=h.id AND a.closed=0))
       AND (SELECT count(*) FROM host_attempts a WHERE a.host=h.id AND a.closed=0)<width
       ORDER BY created LIMIT 1`,
    )
    assert.match(liveHostPlan, /USING INDEX live_hosts/, 'live_hosts query MUST use partial index: ' + liveHostPlan)
    assert.doesNotMatch(liveHostPlan, /SCAN h\b/)
    assert.match(
      planText('SELECT id FROM integration_artifacts WHERE run=?'),
      /USING INDEX integration_artifacts_by_run/,
    )
    assert.match(
      planText('SELECT * FROM gc_reclaims WHERE batch_id=? ORDER BY created'),
      /USING INDEX gc_reclaims_by_batch/,
    )
    assert.match(
      planText("SELECT 1 FROM events WHERE task=? AND kind='applied'"),
      /USING COVERING INDEX events_applied_by_task/,
    )
    db.db.close()
  }

  // 3. Indexed binary-search prefix lookups in `materializeFrozenGitVerifyDir` & `verifyFrozenGitVerifyDir`
  //    MUST preserve exact D->F and F->D replacement semantics!
  {
    const pDf = mkRepo('v301-prefix-df')
    mkdirSync(join(pDf, 'dir', 'a'), { recursive: true })
    writeFileSync(join(pDf, 'dir', 'a', 'b.txt'), 'b\n')
    writeFileSync(join(pDf, 'dir', 'a', 'c.txt'), 'c\n')
    writeFileSync(join(pDf, 'leaf'), 'leaf-file\n')
    git(pDf, 'add', '.')
    git(pDf, '-c', 'user.name=t', '-c', 'user.email=t@e.org', 'commit', '-qm', 'nested')
    const cfgDf = mkCfg(pDf, 'df301')
    const wDf = allocate(cfgDf.repos['df301'], 'v301-df-task', true)
    // D -> F: replace directory `dir/a` with regular file `dir/a`
    rmSync(join(wDf.path, 'dir', 'a'), { recursive: true, force: true })
    writeFileSync(join(wDf.path, 'dir', 'a'), 'now-a-file\n')
    // F -> D: replace tracked file `leaf` with directory `leaf/child.txt`
    rmSync(join(wDf.path, 'leaf'), { force: true })
    mkdirSync(join(wDf.path, 'leaf'), { recursive: true })
    writeFileSync(join(wDf.path, 'leaf', 'child.txt'), 'now-a-dir-child\n')

    const live = snapshot(wDf, false)
    const tmpRoot = privateDir(join(state, 'tmp'))
    const vdir = join(tmpRoot, 'vfy-301-df-test')
    const vidxDir = join(tmpRoot, 'vfyidx-301-df-test')
    try {
      const ctx = materializeFrozenGitVerifyDir(wDf, live.files, vdir, vidxDir)
      assert.ok(Array.isArray(ctx.preFilesSorted) && ctx.preFilesSorted.length === ctx.preFiles.size)
      assert.equal(ctx.policy.deletedPaths.has('dir/a/b.txt'), true)
      assert.equal(ctx.policy.deletedPaths.has('dir/a/c.txt'), true)
      assert.equal(ctx.policy.deletedPaths.has('leaf'), true)
      assert.equal(ctx.policy.candidateTracked.has('dir/a'), true)
      assert.equal(ctx.policy.candidateTracked.has('leaf/child.txt'), true)
      assert.equal(ctx.policy.candidateTracked.has('dir/a/b.txt'), false)
      assert.equal(ctx.policy.candidateTracked.has('leaf'), false)
      assert.equal(verifyFrozenGitVerifyDir(vdir, ctx), true)
      // Mutating a materialized file MUST fail frozen verify:
      writeFileSync(join(vdir, 'dir', 'a'), 'tampered\n')
      assert.equal(verifyFrozenGitVerifyDir(vdir, ctx), false)
    } finally {
      rmSync(vdir, { recursive: true, force: true })
      rmSync(vidxDir, { recursive: true, force: true })
    }
  }

  // 4. Lean Reader import graph: `work.js` & `egress-proxy.js` lazy-load `node:sqlite`,
  //    and `integrate.js` re-exports the exact `safeRemoveIntegrationResourceSync` from `resource-cleanup.js`!
  {
    const rcMod = await import('../dist/resource-cleanup.js')
    const intMod = await import('../dist/integrate.js')
    assert.equal(rcMod.safeRemoveIntegrationResourceSync, intMod.safeRemoveIntegrationResourceSync)
    assert.equal(rcMod.safeRemoveIntegrationResourceAsync, intMod.safeRemoveIntegrationResourceAsync)
    const checkLazy = spawnSync(
      process.execPath,
      [
        '--input-type=module',
        '-e',
        "await import('./dist/resource-cleanup.js'); await import('./dist/work.js'); await import('./dist/egress-proxy.js')",
      ],
      { encoding: 'utf8' },
    )
    assert.equal(checkLazy.status, 0, checkLazy.stderr)
    assert.doesNotMatch(
      checkLazy.stderr,
      /ExperimentalWarning: SQLite/,
      'Importing work.js / egress-proxy.js MUST NOT eagerly load node:sqlite!',
    )
  }
})

function unlinkSyncSafe(p) {
  try {
    rmSync(p, { force: true })
  } catch {}
}
