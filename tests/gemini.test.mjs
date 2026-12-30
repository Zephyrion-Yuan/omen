import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs'
import http from 'node:http'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { PassThrough } from 'node:stream'

// Isolate all Omen state/config/archive paths before importing dist modules.
delete process.env.OMEN_SOCKET
delete process.env.GEMINI_MCP_DATA_DIR
delete process.env.OMEN_GEMINI_NODE
delete process.env.OMEN_GEMINI_DATA_DIR
delete process.env.OMEN_ENGINE_BIN
delete process.env.OMEN_WORK_DIR

const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-gemini-suite-')))
process.env.HOME = join(root, 'home')
mkdirSync(process.env.HOME, { recursive: true })
process.env.XDG_CONFIG_HOME = join(root, 'config')
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.OMEN_ARCHIVE_PATH = join(root, 'resume.json')
after(() => rmSync(root, { recursive: true, force: true }))

const { privateDir, state, conf, dir } = await import('../dist/paths.js')
privateDir(state)
privateDir(conf)

const { config, endpoint, requests } = await import('../dist/types.js')
const { initial, classifyForEngine, validate, discover, Router, explainIncompatibility } =
  await import('../dist/registry.js')
const { GEMINI_EGRESS_HOSTS, inspectProviderEgress, allowHost } =
  await import('../dist/egress-proxy.js')
const { authorized, securityFingerprint } = await import('../dist/fingerprints.js')
const {
  engineBinaryName,
  findGeminiPackageRoot,
  nodeSupportsGlobalProxy,
  packageRequiresGlobalProxy,
  resolveGeminiNode,
  resolveEngineLaunch,
  inspectGeminiRuntime,
  sandbox,
  accountArgs,
} = await import('../dist/sandbox.js')
const { startDarwinBox } = await import('../dist/sandbox-darwin.js')
const { allowedProfileFiles, profileHome, generation } = await import('../dist/profiles.js')
const { sanitizeGeminiAuth, importProfile } = await import('../dist/auth-import.js')
const { status: authStatus } = await import('../dist/auth.js')
const { GeminiMux, MAX_FRAME_BYTES, parseToolPayload, classifyGeminiError } =
  await import('../dist/adapters/gemini-mux.js')
const { MAX_GEMINI_OUTPUT_BYTES } = await import('../dist/gemini-context.js')
const { Connection, prepareGeminiHostState } = await import('../dist/adapters/engines.js')
const { snapshotSession, restoreSession, archivePath } = await import('../dist/sessions.js')
const { applyHostAbort, layout, eligible } = await import('../dist/pool.js')
const { collectCallerMeta } = await import('../dist/caller.js')

const fixturePath = resolve('tests/fixtures/gemini-run-mcp')
const codexFixturePath = resolve('tests/fixtures/codex')
const sharedScope = { accountScope: 'shared', path: '' }

function sha256(content) {
  return createHash('sha256').update(content).digest('hex')
}

function makeTempDir(t, prefix = 'sub-') {
  const d = realpathSync(mkdtempSync(join(root, prefix)))
  t.after(() => rmSync(d, { recursive: true, force: true }))
  return d
}

function makeIsolatedBin(t, prefix = 'iso-bin-') {
  const d = makeTempDir(t, prefix)
  const flockBin = existsSync('/usr/bin/flock')
    ? '/usr/bin/flock'
    : existsSync('/bin/flock')
      ? '/bin/flock'
      : undefined
  if (flockBin) symlinkSync(flockBin, join(d, 'flock'))
  return d
}

function makeGeminiEndpoint(overrides = {}) {
  return endpoint.parse({
    engine: 'gemini',
    provider: 'gemini',
    model: 'neon',
    pool: 'neon',
    effort: 'high',
    enabled: true,
    tier: 3,
    caps: ['read', 'plan', 'reason'],
    groups: ['gemini'],
    quota: 'passive',
    ...overrides,
  })
}

function makeCodexEndpoint(overrides = {}) {
  return endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'gpt-5.4-astra',
    pool: 'astra',
    effort: 'high',
    enabled: true,
    tier: 4,
    caps: ['read', 'code', 'plan', 'reason', 'audit'],
    groups: ['codex'],
    quota: 'passive',
    ...overrides,
  })
}

function makeGeminiJob(repoDir, overrides = {}) {
  const ep = overrides.endpoint ?? makeGeminiEndpoint()
  const repo = overrides.repo ?? {
    path: repoDir,
    write: false,
    network: true,
    web: false,
    warmMs: 30000,
    cacheVerification: false,
    sources: '*',
    accountScope: 'shared',
    toolDirs: [],
    deps: [],
    verify: [],
    egressHosts: [],
  }
  const workspace = overrides.workspace ?? {
    kind: 'reader',
    path: repoDir,
    identity: 'id-' + repoDir,
    writer: false,
  }
  return {
    attempt: overrides.attempt ?? 'att-gemini-1',
    task: overrides.task ?? 'task-gemini-1',
    run: overrides.run ?? 'run-gemini-1',
    epoch: 1,
    source: overrides.source ?? 'gemini/neon',
    endpoint: ep,
    repo,
    workspace,
    goal: overrides.goal ?? 'hello',
    role: overrides.role ?? 'scout',
    context: overrides.context,
    timeout: overrides.timeout ?? 15000,
    generation: overrides.generation ?? 'gen-1',
    width: overrides.width ?? 4,
    memoryMiB: overrides.memoryMiB ?? 256,
    repoKey: overrides.repoKey ?? 'online',
    session: overrides.session,
    resumeFrom: overrides.resumeFrom,
    expectedWriter: overrides.expectedWriter,
  }
}

function withEnv(patch, fn) {
  const prev = new Map()
  for (const [k, v] of Object.entries(patch)) {
    prev.set(k, process.env[k])
    if (v === undefined) delete process.env[k]
    else process.env[k] = v
  }
  const restore = () => {
    for (const [k, v] of prev.entries()) {
      if (v === undefined) delete process.env[k]
      else process.env[k] = v
    }
  }
  try {
    const out = fn()
    if (out && typeof out.then === 'function') {
      return out.finally(restore)
    }
    restore()
    return out
  } catch (e) {
    restore()
    throw e
  }
}

function spawnFixtureHost(t, dataDir, maxConcurrent = 4, config = {}) {
  const child = spawn(process.execPath, [fixturePath], {
    env: {
      ...process.env,
      GEMINI_MCP_DATA_DIR: dataDir,
      GEMINI_MCP_CONFIG: JSON.stringify({
        maxConcurrent,
        dataDir,
        maxInlineOutputChars: 120,
        ...config,
      }),
    },
    stdio: ['pipe', 'pipe', 'pipe'],
  })
  t.after(() => {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL')
    }
  })
  return child
}

test('registry: classifyForEngine maps Gemini models and mode categories accurately', () => {
  assert.deepEqual(classifyForEngine('gemini', 'carbon'), ['carbon', 4])
  assert.deepEqual(classifyForEngine('gemini', 'carbon-high'), ['carbon', 4])
  assert.deepEqual(classifyForEngine('gemini', 'MODE_CATEGORY_ULTRA'), ['carbon', 4])

  assert.deepEqual(classifyForEngine('gemini', 'neon'), ['neon', 3])
  assert.deepEqual(classifyForEngine('gemini', 'neon-high'), ['neon', 3])
  assert.deepEqual(classifyForEngine('gemini', 'MODE_CATEGORY_PRO'), ['neon', 3])
  assert.deepEqual(classifyForEngine('gemini', 'MODE_CATEGORY_THINKING'), ['neon', 3])

  assert.deepEqual(classifyForEngine('gemini', 'helium'), ['helium', 2])
  assert.deepEqual(classifyForEngine('gemini', 'helium-low'), ['helium', 2])
  assert.deepEqual(classifyForEngine('gemini', 'MODE_CATEGORY_FAST'), ['helium', 2])

  assert.deepEqual(classifyForEngine('gemini', 'auto'), ['gemini-auto', 1])
  assert.deepEqual(classifyForEngine('gemini', 'MODE_CATEGORY_AUTO'), ['gemini-auto', 1])
  assert.deepEqual(classifyForEngine('gemini', 'MODE_CATEGORY_FLASH_LITE'), ['gemini-auto', 1])

  assert.deepEqual(classifyForEngine('gemini', 'mystery-model'), ['unclassified', 0])

  assert.deepEqual(classifyForEngine('codex', 'gpt-5.4-astra'), ['astra', 4])
  assert.deepEqual(classifyForEngine('agy', 'gemini-3.5-carbon-high'), ['carbon', 2])
})

test('registry: validate() rejects gemini with code cap or native quota', () => {
  const base = initial()
  base.sources['gemini/carbon'] = makeGeminiEndpoint({
    model: 'carbon',
    pool: 'carbon',
    tier: 4,
    caps: ['read', 'plan', 'reason', 'audit'],
    quota: 'passive',
  })
  assert.doesNotThrow(() => validate(config.parse(base)))

  const withManual = structuredClone(base)
  withManual.sources['gemini/carbon'].quota = 'manual'
  assert.doesNotThrow(() => validate(config.parse(withManual)))

  const withCode = structuredClone(base)
  withCode.sources['gemini/carbon'].caps = ['read', 'code', 'audit']
  assert.throws(
    () => validate(config.parse(withCode)),
    /Gemini engine is read-only and cannot have "code" capability/,
  )

  const withNativeQuota = structuredClone(base)
  withNativeQuota.sources['gemini/carbon'].quota = 'native'
  assert.throws(
    () => validate(config.parse(withNativeQuota)),
    /OpenCode and Gemini quota use passive or manual snapshots/,
  )
})

test('registry: Router.candidates() enforces read-only, role caps, and network across model, pools, overrides, profiles, and fallback chains', (t) => {
  const onlineDir = makeTempDir(t, 'repo-online-')
  const offlineDir = makeTempDir(t, 'repo-offline-')

  const c = initial()
  c.sources['gemini/carbon'] = makeGeminiEndpoint({
    model: 'carbon',
    pool: 'carbon',
    tier: 4,
    caps: ['read', 'plan', 'reason', 'audit'],
  })
  c.sources['gemini/neon'] = makeGeminiEndpoint({
    model: 'neon',
    pool: 'neon',
    tier: 3,
    caps: ['read', 'plan', 'reason'],
  })
  c.sources['gemini/helium'] = makeGeminiEndpoint({
    model: 'helium',
    pool: 'helium',
    tier: 2,
    caps: ['read'],
  })
  c.sources['codex/astra'] = makeCodexEndpoint()
  c.roles.strict_auditor.chain = ['carbon', 'astra']
  c.roles.core_coder.chain = ['carbon', 'astra']
  c.roles.scout.chain = ['helium', 'neon', 'carbon', 'astra']
  c.profiles = {
    gem_only: {
      strict_auditor: ['carbon'],
      core_coder: ['carbon'],
      scout: ['helium'],
    },
  }
  c.repos.online = { path: onlineDir, write: true, network: true, sources: '*' }
  c.repos.offline = { path: offlineDir, write: true, network: false, sources: '*' }
  const cfg = validate(config.parse(c))
  const router = new Router(cfg)

  const runSpec = (overrides) =>
    requests.run.parse({ key: 'k', repo: 'online', goal: 'inspect', ...overrides })

  assert.deepEqual(router.candidates(runSpec({ model: 'gemini/carbon' }), 'strict_auditor', 0, 0), ['gemini/carbon'])
  assert.deepEqual(router.candidates(runSpec({ model: 'carbon' }), 'strict_auditor', 0, 0), ['gemini/carbon'])
  assert.deepEqual(router.candidates(runSpec({ overrides: { strict_auditor: ['carbon'] } }), 'strict_auditor', 0, 0), ['gemini/carbon'])
  assert.deepEqual(router.candidates(runSpec({ profile: 'gem_only' }), 'strict_auditor', 0, 0), ['gemini/carbon'])
  assert.deepEqual(router.candidates(runSpec({}), 'strict_auditor', 0, 0), ['gemini/carbon', 'codex/astra'])

  assert.deepEqual(router.candidates(runSpec({ model: 'gemini/carbon', access: 'rw' }), 'strict_auditor', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ model: 'carbon', access: 'rw' }), 'strict_auditor', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ access: 'rw', overrides: { strict_auditor: ['carbon'] } }), 'strict_auditor', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ access: 'rw', profile: 'gem_only' }), 'strict_auditor', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ access: 'rw' }), 'strict_auditor', 0, 0), ['codex/astra'])

  assert.deepEqual(router.candidates(runSpec({ model: 'gemini/carbon' }), 'core_coder', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ model: 'carbon' }), 'core_coder', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ overrides: { core_coder: ['carbon'] } }), 'core_coder', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ profile: 'gem_only' }), 'core_coder', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({}), 'core_coder', 0, 0), ['codex/astra'])

  assert.deepEqual(router.candidates(runSpec({ repo: 'offline', model: 'gemini/carbon' }), 'strict_auditor', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ repo: 'offline', model: 'carbon' }), 'strict_auditor', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ repo: 'offline', overrides: { strict_auditor: ['carbon'] } }), 'strict_auditor', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ repo: 'offline', profile: 'gem_only' }), 'strict_auditor', 0, 0), [])
  assert.deepEqual(router.candidates(runSpec({ repo: 'offline' }), 'strict_auditor', 0, 0), ['codex/astra'])

  assert.match(explainIncompatibility(cfg, runSpec({ model: 'gemini/carbon', access: 'rw' }), 'strict_auditor', 'gemini/carbon', 'rw') ?? '', /read-only.*access="rw"/)
  assert.match(explainIncompatibility(cfg, runSpec({ model: 'gemini/carbon', access: 'ro' }), 'core_coder', 'gemini/carbon', 'ro') ?? '', /incompatible with role "core_coder".*code/)
  assert.match(explainIncompatibility(cfg, runSpec({ repo: 'offline', model: 'gemini/carbon', access: 'ro' }), 'strict_auditor', 'gemini/carbon', 'ro') ?? '', /requires network access.*omen repo offline --network/)
  assert.equal(explainIncompatibility(cfg, runSpec({ model: 'gemini/carbon', access: 'ro' }), 'strict_auditor', 'gemini/carbon', 'ro'), undefined)
})

test('registry: discover() handles missing auth.json, expired auth, empty models, and populated models without fabricating entries', async (t) => {
  const emptyBin = makeIsolatedBin(t, 'empty-bin-')
  const fakeHome = makeTempDir(t, 'disc-home-')
  const missingCodexHome = join(root, 'no-codex-home')

  const missingDir = join(root, 'gem-disc-missing')
  mkdirSync(missingDir, { recursive: true })
  const resMissing = await withEnv(
    { HOME: fakeHome, PATH: emptyBin, CODEX_HOME: missingCodexHome, GEMINI_MCP_DATA_DIR: missingDir },
    () => discover(),
  )
  assert.deepEqual(Object.keys(resMissing.sources).filter((k) => k.startsWith('gemini/')), [])
  assert.ok(resMissing.warnings.some((w) => /gemini discovery unavailable:.*not found/.test(w)))

  const expiredDir = makeTempDir(t, 'gem-disc-expired-')
  writeFileSync(
    join(expiredDir, 'auth.json'),
    JSON.stringify({
      authStatus: 'expired',
      cookie: 'sid=abc',
      email: 'u@example.com',
      models: [{ id: 'm1', displayName: 'Ultra', modeCategory: 'MODE_CATEGORY_ULTRA' }],
    }),
  )
  const resExpired = await withEnv(
    { HOME: fakeHome, PATH: emptyBin, CODEX_HOME: missingCodexHome, GEMINI_MCP_DATA_DIR: expiredDir },
    () => discover(),
  )
  assert.deepEqual(Object.keys(resExpired.sources).filter((k) => k.startsWith('gemini/')), [])
  assert.ok(resExpired.warnings.some((w) => /authStatus is "expired"/.test(w)))

  const emptyModelsDir = makeTempDir(t, 'gem-disc-empty-models-')
  writeFileSync(
    join(emptyModelsDir, 'auth.json'),
    JSON.stringify({ authStatus: 'ok', cookie: 'sid=abc', email: 'u@example.com', models: [] }),
  )
  const resEmpty = await withEnv(
    { HOME: fakeHome, PATH: emptyBin, CODEX_HOME: missingCodexHome, GEMINI_MCP_DATA_DIR: emptyModelsDir },
    () => discover(),
  )
  assert.deepEqual(Object.keys(resEmpty.sources).filter((k) => k.startsWith('gemini/')), [])
  assert.ok(resEmpty.warnings.some((w) => /empty models\[\]/.test(w)))

  const populatedDir = makeTempDir(t, 'gem-disc-populated-')
  writeFileSync(
    join(populatedDir, 'auth.json'),
    JSON.stringify({
      authStatus: 'ok',
      cookie: 'sid=abc',
      email: 'u@example.com',
      models: [
        { id: 'ultra-1', displayName: 'Carbon Ultra', modeCategory: 'MODE_CATEGORY_ULTRA' },
        { id: 'pro-1', displayName: 'Neon Pro', modeCategory: 'MODE_CATEGORY_PRO' },
        { id: 'fast-1', displayName: 'Helium Fast', modeCategory: 'MODE_CATEGORY_FAST' },
        { id: 'custom-experimental', displayName: 'Custom Experimental', modeCategory: 'UNKNOWN' },
      ],
    }),
  )
  const resPop = await withEnv(
    { HOME: fakeHome, PATH: emptyBin, CODEX_HOME: missingCodexHome, GEMINI_MCP_DATA_DIR: populatedDir },
    () => discover(),
  )
  assert.deepEqual(
    Object.keys(resPop.sources).filter((k) => k.startsWith('gemini/')).sort(),
    ['gemini/carbon', 'gemini/custom-experimental', 'gemini/helium', 'gemini/neon'],
  )
  assert.equal('gemini/auto' in resPop.sources, false)

  const carbon = resPop.sources['gemini/carbon']
  assert.equal(carbon.tier, 4)
  assert.equal(carbon.pool, 'carbon')
  assert.equal(carbon.enabled, true)
  assert.equal(carbon.quota, 'passive')
  assert.equal(carbon.effort, 'high')
  assert.deepEqual([...carbon.caps].sort(), ['audit', 'plan', 'read', 'reason'])
  assert.equal(carbon.caps.includes('code'), false)

  const neon = resPop.sources['gemini/neon']
  assert.equal(neon.tier, 3)
  assert.equal(neon.pool, 'neon')
  assert.equal(neon.enabled, true)
  assert.deepEqual([...neon.caps].sort(), ['plan', 'read', 'reason'])
  assert.equal(neon.caps.includes('code'), false)

  const helium = resPop.sources['gemini/helium']
  assert.equal(helium.tier, 2)
  assert.equal(helium.pool, 'helium')
  assert.equal(helium.enabled, false)
  assert.deepEqual(helium.caps, ['read'])

  const unknown = resPop.sources['gemini/custom-experimental']
  assert.equal(unknown.tier, 0)
  assert.equal(unknown.pool, 'unclassified')
  assert.equal(unknown.enabled, false)
})

test('egress-proxy & fingerprints: Gemini allows ONLY GEMINI_EGRESS_HOSTS + endpoint.egressHosts (never repo.egressHosts) and authorized() fails closed on writer/offline', (t) => {
  const repoDir = makeTempDir(t, 'egress-repo-')
  const repo = {
    path: repoDir,
    write: true,
    network: true,
    web: false,
    warmMs: 30000,
    cacheVerification: false,
    sources: '*',
    accountScope: 'shared',
    toolDirs: [],
    deps: [],
    verify: [],
    egressHosts: ['registry.npmjs.org', 'api.github.com'],
  }
  const ep = makeGeminiEndpoint({ egressHosts: ['custom-gemini.example.com'] })

  const spec = inspectProviderEgress(repo, ep)
  for (const host of GEMINI_EGRESS_HOSTS) {
    assert.equal(allowHost(spec, host, 443), true, `expected ${host}:443 allowed`)
    assert.equal(allowHost(spec, host, 80), false, `expected ${host}:80 denied`)
  }
  assert.equal(allowHost(spec, 'custom-gemini.example.com', 443), true)
  assert.equal(allowHost(spec, 'registry.npmjs.org', 443), false)
  assert.equal(allowHost(spec, 'api.github.com', 443), false)
  assert.equal(allowHost(spec, 'api.openai.com', 443), false)
  assert.equal(allowHost(spec, 'evil.google.com', 443), false)
  assert.equal(allowHost(spec, 'example.com', 443), false)
  assert.equal(allowHost(spec, '127.0.0.1', 443), false)

  const fpA = securityFingerprint(repo, ep, false)
  assert.equal(fpA, securityFingerprint({ ...repo, egressHosts: ['other.example.org'] }, ep, false))
  assert.notEqual(fpA, securityFingerprint(repo, { ...ep, egressHosts: ['other-gemini.example.com'] }, false))

  const c = initial()
  c.sources['gemini/neon'] = ep
  c.repos.online = repo
  c.repos.offline = { ...repo, network: false }
  const cfg = validate(config.parse(c))

  const validJob = makeGeminiJob(repoDir, {
    repo,
    endpoint: ep,
    repoKey: 'online',
    workspace: { kind: 'reader', path: repoDir, identity: 'id', writer: false },
  })
  assert.equal(authorized(cfg, validJob), true)
  assert.equal(
    authorized(cfg, {
      ...validJob,
      workspace: { kind: 'copy', path: repoDir, identity: 'id', writer: true, origin: repoDir, originIdentity: 'o', baseline: 'b' },
    }),
    false,
  )
  assert.equal(authorized(cfg, { ...validJob, repo: { ...repo, network: false }, repoKey: 'offline' }), false)
  const revokedCfg = structuredClone(cfg)
  revokedCfg.repos.online.network = false
  assert.equal(authorized(revokedCfg, validJob), false)
})

test('GEM-09: guarded proxy builds enforce the package minimum and environment proxy support', (t) => {
  const dir = makeTempDir(t)
  const entry = join(dir, 'gemini-run-mcp')
  const transport = join(dir, 'transport.mjs')
  const manifest = (node) => writeFileSync(join(dir, 'package.json'), JSON.stringify({
    bin: './gemini-run-mcp', engines: { node },
  }))
  writeFileSync(entry, '', { mode: 0o700 })
  manifest('>=24.14.0')
  const guard = "if (raw && typeof http.setGlobalProxyFromEnv === 'function') { http.setGlobalProxyFromEnv({}) }"
  writeFileSync(transport, guard)
  assert.equal(packageRequiresGlobalProxy(entry), false)
  // Exercise the real probe with simulated runtimes, independent of the host version.
  const simulate = (version, enabled) => {
    const bin = join(dir, 'node-' + version + '-' + enabled)
    writeFileSync(bin, `#!/bin/sh
exec "${process.execPath}" -e "
Object.defineProperty(process.versions, 'node', {value:'${version}'})
Object.defineProperty(process, 'allowedNodeEnvironmentFlags', {value:new Set(${enabled ? "['--use-env-proxy']" : '[]'})})
require('node:http').setGlobalProxyFromEnv = undefined
$2"
`, { mode: 0o700 })
    return withEnv({ PATH: dir, OMEN_GEMINI_NODE: bin }, inspectGeminiRuntime)
  }
  for (const v of ['24.14.0', '25.0.0', '25.4.0']) {
    const runtime = simulate(v, true)
    assert.equal(runtime.available, true, runtime.reason)
    assert.equal(runtime.requiresGlobalProxy, false)
    assert.equal(runtime.requiresEnvProxy, true)
  }
  assert.equal(simulate('24.13.9', true).available, false)
  assert.equal(simulate('25.4.0', false).available, false)
  manifest('>=25.3.1')
  assert.equal(simulate('25.3.0', true).available, false)
  writeFileSync(transport, guard + '\nhttp.setGlobalProxyFromEnv({})')
  assert.equal(packageRequiresGlobalProxy(entry), true)
  assert.equal(simulate('25.4.0', true).available, false)
})

test('sandbox & sandbox-darwin: binary naming, global proxy detection, Node 24+ resolution, bwrap mounts, inspectGeminiRuntime, and fail-closed guards', async (t) => {
  assert.equal(engineBinaryName('gemini'), 'gemini-run-mcp')
  assert.equal(engineBinaryName('codex'), 'codex')
  assert.equal(engineBinaryName('opencode'), 'opencode')
  assert.equal(engineBinaryName('agy'), 'agy')

  const binDir = makeTempDir(t, 'sandbox-bin-')
  const fakeNode24 = join(binDir, 'node24-fake')
  const fakeNode22 = join(binDir, 'node22-fake')
  writeFileSync(fakeNode24, '#!/bin/sh\nexit 0\n', { mode: 0o755 })
  writeFileSync(fakeNode22, '#!/bin/sh\nexit 1\n', { mode: 0o755 })

  assert.equal(nodeSupportsGlobalProxy(fakeNode24), true)
  assert.equal(nodeSupportsGlobalProxy(fakeNode22), false)
  assert.equal(nodeSupportsGlobalProxy(join(binDir, 'does-not-exist')), false)
  const currentHasGlobalProxy = typeof http.setGlobalProxyFromEnv === 'function'
  assert.equal(nodeSupportsGlobalProxy(process.execPath), currentHasGlobalProxy)

  const strictPkgDir = makeTempDir(t, 'gemini-strict-pkg-')
  const strictEntry = join(strictPkgDir, 'gemini-run-mcp')
  writeFileSync(strictEntry, '#!/usr/bin/env node\nconsole.log("ok")\n', { mode: 0o755 })
  writeFileSync(
    join(strictPkgDir, 'transport.mjs'),
    "import { setGlobalProxyFromEnv } from 'node:http'\nexport const ready = Boolean(setGlobalProxyFromEnv)\n",
  )

  assert.equal(packageRequiresGlobalProxy(strictEntry), true)
  assert.equal(packageRequiresGlobalProxy(fixturePath), false)

  const lightBinDir = makeTempDir(t, 'light-bin-')
  symlinkSync(fixturePath, join(lightBinDir, 'gemini-run-mcp'))
  symlinkSync(codexFixturePath, join(lightBinDir, 'codex'))
  symlinkSync(codexFixturePath, join(lightBinDir, 'opencode'))
  symlinkSync(codexFixturePath, join(lightBinDir, 'agy'))

  withEnv({ PATH: lightBinDir, OMEN_GEMINI_NODE: undefined }, () => {
    assert.equal(resolveGeminiNode(fixturePath), realpathSync(process.execPath))
    const runtime = inspectGeminiRuntime()
    assert.equal(runtime.available, true)
    assert.equal(runtime.binary, realpathSync(fixturePath))
    assert.equal(runtime.node, realpathSync(process.execPath))
    assert.equal(runtime.requiresGlobalProxy, false)

    for (const eng of ['codex', 'opencode', 'agy']) {
      const spec = resolveEngineLaunch(eng)
      assert.equal(spec.engine, eng)
      assert.equal(spec.entryPath, realpathSync(codexFixturePath))
      assert.equal(spec.runtimeNode, undefined)
    }
  })

  const strictBinDir = makeTempDir(t, 'strict-bin-')
  symlinkSync(strictEntry, join(strictBinDir, 'gemini-run-mcp'))
  symlinkSync(fakeNode22, join(strictBinDir, 'node'))

  withEnv({ PATH: strictBinDir, OMEN_GEMINI_NODE: undefined }, () => {
    if (!currentHasGlobalProxy) {
      assert.throws(() => resolveGeminiNode(strictEntry), /setGlobalProxyFromEnv.*OMEN_GEMINI_NODE/)
      const runtime = inspectGeminiRuntime()
      assert.equal(runtime.available, false)
      assert.equal(runtime.binary, realpathSync(strictEntry))
      assert.equal(runtime.requiresGlobalProxy, true)
      assert.match(runtime.reason ?? '', /setGlobalProxyFromEnv/)
    }
  })

  withEnv({ PATH: strictBinDir, OMEN_GEMINI_NODE: fakeNode24 }, () => {
    assert.equal(resolveGeminiNode(strictEntry), realpathSync(fakeNode24))
    const runtime = inspectGeminiRuntime()
    assert.equal(runtime.available, true)
    assert.equal(runtime.binary, realpathSync(strictEntry))
    assert.equal(runtime.node, realpathSync(fakeNode24))
    assert.equal(runtime.requiresGlobalProxy, true)
  })

  const emptyBin = makeTempDir(t, 'missing-gem-bin-')
  withEnv({ PATH: emptyBin, OMEN_GEMINI_NODE: undefined }, () => {
    const runtime = inspectGeminiRuntime()
    assert.equal(runtime.available, false)
    assert.match(runtime.reason ?? '', /Engine missing: gemini-run-mcp/)
  })

  const repoDir = makeTempDir(t, 'sandbox-repo-')
  writeFileSync(join(repoDir, 'index.ts'), 'export const ok = true\n')

  await withEnv({ PATH: lightBinDir, OMEN_GEMINI_NODE: undefined }, async () => {
    const job = makeGeminiJob(repoDir, { attempt: 'sandbox-gem-1' })
    privateDir(dir(job.attempt))
    const fakeSock = join(root, 'egress-test.sock')
    const argv = sandbox(job, false, undefined, { egressSocket: fakeSock, localPorts: [] })

    assert.ok(argv.includes('--unshare-all'))
    assert.ok(argv.includes('--clearenv'))
    assert.ok(argv.includes('/opt/gemini-run-mcp'))
    assert.ok(argv.includes('/opt/omen-bin/gemini-node'))
    assert.ok(argv.includes('/run/omen/egress.sock'))
    assert.equal(argv.at(-1), '/opt/omen/engine.js')

    const roBindIdx = argv.indexOf('/opt/gemini-run-mcp')
    assert.equal(argv[roBindIdx - 2], '--ro-bind')
    assert.equal(argv[roBindIdx - 1], dirname(realpathSync(fixturePath)))

    const nodeBindIdx = argv.indexOf('/opt/omen-bin/gemini-node')
    assert.equal(argv[nodeBindIdx - 2], '--ro-bind')
    assert.equal(argv[nodeBindIdx - 1], realpathSync(process.execPath))

    const sockIdx = argv.indexOf('/run/omen/egress.sock')
    assert.equal(argv[sockIdx - 2], '--bind')
    assert.equal(argv[sockIdx - 1], fakeSock)

    assert.throws(
      () => sandbox({ ...job, workspace: { kind: 'copy', path: repoDir, identity: 'w', writer: true } }),
      /Gemini engine is read-only and requires network authorization/,
    )
    assert.throws(
      () => sandbox({ ...job, repo: { ...job.repo, network: false } }),
      /Gemini engine is read-only and requires network authorization/,
    )
    await assert.rejects(
      () =>
        startDarwinBox(
          { ...job, workspace: { kind: 'copy', path: repoDir, identity: 'w', writer: true } },
          false,
          new AbortController().signal,
        ),
      /Gemini engine is read-only and requires network authorization/,
    )
    await assert.rejects(
      () =>
        startDarwinBox(
          { ...job, repo: { ...job.repo, network: false } },
          false,
          new AbortController().signal,
        ),
      /Gemini engine is read-only and requires network authorization/,
    )

    for (const eng of ['codex', 'opencode', 'agy']) {
      const otherJob = { ...job, attempt: 'sandbox-other-' + eng, endpoint: makeCodexEndpoint({ engine: eng }) }
      privateDir(dir(otherJob.attempt))
      const otherArgv = sandbox(otherJob)
      assert.ok(otherArgv.includes('/opt/engine'))
      assert.ok(!otherArgv.includes('/opt/gemini-run-mcp'))
      assert.ok(!otherArgv.includes('/opt/omen-bin/gemini-node'))
    }
  })
})

test('profiles, auth-import, and auth: strict allowlist, sanitizeGeminiAuth, multi-source import isolation, and offline status without cookie leaks', async (t) => {
  assert.deepEqual(allowedProfileFiles('gemini'), ['.local/state/gemini-run-mcp/auth.json'])

  const rawValid =
    '{"authStatus":"ok","cookie":"__Secure-1PSID=secret-cookie-value","email":"dev@example.com","authuser":"0","extraSecret":"MUST_BE_STRIPPED","cdpProfile":"/tmp/cdp","__proto__":{"polluted":true},"constructor":{"bad":1},"models":[{"id":"ultra","displayName":"Ultra","modeCategory":"MODE_CATEGORY_ULTRA","__proto__":{"x":1}}]}'
  const sanitizedBuf = sanitizeGeminiAuth(Buffer.from(rawValid, 'utf8'), 'auth.json')
  const sanitized = JSON.parse(sanitizedBuf.toString('utf8'))
  assert.equal(sanitized.authStatus, 'ok')
  assert.equal(sanitized.cookie, '__Secure-1PSID=secret-cookie-value')
  assert.equal(sanitized.email, 'dev@example.com')
  assert.equal('extraSecret' in sanitized, false)
  assert.equal('cdpProfile' in sanitized, false)
  assert.equal(Object.hasOwn(sanitized, '__proto__'), false)
  assert.equal(Object.hasOwn(sanitized, 'constructor'), false)
  assert.equal(({}).polluted, undefined)
  assert.equal(sanitized.models.length, 1)
  assert.equal(sanitized.models[0].id, 'ultra')
  assert.equal(Object.hasOwn(sanitized.models[0], '__proto__'), false)

  assert.throws(
    () => sanitizeGeminiAuth(Buffer.from(JSON.stringify({ authStatus: 'expired', cookie: 'sid=1', email: 'a@b.com' })), 'auth.json'),
    /not authenticated/,
  )
  assert.throws(
    () => sanitizeGeminiAuth(Buffer.from(JSON.stringify({ authStatus: 'ok', cookie: '   ', email: 'a@b.com' })), 'auth.json'),
    /missing non-empty cookie/,
  )
  assert.throws(
    () => sanitizeGeminiAuth(Buffer.from(JSON.stringify({ authStatus: 'ok', cookie: 'sid=1' })), 'auth.json'),
    /missing account identity/,
  )
  assert.throws(() => sanitizeGeminiAuth(Buffer.from('{broken json'), 'auth.json'), /Malformed JSON/)
  assert.throws(
    () => sanitizeGeminiAuth(Buffer.from(JSON.stringify({ authStatus: 'ok', cookie: 'sid=1', email: 'a@b.com', models: 'nope' })), 'auth.json'),
    /models must be an array/,
  )

  const writeGeminiSource = (dirPath, cookieVal) => {
    mkdirSync(join(dirPath, 'cdp-profile'), { recursive: true })
    mkdirSync(join(dirPath, 'sessions'), { recursive: true })
    mkdirSync(join(dirPath, 'outputs'), { recursive: true })
    writeFileSync(join(dirPath, 'cdp-profile', 'Cookies'), 'CHROME_CDP_SECRET')
    writeFileSync(join(dirPath, 'sessions', 'g_0123456789abcdef.json'), '{"sessionId":"g_0123456789abcdef"}')
    writeFileSync(join(dirPath, 'outputs', 'run_1.md'), 'PRIVATE_OUTPUT')
    writeFileSync(
      join(dirPath, 'auth.json'),
      JSON.stringify({
        authStatus: 'ok',
        cookie: cookieVal,
        email: 'dev@example.com',
        extraField: 'should-be-stripped',
        models: [{ id: 'neon', displayName: 'Neon', modeCategory: 'MODE_CATEGORY_PRO' }],
      }),
    )
  }

  const fakeHome = makeTempDir(t, 'gem-import-home-')
  const envDataDir = makeTempDir(t, 'gem-src-env-')
  writeGeminiSource(envDataDir, 'cookie-from-data-dir')
  const envId = { engine: 'gemini', account: 'imp-data-dir' }
  const genBefore = generation(sharedScope, envId)
  const resEnv = await withEnv({ HOME: fakeHome, GEMINI_MCP_DATA_DIR: envDataDir }, () =>
    importProfile(sharedScope, envId),
  )
  assert.notEqual(generation(sharedScope, envId), genBefore)
  assert.deepEqual(resEnv.importedFiles, ['.local/state/gemini-run-mcp/auth.json'])
  const destEnv = profileHome(sharedScope, envId)
  const envAuthPath = join(destEnv, '.local/state/gemini-run-mcp/auth.json')
  assert.equal(lstatSync(envAuthPath).mode & 0o777, 0o600)
  const importedEnvJson = JSON.parse(readFileSync(envAuthPath, 'utf8'))
  assert.equal(importedEnvJson.cookie, 'cookie-from-data-dir')
  assert.equal('extraField' in importedEnvJson, false)
  assert.equal(existsSync(join(destEnv, '.local/state/gemini-run-mcp/cdp-profile')), false)
  assert.equal(existsSync(join(destEnv, '.local/state/gemini-run-mcp/sessions')), false)
  assert.equal(existsSync(join(destEnv, '.local/state/gemini-run-mcp/outputs')), false)

  const xdgStateDir = makeTempDir(t, 'gem-src-xdg-')
  const xdgGemDir = join(xdgStateDir, 'gemini-run-mcp')
  writeGeminiSource(xdgGemDir, 'cookie-from-xdg')
  const xdgId = { engine: 'gemini', account: 'imp-xdg' }
  const resXdg = await withEnv(
    { HOME: fakeHome, GEMINI_MCP_DATA_DIR: undefined, XDG_STATE_HOME: xdgStateDir },
    () => importProfile(sharedScope, xdgId),
  )
  assert.deepEqual(resXdg.importedFiles, ['.local/state/gemini-run-mcp/auth.json'])
  const destXdg = profileHome(sharedScope, xdgId)
  assert.equal(JSON.parse(readFileSync(join(destXdg, '.local/state/gemini-run-mcp/auth.json'), 'utf8')).cookie, 'cookie-from-xdg')
  assert.equal(existsSync(join(destXdg, '.local/state/gemini-run-mcp/cdp-profile')), false)
  assert.equal(existsSync(join(destXdg, '.local/state/gemini-run-mcp/sessions')), false)
  assert.equal(existsSync(join(destXdg, '.local/state/gemini-run-mcp/outputs')), false)

  const fromHome = makeTempDir(t, 'gem-src-from-')
  const fromGemDir = join(fromHome, '.local/state/gemini-run-mcp')
  writeGeminiSource(fromGemDir, 'cookie-from-explicit-flag')
  const fromId = { engine: 'gemini', account: 'imp-from' }
  const resFrom = await importProfile(sharedScope, fromId, { from: fromHome })
  assert.deepEqual(resFrom.importedFiles, ['.local/state/gemini-run-mcp/auth.json'])
  const destFrom = profileHome(sharedScope, fromId)
  assert.equal(JSON.parse(readFileSync(join(destFrom, '.local/state/gemini-run-mcp/auth.json'), 'utf8')).cookie, 'cookie-from-explicit-flag')
  assert.equal(existsSync(join(destFrom, '.local/state/gemini-run-mcp/cdp-profile')), false)
  assert.equal(existsSync(join(destFrom, '.local/state/gemini-run-mcp/sessions')), false)
  assert.equal(existsSync(join(destFrom, '.local/state/gemini-run-mcp/outputs')), false)

  const emptyBin = makeIsolatedBin(t, 'auth-empty-bin-')
  const gemBin = makeIsolatedBin(t, 'auth-gem-bin-')
  writeFileSync(join(gemBin, 'gemini-run-mcp'), '#!/bin/sh\necho MUST_NOT_RUN >&2\nexit 99\n', { mode: 0o600 })

  const stMissing = await withEnv({ PATH: emptyBin }, () => authStatus(sharedScope, fromId))
  assert.equal(stMissing.state, 'missing')

  const freshId = { engine: 'gemini', account: 'status-fresh' }
  const stSignedOut = await withEnv({ PATH: gemBin }, () => authStatus(sharedScope, freshId))
  assert.equal(stSignedOut.state, 'signed_out')

  const stSignedIn = await withEnv({ PATH: gemBin }, () => authStatus(sharedScope, fromId, undefined, { offline: true }))
  assert.equal(stSignedIn.state, 'signed_in')
  assert.equal(JSON.stringify(stSignedIn).includes('cookie-from-explicit-flag'), false)

  const expiredId = { engine: 'gemini', account: 'status-expired' }
  const expiredHome = profileHome(sharedScope, expiredId)
  mkdirSync(join(expiredHome, '.local/state/gemini-run-mcp'), { recursive: true, mode: 0o700 })
  writeFileSync(
    join(expiredHome, '.local/state/gemini-run-mcp/auth.json'),
    JSON.stringify({ authStatus: 'expired', cookie: 'secret-expired', email: 'dev@example.com' }),
    { mode: 0o600 },
  )
  const stExpired = await withEnv({ PATH: gemBin }, () => authStatus(sharedScope, expiredId))
  assert.equal(stExpired.state, 'signed_out')
  assert.equal(JSON.stringify(stExpired).includes('secret-expired'), false)
})

function makeMockMux(t, handler) {
  const stdin = new PassThrough()
  const stdout = new PassThrough()
  const dataDir = makeTempDir(t, 'mux-data-')
  const repoDir = makeTempDir(t, 'mux-repo-')
  const rl = createInterface({ input: stdin })
  const send = (frame) => stdout.write(JSON.stringify(frame) + '\n')
  rl.on('line', (line) => {
    const msg = JSON.parse(line)
    if (msg.method === 'initialize') {
      send({
        jsonrpc: '2.0',
        id: msg.id,
        result: { protocolVersion: '2025-11-25', serverInfo: { name: 'mock', version: '1.1.0' } },
      })
      return
    }
    if (msg.method !== 'notifications/initialized') handler(msg, send)
  })
  t.after(() => {
    rl.close()
    stdin.end()
    stdout.end()
  })
  return { mux: new GeminiMux({ stdin, stdout }, repoDir, dataDir), repoDir }
}

function toolReply(id, payload) {
  return {
    jsonrpc: '2.0',
    id,
    result: { content: [{ type: 'text', text: JSON.stringify({ ok: true, ...payload }) }] },
  }
}

async function checkInlineAnswer(t, output) {
  const target = { sessionId: 'g_aaaaaaaaaaaaaaaa', runId: 'run_aaaaaaaaaaaaaaaa' }
  const { mux, repoDir } = makeMockMux(t, (msg, send) => {
    if (msg.params?.name === 'gemini_run') send(toolReply(msg.id, target))
    if (msg.params?.name === 'gemini_wait') {
      send(toolReply(msg.id, { items: [{ ...target, status: 'completed', output }] }))
    }
  })
  const result = await mux.run(makeGeminiJob(repoDir, { attempt: 'inline' }), () => {})
  assert.equal(result.fault, undefined)
  assert.equal(result.answer, output)
}

test('gemini-mux: a 16 MiB inline answer survives JSON-RPC escaping', async (t) => {
  await checkInlineAnswer(t, '"line"\n'.padEnd(MAX_GEMINI_OUTPUT_BYTES, 'x'))
})

test('R7b-P2-01: a 16 MiB JSON array survives double escaping in a Gemini MCP frame', async (t) => {
  // Each four-byte entry expands to ten bytes on the wire, producing a 40 MiB frame.
  const output = '[' + '"a",'.repeat(MAX_GEMINI_OUTPUT_BYTES / 4 - 1) + '""]'
  assert.equal(Buffer.byteLength(output), MAX_GEMINI_OUTPUT_BYTES)
  await checkInlineAnswer(t, output)
})

for (const [name, idLast] of [
  ['R2-14: an oversized Gemini frame fails only its own request', false],
  ['R3-08: the top-level id after an oversized payload wins over a nested sibling id', true],
]) {
  test(name, async (t) => {
    assert.equal(MAX_FRAME_BYTES, 64 * 1024 * 1024)
    const big = { sessionId: 'g_aaaaaaaaaaaaaaaa', runId: 'run_aaaaaaaaaaaaaaaa' }
    const healthy = { sessionId: 'g_bbbbbbbbbbbbbbbb', runId: 'run_bbbbbbbbbbbbbbbb' }
    const waits = new Map()
    const { mux, repoDir } = makeMockMux(t, (msg, send) => {
      if (msg.params?.name === 'gemini_run') {
        send(toolReply(msg.id, msg.params.arguments.prompt === 'big-frame' ? big : healthy))
      } else if (msg.params?.name === 'gemini_wait') {
        waits.set(msg.params.arguments.targets[0].sessionId, msg.id)
        if (waits.size < 2) return
        const id = waits.get(big.sessionId)
        const siblingId = waits.get(healthy.sessionId)
        const content = [{ type: 'text', text: '' }]
        const frame = idLast
          ? { jsonrpc: '2.0', result: { nested: { id: siblingId }, content }, id }
          : { jsonrpc: '2.0', id, result: { content } }
        // Include the JSON-RPC envelope in the wire size, excluding the newline.
        content[0].text = 'X'.repeat(MAX_FRAME_BYTES + 1 - Buffer.byteLength(JSON.stringify(frame)))
        send(frame)
        const item = { ...healthy, status: 'completed', output: 'healthy sibling ok', conversationId: 'c_healthy_sib' }
        send(toolReply(siblingId, { items: [item] }))
      }
    })
    const run = (goal) => mux.run(makeGeminiJob(repoDir, { attempt: goal, goal }), () => {})
    const [resBig, resHealthy] = await Promise.all([run('big-frame'), run('healthy')])
    assert.equal(resBig.fault, 'transport')
    assert.match(resBig.reason, /Oversized Gemini MCP frame/)
    assert.equal(resBig.uncertain, true)
    assert.equal(resHealthy.fault, undefined)
    assert.equal(resHealthy.answer, 'healthy sibling ok')
  })
}

test('gemini-mux: 4-lane concurrent multiplexing with confirmed and unconfirmed single-lane cancellation leaving sibling lanes unaffected', async (t) => {
  const workDir = makeTempDir(t, 'mux-work-')
  const dataDir = makeTempDir(t, 'mux-data-')
  const child = spawnFixtureHost(t, dataDir, 4)
  const mux = new GeminiMux(child, workDir, dataDir)

  let resolveRouted1, resolveRouted2
  const routed1 = new Promise((r) => (resolveRouted1 = r))
  const routed2 = new Promise((r) => (resolveRouted2 = r))

  const events = [[], [], [], []]
  const p0 = mux.run(makeGeminiJob(workDir, { attempt: 'lane-0', goal: '[SLOW_MS:200] sibling zero' }), (ev) => events[0].push(ev))
  const p1 = mux.run(
    makeGeminiJob(workDir, { attempt: 'lane-1', goal: '[SLOW_MS:5000] cancel confirmed' }),
    (ev) => {
      events[1].push(ev)
      if (ev.type === 'gemini.routed') resolveRouted1()
    },
  )
  const p2 = mux.run(
    makeGeminiJob(workDir, { attempt: 'lane-2', goal: '[CANCEL_UNCONFIRMED] [SLOW_MS:5000] cancel unconfirmed' }),
    (ev) => {
      events[2].push(ev)
      if (ev.type === 'gemini.routed') resolveRouted2()
    },
  )
  const p3 = mux.run(makeGeminiJob(workDir, { attempt: 'lane-3', goal: '[SLOW_MS:200] sibling three' }), (ev) => events[3].push(ev))

  await Promise.all([routed1, routed2])
  mux.cancel('lane-1')
  mux.cancel('lane-2')

  const [r0, r1, r2, r3] = await Promise.all([p0, p1, p2, p3])
  assert.equal(r0.fault, undefined)
  assert.equal(r0.answer, 'done neon high')
  assert.equal(r3.fault, undefined)
  assert.equal(r3.answer, 'done neon high')
  assert.equal(r1.fault, 'task')
  assert.equal(r1.uncertain, false)
  assert.equal(r2.fault, 'task')
  assert.equal(r2.uncertain, true)
  const routedIds = events.map((list) => list.find((e) => e.type === 'gemini.routed')?.sessionId)
  assert.equal(new Set(routedIds).size, 4)

  const late = makeGeminiJob(workDir, {
    attempt: 'late', goal: '[SLOW_MS:5000] [COMPLETE_ON_CANCEL] [TRUNCATED:1500]',
  })
  const published = await mux.run(late, (e) => {
    if (e.type === 'gemini.routed') mux.cancel(late.attempt)
  })
  assert.equal(published.uncertain, false)
  assert.equal(published.answer.length, 1500)
  assert.equal(published.fault, undefined)

  child.stdin.end()
})

test('gemini-mux: pre-submission cancel, context error, and post-submission crash semantics', async (t) => {
  const workDir = makeTempDir(t, 'mux-crash-work-')
  const dataDir = makeTempDir(t, 'mux-crash-data-')
  const child = spawnFixtureHost(t, dataDir, 4)
  const mux = new GeminiMux(child, workDir, dataDir)

  const preAbort = new AbortController()
  preAbort.abort()
  let preStarted = false
  const resPreCancel = await mux.run(
    makeGeminiJob(workDir, { attempt: 'pre-cancel', goal: 'never runs' }),
    () => {},
    () => { preStarted = true },
    preAbort.signal,
  )
  assert.equal(preStarted, false)
  assert.equal(resPreCancel.prepareFailed, true)
  assert.equal(resPreCancel.fault, 'prepare')

  let ctxStarted = false
  const resCtxErr = await mux.run(
    makeGeminiJob(workDir, { attempt: 'ctx-err', goal: 'bad context', context: { files: ['../outside.txt'], includeWriterDiff: false } }),
    () => {},
    () => { ctxStarted = true },
  )
  assert.equal(ctxStarted, false)
  assert.equal(resCtxErr.prepareFailed, true)
  assert.equal(resCtxErr.fault, 'prepare')
  assert.match(resCtxErr.reason ?? '', /PATH_TRAVERSAL/)

  let crashStarted = false
  let fatalMsg = ''
  const crashChild = spawnFixtureHost(t, dataDir, 2)
  const crashMux = new GeminiMux(crashChild, workDir, dataDir, (s) => { fatalMsg = s })
  const resCrash = await crashMux.run(
    makeGeminiJob(workDir, { attempt: 'crash-after', goal: '[CRASH_AFTER_SUBMIT] boom' }),
    () => {},
    () => { crashStarted = true },
  )
  assert.equal(crashStarted, true)
  assert.equal(resCrash.fault, 'host_lost')
  assert.equal(resCrash.uncertain, true)
  assert.equal(Boolean(resCrash.prepareFailed), false)
  assert.match(fatalMsg, /closed/i)

  child.stdin.end()
})

test('R5-03: Gemini cannot verify empty input or an explicit report of zero context delivery', async (t) => {
  const repoDir = makeTempDir(t, 'review-work-')
  const dataDir = makeTempDir(t, 'review-data-')
  const child = spawnFixtureHost(t, dataDir)
  const mux = new GeminiMux(child, repoDir, dataDir)
  const review = (goal, file) =>
    makeGeminiJob(repoDir, {
      attempt: goal,
      goal,
      role: 'strict_auditor',
      context: { files: [file] },
    })
  writeFileSync(join(repoDir, 'empty.ts'), '')
  const empty = await mux.run(
    review('empty', 'empty.ts'),
    () => {},
    () => assert.fail('unexpected submission'),
  )
  assert.equal(empty.fault, 'prepare')
  assert.equal(empty.prepareFailed, true)
  assert.match(empty.reason, /GEMINI_CONTEXT_REQUIRED/)
  assert.notEqual(empty.verified, true)
  assert.equal(existsSync(join(dataDir, 'inputs', 'empty')), false)

  const code = 'export const value = 1\n'
  writeFileSync(join(repoDir, 'app.ts'), code)
  for (const goal of ['[ZERO_RUN_CONTEXT]', '[ZERO_WAIT_CONTEXT]', '[ZERO_DELIVERED]']) {
    const result = await mux.run(review(goal, 'app.ts'), () => {})
    assert.equal(result.contextEvidence.totalBytes, Buffer.byteLength(code))
    if (goal === '[ZERO_DELIVERED]') {
      assert.equal(result.contextEvidence.filesDelivered, 0)
      assert.equal(result.contextEvidence.bytesDelivered, 0)
    } else {
      assert.equal(result.contextEvidence.inlineEncodedBytes, 0)
      assert.equal(result.contextEvidence.uploadedFiles, 0)
    }
    assert.equal(result.fault, 'task')
    assert.equal(result.verified, false)
    assert.match(result.reason, /GEMINI_CONTEXT_EVIDENCE_MISSING: .*zero context delivery/)
    assert.match(result.session, /^c_fixture_/)
  }

  const legacy = await mux.run(review('[NO_CONTEXT_TELEMETRY]', 'app.ts'), () => {})
  assert.equal(legacy.contextEvidence.expectedFiles, 1)
  assert.equal(legacy.contextEvidence.sentFiles, undefined)
  assert.equal(legacy.contextEvidence.inlineEncodedBytes, undefined)
  assert.equal(legacy.contextEvidence.uploadedFiles, undefined)
  assert.equal(legacy.fault, undefined)
  child.stdin.end()
})

test('gemini-mux: long CJK + Emoji [TRUNCATED:15000] recovery, [BAD_OUTPUT_PATH] rejection, and complete fault mapping', async (t) => {
  const workDir = makeTempDir(t, 'mux-faults-work-')
  const dataDir = makeTempDir(t, 'mux-faults-data-')
  const child = spawnFixtureHost(t, dataDir, 4)
  const mux = new GeminiMux(child, workDir, dataDir)

  const trunc = await mux.run(makeGeminiJob(workDir, { attempt: 'trunc-15000', goal: '[TRUNCATED:15000]' }), () => {})
  assert.equal(trunc.fault, undefined)
  assert.equal(trunc.answer.length, 15000)
  assert.ok(trunc.answer.includes('测试中文输出🚀✨Gemini输出内容'))
  assert.equal(trunc.contextEvidence?.truncated, false)

  const badPath = await mux.run(makeGeminiJob(workDir, { attempt: 'bad-output', goal: '[BAD_OUTPUT_PATH]' }), () => {})
  assert.equal(badPath.fault, 'task')
  assert.equal(badPath.answer, '')
  assert.match(badPath.reason ?? '', /unreadable|ESCAPE/)

  assert.equal((await mux.run(makeGeminiJob(workDir, { attempt: 'f-auth', goal: '[AUTH_EXPIRED]' }), () => {})).fault, 'auth')
  const needsInput = await mux.run(makeGeminiJob(workDir, { attempt: 'f-input', goal: '[NEEDS_INPUT]' }), () => {})
  assert.equal(needsInput.fault, 'input')
  assert.match(needsInput.webUrl ?? '', /^https:\/\/gemini\.google\.com\/app\//)

  const capFull = await mux.run(makeGeminiJob(workDir, { attempt: 'f-cap', goal: '[CAPACITY_FULL]' }), () => {})
  assert.equal(capFull.fault, 'transport')
  assert.equal(capFull.localBackpressure, true)
  assert.equal(capFull.uncertain, false)

  const sessBusy = await mux.run(makeGeminiJob(workDir, { attempt: 'f-busy', goal: '[SESSION_BUSY]' }), () => {})
  assert.equal(sessBusy.fault, 'transport')
  assert.equal(sessBusy.localBackpressure, true)
  assert.equal(sessBusy.uncertain, false)

  assert.equal((await mux.run(makeGeminiJob(workDir, { attempt: 'f-429', goal: '[RATE_LIMIT]' }), () => {})).fault, 'limit')
  assert.equal((await mux.run(makeGeminiJob(workDir, { attempt: 'f-503', goal: '[OVERLOAD]' }), () => {})).fault, 'overload')
  assert.equal((await mux.run(makeGeminiJob(workDir, { attempt: 'f-empty', goal: '[EMPTY]' }), () => {})).fault, 'task')

  const downgraded = await mux.run(makeGeminiJob(workDir, { attempt: 'f-down', goal: '[DOWNGRADED]' }), () => {})
  assert.equal(downgraded.fault, undefined)
  assert.equal(downgraded.actual?.downgraded, true)
  assert.equal(downgraded.actual?.thinkingLevel, 'low')

  child.stdin.end()
})

test('GEM-01/03: literal mapping, resume hashes, partial drops and formatted bundle budget', async (t) => {
  const repo = makeTempDir(t)
  const data = makeTempDir(t)
  const child = spawnFixtureHost(t, data, 1, { maxInlineBytes: 512, maxBundleBytes: 1024 })
  const mux = new GeminiMux(child, repo, data)
  const files = ['empty.ts', '[id].ts']
  writeFileSync(join(repo, files[0]), '')
  writeFileSync(join(repo, files[1]), 'x'.repeat(500))
  const run = (goal, session) => mux.run(makeGeminiJob(repo, {
    goal, session, role: 'strict_auditor', context: { files },
  }), () => {})
  const first = await run('[ECHO_ARGS]')
  assert.equal(first.fault, undefined, first.reason)
  const args = JSON.parse(first.answer)
  assert.equal(args.files[0], 'empty.ts')
  assert.match(args.files[1], /^\.omen-literal\//)
  assert.ok(args.prompt.includes(JSON.stringify({ [args.files[1]]: '[id].ts' })))
  const ev = first.contextEvidence
  assert.deepEqual([ev.expectedFiles, ev.sentFiles, ev.unchangedFiles], [2, 2, 0])
  assert.ok(ev.bundleBytes > ev.totalBytes)
  assert.deepEqual([ev.inlinedFiles, ev.inlineEncodedBytes, ev.uploadedFiles], [0, 0, 1])
  const resumed = await run('resume', first.session)
  assert.equal(resumed.fault, undefined)
  assert.equal(resumed.contextEvidence.unchangedFiles, 2)
  assert.equal(resumed.contextEvidence.sentFiles, 0)

  const partial = await run('[DROP_LAST_FILE]')
  assert.ok(partial.contextEvidence.inlineEncodedBytes > 0)
  assert.equal(partial.verified, false)
  assert.match(partial.reason, /GEMINI_CONTEXT_EVIDENCE_MISSING: .*1 of 2/)

  writeFileSync(join(repo, files[1]), 'x\n'.repeat(300))
  const over = await run('over')
  assert.deepEqual([over.fault, over.prepareFailed, over.uncertain], ['prepare', true, false])
  assert.match(over.reason, /exceeds maxBundleBytes.*\nLargest files:[\s\S]+parallel gemini_run calls\.$/)
  assert.equal(over.session, undefined)
  child.stdin.end()
})

test('Gemini counts PNG uploads separately from inline and bundled text', async (t) => {
  const repo = makeTempDir(t)
  const data = makeTempDir(t)
  const mux = new GeminiMux(spawnFixtureHost(t, data, 1, { maxInlineBytes: 512 }), repo, data)
  writeFileSync(join(repo, '[icon].png'), Buffer.from('89504e470d0a1a0a0000', 'hex'))
  writeFileSync(join(repo, 'app.ts'), 'export const x = 1')
  const run = (files, goal) => mux.run(makeGeminiJob(repo, {
    role: 'strict_auditor', context: { files }, goal,
  }), () => {})
  const files = ['app.ts', '[icon].png']
  for (const [mode, text, uploads] of [['media', 0, 1], ['inline', 1, 1], ['bundle', 1, 2]]) {
    if (mode === 'bundle') writeFileSync(join(repo, 'app.ts'), 'x'.repeat(600))
    const out = await run(text ? files : files.slice(1))
    assert.equal(out.fault, undefined, out.reason)
    const ev = out.contextEvidence
    assert.deepEqual([ev.expectedFiles, ev.expectedTextFiles, ev.expectedMediaFiles], [text + 1, text, 1])
    assert.deepEqual([ev.mode, ev.sentFiles, ev.unchangedFiles, ev.uploadedFiles], [mode, text, 0, uploads])
  }
  const dropped = await run(files, '[DROP_LAST_FILE]')
  assert.equal(dropped.contextEvidence.uploadedFiles, 1)
  assert.match(dropped.reason, /GEMINI_CONTEXT_EVIDENCE_MISSING: .*0 of 1 media/)
})

test('Gemini rejects NUL bytes and unknown models before dispatch with no cost review', async (t) => {
  const { Store } = await import('../dist/storage/store.js')
  const { inspect } = await import('../dist/work.js')
  const repo = makeTempDir(t)
  const data = makeTempDir(t)
  const mux = new GeminiMux(spawnFixtureHost(t, data), repo, data)
  writeFileSync(join(repo, 'utf16.ts'), Buffer.from('\ufeffconst x = 1', 'utf16le'))
  const db = new Store(':memory:')
  t.after(() => db.db.close())
  const pricing = { reserve: 250, input: 100, output: 100, version: 'v1' }
  for (const [model, reason] of [['neon', /contains NUL bytes/], ['unknown-model', /Unknown model/]]) {
    const cfg = config.parse({
      ...initial(), repos: { online: { path: repo, network: true } },
      sources: { 'gemini/neon': makeGeminiEndpoint({ model, pricing }) },
      money: { daily: 100000, perRun: 50000, perTask: 10000 },
    })
    const router = new Router(cfg)
    const { task } = db.submit(requests.run.parse({
      key: model, repo: 'online', goal: 'read', role: 'scout', model: 'gemini/neon',
      context: { files: model === 'neon' ? ['utf16.ts'] : [] },
    }), router)
    const [job] = db.admit([{ task, work: inspect(cfg.repos.online, repo, false) }], router)
    assert.ok(db.row("SELECT sum(held) AS held FROM funds WHERE k LIKE 'usd:%'").held > 0)
    const out = await mux.run(job, () => assert.fail('unexpected route'))
    assert.deepEqual([out.fault, out.prepareFailed, out.uncertain], ['prepare', true, false])
    assert.match(out.reason, reason)
    db.finish(job, out, cfg)
    assert.equal(db.task(task).phase, 'failed')
    assert.equal(db.health().some((h) => h.fault === 'cost_review'), false)
    assert.equal(db.row("SELECT sum(held+spent+provisional) AS cost FROM funds WHERE k LIKE 'usd:%'").cost, 0)
  }
})

test('GEM-06/07/10: cloud stop evidence, blocked resume and post-acceptance RPC codes', async (t) => {
  const repo = makeTempDir(t)
  const data = makeTempDir(t)
  const child = spawnFixtureHost(t, data)
  const mux = new GeminiMux(child, repo, data)
  const run = (goal, session, emit = () => {}) => mux.run(makeGeminiJob(repo, { goal, session }), emit)
  for (const status of ['[WAIT_TIMEOUT]', '[WAIT_CANCELLED]']) {
    const stopped = await run(status)
    assert.deepEqual([stopped.fault, stopped.uncertain], ['task', false])
    let previous
    const pending = await run(status + ' [CANCEL_UNCONFIRMED]', undefined, (e) => { previous = e.sessionId })
    assert.equal(pending.uncertain, true)
    const blocked = await run('resume', pending.session, () => assert.fail('unexpected route'))
    assert.deepEqual([blocked.fault, blocked.prepareFailed, blocked.uncertain], ['prepare', true, false])
    assert.equal(blocked.session, previous)
    assert.match(blocked.reason, /Previous turn/)
  }
  for (const [code, fault] of [['429', 'limit'], ['502', 'overload'], ['503', 'overload'], ['504', 'overload']]) {
    assert.equal(classifyGeminiError({ errorCode: code }).fault, fault)
    assert.equal(classifyGeminiError({ errorCode: Number(code) }).fault, fault)
    assert.equal(classifyGeminiError('Gemini RPC error (' + code + ').').fault, fault)
    const result = await run('[RPC:' + code + ']')
    assert.deepEqual([result.fault, result.uncertain], [fault, true])
  }
  for (const errorCode of ['1061', '1167', '1503', '4290']) {
    assert.equal(classifyGeminiError({ errorCode }).fault, 'unknown')
  }
  child.stdin.end()
})

test('GEM-03/06: require an unambiguous pre-launch error and retain the full diagnostic', async (t) => {
  const error = 'Context bundle is 3.00 MB (exceeds maxBundleBytes 2.50 MB; Gemini Web truncates >3.3 MB).\n' + 'x'.repeat(500)
  const { mux, repoDir } = makeMockMux(t, ({ id, params }, send) => {
    send(toolReply(id, { ok: false, code: 'tool-error', error, ...JSON.parse(params.arguments.prompt) }))
  })
  const run = (payload) => mux.run(makeGeminiJob(repoDir, { goal: JSON.stringify(payload) }), () => {})
  assert.equal((await run({})).reason, 'PREPARE_FAILED: ' + error)
  const unknown = 'Unknown model "missing". Available: Neon, Carbon Or pass auto / 16-hex modeId.'
  for (const diagnostic of [
    unknown, 'Unsupported model "missing"', 'Unsupported reasoningEffort "xhigh". Use: auto, low, medium, high.',
    'model: invalid string', 'reasoningEffort: expected one of low, medium, high, auto',
  ]) {
    assert.equal((await run({ error: diagnostic })).prepareFailed, true)
  }
  for (const payload of [
    { error: unknown, runId: 'run_1' }, { error: 'Unknown model response after upload' },
    { error: 'Unsupported binary file (contains NUL bytes): a.ts', status: 'failed' },
    { sessionId: 'g_1' }, { runId: 'run_1' }, { status: 'failed' }, { error: 'socket hang up' },
    { code: 'pending-cloud-stop', runId: 'run_1' }, { code: 'pending-cloud-stop', status: 'running' },
  ]) {
    const result = await run(payload)
    assert.equal(result.uncertain, true)
    assert.notEqual(result.prepareFailed, true)
  }
})

test('GEM-07: mux deadline requires exact-pair cloud stop confirmation', async (t) => {
  let now = Date.now()
  t.mock.method(Date, 'now', () => now)
  const pair = { sessionId: 'g_1', runId: 'run_1' }
  for (const runId of ['run_1', 'other']) {
    const { mux, repoDir } = makeMockMux(t, ({ id, params }, send) => {
      if (params.name === 'gemini_run') return send(toolReply(id, pair))
      if (params.name === 'gemini_wait') {
        now += 1001
        return send(toolReply(id, { waitExpired: true, items: [{ ...pair, status: 'running' }] }))
      }
      send(toolReply(id, { items: [{ ...pair, runId, status: 'cancelled', cloudStopped: true }] }))
    })
    const out = await mux.run(makeGeminiJob(repoDir, { timeout: 1000 }), () => {})
    assert.match(out.reason, /timed out/)
    assert.equal(out.uncertain, runId !== pair.runId)
    assert.equal(out.fault, out.uncertain ? 'transport' : 'task')
  }
})

test('GEM-08: a published terminal wait wins cancellation, otherwise snapshot the original pair once', async (t) => {
  const pair = { sessionId: 'g_1', runId: 'run_1' }
  for (const status of ['completed', 'needs_input', 'timeout', 'wrong']) {
    for (const snapshot of [false, true]) {
      const waits = []
      const { mux, repoDir } = makeMockMux(t, ({ id, params }, send) => {
        if (params.name === 'gemini_run') return send(toolReply(id, pair))
        if (params.name === 'gemini_cancel') {
          return send(toolReply(id, { items: [{ sessionId: pair.sessionId, status: 'already-terminal' }] }))
        }
        waits.push(params.arguments)
        const item = { ...pair, status, output: 'published', cloudStopped: true }
        if (status === 'wrong') Object.assign(item, { status: 'completed', runId: 'other' })
        send(toolReply(id, { items: [item] }))
      })
      const job = makeGeminiJob(repoDir)
      const ctrl = new AbortController()
      const out = await mux.run(job, (e) => {
        if (e.type === (snapshot ? 'gemini.routed' : 'gemini.progress')) {
          ctrl.abort(new DOMException('Deadline', 'TimeoutError'))
        }
      }, undefined, ctrl.signal)
      assert.equal(waits.length, 1)
      assert.equal(waits[0].waitMs === 0, snapshot)
      assert.equal(waits[0].includeOutput, true)
      assert.deepEqual(waits[0].targets, [pair])
      assert.equal(out.uncertain, status === 'wrong')
      assert.equal(out.answer, status === 'completed' ? 'published' : '')
      if (status === 'completed') {
        const deadline = ctrl.signal
        assert.ok(deadline.aborted)
        assert.equal(applyHostAbort(job, out, deadline), out)
        assert.equal(applyHostAbort(job, out, AbortSignal.abort()).fault, 'task')
        assert.equal(applyHostAbort(job, { ...out, uncertain: true }, deadline).fault, 'task')
        assert.equal(applyHostAbort({ ...job, endpoint: makeCodexEndpoint() }, out, deadline).fault, 'task')
      }
      if (status === 'needs_input') assert.equal(out.fault, 'input')
      if (status === 'timeout') assert.equal(out.fault, 'task')
    }
  }
})

test('GEM-04: the Gemini child cannot inherit the workspace Git view', async (t) => {
  const repo = makeTempDir(t)
  const gitKeys = ['GIT_DIR', 'GIT_WORK_TREE', 'GIT_INDEX_FILE', 'GIT_COMMON_DIR',
    'GIT_OBJECT_DIRECTORY', 'GIT_ALTERNATE_OBJECT_DIRECTORIES', 'GIT_CEILING_DIRECTORIES',
    'GIT_CONFIG_COUNT', 'GIT_CONFIG_KEY_0', 'GIT_CONFIG_VALUE_0']
  await withEnv({
    OMEN_ENGINE_BIN: fixturePath, OMEN_WORK_DIR: repo, OMEN_GEMINI_DATA_DIR: makeTempDir(t),
    ...Object.fromEntries(gitKeys.map((key) => [key, '/outside'])),
  }, async () => {
    const conn = new Connection()
    try {
      const probe = await conn.run(makeGeminiJob(repo, { goal: '[ECHO_ARGS]' }), () => {})
      assert.equal(probe.fault, undefined, probe.reason)
      assert.deepEqual(JSON.parse(probe.answer).gitEnv, [])
      assert.equal(process.env.GIT_DIR, '/outside')
    } finally {
      await conn.close()
    }
  })
})

test('engines.ts Connection & gemini-mux: [ECHO_ARGS] passes explicit context.files + gitDiff into contextEvidence, enforces anti-fake-review guard, and reuses warm host', async (t) => {
  const repoDir = makeTempDir(t, 'conn-repo-')
  execFileSync('git', ['init', '-q'], { cwd: repoDir })
  execFileSync('git', ['config', 'user.email', 'test@example.com'], { cwd: repoDir })
  execFileSync('git', ['config', 'user.name', 'Tester'], { cwd: repoDir })
  mkdirSync(join(repoDir, 'src'), { recursive: true })
  writeFileSync(join(repoDir, 'src/app.ts'), 'export const v = 1\n', 'utf8')
  execFileSync('git', ['add', 'src/app.ts'], { cwd: repoDir })
  execFileSync('git', ['commit', '-q', '-m', 'init'], { cwd: repoDir })
  const modifiedContent = 'export const v = 2\n'
  writeFileSync(join(repoDir, 'src/app.ts'), modifiedContent, 'utf8')

  const connDataDir = makeTempDir(t, 'conn-data-')
  const hostState = withEnv(
    { HTTP_PROXY: undefined, HTTPS_PROXY: undefined, http_proxy: undefined, https_proxy: undefined },
    () => prepareGeminiHostState(4, 30000, connDataDir),
  )
  const writtenCfg = JSON.parse(readFileSync(hostState.configPath, 'utf8'))
  assert.equal(writtenCfg.maxConcurrent, 4)
  assert.equal(writtenCfg.autoRefresh, false)
  assert.equal(writtenCfg.proxy, '')

  await withEnv(
    {
      OMEN_ENGINE_BIN: fixturePath,
      OMEN_WORK_DIR: repoDir,
      OMEN_GEMINI_DATA_DIR: connDataDir,
      OMEN_GEMINI_NODE: process.execPath,
    },
    async () => {
      const conn = new Connection()
      try {
        const echoJob = makeGeminiJob(repoDir, {
          attempt: 'echo-1',
          role: 'strict_auditor',
          goal: '[ECHO_ARGS]',
          context: { files: ['src/app.ts'], gitDiff: 'working', includeWriterDiff: false },
        })
        const res1 = await conn.run(echoJob, () => {})
        assert.equal(res1.fault, undefined)
        assert.equal(res1.warm, false)
        const echoed = JSON.parse(res1.answer)
        assert.equal(echoed.model, 'neon')
        assert.equal(echoed.reasoningEffort, 'high')
        assert.equal(echoed.cwd, join(connDataDir, 'inputs', 'echo-1'))
        assert.deepEqual(echoed.files, ['src/app.ts', '.omen-context.diff'])
        assert.equal(echoed.gitDiff, undefined)
        assert.equal(existsSync(join(connDataDir, 'inputs', 'echo-1')), false, 'per-attempt bundleDir must be cleaned up after settlement')
        assert.equal(res1.contextEvidence?.files.length, 1)
        assert.deepEqual(res1.contextEvidence?.files[0], {
          path: 'src/app.ts',
          bytes: Buffer.byteLength(modifiedContent, 'utf8'),
          sha256: sha256(modifiedContent),
        })
        assert.ok((res1.contextEvidence?.gitDiffBytes ?? 0) > 0)
        const ev = res1.contextEvidence
        assert.deepEqual([ev.expectedFiles, ev.sentFiles, ev.inlinedFiles], [2, 2, 2])
        assert.ok(ev.inlineEncodedBytes > ev.bundleBytes)
        assert.ok(ev.bundleBytes > ev.totalBytes + ev.gitDiffBytes)
        assert.match(res1.contextEvidence?.gitDiffSha256 ?? '', /^[0-9a-f]{64}$/)
        assert.equal(res1.contextEvidence?.gitDiffSource, 'working')
        assert.equal(res1.contextEvidence?.truncated, false)

        let guardStarted = false
        const resGuard = await conn.run(
          makeGeminiJob(repoDir, { attempt: 'guard-empty', role: 'strict_auditor', goal: 'review without context' }),
          () => {},
          () => { guardStarted = true },
        )
        assert.equal(guardStarted, false)
        assert.equal(resGuard.warm, true)
        assert.equal(resGuard.prepareFailed, true)
        assert.equal(resGuard.fault, 'prepare')
        assert.match(resGuard.reason ?? '', /GEMINI_CONTEXT_REQUIRED/)
      } finally {
        await conn.close()
      }
    },
  )
})

test('sessions.ts: snapshotSession and restoreSession archive ONLY sanitized continuity metadata, reject engine mismatch, and never fall through to Agy', async (t) => {
  const repoDir = makeTempDir(t, 'sess-repo-')
  const srcDataDir = makeTempDir(t, 'sess-src-data-')
  const dstDataDir = makeTempDir(t, 'sess-dst-data-')

  mkdirSync(join(srcDataDir, 'sessions'), { recursive: true, mode: 0o700 })
  mkdirSync(join(srcDataDir, 'outputs'), { recursive: true, mode: 0o700 })
  writeFileSync(join(srcDataDir, 'auth.json'), JSON.stringify({ authStatus: 'ok', cookie: 'TOP_SECRET_COOKIE_123', email: 'dev@example.com' }))
  writeFileSync(join(srcDataDir, 'outputs', 'run_1.md'), 'TOP_SECRET_OUTPUT_BODY')

  const sid = 'g_0123456789abcdef'
  const cid = 'c_fixture_abcdef0123456789'
  writeFileSync(
    join(srcDataDir, 'sessions', `${sid}.json`),
    JSON.stringify({
      sessionId: sid,
      runId: 'run_0123456789abcdef',
      conversationId: cid,
      requestId: 'r_req_001',
      responseId: 'rc_resp_002',
      cookie: 'INLINE_SECRET_COOKIE',
      output: 'INLINE_SECRET_OUTPUT',
      outputPath: join(srcDataDir, 'outputs', 'run_1.md'),
      updatedAt: Date.now(),
    }),
  )

  const gemJob = makeGeminiJob(repoDir, { attempt: 'sess-att-1' })
  const archiveBuf = await withEnv({ OMEN_GEMINI_DATA_DIR: srcDataDir }, () => snapshotSession(gemJob, sid))
  const archiveText = archiveBuf.toString('utf8')
  assert.equal(archiveText.includes('TOP_SECRET_COOKIE_123'), false)
  assert.equal(archiveText.includes('INLINE_SECRET_COOKIE'), false)
  assert.equal(archiveText.includes('TOP_SECRET_OUTPUT_BODY'), false)
  assert.equal(archiveText.includes('INLINE_SECRET_OUTPUT'), false)
  assert.deepEqual(JSON.parse(archiveText), {
    engine: 'gemini',
    sid,
    sessionId: sid,
    conversationId: cid,
    requestId: 'r_req_001',
    responseId: 'rc_resp_002',
    parentRequestId: 'r_req_001',
    parentResponseId: 'rc_resp_002',
  })

  writeFileSync(archivePath, archiveBuf, { mode: 0o600 })
  withEnv({ OMEN_GEMINI_DATA_DIR: dstDataDir }, () => {
    restoreSession({ ...gemJob, session: sid })
  })
  const restoredStubPath = join(dstDataDir, 'sessions', `${sid}.json`)
  assert.equal(existsSync(restoredStubPath), true)
  assert.equal(lstatSync(restoredStubPath).mode & 0o777, 0o600)
  const restoredObj = JSON.parse(readFileSync(restoredStubPath, 'utf8'))
  assert.equal(restoredObj.sessionId, sid)
  assert.equal(restoredObj.conversationId, cid)
  assert.equal(restoredObj.requestId, 'r_req_001')
  assert.equal(restoredObj.responseId, 'rc_resp_002')
  assert.equal(restoredObj.parentRequestId, 'r_req_001')
  assert.equal(restoredObj.parentResponseId, 'rc_resp_002')
  assert.equal(restoredObj.status, 'completed')
  assert.equal(restoredObj.resumable, true)
  assert.equal(typeof restoredObj.updatedAt, 'number')

  // R1-12 & Neon #3: Cold c_... cloud-ID archive preserves Turn-2 current requestId/responseId (over stale Turn-1 parentIds) and always restores a local g_... stub!
  const twoTurnSrc = makeTempDir(t, 'sess-twoturn-src-')
  const twoTurnDst = makeTempDir(t, 'sess-twoturn-dst-')
  mkdirSync(join(twoTurnSrc, 'sessions'), { recursive: true, mode: 0o700 })
  writeFileSync(
    join(twoTurnSrc, 'sessions', `${sid}.json`),
    JSON.stringify({
      sessionId: sid,
      conversationId: cid,
      parentRequestId: 'r_turn1_old',
      parentResponseId: 'rc_turn1_old',
      requestId: 'r_turn2_current',
      responseId: 'rc_turn2_current',
      updatedAt: Date.now(),
    }),
  )
  const cidArchive = await withEnv({ OMEN_GEMINI_DATA_DIR: twoTurnSrc }, () => snapshotSession(gemJob, cid))
  const cidPacket = JSON.parse(cidArchive.toString('utf8'))
  assert.equal(cidPacket.sid, cid)
  assert.equal(cidPacket.sessionId, sid)
  assert.equal(cidPacket.requestId, 'r_turn2_current')
  assert.equal(cidPacket.responseId, 'rc_turn2_current')
  writeFileSync(archivePath, cidArchive, { mode: 0o600 })
  withEnv({ OMEN_GEMINI_DATA_DIR: twoTurnDst }, () => {
    restoreSession({ ...gemJob, session: cid })
  })
  const cidStubPath = join(twoTurnDst, 'sessions', `${sid}.json`)
  assert.equal(existsSync(cidStubPath), true, 'cold c_... resume must materialize sessions/<g_...>.json')
  const cidRestored = JSON.parse(readFileSync(cidStubPath, 'utf8'))
  assert.equal(cidRestored.requestId, 'r_turn2_current')
  assert.equal(cidRestored.responseId, 'rc_turn2_current')
  assert.equal(cidRestored.conversationId, cid)
  assert.equal(existsSync(join(dstDataDir, 'auth.json')), false)
  assert.equal(existsSync(join(dstDataDir, 'outputs')), false)

  writeFileSync(archivePath, JSON.stringify({ sid, files: [{ name: `.gemini/antigravity-cli/conversations/${sid}.pb`, body: 'QQ==' }] }))
  withEnv({ OMEN_GEMINI_DATA_DIR: dstDataDir }, () => {
    assert.throws(() => restoreSession({ ...gemJob, session: sid }), /Gemini archive mismatch/)
  })

  writeFileSync(archivePath, archiveBuf)
  assert.throws(
    () => restoreSession({ ...gemJob, endpoint: makeCodexEndpoint({ engine: 'agy', provider: 'agy' }), session: sid }),
    /Session mismatch/,
  )

  await withEnv({ OMEN_GEMINI_DATA_DIR: dstDataDir }, async () => {
    await assert.rejects(() => snapshotSession(gemJob, 'g_deadbeefdeadbeef'), /No supported session files/)
    await assert.rejects(() => snapshotSession(gemJob, 'invalid-not-gemini-id'), /Invalid native session ID/)
  })
})

test('pool.ts: layout() uses geminiSessionMiB and maxMux.gemini for eligible read-only hosts', (t) => {
  const repoDir = makeTempDir(t, 'pool-repo-')
  const defaults = initial().admission
  assert.equal(defaults.geminiSessionMiB, 12)
  assert.equal(defaults.maxMux.gemini, 8)

  const gemJob = makeGeminiJob(repoDir)
  assert.equal(eligible(gemJob), true)
  const lDefault = layout(gemJob, defaults)
  assert.equal(lDefault.width, 8)
  assert.equal(lDefault.extra, 12)

  const customLimits = { ...defaults, geminiSessionMiB: 28, maxMux: { ...defaults.maxMux, gemini: 4 } }
  const lCustom = layout(gemJob, customLimits)
  assert.equal(lCustom.width, 4)
  assert.equal(lCustom.extra, 28)

  const lResumed = layout({ ...gemJob, session: 'c_fixture_123456' }, customLimits)
  assert.equal(lResumed.width, 1)
  assert.equal(lResumed.extra, 0)
})

test('caller.ts: collectCallerMeta recognizes gemini-run-mcp without leaking to unrecognized or mismatched clients', () => {
  const gemExplicit = collectCallerMeta({
    via: 'mcp',
    client: 'gemini-run-mcp',
    env: { GEMINI_SESSION_ID: 'gem-sess-42', CODEX_THREAD_ID: 'codex-99' },
  })
  assert.equal(gemExplicit.client, 'gemini-run-mcp')
  assert.equal(gemExplicit.conversationId, 'gem-sess-42')

  const gemImplicit = collectCallerMeta({ via: 'cli', env: { GEMINI_CLI_SESSION_ID: 'gem-cli-77' } })
  assert.equal(gemImplicit.client, 'gemini')
  assert.equal(gemImplicit.conversationId, 'gem-cli-77')

  const gemMarkerOnly = collectCallerMeta({ via: 'cli', env: { GEMINI_CLI: '1' } })
  assert.equal(gemMarkerOnly.client, 'gemini')
  assert.equal(gemMarkerOnly.conversationId, undefined)

  const unknownClient = collectCallerMeta({
    via: 'mcp',
    client: 'third-party-ide',
    env: { GEMINI_SESSION_ID: 'gem-sess-42', GEMINI_CLI_SESSION_ID: 'gem-cli-77' },
  })
  assert.equal(unknownClient.client, 'third-party-ide')
  assert.equal(unknownClient.conversationId, undefined)

  const codexClient = collectCallerMeta({
    via: 'mcp',
    client: 'codex-cli',
    env: { GEMINI_SESSION_ID: 'gem-sess-42' },
  })
  assert.equal(codexClient.client, 'codex-cli')
  assert.equal(codexClient.conversationId, undefined)
})

test('Wave 4 regressions: R1-07/09/11/14/15/16 & Neon #5/#6/#8/#9', async (t) => {
  // R1-07 & Neon #9: Plain HTTP 429 strings, RESOURCE_EXHAUSTED, and plain-text MCP isError
  assert.equal(classifyGeminiError({ error: 'XSRF refresh HTTP 429' }).fault, 'limit')
  assert.equal(classifyGeminiError({ error: 'executeSubscription HTTP 429: ' }).fault, 'limit')
  assert.equal(classifyGeminiError({ error: 'Generic failure', errorCode: 'RESOURCE_EXHAUSTED' }).fault, 'limit')
  const plainErr = parseToolPayload({ result: { isError: true, content: [{ type: 'text', text: 'Invalid schema: reasoningEffort must be low|medium|high|auto' }] } })
  assert.equal(plainErr.ok, false)
  assert.match(plainErr.error, /Invalid schema/)

  // R1-14 & R1-15: Exact upstream model identity in discover() and schema checks in validate()
  const authRoot = makeTempDir(t, 'r114-auth-')
  writeFileSync(
    join(authRoot, 'auth.json'),
    JSON.stringify({
      authStatus: 'ok',
      cookie: 'SID=abc',
      models: [
        { id: '0123456789abcdef', displayName: 'Thinking', modeCategory: 'MODE_CATEGORY_THINKING' },
        { displayName: 'Flash Lite', modeCategory: 'MODE_CATEGORY_FLASH_LITE' },
        { displayName: 'Pro', modeCategory: 'MODE_CATEGORY_PRO' },
      ],
    }),
  )
  // Clear shared projected gemini auth so discover() falls back cleanly to GEMINI_MCP_DATA_DIR
  const sharedGeminiHome = profileHome(sharedScope, { engine: 'gemini', provider: 'gemini', account: 'default' })
  rmSync(join(sharedGeminiHome, '.local', 'state', 'gemini-run-mcp', 'auth.json'), { force: true })
  const disc = await withEnv({ GEMINI_MCP_DATA_DIR: authRoot, HOME: makeTempDir(t, 'empty-home-') }, () => discover())
  assert.equal(disc.sources['gemini/thinking']?.model, '0123456789abcdef')
  assert.equal(disc.sources['gemini/flash-lite']?.model, 'flash-lite')
  assert.equal(disc.sources['gemini/neon']?.model, 'pro')

  const badLenCfg = initial()
  badLenCfg.sources['gemini/too-long'] = endpoint.parse({
    engine: 'gemini', provider: 'gemini', model: 'a'.repeat(81), pool: 'neon', tier: 3, caps: ['read'], groups: ['gemini'], quota: 'passive', enabled: true,
  })
  assert.throws(() => validate(badLenCfg), /80-character/)

  const badEffortCfg = initial()
  badEffortCfg.sources['gemini/bad-effort'] = endpoint.parse({
    engine: 'gemini', provider: 'gemini', model: 'pro', effort: 'xhigh', pool: 'neon', tier: 3, caps: ['read'], groups: ['gemini'], quota: 'passive', enabled: true,
  })
  assert.throws(() => validate(badEffortCfg), /unsupported effort/)

  // R1-16 & Neon #6: prepareGeminiHostState forwards active HTTPS_PROXY and sets 24h maxTimeoutMs
  const cfgDir = makeTempDir(t, 'r116-cfg-')
  const hostCfg = withEnv({ HTTPS_PROXY: 'http://127.0.0.1:41234' }, () => prepareGeminiHostState(4, 60000, cfgDir))
  const parsedCfg = JSON.parse(readFileSync(hostCfg.configPath, 'utf8'))
  assert.equal(parsedCfg.proxy, 'http://127.0.0.1:41234')
  assert.ok(parsedCfg.maxTimeoutMs >= 86400000)

  // Neon #5 & R1-11: findGeminiPackageRoot honors package.json bin, ignores unrelated parent, accountArgs rejects gemini
  const pkgRoot = makeTempDir(t, 'r111-pkg-')
  mkdirSync(join(pkgRoot, 'bin'), { recursive: true })
  writeFileSync(join(pkgRoot, 'package.json'), JSON.stringify({ name: 'gemini-run-mcp', bin: { 'gemini-run-mcp': './bin/cli.mjs' } }))
  writeFileSync(join(pkgRoot, 'bin', 'cli.mjs'), '#!/usr/bin/env node\n', { mode: 0o700 })
  const found = findGeminiPackageRoot(join(pkgRoot, 'bin', 'cli.mjs'))
  assert.equal(found.packageDir, pkgRoot)
  assert.equal(found.entryRel, 'bin/cli.mjs')
  assert.equal(findGeminiPackageRoot(fixturePath).packageDir, dirname(fixturePath))
  assert.throws(() => accountArgs(sharedScope, { engine: 'gemini', provider: 'gemini', account: 'default' }, ['auth']), /not supported for gemini/)

  // R1-09, R1-07, Neon #8 & #9: Live GeminiMux tests for pending cancel, late cid upgrade, HTTP 429 plain, stale, and timeout cancel
  const muxRepo = makeTempDir(t, 'r109-repo-')
  const muxData = makeTempDir(t, 'r109-data-')
  const child = spawn(fixturePath, [], { env: { ...process.env, GEMINI_MCP_DATA_DIR: muxData }, stdio: ['pipe', 'pipe', 'pipe'] })
  t.after(() => { try { child.kill('SIGKILL') } catch {} })
  const mux = new GeminiMux(child, muxRepo, muxData)

  // R1-09: Cancel during delayed gemini_run sends notifications/cancelled and returns promptly
  const ac = new AbortController()
  const t0 = Date.now()
  const pendingCancelPromise = mux.run(
    makeGeminiJob(muxRepo, { attempt: 'r109-cancel', goal: '[DELAY_RUN_MS:2000] delayed upload' }),
    () => {},
    () => setTimeout(() => ac.abort(), 30),
    ac.signal,
  )
  const cancelRes = await pendingCancelPromise
  assert.ok(Date.now() - t0 < 1500, 'notifications/cancelled must cancel delayed gemini_run before 2s delay')
  assert.equal(cancelRes.fault, 'task')
  assert.equal(cancelRes.uncertain, false)

  // Neon #8: Late conversationId + webUrl emitted as upgraded gemini.routed during wait
  const routedEvents = []
  const lateRes = await mux.run(
    makeGeminiJob(muxRepo, { attempt: 'neon8-late', goal: '[LATE_CID] hello' }),
    (ev) => { if (ev.type === 'gemini.routed') routedEvents.push(ev) },
  )
  assert.equal(lateRes.fault, undefined)
  assert.ok(routedEvents.some((e) => typeof e.conversationId === 'string' && e.conversationId.startsWith('c_')))

  // R1-07 & Neon #9: Post-acceptance HTTP 429 plain + RESOURCE_EXHAUSTED + stale all carry uncertain: true
  const r429 = await mux.run(makeGeminiJob(muxRepo, { attempt: 'r107-429', goal: '[HTTP_429_PLAIN]' }), () => {})
  assert.equal(r429.fault, 'limit')
  assert.equal(r429.uncertain, true)

  const rExh = await mux.run(makeGeminiJob(muxRepo, { attempt: 'r107-exh', goal: '[RESOURCE_EXHAUSTED]' }), () => {})
  assert.equal(rExh.fault, 'limit')
  assert.equal(rExh.uncertain, true)

  const rStale = await mux.run(makeGeminiJob(muxRepo, { attempt: 'neon9-stale', goal: '[STALE]' }), () => {})
  assert.equal(rStale.fault, 'transport')
  assert.equal(rStale.uncertain, true)
})

test('Wave 5 regressions: R2-01 ambiguous submission uncertain, R2-06 pre-launch auth prepareFailed, R2-07 g_ session retention, R2-08 strict wait/cancel identity, R2-13 nested RESOURCE_EXHAUSTED', async (t) => {
  const { classify } = await import('../dist/adapters/engines.js')

  // R2-13: Nested symbolic status RESOURCE_EXHAUSTED
  assert.equal(classifyGeminiError({ error: { status: 'RESOURCE_EXHAUSTED', message: 'No capacity' } }).fault, 'limit')
  assert.equal(classify({ error: { status: 'RESOURCE_EXHAUSTED', message: 'No capacity' } }).fault, 'limit')
  assert.equal(classify({ errorCode: 'RESOURCE_EXHAUSTED', message: 'Quota hit' }).fault, 'limit')

  // R2-01: JSON-RPC -32603 ECONNRESET and generic tool error after submission fence MUST be uncertain: true
  {
    const { mux, repoDir } = makeMockMux(t, (msg, send) => {
      if (msg.params?.name === 'gemini_run' && msg.params.arguments.prompt === 'rpc-err') {
        send({ jsonrpc: '2.0', id: msg.id, error: { code: -32603, message: 'ECONNRESET' } })
      } else if (msg.params?.name === 'gemini_run' && msg.params.arguments.prompt === 'tool-err') {
        send({ jsonrpc: '2.0', id: msg.id, result: { isError: true, content: [{ type: 'text', text: JSON.stringify({ ok: false, error: 'socket hang up', sessionId: 'g_1111111111111111' }) }] } })
      } else if (msg.params?.name === 'gemini_run' && msg.params.arguments.prompt === 'auth-pre') {
        send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: false, code: 'auth_expired', error: 'Not authenticated' }) }] } })
      }
    })
    const rRpc = await mux.run(makeGeminiJob(repoDir, { attempt: 'r201-rpc', goal: 'rpc-err' }), () => {})
    assert.equal(rRpc.fault, 'transport')
    assert.equal(rRpc.uncertain, true, 'ambiguous -32603 after submission fence must be uncertain: true')

    const rTool = await mux.run(makeGeminiJob(repoDir, { attempt: 'r201-tool', goal: 'tool-err' }), () => {})
    assert.equal(rTool.uncertain, true, 'generic tool error after submission fence must be uncertain: true')
    assert.equal(rTool.session, 'g_1111111111111111')

    // R2-06: Pre-launch auth_expired sets prepareFailed: true, uncertain: false
    const rAuth = await mux.run(makeGeminiJob(repoDir, { attempt: 'r206-auth', goal: 'auth-pre' }), () => {})
    assert.equal(rAuth.fault, 'auth')
    assert.equal(rAuth.prepareFailed, true)
    assert.equal(rAuth.uncertain, false)
  }

  // R2-07 & R2-08: Early polling error preserves g_ sessionId; mismatched wait/cancel items NEVER match items[0]
  {
    const { mux, repoDir } = makeMockMux(t, (msg, send) => {
      if (msg.params?.name === 'gemini_run') {
        const prompt = msg.params.arguments.prompt
        const sid = prompt === 'early-503' ? 'g_0000000000000001' : prompt === 'wrong-wait' ? 'g_0000000000000002' : 'g_0000000000000003'
        const rid = prompt === 'early-503' ? 'run_0000000000000001' : prompt === 'wrong-wait' ? 'run_0000000000000002' : 'run_0000000000000003'
        send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: true, sessionId: sid, runId: rid }) }] } })
      } else if (msg.params?.name === 'gemini_wait') {
        const tgt = msg.params.arguments.targets[0]
        if (tgt.sessionId === 'g_0000000000000001') {
          send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: false, error: 'HTTP 503 Service Unavailable' }) }] } })
        } else if (tgt.sessionId === 'g_0000000000000002') {
          send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: true, items: [{ sessionId: 'g_9999999999999999', runId: 'run_9999999999999999', status: 'completed', output: 'WRONG RUN OUTPUT', conversationId: 'c_wrong_run' }] }) }] } })
        }
      } else if (msg.params?.name === 'gemini_cancel') {
        send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: true, items: [{ sessionId: 'g_9999999999999999', status: 'cancelled', cloudStopped: true }] }) }] } })
      }
    })
    const r503 = await mux.run(makeGeminiJob(repoDir, { attempt: 'r207-503', goal: 'early-503' }), () => {})
    assert.equal(r503.uncertain, true)
    assert.equal(r503.session, 'g_0000000000000001', 'early polling error without c_ must retain g_ sessionId')

    const rWrongWait = await mux.run(makeGeminiJob(repoDir, { attempt: 'r208-wait', goal: 'wrong-wait' }), () => {})
    assert.equal(rWrongWait.fault, 'transport')
    assert.equal(rWrongWait.uncertain, true)
    assert.equal(rWrongWait.answer, '')
    assert.equal(rWrongWait.session, 'g_0000000000000002')

    const ac = new AbortController()
    const rWrongCancel = await mux.run(
      makeGeminiJob(repoDir, { attempt: 'r208-cancel', goal: 'wrong-cancel' }),
      (ev) => { if (ev.type === 'gemini.routed') ac.abort() },
      undefined,
      ac.signal,
    )
    assert.equal(rWrongCancel.uncertain, true, 'mismatched cancel item must NOT confirm cloudStopped')
    assert.equal(rWrongCancel.session, 'g_0000000000000003')
  }

  // Wave 6 regressions: R3-01, R3-04, R3-05, R3-06, R3-07
  {
    const { mux, repoDir } = makeMockMux(t, (msg, send) => {
      if (msg.params?.name === 'gemini_run') {
        const p = msg.params.arguments.prompt
        if (p === 'spoof-rpc-code') {
          send({ jsonrpc: '2.0', id: msg.id, result: { isError: true, content: [{ type: 'text', text: JSON.stringify({ ok: false, error: 'socket hang up', rpcCode: -32602 }) }] } })
        } else if (p === 'contradictory-auth') {
          send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: false, code: 'auth_expired', status: 'failed', sessionId: 'g_2222222222222222', runId: 'run_2222222222222222', error: 'auth failed after start' }) }] } })
        } else if (p === 'busy-with-session') {
          send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: false, code: 'session-busy', sessionId: 'g_3333333333333333', conversationId: 'c_busy_conv', error: 'busy' }) }] } })
        } else if (p === 'nested-exhausted') {
          send({ jsonrpc: '2.0', id: msg.id, result: { isError: true, content: [{ type: 'text', text: JSON.stringify({ ok: false, error: { status: 'RESOURCE_EXHAUSTED', message: 'No capacity' } }) }] } })
        } else if (p === 'cancel-missing-runid') {
          send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: true, sessionId: 'g_4444444444444444', runId: 'run_4444444444444444' }) }] } })
        }
      } else if (msg.params?.name === 'gemini_cancel') {
        // R3-05: Omit runId on cancel response -> MUST stay uncertain: true
        send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify({ ok: true, items: [{ sessionId: 'g_4444444444444444', status: 'cancelled', cloudStopped: true }] }) }] } })
      }
    })

    // R3-01: Spoofed rpcCode:-32602 inside isError payload MUST be uncertain: true
    const rSpoof = await mux.run(makeGeminiJob(repoDir, { attempt: 'r301-spoof', goal: 'spoof-rpc-code' }), () => {})
    assert.equal(rSpoof.uncertain, true, 'spoofed tool rpcCode:-32602 must remain uncertain: true')

    // R3-01: Contradictory auth_expired with sessionId/runId/status:'failed' MUST be uncertain: true (NOT prepareFailed)
    const rContra = await mux.run(makeGeminiJob(repoDir, { attempt: 'r301-contra', goal: 'contradictory-auth' }), () => {})
    assert.equal(rContra.fault, 'auth')
    assert.equal(rContra.uncertain, true)
    assert.notEqual(rContra.prepareFailed, true)
    assert.equal(rContra.session, 'g_2222222222222222')

    // R3-04: session-busy preserves session
    const rBusy = await mux.run(makeGeminiJob(repoDir, { attempt: 'r304-busy', goal: 'busy-with-session' }), () => {})
    assert.equal(rBusy.localBackpressure, true)
    assert.equal(rBusy.session, 'c_busy_conv')

    // R3-07: Nested error.status RESOURCE_EXHAUSTED in MCP isError payload classifies as limit
    const rNested = await mux.run(makeGeminiJob(repoDir, { attempt: 'r307-nested', goal: 'nested-exhausted' }), () => {})
    assert.equal(rNested.fault, 'limit')
    assert.equal(rNested.uncertain, true)

    // R3-05: Missing runId on gemini_cancel item must NOT confirm cloud stop
    const ac5 = new AbortController()
    const rMissingRid = await mux.run(
      makeGeminiJob(repoDir, { attempt: 'r305-cancel', goal: 'cancel-missing-runid' }),
      (ev) => { if (ev.type === 'gemini.routed') ac5.abort() },
      undefined,
      ac5.signal,
    )
    assert.equal(rMissingRid.uncertain, true, 'cancel item without runId must stay uncertain: true')

    // R3-06: Pre-existing bundle dir must NOT be deleted when prepareGeminiContext throws EEXIST
    const preData = makeTempDir(t, 'r306-data-')
    const preBundle = join(preData, 'inputs', 'r306-pre')
    mkdirSync(preBundle, { recursive: true, mode: 0o700 })
    writeFileSync(join(preBundle, 'keep.txt'), 'keep me', { mode: 0o400 })
    chmodSync(preBundle, 0o500)
    const { cleanupSealedBundleDir } = await import('../dist/gemini-context.js')
    try {
      const stdin6 = new PassThrough()
      const stdout6 = new PassThrough()
      t.after(() => { stdin6.end(); stdout6.end() })
      const mux6 = new GeminiMux({ stdin: stdin6, stdout: stdout6 }, repoDir, preData)
      writeFileSync(join(repoDir, 'a.txt'), 'hi\n')
      const rPre = await mux6.run(makeGeminiJob(repoDir, { attempt: 'r306-pre', role: 'strict_auditor', context: { files: ['a.txt'], includeWriterDiff: false } }), () => {})
      assert.equal(rPre.prepareFailed, true)
      assert.equal(existsSync(join(preBundle, 'keep.txt')), true, 'pre-existing bundle must NOT be deleted on EEXIST collision')
    } finally {
      cleanupSealedBundleDir(preBundle)
    }
  }
})
