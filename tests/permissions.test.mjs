import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import {
  mkdtempSync,
  readFileSync,
  realpathSync,
  mkdirSync,
  writeFileSync,
  rmSync,
  symlinkSync,
  existsSync,
  truncateSync,
} from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

import { PassThrough } from 'node:stream'
const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-permissions-')))
after(() => rmSync(root, { recursive: true, force: true }))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'config')
const { classify, agy, codex, rules, agyArgs } = await import('../dist/adapters/engines.js')
const { dir, privateDir } = await import('../dist/paths.js')
const { snapshot, allocate, checkpoint, verifyWorkspace, git, gitState } =
  await import('../dist/work.js')
const { applyCopy, limits } = await import('../dist/copy.js')
const { journal } = await import('../dist/sandbox.js')
const { readerSandboxMatches } = await import('../dist/policy.js')
const { repository } = await import('../dist/project.js')
const { projectTools } = await import('../dist/toolchain.js')
const { initial, Router } = await import('../dist/registry.js')
const { Store } = await import('../dist/storage/store.js')
const { endpoint, requests } = await import('../dist/types.js')
const { invalidate } = await import('../dist/profiles.js')
const { resolveFacts } = await import('../dist/facts.js')
function simulate(frames) {
  const stdin = new PassThrough(),
    stdout = new PassThrough()
  stdout.end(frames.map((x) => JSON.stringify(x)).join('\n') + '\n')
  return { stdin, stdout }
}
privateDir(join(root, 'state', 'omen'))
const cfg = initial()
cfg.sources = {
  a: endpoint.parse({
    provider: 'a',
    model: 'x',
    account: 'fixture',
    pool: 'astra',
    tier: 4,
    caps: ['read'],
    groups: ['first'],
    engine: 'agy',
    enabled: true,
    priority: 1,
  }),
}
cfg.sources.b = { ...cfg.sources.a, provider: 'b', groups: ['second'], priority: 2 }
const base = join(root, 'plain')
mkdirSync(base)
cfg.repos.demo = repository(cfg, base, ['--write', '--network'])
const space = { writer: false, path: base, identity: 'id' }
function fixture(name) {
  const db = new Store(':memory:'),
    router = new Router(cfg)
  const t = db.submit(requests.run.parse({ key: name, goal: 'Read', repo: 'demo' }), router)
  const start = () => db.admit([{ task: t.task, work: space }], router)[0]
  return { db, start, t }
}
test('OS error is not a policy refusal, structured denial is authoritative', async () => {
  for (const [error, expected] of [
    ['Permission denied', undefined],
    ['EACCES: permission denied', undefined],
    [{ type: 'exit', message: 'Permission denied' }, undefined],
    ['find: /tmp/example: Permission denied', undefined],
    [{ type: 'EACCES', message: 'permission denied' }, undefined],
    [{ type: 'permission.rejected', message: 'no' }, 'policy'],
  ]) {
    const out = await agy(
      simulate([
        { event: 'step_update', step_update: { tool_info: { error } } },
        { event: 'result', result: { status: 'SUCCESS', response: 'answer' } },
      ]),
      { goal: 'test' },
      () => {},
    )
    assert.equal(out.fault, expected)
  }
})
test('authentication, provider transport EOF and tool output stay distinct', () => {
  for (const message of ['authentication failed or timed out', 'authentication required'])
    assert.equal(classify(message).fault, 'auth')
  for (const message of [
    'Eligibility check failed: Post "https://example.invalid/test": EOF',
    'connection reset: EOF',
  ])
    assert.equal(classify(message).fault, 'transport')
  for (const message of [
    'EOF',
    'command returned EOF',
    'parse file: unexpected EOF',
    'cat https://fixture.example EOF',
  ])
    assert.equal(classify(message).fault, 'unknown')
})
test('Codex approval, unsupported server requests, token refresh, user input and notifications', async () => {
  const make = async (method, id, status = 'completed') => {
    const p = simulate([
      { id: 1, result: {} },
      {
        id: 2,
        result: {
          thread: { id: 's' },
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
      { method, id },
      {
        method: 'item/completed',
        params: { threadId: 's', item: { type: 'agentMessage', text: 'ok' } },
      },
      { method: 'turn/completed', params: { threadId: 's', turn: { id: 't', status } } },
    ])
    const out = await codex(p, { workspace: space, endpoint: { model: 'test' } }, () => {})
    return [out.fault, JSON.parse(p.stdin.read().toString().trim().split('\n').at(-1)).error?.code]
  }
  for (const type of [
    'item/commandExecution/requestApproval',
    'item/fileChange/requestApproval',
    'item/permissions/requestApproval',
    'applyPatchApproval',
    'execCommandApproval',
  ])
    assert.deepEqual(await make(type, 45), ['policy', -32001])
  assert.deepEqual(await make('account/chatgptAuthTokens/refresh', 1), ['auth', -32003])
  for (const type of ['item/tool/requestUserInput', 'mcpServer/elicitation/request'])
    assert.deepEqual(await make(type, 42), ['input', -32002])
  assert.deepEqual(await make('attestation/generate', 7), [undefined, -32601])
  assert.deepEqual(await make('item/tool/call', 12), [undefined, -32601])
  assert.deepEqual(await make('item/tool/call', 12, 'failed'), ['unsupported_tool', -32601])
  assert.deepEqual(await make('item/started'), [undefined, undefined])
})
test('generation fence survives expiry; reauthorization and rotation both reopen eligibility', () => {
  for (const reset of ['generation', 'confirmed']) {
    const { db, start } = fixture(reset)
    const j = start()
    assert.equal(j.source, 'a')
    db.finish(j, { answer: '', fault: 'auth' }, cfg)
    db.exec('UPDATE health SET until_ms=0')
    assert.equal(db.candidates(db.task(j.task), new Router(cfg)).keys.includes('a'), false)
    if (reset === 'generation') invalidate(j.repo, j.endpoint)
    else db.reauthorized(j.repo, j.endpoint)
    assert.equal(start().source, 'a')
    db.db.close()
  }
})
test('late auth fault cannot fence a freshly renewed account', () => {
  const { db, start } = fixture('late')
  const j = start()
  db.reauthorized(j.repo, j.endpoint)
  db.finish(j, { answer: '', fault: 'auth' }, cfg)
  assert.equal(db.health().length, 0)
  assert.equal(start().source, 'a')
  db.db.close()
})
test('pre-dispatch failure refunds reservations, no reconciliation', () => {
  const { db, start, t } = fixture('unstarted')
  const j = start()
  db.finish(
    j,
    { answer: '', fault: 'prepare', prepareFailed: true, reason: 'PREPARE_FAILED: test' },
    cfg,
  )
  assert.equal(db.task(t.task).phase, 'failed')
  assert.equal(db.outstanding().length, 0)
  assert.equal(db.row('select count(*) n from leases').n, 0)
  assert.equal(db.row('select sum(spent+held) n from funds').n, 0)
  db.db.close()
})
test('Reader local commands allow failover under kernel netns; remote tools stay uncertain.', () => {
  for (const [label, event, uncertain] of [
    ['git status', { method: 'item/completed', params: { item: { type: 'commandExecution', command: 'git status --short' } } }, false],
    ['compound shell', { method: 'item/completed', params: { item: { type: 'commandExecution', command: 'git status && rg -t ts hello | head -5' } } }, false],
    ['remote mcp', { method: 'item/completed', params: { item: { type: 'mcpToolCall', name: 'mcp_send' } } }, true],
    ['remote search', { method: 'item/completed', params: { item: { type: 'webSearch', name: 'search_web' } } }, true],
  ]) {
    const { db, start, t } = fixture(label)
    const j = start()
    privateDir(dir(j.attempt))
    const emit = journal(j)
    emit(event)
    assert.equal(emit.possiblyExternal, uncertain, label)
    db.finish(j, { answer: '', fault: 'quota', uncertain }, cfg)
    assert.equal(db.health().length, 1)
    assert.equal(db.task(t.task).phase, uncertain ? 'reconcile' : 'queued')
    if (!uncertain) assert.equal(start().source, 'b')
    db.db.close()
  }
})
test('offline side effects and structured remote vs local tool events', () => {
  const j = { attempt: 'observed', workspace: space, repo: { network: true } }
  privateDir(dir(j.attempt))
  for (const type of ['agy', 'opencode']) {
    const obs = journal(j)
    const localEv =
      type === 'agy'
        ? {
            step_update: {
              state: 'DONE',
              tool_info: { name: 'run_command', parameters: { CommandLine: 'git status && wc -l' } },
            },
          }
        : { type: 'session.tool.called', data: { tool: 'shell', input: { command: 'git status && wc -l' } } }
    const remoteEv =
      type === 'agy'
        ? { step_update: { state: 'DONE', tool_info: { name: 'read_url', parameters: {} } } }
        : { type: 'session.tool.called', data: { tool: 'browser_open', input: {} } }
    obs(localEv)
    assert.equal(obs.possiblyExternal, false)
    obs(remoteEv)
    assert.equal(obs.possiblyExternal, true)
  }
  const offline = journal({ ...j, repo: { network: false } })
  offline({
    method: 'item/completed',
    params: { item: { type: 'mcpToolCall', name: 'mcp_external' } },
  })
  assert.ok(!offline.possiblyExternal)
})
test('read tool policy denies edits and cloud exfiltration tools by default', () => {
  const roPerm = JSON.parse(agyArgs({ model: 'fixture' }, false, undefined, false).at(-1)).permissions
  assert.ok(roPerm.allow.includes('command(*)'))
  assert.ok(roPerm.deny.includes('write_file(/work/*)'))
  assert.ok(roPerm.deny.includes('read_url(*)'))
  assert.ok(roPerm.deny.includes('browser*'))
  assert.ok(roPerm.deny.includes('search_web'))
  const webPerm = JSON.parse(agyArgs({ model: 'fixture' }, false, undefined, true).at(-1)).permissions
  assert.ok(!webPerm.deny.includes('search_web'))
  assert.ok(webPerm.deny.includes('read_url(*)'))
  assert.ok(!rules(false).some((x) => x.action === 'edit' && x.effect === 'allow'))
  assert.ok(rules(false).some((x) => x.action === 'shell' && x.effect === 'allow'))
  assert.ok(rules(true).some((x) => x.action === 'edit' && x.resource === '/work/*'))
})
test('Git NONE, UNBORN, BROKEN, VALID and isolated copy evidence + compare-before-apply', () => {
  for (const kind of ['NONE', 'UNBORN', 'BROKEN', 'VALID']) {
    const path = join(root, kind)
    mkdirSync(path)
    if (kind === 'BROKEN') mkdirSync(join(path, '.git'))
    if (kind === 'VALID' || kind === 'UNBORN') git(path, 'init', '-q')
    if (kind === 'VALID')
      git(
        path,
        '-c',
        'user.name=test',
        '-c',
        'user.email=test@example.org',
        'commit',
        '-qm',
        'base',
        '--allow-empty',
      )
    assert.equal(gitState(path), kind)
    if (kind === 'BROKEN') {
      assert.throws(() => repository(cfg, path, ['--write']))
      continue
    }
    const repo = repository(cfg, path, ['--write'])
    writeFileSync(join(path, 'f'), 'old')
    writeFileSync(join(path, 'removed'), 'remove')
    mkdirSync(join(path, 'target'))
    writeFileSync(join(path, 'target', 'ignored'), '')
    truncateSync(join(path, 'target', 'ignored'), 2 ** 31)
    const workspace = allocate(repo, kind, true)
    if (kind === 'VALID') {
      assert.ok(workspace.branch.startsWith('omen/'))
      continue
    }
    assert.equal(workspace.kind, 'copy')
    assert.ok(!existsSync(join(workspace.path, 'target')))
    const job = { workspace, repo, task: kind, attempt: kind }
    privateDir(dir(kind))
    verifyWorkspace(job)
    writeFileSync(join(workspace.path, 'f'), 'new')
    writeFileSync(join(workspace.path, 'added'), 'added')
    rmSync(join(workspace.path, 'removed'))
    const snap = checkpoint(job)
    assert.deepEqual(snap.paths, ['added', 'f', 'removed'])
    assert.equal(snapshot(workspace, false).digest, snap.digest)
    assert.match(readFileSync(join(dir(kind), 'diff'), 'utf8'), /\+added/)
    const mockDb = {
      task: (tid) => ({
        id: tid,
        phase: 'succeeded',
        expected: snap.digest,
        verifiedDigest: snap.digest,
        work: workspace,
      }),
      row: () => undefined,
      event: () => {},
    }
    writeFileSync(join(workspace.path, 'f'), 'changed after verification')
    assert.throws(() => applyCopy(workspace, snap.digest, { taskId: kind, db: mockDb }), /after verification/)
    writeFileSync(join(workspace.path, 'f'), 'new')
    writeFileSync(join(path, 'f'), 'conflict')
    assert.throws(() => applyCopy(workspace, snap.digest, { taskId: kind, db: mockDb }), /Source changed/)
    assert.ok(existsSync(join(path, 'removed')))
    writeFileSync(join(path, 'f'), 'old')
    applyCopy(workspace, snap.digest, { taskId: kind, db: mockDb })
    assert.equal(readFileSync(join(path, 'f'), 'utf8'), 'new')
    assert.ok(!existsSync(join(path, 'removed')))
    assert.equal(readFileSync(join(path, 'added'), 'utf8'), 'added')
  }
})
test('copy rejects links and oversized files before dispatch', () => {
  const path = join(root, 'oversize')
  mkdirSync(path)
  const p = join(path, 'large')
  writeFileSync(p, '')
  truncateSync(p, limits.file + 1)
  const repo = repository(cfg, path, ['--write'])
  assert.throws(() => allocate(repo, 'large', true), /size limit/)
  rmSync(p)
  symlinkSync('/tmp', p)
  assert.throws(() => allocate(repo, 'links', true), /Unsupported link/)
})
test('only requested tool executables are projected', () => {
  const home = join(root, 'fakehome'),
    tools = join(home, '.local/bin')
  mkdirSync(tools, { recursive: true })
  for (const name of ['uv', 'bun', 'pnpm', 'private'])
    writeFileSync(join(tools, name), '#!/bin/sh\nexit 0', { mode: 0o755 })
  const p = join(root, 'tools')
  mkdirSync(p)
  const original = process.env.PATH
  try {
    process.env.PATH = tools
    assert.equal(projectTools(p, home).length, 0)
    for (const m of ['uv.lock', 'bun.lockb', 'pnpm-lock.yaml']) writeFileSync(join(p, m), '')
    const args = projectTools(p, home)
    mkdirSync(join(home, '.local/lib/rustlib'), { recursive: true })
    writeFileSync(join(tools, 'cargo'), '#!/bin/sh\nexit 0', { mode: 0o755 })
    writeFileSync(join(p, 'Cargo.toml'), '')
    assert.ok(!projectTools(p, home).includes(join(home, '.local')))
    assert.ok(!args.includes(tools))
    assert.ok(!args.some((s) => s.includes('private')))
    for (const n of ['bun', 'uv', 'pnpm']) assert.ok(args.includes('/opt/omen-bin/' + n))
  } finally {
    process.env.PATH = original
  }
})
test('a remote tool stays external even with query-shaped arguments', () => {
  const j = { attempt: 'remote-tools', workspace: space, repo: { network: true } }
  privateDir(dir(j.attempt))
  for (const type of ['mcpToolCall', 'webFetch', 'webSearch', 'browser']) {
    const obs = journal(j)
    obs({
      method: 'item/completed',
      params: { item: { name: 'shell', type, command: 'git status' } },
    })
    assert.ok(obs.possiblyExternal, type)
  }
  const local = journal(j)
  local({
    step_update: {
      tool_info: { name: 'run_command', parameters: JSON.stringify({ CommandLine: 'git log -1' }) },
    },
  })
  assert.equal(local.possiblyExternal, false)
})
test('environment tool directories require matching installations (live Facts)', () => {
  const before = process.env.VIRTUAL_ENV
  const env = join(root, 'python-env')
  mkdirSync(env)
  try {
    process.env.VIRTUAL_ENV = env
    const grant = repository(cfg, base, [])
    assert.deepEqual(grant.toolDirs, [])
    assert.ok(!resolveFacts(grant, false).toolDirs.includes(env))
    writeFileSync(join(env, 'pyvenv.cfg'), '')
    assert.ok(resolveFacts(grant, false).toolDirs.includes(env))
  } finally {
    if (before === undefined) delete process.env.VIRTUAL_ENV
    else process.env.VIRTUAL_ENV = before
  }
})
test('readerSandboxMatches accepts TMPDIR inside cacheRoots and rejects uncontained TMPDIR', async () => {
  const baseResult = {
    activePermissionProfile: { id: 'omen-reader', extends: ':read-only' },
    sandbox: {
      type: 'workspaceWrite',
      networkAccess: false,
      excludeSlashTmp: true,
      excludeTmpdirEnvVar: false,
      writableRoots: ['/tmp/omen-cache', '/tmp/pip-cache', '/tmp/target'],
    },
  }
  assert.equal(readerSandboxMatches(baseResult, '/tmp/omen-cache/tmp'), true)
  assert.equal(readerSandboxMatches(baseResult, '/tmp/omen-cache'), true)
  assert.equal(readerSandboxMatches(baseResult, '/tmp'), false)
  assert.equal(readerSandboxMatches(baseResult, undefined), false)
  assert.equal(
    readerSandboxMatches(
      { ...baseResult, sandbox: { ...baseResult.sandbox, excludeTmpdirEnvVar: true } },
      undefined,
    ),
    true,
  )
  const p = simulate([
    { id: 1, result: {} },
    {
      id: 2,
      result: {
        thread: { id: 's' },
        cwd: '/work',
        model: 'test',
        approvalPolicy: 'never',
        ...baseResult,
      },
    },
  ])
  const prevTmp = process.env.TMPDIR
  delete process.env.TMPDIR
  try {
    const out = await codex(p, { workspace: space, endpoint: { model: 'test' } }, () => {})
    assert.equal(out.fault, 'prepare')
    assert.equal(out.prepareFailed, true)
    assert.match(out.reason, /Codex policy mismatch/)
  } finally {
    if (prevTmp === undefined) delete process.env.TMPDIR
    else process.env.TMPDIR = prevTmp
  }
})
