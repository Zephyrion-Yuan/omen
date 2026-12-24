import assert from 'node:assert/strict'
import { test, after } from 'node:test'
import {
  mkdtempSync,
  realpathSync,
  writeFileSync,
  mkdirSync,
  readFileSync,
  linkSync,
  symlinkSync,
  truncateSync,
  rmSync,
  readlinkSync,
  readdirSync,
  existsSync,
} from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { execFileSync } from 'node:child_process'
const tmp = realpathSync(mkdtempSync(join(tmpdir(), 'omen-revision-')))
process.env.XDG_STATE_HOME = join(tmp, 'state')
process.env.XDG_CONFIG_HOME = join(tmp, 'config')
after(() => rmSync(tmp, { recursive: true, force: true }))
const { Router, initial, namedSources, classify, sourceName } = await import('../dist/registry.js')
const { Store } = await import('../dist/storage/store.js')
const { endpoint, requests } = await import('../dist/types.js')
const { repository } = await import('../dist/project.js')
const { state, hash, privateDir, dir, stable } = await import('../dist/paths.js')
const { accountKey } = await import('../dist/quota.js')
const { allocate, snapshot, checkpoint } = await import('../dist/work.js')
const { rules, agyArgs } = await import('../dist/adapters/engines.js')
const { sandbox } = await import('../dist/sandbox.js')
function command(job, cmd) {
  const args = sandbox({ ...job, repo: { ...job.repo, verify: ['/bin/sh', '-c', cmd] } }, true)
  return execFileSync('bwrap', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] })
}
const { table } = await import('../dist/model-ui.js')
function fixture() {
  const cfg = initial()
  for (const provider of ['one', 'two']) {
    cfg.sources[provider] = endpoint.parse({
      engine: 'codex',
      provider,
      pool: 'astra',
      groups: [provider],
      model: 'demo',
      tier: 4,
      caps: ['read', 'audit', 'plan', 'code'],
      enabled: true,
    })
  }
  cfg.repos.r = repository(cfg, tmp + '/repo', ['--network', '--write'])
  const router = new Router(cfg),
    db = new Store(':memory:')
  const submit = () =>
    db.submit(
      requests.run.parse({ key: 'new', workflow: 'plan', repo: 'r', goal: 'goal', access: 'rw' }),
      router,
    )
  const admit = (t) =>
    db.admit(
      [
        {
          task: t.id,
          work: {
            path: t.node.access === 'rw' ? '/wt' : '/ro',
            identity: t.id,
            common: 'git',
            branch: 'b',
            writer: t.node.access === 'rw',
            base: 'a',
          },
        },
      ],
      router,
    )[0]
  return { cfg, db, router, submit, admit }
}
const project = join(tmp, 'repo')
mkdirSync(project)
const git = (path, ...args) =>
  execFileSync('git', ['-C', path, ...args], { stdio: 'pipe' })
    .toString()
    .trim()
git(project, 'init')
writeFileSync(join(project, 'a'), 'old\n')
writeFileSync(join(project, 'b'), 'remove me\n')
writeFileSync(join(project, '.gitignore'), 'node_modules/\n.venv/\ntarget/\n')
git(project, 'add', '.')
git(
  project,
  '-c',
  'user.name=Test',
  '-c',
  'user.email=fixture@example.invalid',
  'commit',
  '-m',
  'fixture',
)
test('human source names, shared profile per repo, isolated account optional', () => {
  const { cfg } = fixture()
  assert.equal(sourceName('opencode', 'provider-b', 'deepseek-v4.1-flash'), 'provider-b/deepseek-v4.1-flash')
  assert.equal(classify('gemini-4-carbon-high')[1], 2)
  assert.equal(classify('gemini-4-hydrogen')[1], 2)
  assert.equal(classify('claude-sonnet-5-5-medium')[1], 3)
  assert.equal(classify('unknown-model')[1], 0)
  assert.equal(cfg.repos.r.accountScope, 'shared')
  assert.equal(cfg.repos.r.sources, '*')
  assert.equal(
    accountKey(cfg.repos.r, cfg.sources.one),
    accountKey({ ...cfg.repos.r, path: '/other' }, cfg.sources.one),
  )
  assert.equal(repository(cfg, project, ['--network', '--isolated']).accountScope, 'isolated')
  assert.ok(
    table(cfg, [
      { repo: 'r', source: 'one', remaining: 73, status: 'ready', attempts: 1, success: 0.75 },
    ]).includes('73%'),
  )
  const old = 'codex-one-' + hash('demo').slice(0, 10)
  cfg.sources[old] = cfg.sources.one
  delete cfg.sources.one
  cfg.repos.r.sources = [old]
  assert.equal(namedSources(cfg).repos.r.sources[0], 'codex/demo')
})
test('router observes preference, pool, current quota and success history', () => {
  const { cfg, db, router } = fixture()
  const s = requests.run.parse({ repo: 'r', key: 'k', goal: 'x' })
  const t = { node: { role: 'scout' }, spec: s, upgrades: 0, floor: 0 }
  const update = (source, remaining) =>
    db.updateQuota(cfg.repos.r, cfg.sources[source], {
      origin: 'manual',
      observedAt: Date.now(),
      remaining,
    })
  update('one', 20)
  update('two', 80)
  assert.deepEqual(db.candidates(t, router).keys, ['two', 'one'])
  cfg.sources.one.priority = 1
  assert.equal(db.candidates(t, router).keys[0], 'one')
  cfg.sources.one.priority = 10
  update('one', 80)
  db.exec("insert into attempts values('fake','t',1,'one',1,1,'transport')")
  assert.equal(db.candidates(t, router).keys[0], 'two')
})
test('plan review reuses the writer, reruns consumers and requires a final decision', () => {
  const { db, cfg, submit, admit } = fixture(),
    run = submit()
  const doTask = (name, answer) => {
    const t = db.pending().find((t) => t.node.id === name)
    assert.ok(t, name)
    const j = admit(t)
    assert.ok(j, name)
    let ckptDigest
    if (j.workspace.writer) {
      ckptDigest = hash(stable([j.workspace, '', []]))
      privateDir(dir(j.attempt))
      writeFileSync(join(dir(j.attempt), 'changes'), '[]')
      writeFileSync(
        join(dir(j.attempt), 'checkpoint'),
        JSON.stringify({
          workspace: j.workspace,
          staged: '',
          digest: ckptDigest,
          filesDigest: hash(stable([])),
          files: [],
        }),
      )
    }
    db.finish(
      j,
      {
        answer,
        verified: true,
        checkpoint: ckptDigest,
        verifiedDigest: ckptDigest,
      },
      cfg,
    )
    return j
  }
  doTask(
    'planner',
    '```json\r\n' +
      JSON.stringify({
        nodes: [
          { id: 'impl', role: 'core_coder', access: 'rw', goal: 'fix' },
          { id: 'audit', role: 'strict_auditor', goal: 'check', deps: ['impl'] },
        ],
      }) +
      '\r\n```',
  )
  const writer = doTask('impl', 'patched')
  doTask('audit', 'incomplete')
  doTask(
    'coordinator_review',
    JSON.stringify({
      decision: 'revise',
      summary: 'missing tests',
      fixes: { impl: 'add coverage' },
    }),
  )
  const next = doTask('impl', 'tests added')
  assert.equal(next.task, writer.task)
  assert.equal(next.expected, hash(stable([writer.workspace, '', []])))
  assert.match(next.goal, /add coverage/)
  doTask('audit', 'ok')
  doTask(
    'coordinator_review',
    '\n```\n' +
      JSON.stringify({ decision: 'approve', summary: 'Reviewed and verified.' }) +
      '\n```\n',
  )
  assert.equal(db.query({ run: run.run, after: 0 }).state, 'succeeded')
  assert.equal(db.all(run.run).at(-1).summary, 'Reviewed and verified.')
  assert.equal(db.query({ run: run.run, after: 0 }).summary, 'Reviewed and verified.')
})
test('automatic review is bounded and cannot extend delegation', () => {
  const { db, cfg, submit, admit } = fixture()
  cfg.maxReviewRounds = 0
  const r = submit()
  const finish = (answer) => db.finish(admit(db.pending()[0]), { answer, verified: true }, cfg)
  finish('{"nodes":[{"id":"a","role":"scout","goal":"read"}]}')
  finish('ok')
  finish('{"decision":"revise","summary":"again","fixes":{"a":"again"}}')
  assert.equal(db.all(r.run).at(-1).phase, 'blocked')
})
test('incremental checkpoint excludes ignored caches, handles hardlinks, deletion, symlinks and index-only changes', () => {
  const { cfg } = fixture(),
    work = allocate(cfg.repos.r, 'changes', true)
  const p = (s) => join(work.path, s)
  for (const build of ['node_modules', 'target', '.venv']) mkdirSync(p(build))
  writeFileSync(p('node_modules/cache'), 'x')
  truncateSync(p('node_modules/cache'), 2 ** 31)
  linkSync(p('node_modules/cache'), p('target/cache'))
  assert.equal(snapshot(work).files.length, 0)
  writeFileSync(p('a'), 'indexed')
  git(work.path, 'add', 'a')
  writeFileSync(p('a'), 'old\n')
  rmSync(p('b'))
  writeFileSync(p('new\nname'), 'link content')
  linkSync(p('new\nname'), p('again'))
  symlinkSync('new\nname', p('symbolic'))
  privateDir(dir('changes'))
  const ck = checkpoint({ workspace: work, attempt: 'changes' })
  assert.deepEqual(ck.paths.sort(), ['a', 'again', 'b', 'new\nname', 'symbolic'])
  assert.ok(readdirSync(join(state, 'objects')).length < 5)
  const first = snapshot(work, false).digest
  writeFileSync(p('target/noise'), 'ignored')
  assert.equal(snapshot(work, false).digest, first)
  writeFileSync(p('new\nname'), 'different')
  assert.notEqual(snapshot(work, false).digest, first)
  assert.equal(readlinkSync(p('symbolic')), 'new\nname')
})
test('native tool permissions distinguish Writer from read-only', () => {
  assert.ok(rules(true).some((r) => r.action === 'shell' && r.effect === 'allow'))
  assert.ok(rules(true).some((r) => r.action === 'edit' && r.resource === '/work/*'))
  assert.ok(rules(false).some((r) => r.action === 'shell' && r.effect === 'allow'))
  assert.ok(!rules(false).some((r) => r.action === 'edit' && r.effect === 'allow'))
  assert.deepEqual(JSON.parse(agyArgs({ model: 'test' }, true).at(-1)).permissions.allow, [
    'command(*)',
  ])
  const roPerms = JSON.parse(agyArgs({ model: 'test' }, false).at(-1)).permissions
  assert.ok(roPerms.allow.includes('command(*)'))
  assert.ok(roPerms.deny.includes('write_file(/work/*)'))
  assert.ok(roPerms.deny.includes('read_url(*)'))
  assert.ok(roPerms.deny.includes('search_web'))
  assert.equal(agyArgs({ model: 'test' }, true).includes('--dangerously-skip-permissions'), false)
})
if (process.env.OMEN_SYSTEM_TEST)
  test('credential-free Writer can execute tests, read Git HEAD and use a mounted toolchain', async () => {
    const { cfg } = fixture(),
      tool = join(tmp, 'tool')
    mkdirSync(tool)
    writeFileSync(
      join(tool, 'unit-check'),
      '#!/bin/sh\nset -e\ngit rev-parse HEAD\nnode -p "1+1"\n',
      { mode: 0o755 },
    )
    const repo = repository(cfg, project, ['--write', '--network', '--tool-dir', tool])
    const workspace = allocate(repo, 'testwriter', true)
    const job = {
      workspace,
      repo,
      endpoint: cfg.sources.one,
      attempt: 'writer',
      goal: 'demo',
      timeout: 5000,
    }
    privateDir(dir(job.attempt))
    const cmd =
      'test "$HOME" = /home/omen && test ! -d "$HOME/.codex" && unit-check && echo done > built && git status --short'
    const text = command(job, cmd)
    assert.match(text, new RegExp(git(project, 'rev-parse', 'HEAD')))
    assert.match(text, /built/)
    assert.equal(readFileSync(join(workspace.path, 'built'), 'utf8'), 'done\n')
    assert.equal(existsSync(join(project, 'built')), false)
    const ro = { ...job, workspace: allocate(repo, 'reader', false), attempt: 'reader' }
    privateDir(dir(ro.attempt))
    assert.throws(() => command(ro, 'touch forbidden'))
    assert.equal(existsSync(join(project, 'forbidden')), false)
  })

if (process.env.OMEN_SYSTEM_TEST)
  test('project package scripts, read-only dependency mounts, ignored caches and no host environment', async () => {
    const path = join(tmp, 'node-project')
    mkdirSync(path)
    git(path, 'init')
    writeFileSync(
      join(path, 'package.json'),
      JSON.stringify({ scripts: { test: 'node check.cjs' } }),
    )
    writeFileSync(join(path, '.gitignore'), 'node_modules/\n')
    writeFileSync(
      join(path, 'check.cjs'),
      "const fs=require('fs');require('assert').equal(process.env.OMEN_HOST_SENTINEL,undefined);require('assert').equal(require('demo-lib'),42);console.log('unit tests passed')",
    )
    git(path, 'add', '.')
    git(
      path,
      '-c',
      'user.name=Test',
      '-c',
      'user.email=fixture@example.invalid',
      'commit',
      '-m',
      'fixture',
    )
    mkdirSync(join(path, 'node_modules/demo-lib'), { recursive: true })
    writeFileSync(join(path, 'node_modules/demo-lib/index.js'), 'module.exports=42')
    const { cfg } = fixture()
    const repo = repository(cfg, path, ['--write', '--network'])
    const workspace = allocate(repo, 'package', true)
    const job = {
      workspace,
      repo,
      endpoint: cfg.sources.one,
      attempt: 'package',
      goal: 'npm test',
      timeout: 20000,
    }
    privateDir(dir(job.attempt))
    process.env.OMEN_HOST_SENTINEL = 'fixture'
    const out = command(job, 'npm test && git rev-parse --show-toplevel')
    delete process.env.OMEN_HOST_SENTINEL
    assert.match(out, /unit tests passed/)
    assert.match(out, /\/work/)
    assert.throws(() => command(job, 'touch node_modules/forbidden'))
    assert.equal(snapshot(workspace, false).files.length, 0)
  })
