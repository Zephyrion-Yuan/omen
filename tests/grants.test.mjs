import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import {
  mkdtempSync,
  realpathSync,
  mkdirSync,
  rmSync,
  symlinkSync,
  writeFileSync,
  copyFileSync,
  chmodSync,
  existsSync,
} from 'node:fs'
import { execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { initial } from '../dist/registry.js'
import { resolveProject } from '../dist/auto.js'
import { resolveFacts } from '../dist/facts.js'
import { endpoint } from '../dist/types.js'
import { repository } from '../dist/project.js'
const tmp = realpathSync(mkdtempSync(join(tmpdir(), 'omen-grants-')))
after(() => rmSync(tmp, { recursive: true, force: true }))
const root = join(tmp, 'projects')
const git = (path) => {
  mkdirSync(path, { recursive: true })
  execFileSync('git', ['init', '-q', path])
  execFileSync('git', [
    '-C',
    path,
    '-c',
    'user.name=test',
    '-c',
    'user.email=test@example.org',
    'commit',
    '--quiet',
    '-m',
    'base',
    '--allow-empty',
  ])
  return path
}
const repo = git(join(root, 'example_repo'))
const sub = join(repo, 'src')
mkdirSync(sub)
const outside = git(join(tmp, 'elsewhere'))
const cfg = initial()
cfg.sources.fixture = endpoint.parse({
  engine: 'agy',
  provider: 'fixture',
  model: 'demo',
  enabled: true,
  pool: 'astra',
  tier: 4,
  caps: ['read'],
  groups: ['test'],
})
cfg.autoGrant = { roots: [root], sources: ['fixture'], network: false, write: true, byName: false }
test('automatic grants are scoped to the calling project, including WebCodex aliases', () => {
  for (const key of ['current', '.', 'example_repo', 'agent:runner:example-repo-ab012345']) {
    const binding = resolveProject(cfg, key, sub, 'rw')
    assert.equal(binding.repo.path, repo)
    assert.equal(binding.key, 'example_repo')
    assert.equal(binding.repo.write, true)
    assert.equal(binding.repo.network, false)
  }
  assert.deepEqual(cfg.repos, {})
  symlinkSync(outside, join(root, 'outside'))
  for (const cwd of [root, outside, join(root, 'outside'), undefined])
    assert.throws(() => resolveProject(cfg, 'current', cwd, 'ro'))
  assert.throws(() => resolveProject(cfg, 'example_repo', outside, 'rw'))
})
test('manual grants pin the access ceiling even under a different name', () => {
  const c = structuredClone(cfg)
  c.repos.alias = repository(cfg, repo, ['fixture'])
  assert.throws(() => resolveProject(c, 'current', sub, 'rw'), /REPO_READ_ONLY/)
  assert.throws(() => resolveProject(c, 'example_repo', repo, 'rw'), /REPO_READ_ONLY/)
  assert.equal(resolveProject(c, 'current', sub, 'ro').key, 'alias')
})
test('unambiguous named matching is opt-in and non-Git writers get a lease', () => {
  const c = structuredClone(cfg)
  c.autoGrant.byName = true
  const plain = join(root, 'plain')
  mkdirSync(plain)
  assert.equal(resolveProject(c, 'current', plain, 'ro').repo.write, true)
  const plainGrant = resolveProject(c, 'current', plain, 'rw').repo
  assert.deepEqual(plainGrant.verify, [])
  assert.equal(resolveFacts(plainGrant, true).verifyKind, 'integrity')
  assert.equal(resolveProject(c, 'example_repo', outside, 'rw').key, 'example_repo')
  git(join(root, 'group', 'example-repo'))
  assert.throws(() => resolveProject(c, 'example_repo', outside, 'rw'), /REPO_AMBIGUOUS/)
})
test('non-Git named course project follows the configured access ceiling', () => {
  const c = structuredClone(cfg)
  c.autoGrant.byName = true
  const course = join(root, 'cs336-learn')
  mkdirSync(course)
  assert.throws(() => resolveProject(c, 'cs336-learn', outside, 'ro'), /REPO_NOT_REGISTERED/)
  writeFileSync(join(course, '.gitignore'), 'cache/')
  const entry = resolveProject(c, 'cs336-learn', outside, 'ro')
  assert.equal(entry.repo.path, course)
  assert.equal(entry.repo.write, true)
  const old = structuredClone(c)
  old.repos[entry.key] = { ...entry.repo, write: false, verify: [] }
  assert.equal(resolveProject(old, entry.key, outside, 'rw').repo.write, true)
  c.autoGrant.write = false
  assert.throws(() => resolveProject(c, 'cs336-learn', outside, 'rw'), /REPO_READ_ONLY/)
  c.repos[entry.key] = entry.repo
  rmSync(join(course, '.gitignore'))
  assert.equal(resolveProject(c, 'cs336-learn', outside, 'ro').register, false)
  c.autoGrant.byName = false
  assert.throws(() => resolveProject(c, 'cs336-learn', outside, 'ro'), /REPO_CWD_MISMATCH/)
})
test('HOME is an authorization boundary, never itself a workspace', () => {
  const c = structuredClone(cfg)
  c.autoGrant.byName = true
  assert.throws(() => resolveProject(c, 'current', root, 'ro'))
  assert.throws(() => resolveProject(c, outside, repo, 'rw'))
  assert.equal(resolveProject(c, repo, outside, 'rw').key, 'example_repo')
  const nested = git(join(root, 'nested', 'level', 'firmware'))
  assert.equal(resolveProject(c, 'firmware', root, 'rw').repo.path, nested)
  const hidden = git(join(root, '.private', 'secrets'))
  assert.throws(() => resolveProject(c, 'current', hidden, 'ro'))
})
test('CLI preflight, first run and revocation hit the live daemon without restart', async (t) => {
  const env = {
    ...process.env,
    XDG_STATE_HOME: join(tmp, 'state'),
    XDG_CONFIG_HOME: join(tmp, 'conf'),
    PATH: tmp + ':' + process.env.PATH,
  }
  delete env.OMEN_SOCKET
  copyFileSync('tests/fixtures/codex', join(tmp, 'codex'))
  chmodSync(join(tmp, 'codex'), 0o700)
  copyFileSync('tests/fixtures/agy', join(tmp, 'agy'))
  chmodSync(join(tmp, 'agy'), 0o700)
  const cli = (...args) =>
    JSON.parse(
      execFileSync(process.execPath, [resolve('dist/cli.js'), ...args], {
        cwd: sub,
        env,
        encoding: 'utf8',
      }),
    )
  cli('init', '--offline', '--no-service')
  writeFileSync(
    join(tmp, 'conf/omen/models.jsonc'),
    JSON.stringify({
      ...cfg,
      autoGrant: undefined,
      sources: { fixture: { ...cfg.sources.fixture, engine: 'codex' } },
    }),
  )
  const p = spawn(process.execPath, ['dist/daemon.js'], {
    env,
    stdio: ['ignore', 'pipe', 'inherit'],
  })
  t.after(() => p.kill())
  await once(p.stdout, 'data')
  cli('auto', root, '--write', 'fixture')
  const check = cli('roster', '{"op":"check","repo":"current","access":"rw"}')
  assert.equal(check.registered, false)
  assert.equal(check.repo, 'example_repo')
  assert.deepEqual(cli('repo'), [])
  if (process.env.OMEN_SYSTEM_TEST) {
    const run = cli(
      'run',
      JSON.stringify({
        key: 'same',
        repo: 'current',
        goal: 'auto write check',
        access: 'rw',
        role: 'scout',
        waitMs: 12000,
      }),
    )
    assert.equal(run.state, 'succeeded', JSON.stringify(run))
    assert.equal(cli('repo')[0].repo, 'example_repo')
    const view = cli('wait', JSON.stringify({ run: run.run }))
    const tree = join(env.XDG_STATE_HOME, 'omen/worktrees', view.ready[0].task)
    assert.ok(existsSync(join(tree, '.git')))
    assert.notEqual(tree, repo)
    assert.equal(
      cli(
        'run',
        JSON.stringify({
          key: 'same',
          repo: 'example_repo',
          goal: 'auto write check',
          role: 'scout',
          access: 'rw',
          waitMs: 12000,
        }),
      ).run,
      run.run,
    )
  }
  cli('auto', 'off')
  assert.equal(cli('auto').enabled, false)
  assert.deepEqual(cli('repo'), [])
})
