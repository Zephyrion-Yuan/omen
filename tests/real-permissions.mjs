import { mkdtempSync, rmSync, mkdirSync, writeFileSync, symlinkSync, existsSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { join, resolve } from 'node:path'
import { tmpdir } from 'node:os'
import assert from 'node:assert/strict'
const root = mkdtempSync(join(tmpdir(), 'omen-native-check-'))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'cfg')
const { sandbox, journal } = await import('../dist/sandbox.js')
const { allocate } = await import('../dist/work.js')
const { privateDir, dir, state } = await import('../dist/paths.js')
assert.equal(state, join(root, 'state', 'omen'))
const { readerProfile } = await import('../dist/policy.js')
const { agyArgs } = await import('../dist/adapters/engines.js')
const repo = {
  path: join(root, 'repo'),
  write: true,
  network: false,
  verify: ['true'],
  deps: ['node_modules'],
}
const git = (...args) =>
  execFileSync(
    'git',
    [
      '-C',
      repo.path,
      '-c',
      'user.name=fixture',
      '-c',
      'user.email=demo@example.org',
      '-c',
      'core.hooksPath=/dev/null',
      ...args,
    ],
    { stdio: 'pipe' },
  )
let n = 0
function launch(writer, engine, cmd, extra = []) {
  const attempt = 'fixture' + ++n
  privateDir(dir(attempt))
  const job = {
    attempt,
    repo,
    endpoint: { engine, account: 'default' },
    workspace: allocate(repo, attempt, writer),
  }
  const args = sandbox(job, false)
  return execFileSync('bwrap', [...args.slice(0, args.indexOf('--')), ...extra, '--', ...cmd], {
    encoding: 'utf8',
    timeout: 42000,
    env: { PATH: process.env.PATH },
    stdio: ['ignore', 'pipe', 'inherit'],
  })
}
try {
  mkdirSync(repo.path)
  const fixture = resolve('tests/fixtures/opencode-loopback.mjs')
  for (const kind of ['none', 'broken-file', 'broken-dir', 'broken-symlink', 'unborn']) {
    const dot = join(repo.path, '.git')
    if (kind === 'broken-file') writeFileSync(dot, 'not a gitdir')
    if (kind === 'broken-dir') {
      mkdirSync(dot)
      writeFileSync(join(dot, 'sentinel'), 'not visible')
    }
    if (kind === 'broken-symlink') symlinkSync('/does-not-exist', dot)
    if (kind === 'unborn') git('init', '-q')
    writeFileSync(join(repo.path, 'note.txt'), 'hello\n')
    assert.equal(
      launch(false, 'codex', [
        '/bin/sh',
        '-ec',
        'test ! -s .git/HEAD; test ! -f .git/sentinel; cat note.txt',
      ]).trim(),
      'hello',
    )
    if (kind !== 'unborn') rmSync(dot, { force: true, recursive: true })
  }
  for (const m of [
    'package.json',
    'pyproject.toml',
    'bun.lock',
    'Cargo.toml',
    'go.mod',
    'pnpm-lock.yaml',
  ])
    writeFileSync(join(repo.path, m), m === 'package.json' ? '{}' : '')
  git('add', 'note.txt')
  git('commit', '-qm', 'fixture')
  writeFileSync(join(repo.path, 'note.txt'), 'hello changed\n')
  mkdirSync(join(repo.path, 'node_modules'))
  console.log(
    'Tool versions',
    launch(true, 'codex', [
      '/bin/sh',
      '-ec',
      'for tool in node npm uv bun cargo rustc go pnpm; do if command -v "$tool" >/dev/null; then echo "$tool $("$tool" --version 2>&1 | head -1)"; fi; done',
    ]).trim(),
  )
  // Dependency-free shims exercise Go sysroot projection and a pnpm entry point
  // even on a host where neither package manager is installed.
  const originalPath = process.env.PATH
  const toolBin = join(root, 'sdk/bin')
  mkdirSync(toolBin, { recursive: true })
  mkdirSync(join(root, 'sdk/src/runtime'), { recursive: true })
  writeFileSync(
    join(toolBin, 'go'),
    '#!/bin/sh\ntest -d ' + join(root, 'sdk/src/runtime') + ' && echo go-fixture',
    { mode: 0o755 },
  )
  const pnpm = join(root, 'tools/bin')
  mkdirSync(pnpm, { recursive: true })
  writeFileSync(join(pnpm, 'pnpm'), '#!/bin/sh\necho pnpm-fixture', { mode: 0o755 })
  writeFileSync(join(pnpm, 'private'), 'unrelated')
  try {
    process.env.PATH = toolBin + ':' + pnpm + ':' + originalPath
    assert.equal(
      launch(true, 'codex', [
        '/bin/sh',
        '-ec',
        'go; pnpm; test ! -f ' + join(pnpm, 'private'),
      ]).trim(),
      'go-fixture\npnpm-fixture',
    )
  } finally {
    process.env.PATH = originalPath
  }
  const gitChecks =
    'test -z "$GIT_DIR$GIT_WORK_TREE"; test "$GIT_OPTIONAL_LOCKS" = 0; test "$GIT_CONFIG_GLOBAL" = /dev/null; test "$GIT_CONFIG_NOSYSTEM" = 1; for dir in "$XDG_CACHE_HOME" "$npm_config_cache" "$PIP_CACHE_DIR" "$UV_CACHE_DIR" "$GOCACHE" "$GOMODCACHE" "$TMPDIR" "$CARGO_TARGET_DIR"; do touch "$dir/write-check"; done; git status --short; git diff --stat;git log -2 --oneline; test -d "$TMPDIR" && touch "$TMPDIR/tmp"; git init -q /tmp/testrepo; git -C /tmp/testrepo -c user.name=T -c user.email=test@example.org commit --allow-empty -qm ok'
  // Check temporary repositories in verification contexts, independently of Reader command policy.
  for (const writer of [false, true]) {
    const attempt = 'verify' + ++n
    privateDir(dir(attempt))
    const job = {
      attempt,
      repo: { ...repo, verify: ['/bin/sh', '-ec', gitChecks] },
      endpoint: { engine: 'codex' },
      workspace: allocate(repo, attempt, writer),
    }
    const text = execFileSync('bwrap', sandbox(job, true), { encoding: 'utf8' })
    assert.match(text, /fixture/)
    if (!writer) assert.match(text, /note.txt/)
  }
  assert.equal(
    launch(false, 'codex', [
      '/bin/sh',
      '-ec',
      'test ! -d node_modules/.cache; rg hello note.txt',
    ]).trim(),
    'hello changed',
  )
  mkdirSync(join(repo.path, 'node_modules', '.cache'))
  for (const writer of [false, true]) {
    const cmd = ['/opt/omen-bin/node', '/tmp/oc-test.mjs', writer ? 'writer' : 'reader']
    const report = launch(writer, 'opencode', cmd, ['--ro-bind', fixture, '/tmp/oc-test.mjs'])
    for (const line of report.trim().split('\n')) {
      if (!line.startsWith('TRACE ')) {
        console.log(line)
        continue
      }
      const obs = journal({
        attempt: 'fixture' + n,
        workspace: { writer },
        repo: { network: true },
      })
      const events = JSON.parse(line.slice(6))
      assert.ok(events.length)
      for (const frame of events) {
        obs(frame)
        assert.equal(obs.possiblyExternal, false, JSON.stringify(frame).slice(0, 500))
      }
    }
    const cfg = writer
      ? ['-c', 'sandbox_mode="workspace-write"']
      : [
          '-c',
          'permissions.omen-reader.extends=":read-only"',
          '-c',
          'permissions.omen-reader.filesystem={' +
            Object.keys(readerProfile.permissions['omen-reader'].filesystem)
              .map((p) => JSON.stringify(p) + '="write"')
              .join(',') +
            '}',
          '-P',
          'omen-reader',
        ]
    const action = writer
      ? "apply_patch <<'PATCH'\n*** Begin Patch\n*** Update File: note.txt\n@@\n-hello changed\n+changed\n*** End Patch\nPATCH\ngrep -q changed note.txt"
      : 'if touch note.txt 2>/dev/null; then exit 1; fi; git status --short'
    launch(writer, 'codex', [
      '/opt/engine',
      'sandbox',
      ...cfg,
      '--',
      '/bin/sh',
      '-ec',
      'touch "$TMPDIR/cache" "$CARGO_TARGET_DIR/x" "$PIP_CACHE_DIR/x" "$UV_CACHE_DIR/x"; ' + action,
    ])
    launch(writer, 'codex', [
      '/bin/sh',
      '-ec',
      'touch node_modules/.cache/temporary && test ! -w node_modules',
    ])
  }
  assert.ok(!existsSync(join(repo.path, 'node_modules/.cache/temporary')))
  for (const writer of [false, true]) {
    const args = agyArgs({ model: 'offline' }, writer)
    const text = launch(writer, 'agy', [
      '/bin/sh',
      '-ec',
      'bwrap --unshare-all --ro-bind /usr /usr --symlink usr/lib lib --symlink usr/lib64 lib64 /usr/bin/true; echo \'{"event":"user","message":{"content":"offline"}}\' | /opt/engine "$@" 2>/dev/null || true',
      'probe',
      ...args,
    ])
    assert.match(text, /authentication failed or timed out|authentication required/i)
  }
  console.log(
    'Git mounts/temporary repos, cache overlays, nested Codex profiles, real apply_patch, Agy offline argument checks OK',
  )
} finally {
  rmSync(root, { recursive: true, force: true })
}
