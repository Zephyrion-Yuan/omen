import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { execFileSync, spawnSync } from 'node:child_process'
import { environmentFileDirective } from '../dist/network.js'

test('EnvironmentFile uses a literal absolute path with escaped specifiers', () => {
  assert.equal(
    environmentFileDirective('/tmp/omen/proxy.env'),
    'EnvironmentFile=/tmp/omen/proxy.env',
  )
  assert.equal(
    environmentFileDirective('/tmp/%u/%/proxy.env'),
    'EnvironmentFile=/tmp/%%u/%%/proxy.env',
  )
  for (const path of [
    'relative',
    '"/tmp/p"',
    '/tmp/with space',
    '/tmp/a\tb',
    '/tmp/\r',
    '/tmp/\n',
    '/tmp/a\0',
    '/tmp/\x7f',
    '/tmp/*',
  ]) {
    assert.throws(() => environmentFileDirective(path), /EnvironmentFile/)
  }
})

function generateUnit(t) {
  const root = mkdtempSync(join(tmpdir(), 'omen-unit-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  // The CLI runs the real generator. Only the service manager is replaced.
  writeFileSync(join(root, 'systemctl'), '#!/bin/sh\nexit 0\n', { mode: 0o700 })
  const cfg = join(root, 'cfg')
  execFileSync(process.execPath, ['dist/cli.js', 'init', '--offline'], {
    env: {
      HOME: root,
      PATH: root,
      XDG_CONFIG_HOME: cfg,
      XDG_STATE_HOME: join(root, 'state'),
      http_proxy: 'http://127.0.0.1:1',
    },
    stdio: 'pipe',
  })
  return { unit: join(cfg, 'systemd/user/omend.service'), envFile: join(cfg, 'omen/proxy.env') }
}

test(
  'init writes the actual proxy file without quotes in the generated unit',
  { skip: process.platform !== 'linux' },
  (t) => {
    const { unit, envFile } = generateUnit(t)
    const body = readFileSync(unit, 'utf8')
    assert.deepEqual(
      body.split('\n').filter((s) => s.startsWith('EnvironmentFile=')),
      ['EnvironmentFile=' + envFile],
    )
    assert.equal(statSync(envFile).mode & 0o777, 0o600)
    assert.doesNotMatch(body, /127\.0\.0\.1:1/)
    assert.match(readFileSync(envFile, 'utf8'), /^http_proxy="http:\/\/127\.0\.0\.1:1"$/m)
  },
)

test(
  'init --preserve-proxy keeps existing proxy.env and still creates it when absent',
  { skip: process.platform !== 'linux' },
  (t) => {
    const root = mkdtempSync(join(tmpdir(), 'omen-unit-preserve-'))
    t.after(() => rmSync(root, { recursive: true, force: true }))
    writeFileSync(join(root, 'systemctl'), '#!/bin/sh\nexit 0\n', { mode: 0o700 })
    const cfg = join(root, 'cfg')
    const state = join(root, 'state')
    const envFile = join(cfg, 'omen/proxy.env')
    // 1. Fresh install with --preserve-proxy still creates proxy.env so EnvironmentFile exists
    execFileSync(process.execPath, ['dist/cli.js', 'init', '--offline', '--preserve-proxy'], {
      env: {
        HOME: root,
        PATH: root,
        XDG_CONFIG_HOME: cfg,
        XDG_STATE_HOME: state,
        http_proxy: 'http://127.0.0.1:7890',
      },
      stdio: 'pipe',
    })
    assert.match(readFileSync(envFile, 'utf8'), /^http_proxy="http:\/\/127\.0\.0\.1:7890"$/m)
    // 2. Subsequent upgrade in clean shell (no proxy env) preserves existing proxy.env verbatim
    execFileSync(process.execPath, ['dist/cli.js', 'init', '--offline', '--preserve-proxy'], {
      env: {
        HOME: root,
        PATH: root,
        XDG_CONFIG_HOME: cfg,
        XDG_STATE_HOME: state,
      },
      stdio: 'pipe',
    })
    assert.match(readFileSync(envFile, 'utf8'), /^http_proxy="http:\/\/127\.0\.0\.1:7890"$/m)
  },
)

if (process.env.OMEN_SYSTEM_TEST && process.env.OMEN_SUPERVISION !== 'process') {
  test('a temporary service loads proxy.env and the loopback exceptions', (t) => {
    const { unit } = generateUnit(t)
    const directive = readFileSync(unit, 'utf8')
      .split('\n')
      .find((line) => line.startsWith('EnvironmentFile='))
    assert.ok(directive)
    const probe = execFileSync(
      'systemd-run',
      [
        '--user',
        '--collect',
        '--wait',
        '--pipe',
        '--quiet',
        '--property=' + directive,
        process.execPath,
        '-e',
        "const e=process.env; process.stdout.write(String(e.http_proxy==='http://127.0.0.1:1' && e.NO_PROXY==='127.0.0.1,localhost,::1' && e.no_proxy===e.NO_PROXY))",
      ],
      { encoding: 'utf8', timeout: 15000 },
    )
    assert.equal(probe, 'true')
  })
  test('systemd-analyze --user verify accepts the generated EnvironmentFile directive', (t) => {
    const { unit } = generateUnit(t)
    const result = spawnSync('systemd-analyze', ['--user', 'verify', unit], {
      encoding: 'utf8',
      timeout: 15000,
      env: { ...process.env, LC_ALL: 'C' },
    })
    if (result.error?.code === 'ENOENT') return t.skip('systemd-analyze unavailable')
    assert.ifError(result.error)
    const diagnostics = result.stdout + result.stderr
    assert.equal(result.status, 0, diagnostics)
    // systemd 255 may exit successfully even when an invalid directive was ignored.
    assert.doesNotMatch(diagnostics, /EnvironmentFile|proxy\.env|path is not absolute/i)
  })
}
