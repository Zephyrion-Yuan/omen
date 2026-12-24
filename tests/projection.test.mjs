import { test, after } from 'node:test'
import {
  existsSync,
  mkdtempSync,
  realpathSync,
  mkdirSync,
  readFileSync,
  writeFileSync,
  symlinkSync,
  rmSync,
  readdirSync,
  readSync,
} from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { DatabaseSync } from 'node:sqlite'
import assert from 'node:assert/strict'
const tmp = realpathSync(mkdtempSync(join(tmpdir(), 'profile-tests-')))
process.env.XDG_STATE_HOME = join(tmp, 'state')
process.env.XDG_CONFIG_HOME = join(tmp, 'conf')
after(() => rmSync(tmp, { recursive: true, force: true }))
const { profileHome, lockProfile, projectProfile, invalidate } = await import('../dist/profiles.js')
const { proxies, terminal, childEnv, proxyFile, proxyKeys, supervisorEnv } =
  await import('../dist/network.js')
const { parseStatus } = await import('../dist/auth.js')
const { accountArgs } = await import('../dist/sandbox.js')
const { configPath, privateDir, conf } = await import('../dist/paths.js')
const { load } = await import('../dist/registry.js')
const scope = { accountScope: 'shared', path: '/repo' }
const codex = { account: 'default', engine: 'codex' }
test('parallel read locks fence login only during snapshot and reject profile symlinks', async () => {
  const home = profileHome(scope, codex)
  mkdirSync(join(home, '.codex/sessions'), { recursive: true })
  writeFileSync(join(home, '.codex/sessions/old'), 'ignored')
  writeFileSync(join(home, '.codex/config.toml'), 'first')
  const r1 = lockProfile(scope, codex, 0, 'read'),
    r2 = lockProfile(scope, codex, 0, 'read')
  assert.throws(() => lockProfile(scope, codex), /busy/)
  const snapshot = await projectProfile(scope, codex)
  assert.deepEqual(
    snapshot.files.map((f) => f.relative),
    ['.codex/config.toml'],
  )
  r1()
  r2()
  const release = lockProfile(scope, codex)
  writeFileSync(join(home, '.codex/config.toml'), 'replacement')
  invalidate(scope, codex)
  await assert.rejects(projectProfile(scope, codex), /busy/)
  release()
  const buf = Buffer.alloc(5)
  readSync(snapshot.files[0].fd, buf)
  assert.equal(buf.toString(), 'first')
  const next = await projectProfile(scope, codex)
  assert.notEqual(snapshot.generation, next.generation)
  next.close()
  snapshot.close()
  symlinkSync('config.toml', join(home, '.codex/auth.json'))
  await assert.rejects(projectProfile(scope, codex), /Unsafe profile/)
  const agy = { engine: 'agy', account: 'team' }
  const agyHome = profileHome(scope, agy)
  const d = join(agyHome, '.gemini/antigravity-cli')
  mkdirSync(join(d, 'conversations'), { recursive: true })
  mkdirSync(join(d, 'brain'))
  mkdirSync(join(agyHome, '.config/antigravity'), { recursive: true })
  mkdirSync(join(agyHome, '.gemini/config'), { recursive: true })
  const expected = [
    '.gemini/google_accounts.json',
    '.gemini/config/config.json',
    '.config/antigravity/credential-user-scope',
    '.gemini/antigravity-cli/antigravity-oauth-token-unified',
    '.gemini/antigravity-cli/antigravity-oauth-token-unified-session',
    '.gemini/antigravity-cli/settings.json',
  ]
  for (const file of expected) writeFileSync(join(agyHome, file), 'fixture', { mode: 0o600 })
  writeFileSync(join(d, 'conversations/history'), 'private')
  writeFileSync(join(d, 'brain/history'), 'private')
  writeFileSync(join(d, 'history.jsonl'), 'private')
  writeFileSync(join(d, 'antigravity-oauth-token-unified.bak'), 'private')
  const projected = await projectProfile(scope, agy)
  assert.deepEqual(projected.files.map((f) => f.relative).sort(), expected.sort())
  projected.close()
  assert.ok(!existsSync(join(process.env.XDG_STATE_HOME, 'omen/projection')))
  assert.ok(readdirSync(join(process.env.XDG_STATE_HOME, 'omen/projection-cache')).length)
})
test('SQLite snapshot includes WAL, rejects conversation data and discards edits', async () => {
  const e = { account: 'default', engine: 'opencode' }
  const d = join(profileHome(scope, e), '.local/share/opencode')
  mkdirSync(d, { recursive: true })
  const db = new DatabaseSync(join(d, 'opencode.db'))
  try {
    db.exec(
      'PRAGMA journal_mode=WAL;CREATE TABLE session_v2(id);CREATE TABLE configs(id);INSERT INTO configs VALUES(9)',
    )
    const snap = await projectProfile(scope, e)
    const path = join(tmp, 'copy.db')
    writeFileSync(path, readFileSync(snap.files[0].fd))
    snap.close()
    const copy = new DatabaseSync(path)
    assert.equal(copy.prepare('SELECT id FROM configs').get().id, 9)
    copy.exec('update configs set id=10')
    copy.close()
    assert.equal(db.prepare('SELECT id FROM configs').get().id, 9)
    db.exec('INSERT INTO session_v2 VALUES(1)')
    await assert.rejects(projectProfile(scope, e), /login-only/)
  } finally {
    db.close()
  }
})
test('proxy allowlist, case merging, TERM sanitization, clean offline launch', () => {
  const values = {
    PATH: '/usr/bin',
    unrelated: 'bad',
    http_proxy: 'http://proxy',
    HTTPS_PROXY: 'https://proxy',
    all_proxy: 'socks5://proxy',
    no_proxy: 'one, two',
    NO_PROXY: 'two,three',
  }
  const e = proxies(values)
  assert.equal(e.no_proxy, 'one,two,three,127.0.0.1,localhost,::1')
  assert.equal(e.NO_PROXY, e.no_proxy)
  assert.equal(childEnv(true, values).unrelated, undefined)
  assert.deepEqual(childEnv(false, values), { PATH: values.PATH })
  for (const k of proxyKeys) {
    assert.throws(() => proxies({ [k]: 'a\nb' }), /Unsafe/)
    assert.throws(() => proxies({ [k]: 'a\u0000b' }), /Unsafe/)
  }
  assert.ok(!proxyKeys.some((k) => k in supervisorEnv(false)))
  assert.equal(terminal('xterm+rgb'), 'xterm+rgb')
  assert.equal(terminal('dumb'), 'xterm-256color')
  assert.equal(terminal('a\nb'), 'xterm-256color')
  assert.doesNotMatch(proxyFile(values), /unrelated/)
  const login = accountArgs(scope, codex, ['login'], { interactive: true })
  const probe = accountArgs(scope, codex, ['login', 'status'], { online: false })
  assert.ok(!login.includes('--new-session') && probe.includes('--new-session'))
  assert.ok(
    probe.includes('dumb') && probe.includes('--clearenv') && !probe.includes('--share-net'),
  )
})
test('status never equates an empty OpenCode list with authorization', () => {
  assert.equal(parseStatus('opencode', 0, '[]', ''), 'signed_out')
  assert.equal(
    parseStatus('opencode', 0, '[{"integrationID":"google-ai-plan"}]', '', 'google-ai-plan'),
    'configured',
  )
  assert.equal(
    parseStatus('opencode', 0, '[{"integrationID":"other"}]', '', 'google-ai-plan'),
    'signed_out',
  )
  assert.equal(parseStatus('opencode', 0, 'not JSON', ''), 'unknown')
  assert.equal(parseStatus('codex', 1, '', 'Not logged in'), 'signed_out')
  assert.equal(parseStatus('agy', 1, '', 'not signed in'), 'signed_out')
  assert.equal(parseStatus('agy', 1, '', 'bwrap unavailable'), 'unknown')
})
test('Agy distinguishes a failed verification from a missing login', () => {
  const denied =
    'Error: could not verify saved credentials: Post "https://oauth2.googleapis.com/token": dial tcp: lookup oauth2.googleapis.com on [::1]:53: read udp: connection refused'
  assert.equal(parseStatus('agy', 1, '', denied), 'unverified')
  assert.equal(parseStatus('agy', 1, denied + ' (not signed in)', ''), 'unverified')
  assert.equal(parseStatus('agy', 1, '', 'Error: not signed in; run login'), 'signed_out')
  assert.equal(parseStatus('agy', 0, 'signed in', ''), 'signed_in')
  assert.equal(parseStatus('codex', 1, '', denied), 'unknown')
})
test('obsolete global scope reports a migration action', () => {
  privateDir(conf)
  writeFileSync(configPath, JSON.stringify({ repos: { demo: { accountScope: 'global' } } }))
  assert.throws(() => load(), /demo.*shared.*isolated/)
})
