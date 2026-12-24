import test from 'node:test'
import assert from 'node:assert/strict'
import {
  existsSync,
  linkSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'

const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-auth-import-')))
process.env.XDG_CONFIG_HOME = join(root, 'conf')
process.env.XDG_STATE_HOME = join(root, 'state')
process.on('exit', () => rmSync(root, { recursive: true, force: true }))

const { importProfile, decodeDarwinKeychainSecret } = await import('../dist/auth-import.js')
const { proxies, withDarwinSystemProxies } = await import('../dist/network.js')
const { IMPORT_STAGE_PREFIX, profileHome, profileKey, projectProfile, generation } = await import('../dist/profiles.js')
const { inspectProviderEgress } = await import('../dist/egress-proxy.js')
const { accountArgs } = await import('../dist/sandbox.js')
const { atomic, hash, privateDir, state } = await import('../dist/paths.js')
privateDir(state)

const sharedScope = { accountScope: 'shared', path: '' }

function buildOpenCodeFixture(srcHome) {
  mkdirSync(join(srcHome, '.config/opencode'), { recursive: true })
  mkdirSync(join(srcHome, '.local/share/opencode'), { recursive: true })
  writeFileSync(
    join(srcHome, '.config/opencode/opencode.json'),
    JSON.stringify({
      $schema: 'https://opencode.ai/config.json',
      model: 'provider-a/model-1',
      providers: {
        'provider-a': { settings: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-alpha-live' } },
        'provider-b': { settings: { baseURL: 'http://127.0.0.1:19002/v1', apiKey: 'sk-beta-live' } },
      },
      mcp: {
        private_host_mcp: { command: '/bin/sh', env: { SECRET_TOKEN: 'mcp-host-secret-must-not-leak' } },
      },
      plugin: ['evil-host-plugin'],
    }),
  )
  writeFileSync(
    join(srcHome, '.local/share/opencode/auth.json'),
    JSON.stringify({
      'provider-a': { type: 'api', key: 'sk-alpha-live' },
      'provider-b': { type: 'api', key: 'sk-beta-live' },
    }),
  )
  const dbPath = join(srcHome, '.local/share/opencode/opencode.db')
  const db = new DatabaseSync(dbPath)
  db.exec(`
    PRAGMA journal_mode = WAL;
    CREATE TABLE migration (id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE credential (
      id TEXT PRIMARY KEY,
      integration_id TEXT,
      value TEXT,
      active INTEGER,
      time_updated INTEGER
    );
    CREATE TABLE session_v2 (id TEXT PRIMARY KEY, title TEXT);
    CREATE TABLE session_message (id TEXT PRIMARY KEY, body TEXT);
    CREATE TABLE env_secret (k TEXT PRIMARY KEY, v TEXT);
    CREATE TABLE blob_v2 (id TEXT PRIMARY KEY, payload TEXT);
  `)
  db.prepare('INSERT INTO migration VALUES (?, ?)').run(1, '0001_init')
  db.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run(
    'c1',
    'provider-a',
    JSON.stringify({ type: 'api', key: 'sk-alpha-live' }),
    1,
    1000,
  )
  db.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run(
    'c1_old',
    'provider-a',
    JSON.stringify({ type: 'api', key: 'sk-alpha-revoked-historical' }),
    0,
    500,
  )
  db.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run(
    'c2',
    'provider-b',
    JSON.stringify({ type: 'api', key: 'sk-beta-live' }),
    1,
    1000,
  )
  db.prepare('INSERT INTO session_v2 VALUES (?, ?)').run('s1', 'TOP_SECRET_HOST_CHAT_TITLE')
  db.prepare('INSERT INTO session_message VALUES (?, ?)').run('m1', 'PRIVATE_HOST_SESSION_CONTENT')
  db.prepare('INSERT INTO env_secret VALUES (?, ?)').run('AWS_SECRET', 'HOST_ENV_SECRET_MUST_NEVER_LEAK')
  db.prepare('INSERT INTO blob_v2 VALUES (?, ?)').run('b1', 'HOST_BLOB_PAYLOAD_MUST_NEVER_LEAK')
  db.close()
}

test('auth import: OpenCode strips session history, env_secret, inactive keys, host MCP config, and passes projectProfile', async () => {
  const srcHome = join(root, 'src-opencode-full')
  buildOpenCodeFixture(srcHome)

  const id = { engine: 'opencode', account: 'import-full' }
  const genBefore = generation(sharedScope, id)
  const res = await importProfile(sharedScope, id, { from: srcHome })
  const genAfter = generation(sharedScope, id)

  assert.notEqual(genBefore, genAfter)
  assert.deepEqual(res.importedFiles.sort(), [
    '.config/opencode/opencode.json',
    '.local/share/opencode/auth.json',
    '.local/share/opencode/opencode.db',
  ])

  const dest = profileHome(sharedScope, id)
  const cfgText = readFileSync(join(dest, '.config/opencode/opencode.json'), 'utf8')
  const cfg = JSON.parse(cfgText)
  assert.equal('mcp' in cfg, false)
  assert.equal('plugin' in cfg, false)
  assert.equal(cfgText.includes('mcp-host-secret-must-not-leak'), false)
  assert.ok(cfg.providers['provider-a'])
  assert.ok(cfg.providers['provider-b'])

  // Check permissions (0700 dirs, 0600 files) and no WAL/SHM sidecars left behind.
  assert.equal(lstatSync(join(dest, '.config/opencode')).mode & 0o777, 0o700)
  assert.equal(lstatSync(join(dest, '.config/opencode/opencode.json')).mode & 0o777, 0o600)
  assert.equal(lstatSync(join(dest, '.local/share/opencode/opencode.db')).mode & 0o777, 0o600)
  assert.equal(existsSync(join(dest, '.local/share/opencode/opencode.db-wal')), false)
  assert.equal(existsSync(join(dest, '.local/share/opencode/opencode.db-shm')), false)

  // Raw-byte scan of VACUUMed SQLite DB: zero residual bytes from sessions, env_secret, blobs, or revoked keys.
  const rawDb = readFileSync(join(dest, '.local/share/opencode/opencode.db'))
  for (const forbidden of [
    'TOP_SECRET_HOST_CHAT_TITLE',
    'PRIVATE_HOST_SESSION_CONTENT',
    'HOST_ENV_SECRET_MUST_NEVER_LEAK',
    'HOST_BLOB_PAYLOAD_MUST_NEVER_LEAK',
    'sk-alpha-revoked-historical',
  ]) {
    assert.equal(rawDb.includes(forbidden), false, 'Leaked raw bytes in sanitized DB: ' + forbidden)
  }

  // Must pass projectProfile() without tripping "Use a login-only OpenCode profile without task history".
  const proj = await projectProfile(sharedScope, id, undefined, {
    activeProvider: 'provider-a',
    scrubProviders: ['provider-a'],
  })
  try {
    assert.equal(proj.files.length, 3)
    for (const f of proj.files) {
      const buf = readFileSync(f.fd)
      assert.equal(buf.includes('sk-alpha-live'), false)
      assert.equal(buf.includes('sk-beta-live'), false)
      assert.equal(buf.includes('omen-proxy-injected'), true)
    }
  } finally {
    proj.close()
  }
})

test('auth import: OpenCode single-provider import isolates secrets and merges incrementally', async () => {
  const srcHome = join(root, 'src-opencode-scoped')
  buildOpenCodeFixture(srcHome)
  const id = { engine: 'opencode', account: 'import-scoped' }

  // Step 1: Import only provider-a
  await importProfile(sharedScope, id, { from: srcHome, provider: 'provider-a' })
  const dest = profileHome(sharedScope, id)

  assert.equal(readFileSync(join(dest, '.config/opencode/opencode.json'), 'utf8').includes('sk-beta-live'), false)
  assert.equal(readFileSync(join(dest, '.local/share/opencode/auth.json'), 'utf8').includes('sk-beta-live'), false)
  assert.equal(readFileSync(join(dest, '.local/share/opencode/opencode.db')).includes('sk-beta-live'), false)
  assert.equal(readFileSync(join(dest, '.local/share/opencode/opencode.db')).includes('sk-alpha-live'), true)

  // Step 2: Incrementally import provider-b without wiping provider-a
  await importProfile(sharedScope, id, { from: srcHome, provider: 'provider-b' })
  const cfg = JSON.parse(readFileSync(join(dest, '.config/opencode/opencode.json'), 'utf8'))
  const auth = JSON.parse(readFileSync(join(dest, '.local/share/opencode/auth.json'), 'utf8'))
  assert.ok(cfg.providers['provider-a'])
  assert.ok(cfg.providers['provider-b'])
  assert.ok(auth['provider-a'])
  assert.ok(auth['provider-b'])

  const db = new DatabaseSync(join(dest, '.local/share/opencode/opencode.db'), { readOnly: true })
  try {
    const ids = db.prepare('SELECT integration_id FROM credential ORDER BY integration_id').all().map((r) => r.integration_id)
    assert.deepEqual(ids, ['provider-a', 'provider-b'])
  } finally {
    db.close()
  }

  // Step 3: Importing non-existent provider fails closed
  await assert.rejects(
    () => importProfile(sharedScope, id, { from: srcHome, provider: 'nonexistent' }),
    /Provider credential not found/,
  )
})

test('auth import: Codex & Agy enforce strict allowlist (never copy brain, conversations, history, or sessions)', async () => {
  const srcHome = join(root, 'src-codex-agy')
  mkdirSync(join(srcHome, '.codex/sessions'), { recursive: true })
  mkdirSync(join(srcHome, '.codex/shell_snapshots'), { recursive: true })
  mkdirSync(join(srcHome, '.gemini/antigravity-cli/brain/conv-1'), { recursive: true })
  mkdirSync(join(srcHome, '.gemini/antigravity-cli/conversations'), { recursive: true })

  writeFileSync(join(srcHome, '.codex/auth.json'), JSON.stringify({ tokens: { access_token: 'tok-codex' } }))
  writeFileSync(join(srcHome, '.codex/config.toml'), 'model = "gpt-6.3-astra"\n')
  writeFileSync(join(srcHome, '.codex/sessions/private.jsonl'), 'PRIVATE_SESSION')
  writeFileSync(join(srcHome, '.codex/shell_snapshots/snap.sh'), 'PRIVATE_SNAP')

  writeFileSync(
    join(srcHome, '.gemini/antigravity-cli/antigravity-oauth-token-unified'),
    JSON.stringify({
      token: { access_token: 'tok-agy', refresh_token: 'ref-agy' },
      auth_method: 'oauth',
      unified: true,
    }),
  )
  writeFileSync(join(srcHome, '.gemini/antigravity-cli/antigravity-oauth-token-unified-session'), '')
  writeFileSync(join(srcHome, '.gemini/antigravity-cli/history.jsonl'), 'PRIVATE_HISTORY')
  writeFileSync(join(srcHome, '.gemini/antigravity-cli/brain/conv-1/note.md'), 'PRIVATE_BRAIN')
  writeFileSync(join(srcHome, '.gemini/antigravity-cli/conversations/c1.pb'), 'PRIVATE_CONV')

  const codexId = { engine: 'codex', account: 'imp-codex' }
  const agyId = { engine: 'agy', account: 'imp-agy' }
  const cRes = await importProfile(sharedScope, codexId, { from: srcHome })
  const aRes = await importProfile(sharedScope, agyId, { from: srcHome })

  assert.deepEqual(cRes.importedFiles.sort(), ['.codex/auth.json', '.codex/config.toml'])
  assert.deepEqual(aRes.importedFiles.sort(), [
    '.gemini/antigravity-cli/antigravity-oauth-token-unified',
    '.gemini/antigravity-cli/antigravity-oauth-token-unified-session',
  ])

  const codexDest = profileHome(sharedScope, codexId)
  const agyDest = profileHome(sharedScope, agyId)
  assert.equal(existsSync(join(codexDest, '.codex/sessions')), false)
  assert.equal(existsSync(join(codexDest, '.codex/shell_snapshots')), false)
  assert.equal(existsSync(join(agyDest, '.gemini/antigravity-cli/history.jsonl')), false)
  assert.equal(existsSync(join(agyDest, '.gemini/antigravity-cli/brain')), false)
  assert.equal(existsSync(join(agyDest, '.gemini/antigravity-cli/conversations')), false)
})

test('auth import security: fails closed on symlinks, hardlinks, oversized files, corrupt JSON, and self-import', async () => {
  const id = { engine: 'codex', account: 'sec-test' }

  // 1. Symlinked credential file
  const symHome = join(root, 'sec-sym')
  mkdirSync(join(symHome, '.codex'), { recursive: true })
  const outside = join(root, 'outside.json')
  writeFileSync(outside, '{"secret":true}')
  symlinkSync(outside, join(symHome, '.codex/auth.json'))
  await assert.rejects(() => importProfile(sharedScope, id, { from: symHome }), /Refusing symlink/)

  // 2. Symlinked intermediate directory
  const symDirHome = join(root, 'sec-symdir')
  mkdirSync(symDirHome, { recursive: true })
  const outsideDir = join(root, 'outside-codex')
  mkdirSync(outsideDir, { recursive: true })
  writeFileSync(join(outsideDir, 'auth.json'), '{"secret":true}')
  symlinkSync(outsideDir, join(symDirHome, '.codex'))
  await assert.rejects(() => importProfile(sharedScope, id, { from: symDirHome }), /Refusing symlink/)

  // 3. Hardlinked credential file
  const hlHome = join(root, 'sec-hardlink')
  mkdirSync(join(hlHome, '.codex'), { recursive: true })
  linkSync(outside, join(hlHome, '.codex/auth.json'))
  await assert.rejects(() => importProfile(sharedScope, id, { from: hlHome }), /Refusing hardlinked/)

  // 4. Oversized file (> 8 MiB)
  const bigHome = join(root, 'sec-big')
  mkdirSync(join(bigHome, '.codex'), { recursive: true })
  writeFileSync(join(bigHome, '.codex/config.toml'), Buffer.alloc(8 * 1024 * 1024 + 16, 0x61))
  await assert.rejects(() => importProfile(sharedScope, id, { from: bigHome }), /exceeds 8 MiB/)

  // 5. Corrupt JSON
  const badJsonHome = join(root, 'sec-badjson')
  mkdirSync(join(badJsonHome, '.codex'), { recursive: true })
  writeFileSync(join(badJsonHome, '.codex/auth.json'), '{not-valid-json')
  await assert.rejects(() => importProfile(sharedScope, id, { from: badJsonHome }), /Malformed JSON/)

  // 6. Self-import into destination profile directory
  const dest = profileHome(sharedScope, id)
  await assert.rejects(
    () => importProfile(sharedScope, id, { from: dest }),
    /destination Omen profile directory/,
  )

  // 7. Reserved prototype keys rejected as provider filter
  await assert.rejects(
    () => importProfile(sharedScope, { engine: 'opencode', account: 'sec-proto' }, { from: symHome, provider: '__proto__' }),
    /Invalid provider name/,
  )
})

test('auth import Astra regressions: config-only guard, SQLite schema mismatch fail-closed, and mid-commit rollback', async () => {
  // 1. Config-only source MUST NOT erase existing destination auth.json
  const codexId = { engine: 'codex', account: 'astra-config-only' }
  const fullSrc = join(root, 'astra-full-codex')
  mkdirSync(join(fullSrc, '.codex'), { recursive: true })
  writeFileSync(join(fullSrc, '.codex/auth.json'), JSON.stringify({ token: 'original-valid-auth' }))
  writeFileSync(join(fullSrc, '.codex/config.toml'), 'model = "v1"\n')
  await importProfile(sharedScope, codexId, { from: fullSrc })

  const cfgOnlySrc = join(root, 'astra-cfg-only-codex')
  mkdirSync(join(cfgOnlySrc, '.codex'), { recursive: true })
  writeFileSync(join(cfgOnlySrc, '.codex/config.toml'), 'model = "v2"\n')
  await assert.rejects(
    () => importProfile(sharedScope, codexId, { from: cfgOnlySrc }),
    /No credential files found for codex/,
  )
  const destCodex = profileHome(sharedScope, codexId)
  assert.equal(JSON.parse(readFileSync(join(destCodex, '.codex/auth.json'), 'utf8')).token, 'original-valid-auth')
  assert.equal(readFileSync(join(destCodex, '.codex/config.toml'), 'utf8'), 'model = "v1"\n')

  // 2. Mid-commit I/O failure MUST roll back the first replaced file cleanly
  const v2Src = join(root, 'astra-v2-codex')
  mkdirSync(join(v2Src, '.codex'), { recursive: true })
  writeFileSync(join(v2Src, '.codex/auth.json'), JSON.stringify({ token: 'new-auth-v2' }))
  writeFileSync(join(v2Src, '.codex/config.toml'), 'model = "v2"\n')
  await assert.rejects(
    () =>
      importProfile(sharedScope, codexId, {
        from: v2Src,
        onBeforeCommitFile: (_rel, idx) => {
          if (idx === 1) throw new Error('Simulated EIO on second file')
        },
      }),
    /Simulated EIO/,
  )
  assert.equal(JSON.parse(readFileSync(join(destCodex, '.codex/auth.json'), 'utf8')).token, 'original-valid-auth')
  assert.equal(readFileSync(join(destCodex, '.codex/config.toml'), 'utf8'), 'model = "v1"\n')

  // 3. Incompatible SQLite credential table schema during single-provider merge MUST fail closed
  const ocId = { engine: 'opencode', account: 'astra-schema-mismatch' }
  const ocSrc1 = join(root, 'astra-oc-v1')
  buildOpenCodeFixture(ocSrc1)
  await importProfile(sharedScope, ocId, { from: ocSrc1, provider: 'provider-a' })

  const ocSrc2 = join(root, 'astra-oc-v2')
  mkdirSync(join(ocSrc2, '.local/share/opencode'), { recursive: true })
  const db2 = new DatabaseSync(join(ocSrc2, '.local/share/opencode/opencode.db'))
  db2.exec(`
    CREATE TABLE credential (
      id TEXT PRIMARY KEY,
      integration_id TEXT,
      data TEXT,
      active INTEGER
    );
  `)
  db2.prepare('INSERT INTO credential VALUES (?, ?, ?, ?)').run('c2', 'provider-b', '{"key":"k"}', 1)
  db2.close()

  await assert.rejects(
    () => importProfile(sharedScope, ocId, { from: ocSrc2, provider: 'provider-b' }),
    /Incompatible OpenCode credential table schema/,
  )
  // Destination DB remains intact with provider-a
  const destOc = profileHome(sharedScope, ocId)
  assert.equal(readFileSync(join(destOc, '.local/share/opencode/opencode.db')).includes('sk-alpha-live'), true)
})

test('auth import Astra R2 regressions: baseURL-only guard, first-import schema guard, WAL preservation, generation immutability on skip, stale inline key strip, serialized 8MiB cap', async () => {
  // 1. OpenCode config containing ONLY baseURL (no apiKey) MUST NOT erase existing auth.json / opencode.db
  const ocId = { engine: 'opencode', account: 'astra-r2-baseurl' }
  const fullOcSrc = join(root, 'astra-r2-oc-full')
  buildOpenCodeFixture(fullOcSrc)
  await importProfile(sharedScope, ocId, { from: fullOcSrc })
  const destOc = profileHome(sharedScope, ocId)
  assert.equal(existsSync(join(destOc, '.local/share/opencode/auth.json')), true)
  assert.equal(existsSync(join(destOc, '.local/share/opencode/opencode.db')), true)

  const baseUrlOnlySrc = join(root, 'astra-r2-oc-baseurl-only')
  mkdirSync(join(baseUrlOnlySrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(baseUrlOnlySrc, '.config/opencode/opencode.json'),
    JSON.stringify({ providers: { 'provider-a': { settings: { baseURL: 'http://127.0.0.1:19001/v1' } } } }),
  )
  await assert.rejects(
    () => importProfile(sharedScope, ocId, { from: baseUrlOnlySrc }),
    /No credential files found for opencode/,
  )
  assert.equal(existsSync(join(destOc, '.local/share/opencode/auth.json')), true)
  assert.equal(existsSync(join(destOc, '.local/share/opencode/opencode.db')), true)

  // 2. First provider-scoped SQLite import MUST reject credential table missing integration_id or value
  const badSchemaId = { engine: 'opencode', account: 'astra-r2-badschema' }
  const badSchemaSrc = join(root, 'astra-r2-badschema-src')
  mkdirSync(join(badSchemaSrc, '.local/share/opencode'), { recursive: true })
  const badDb = new DatabaseSync(join(badSchemaSrc, '.local/share/opencode/opencode.db'))
  badDb.exec('CREATE TABLE credential (id TEXT PRIMARY KEY, payload TEXT);')
  badDb.prepare('INSERT INTO credential VALUES (?, ?)').run('c1', 'secret')
  badDb.close()
  await assert.rejects(
    () => importProfile(sharedScope, badSchemaId, { from: badSchemaSrc, provider: 'provider-a' }),
    /missing integration_id, value, active, time_updated/,
  )

  // 3. Provider-scoped auth.json-only import MUST NOT delete existing opencode.db WAL sidecar,
  //    AND MUST strip stale inline apiKey on that provider in destination opencode.json
  const walPath = join(destOc, '.local/share/opencode/opencode.db-wal')
  writeFileSync(walPath, 'fake-wal-bytes', { mode: 0o600 })
  const rotateSrc = join(root, 'astra-r2-rotate-auth')
  mkdirSync(join(rotateSrc, '.local/share/opencode'), { recursive: true })
  writeFileSync(
    join(rotateSrc, '.local/share/opencode/auth.json'),
    JSON.stringify({ 'provider-a': { type: 'api', key: 'sk-alpha-rotated-v2' } }),
  )
  await importProfile(sharedScope, ocId, { from: rotateSrc, provider: 'provider-a' })
  assert.equal(existsSync(walPath), true, 'auth.json-only import must not delete untouched opencode.db-wal')
  const updatedCfg = JSON.parse(readFileSync(join(destOc, '.config/opencode/opencode.json'), 'utf8'))
  assert.equal('apiKey' in (updatedCfg.providers['provider-a'].settings ?? {}), false, 'stale inline apiKey must be stripped on rotation')
  assert.equal(updatedCfg.providers['provider-a'].settings.baseURL, 'http://127.0.0.1:19001/v1')
  assert.equal(updatedCfg.providers['provider-b'].settings.apiKey, 'sk-beta-live', 'unrelated provider inline key preserved')
  const updatedAuth = JSON.parse(readFileSync(join(destOc, '.local/share/opencode/auth.json'), 'utf8'))
  assert.equal(updatedAuth['provider-a'].key, 'sk-alpha-rotated-v2')

  // 4. Failed / skipped import MUST NOT rotate profile generation
  const genBeforeSkip = generation(sharedScope, ocId)
  const emptySrc = join(root, 'astra-r2-empty')
  mkdirSync(emptySrc, { recursive: true })
  await assert.rejects(() => importProfile(sharedScope, ocId, { from: emptySrc }), /No credential files found/)
  assert.equal(generation(sharedScope, ocId), genBeforeSkip, 'skipped import must not rotate generation')

  // 5. Serialized JSON that expands past 8 MiB MUST fail closed before committing
  const expandSrc = join(root, 'astra-r2-expand-8m')
  mkdirSync(join(expandSrc, '.local/share/opencode'), { recursive: true })
  const expandPrefix = '{"a":{"type":"api","key":"'
  const expandSuffix = '"}}'
  const exact8m =
    expandPrefix + 'x'.repeat(8 * 1024 * 1024 - expandPrefix.length - expandSuffix.length) + expandSuffix
  assert.equal(Buffer.byteLength(exact8m), 8 * 1024 * 1024)
  writeFileSync(join(expandSrc, '.local/share/opencode/auth.json'), exact8m)
  await assert.rejects(
    () => importProfile(sharedScope, { engine: 'opencode', account: 'astra-r2-8m' }, { from: expandSrc }),
    /Serialized credential file exceeds 8 MiB/,
  )

  // 6. Astra R3 regressions:
  // (a) Provider-scoped baseURL-only import MUST NOT overwrite existing inline key or rotate generation
  const r3Id = { engine: 'opencode', account: 'astra-r3-all' }
  await importProfile(sharedScope, r3Id, { from: fullOcSrc })
  const destR3 = profileHome(sharedScope, r3Id)
  const genR3Before = generation(sharedScope, r3Id)
  await assert.rejects(
    () => importProfile(sharedScope, r3Id, { from: baseUrlOnlySrc, provider: 'provider-a' }),
    /Provider credential not found/,
  )
  assert.equal(generation(sharedScope, r3Id), genR3Before)
  assert.equal(
    JSON.parse(readFileSync(join(destR3, '.config/opencode/opencode.json'), 'utf8')).providers['provider-a'].settings.apiKey,
    'sk-alpha-live',
  )

  // (b) Rejected schema-mismatch merge MUST NOT leave new -wal/-shm sidecars in destination
  const badSchemaSrc2 = join(root, 'astra-r3-missing-active')
  mkdirSync(join(badSchemaSrc2, '.local/share/opencode'), { recursive: true })
  const dbMissingActive = new DatabaseSync(join(badSchemaSrc2, '.local/share/opencode/opencode.db'))
  dbMissingActive.exec('CREATE TABLE credential (id TEXT PRIMARY KEY, integration_id TEXT, value TEXT);')
  dbMissingActive
    .prepare('INSERT INTO credential VALUES (?, ?, ?)')
    .run('c1', 'provider-a', JSON.stringify({ type: 'api', key: 'sk-missing-active' }))
  dbMissingActive.close()
  assert.equal(existsSync(join(destR3, '.local/share/opencode/opencode.db-wal')), false)
  assert.equal(existsSync(join(destR3, '.local/share/opencode/opencode.db-shm')), false)
  await assert.rejects(
    () => importProfile(sharedScope, r3Id, { from: badSchemaSrc2, provider: 'provider-a' }),
    /missing active, time_updated/,
  )
  assert.equal(existsSync(join(destR3, '.local/share/opencode/opencode.db-wal')), false)
  assert.equal(existsSync(join(destR3, '.local/share/opencode/opencode.db-shm')), false)
  assert.equal(generation(sharedScope, r3Id), genR3Before)

  // (c) Successful rollback after mid-commit failure MUST NOT rotate generation
  const codexR3Id = { engine: 'codex', account: 'astra-r3-rollback-gen' }
  const codexR3Src = join(root, 'astra-r3-codex')
  mkdirSync(join(codexR3Src, '.codex'), { recursive: true })
  writeFileSync(join(codexR3Src, '.codex/auth.json'), JSON.stringify({ token: 'tok-v1' }))
  writeFileSync(join(codexR3Src, '.codex/config.toml'), 'model = "v1"\n')
  await importProfile(sharedScope, codexR3Id, { from: codexR3Src })
  const codexGenBefore = generation(sharedScope, codexR3Id)
  await assert.rejects(
    () =>
      importProfile(sharedScope, codexR3Id, {
        from: codexR3Src,
        onBeforeCommitFile: (_rel, idx) => {
          if (idx === 1) throw new Error('Simulated mid-commit failure')
        },
      }),
    /Simulated mid-commit failure/,
  )
  assert.equal(generation(sharedScope, codexR3Id), codexGenBefore, 'rolled-back commit must not rotate generation')

  // (d) Cross-container inline key rotation (`provider` replacing `providers`) removes duplicate
  //     sibling entry so `inspectProviderEgress` actually selects the rotated key (not stale auth.json)
  const crossSrc = join(root, 'astra-r3-cross-container')
  mkdirSync(join(crossSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(crossSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      provider: {
        'provider-a': { options: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-alpha-rotated-singular' } },
      },
    }),
  )
  await importProfile(sharedScope, r3Id, { from: crossSrc, provider: 'provider-a' })
  const crossCfg = JSON.parse(readFileSync(join(destR3, '.config/opencode/opencode.json'), 'utf8'))
  assert.equal('provider-a' in (crossCfg.providers ?? {}), false)
  assert.equal(crossCfg.provider['provider-a'].options.apiKey, 'sk-alpha-rotated-singular')
  const egressAfterCross = inspectProviderEgress(
    { path: root, accountScope: 'shared', network: true, write: false, web: false, egressHosts: [] },
    { engine: 'opencode', account: r3Id.account, provider: 'provider-a', model: 'm1', pool: 'flash', tier: 1, caps: ['read'], groups: [], enabled: true, limit: 1, priority: 0, cost: 1, quota: 'passive', egressHosts: [] },
  )
  assert.equal(
    egressAfterCross.injections.get('127.0.0.1:19001')?.value,
    'Bearer sk-alpha-rotated-singular',
    'egress-proxy MUST select the rotated singular provider key, not stale auth.json',
  )

  // (d2) Dual-container incoming config (baseURL-only `providers` + rotated key in `provider`) AND
  //      empty `settings.apiKey` alongside valid `options.apiKey` both resolve to the rotated key
  const dualSrc = join(root, 'astra-r5-dual-and-empty-key')
  mkdirSync(join(dualSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(dualSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      providers: {
        'provider-a': { settings: { baseURL: 'http://127.0.0.1:19001/v1' } },
      },
      provider: {
        'provider-a': {
          settings: { apiKey: '' },
          options: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-alpha-dual-v2' },
        },
      },
    }),
  )
  await importProfile(sharedScope, r3Id, { from: dualSrc, provider: 'provider-a' })
  const egressAfterDual = inspectProviderEgress(
    { path: root, accountScope: 'shared', network: true, write: false, web: false, egressHosts: [] },
    { engine: 'opencode', account: r3Id.account, provider: 'provider-a', model: 'm1', pool: 'flash', tier: 1, caps: ['read'], groups: [], enabled: true, limit: 1, priority: 0, cost: 1, quota: 'passive', egressHosts: [] },
  )
  assert.equal(
    egressAfterDual.injections.get('127.0.0.1:19001')?.value,
    'Bearer sk-alpha-dual-v2',
    'egress-proxy MUST select rotated options.apiKey despite empty settings.apiKey and dual containers',
  )
  // Full import (without provider filter) on the same dual-container fixture MUST also drop the
  // shadowing keyless `providers` entry so `egress-proxy` selects the keyed `provider` entry!
  const dualFullId = { engine: 'opencode', account: 'astra-r9-dual-full' }
  await importProfile(sharedScope, dualFullId, { from: dualSrc })
  const egressAfterDualFull = inspectProviderEgress(
    { path: root, accountScope: 'shared', network: true, write: false, web: false, egressHosts: [] },
    { engine: 'opencode', account: dualFullId.account, provider: 'provider-a', model: 'm1', pool: 'flash', tier: 1, caps: ['read'], groups: [], enabled: true, limit: 1, priority: 0, cost: 1, quota: 'passive', egressHosts: [] },
  )
  assert.equal(
    egressAfterDualFull.injections.get('127.0.0.1:19001')?.value,
    'Bearer sk-alpha-dual-v2',
    'full import MUST resolve dual-container shadowing so egress-proxy selects the keyed entry',
  )
  // Full import where keyless `providers` holds the ONLY baseURL and `provider` holds ONLY apiKey
  // MUST preserve that baseURL on the surviving keyed entry (and reject conflicting baseURLs)!
  const splitEndpointSrc = join(root, 'astra-r10-split-endpoint')
  mkdirSync(join(splitEndpointSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(splitEndpointSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      providers: { 'provider-a': { settings: { baseURL: 'http://127.0.0.1:19001/v1' } } },
      provider: { 'provider-a': { options: { apiKey: 'sk-alpha-split-v3' } } },
    }),
  )
  const splitId = { engine: 'opencode', account: 'astra-r10-split' }
  await importProfile(sharedScope, splitId, { from: splitEndpointSrc })
  const egressSplit = inspectProviderEgress(
    { path: root, accountScope: 'shared', network: true, write: false, web: false, egressHosts: [] },
    { engine: 'opencode', account: splitId.account, provider: 'provider-a', model: 'm1', pool: 'flash', tier: 1, caps: ['read'], groups: [], enabled: true, limit: 1, priority: 0, cost: 1, quota: 'passive', egressHosts: [] },
  )
  assert.equal(
    egressSplit.injections.get('127.0.0.1:19001')?.value,
    'Bearer sk-alpha-split-v3',
    'full import must preserve the only baseURL from keyless sibling onto surviving keyed entry',
  )
  // Same split-endpoint fixture with scoped provider import MUST ALSO preserve the sole baseURL!
  const splitScopedId = { engine: 'opencode', account: 'astra-r11-split-scoped' }
  await importProfile(sharedScope, splitScopedId, { from: splitEndpointSrc, provider: 'provider-a' })
  const egressSplitScoped = inspectProviderEgress(
    { path: root, accountScope: 'shared', network: true, write: false, web: false, egressHosts: [] },
    { engine: 'opencode', account: splitScopedId.account, provider: 'provider-a', model: 'm1', pool: 'flash', tier: 1, caps: ['read'], groups: [], enabled: true, limit: 1, priority: 0, cost: 1, quota: 'passive', egressHosts: [] },
  )
  assert.equal(
    egressSplitScoped.injections.get('127.0.0.1:19001')?.value,
    'Bearer sk-alpha-split-v3',
    'scoped provider import must also preserve the sole baseURL from keyless source sibling',
  )
  const conflictEndpointSrc = join(root, 'astra-r10-conflict-endpoint')
  mkdirSync(join(conflictEndpointSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(conflictEndpointSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      providers: { 'provider-a': { settings: { baseURL: 'http://127.0.0.1:19001/v1' } } },
      provider: { 'provider-a': { options: { baseURL: 'http://127.0.0.1:19999/v1', apiKey: 'sk-conflict' } } },
    }),
  )
  await assert.rejects(
    importProfile(sharedScope, { engine: 'opencode', account: 'astra-r10-conflict' }, { from: conflictEndpointSrc }),
    /Ambiguous duplicate OpenCode provider baseURL/,
  )
  await assert.rejects(
    importProfile(sharedScope, { engine: 'opencode', account: 'astra-r11-conflict-scoped' }, { from: conflictEndpointSrc, provider: 'provider-a' }),
    /Ambiguous duplicate OpenCode provider baseURL/,
  )
  // Conflicting settings.baseURL vs options.baseURL inside a SINGLE container MUST fail closed in both modes,
  // and empty `settings.baseURL: ""` MUST be stripped so it never shadows `options.baseURL` in egress-proxy!
  const intraConflictSrc = join(root, 'astra-r11-intra-conflict')
  mkdirSync(join(intraConflictSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(intraConflictSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      provider: {
        'provider-a': {
          settings: { baseURL: 'http://127.0.0.1:19999/v1' },
          options: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-intra' },
        },
      },
    }),
  )
  await assert.rejects(
    importProfile(sharedScope, { engine: 'opencode', account: 'astra-r11-intra' }, { from: intraConflictSrc }),
    /Ambiguous duplicate OpenCode provider baseURL/,
  )
  await assert.rejects(
    importProfile(sharedScope, { engine: 'opencode', account: 'astra-r11-intra-scoped' }, { from: intraConflictSrc, provider: 'provider-a' }),
    /Ambiguous duplicate OpenCode provider baseURL/,
  )
  const emptyBaseUrlSrc = join(root, 'astra-r12-empty-baseurl')
  mkdirSync(join(emptyBaseUrlSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(emptyBaseUrlSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      provider: {
        'provider-a': {
          settings: { baseURL: '' },
          options: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-empty-baseurl-ok' },
        },
      },
    }),
  )
  const emptyBaseId = { engine: 'opencode', account: 'astra-r12-empty-url' }
  await importProfile(sharedScope, emptyBaseId, { from: emptyBaseUrlSrc })
  const egressEmptyBase = inspectProviderEgress(
    { path: root, accountScope: 'shared', network: true, write: false, web: false, egressHosts: [] },
    { engine: 'opencode', account: emptyBaseId.account, provider: 'provider-a', model: 'm1', pool: 'flash', tier: 1, caps: ['read'], groups: [], enabled: true, limit: 1, priority: 0, cost: 1, quota: 'passive', egressHosts: [] },
  )
  assert.equal(
    egressEmptyBase.injections.get('127.0.0.1:19001')?.value,
    'Bearer sk-empty-baseurl-ok',
    'empty settings.baseURL must be stripped so egress-proxy registers options.baseURL',
  )
  // Both containers having the SAME inline key with baseURL only in `provider` MUST preserve baseURL
  // in both full and scoped imports (and conflicting keys across duplicate containers MUST fail closed)!
  const bothKeyedSplitSrc = join(root, 'astra-r13-both-keyed-split')
  mkdirSync(join(bothKeyedSplitSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(bothKeyedSplitSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      providers: { 'provider-a': { settings: { apiKey: 'sk-shared-key' } } },
      provider: { 'provider-a': { options: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-shared-key' } } },
    }),
  )
  for (const [acct, prov] of [
    ['astra-r13-both-full', undefined],
    ['astra-r13-both-scoped', 'provider-a'],
  ]) {
    const idR13 = { engine: 'opencode', account: acct }
    await importProfile(sharedScope, idR13, { from: bothKeyedSplitSrc, ...(prov ? { provider: prov } : {}) })
    const eg = inspectProviderEgress(
      { path: root, accountScope: 'shared', network: true, write: false, web: false, egressHosts: [] },
      { engine: 'opencode', account: acct, provider: 'provider-a', model: 'm1', pool: 'flash', tier: 1, caps: ['read'], groups: [], enabled: true, limit: 1, priority: 0, cost: 1, quota: 'passive', egressHosts: [] },
    )
    assert.equal(eg.injections.get('127.0.0.1:19001')?.value, 'Bearer sk-shared-key')
  }
  const conflictKeysSrc = join(root, 'astra-r13-conflict-keys')
  mkdirSync(join(conflictKeysSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(conflictKeysSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      providers: { 'provider-a': { settings: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-one' } } },
      provider: { 'provider-a': { options: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-two' } } },
    }),
  )
  await assert.rejects(
    importProfile(sharedScope, { engine: 'opencode', account: 'astra-r13-conflict-k' }, { from: conflictKeysSrc }),
    /Ambiguous duplicate OpenCode provider apiKey/,
  )
  // Duplicate reconciliation preserves custom provider metadata (`package`, `models`) AND rejects
  // malformed `null` provider entries cleanly!
  const metaSplitSrc = join(root, 'astra-r14-meta-split')
  mkdirSync(join(metaSplitSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(metaSplitSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      providers: {
        'provider-a': {
          package: '@ai-sdk/openai-compatible',
          models: { m1: { name: 'M1' } },
          settings: { baseURL: 'http://127.0.0.1:19001/v1' },
        },
      },
      provider: { 'provider-a': { options: { apiKey: 'sk-meta-ok' } } },
    }),
  )
  const metaSplitId = { engine: 'opencode', account: 'astra-r14-meta' }
  await importProfile(sharedScope, metaSplitId, { from: metaSplitSrc })
  const metaCfg = JSON.parse(
    readFileSync(join(profileHome(sharedScope, metaSplitId), '.config/opencode/opencode.json'), 'utf8'),
  )
  assert.equal(metaCfg.provider['provider-a'].package, '@ai-sdk/openai-compatible')
  assert.deepEqual(metaCfg.provider['provider-a'].models, { m1: { name: 'M1' } })
  assert.equal(metaCfg.provider['provider-a'].options.baseURL, 'http://127.0.0.1:19001/v1')
  const nullDupSrc = join(root, 'astra-r14-null-dup')
  mkdirSync(join(nullDupSrc, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(nullDupSrc, '.config/opencode/opencode.json'),
    JSON.stringify({
      providers: { 'provider-a': null },
      provider: { 'provider-a': { options: { baseURL: 'http://127.0.0.1:19001/v1', apiKey: 'sk-ok' } } },
    }),
  )
  await assert.rejects(
    importProfile(sharedScope, { engine: 'opencode', account: 'astra-r14-null' }, { from: nullDupSrc }),
    /Expected OpenCode provider object/,
  )

  // (e) Empty credential table missing `active` and 4-column table missing `id` MUST both reject
  const emptyBadSchemaSrc = join(root, 'astra-r4-empty-bad-schema')
  mkdirSync(join(emptyBadSchemaSrc, '.local/share/opencode'), { recursive: true })
  writeFileSync(
    join(emptyBadSchemaSrc, '.local/share/opencode/auth.json'),
    JSON.stringify({ 'provider-a': { type: 'api', key: 'sk-ok' } }),
  )
  const emptyBadDb = new DatabaseSync(join(emptyBadSchemaSrc, '.local/share/opencode/opencode.db'))
  emptyBadDb.exec('CREATE TABLE credential (id TEXT PRIMARY KEY, integration_id TEXT, value TEXT);')
  emptyBadDb.close()
  await assert.rejects(
    () => importProfile(sharedScope, { engine: 'opencode', account: 'astra-r4-empty-bad' }, { from: emptyBadSchemaSrc }),
    /missing active, time_updated/,
  )

  const missingIdSrc = join(root, 'astra-r4-missing-id')
  mkdirSync(join(missingIdSrc, '.local/share/opencode'), { recursive: true })
  const missingIdDb = new DatabaseSync(join(missingIdSrc, '.local/share/opencode/opencode.db'))
  missingIdDb.exec('CREATE TABLE credential (integration_id TEXT, value TEXT, active INTEGER, time_updated INTEGER);')
  missingIdDb
    .prepare('INSERT INTO credential VALUES (?, ?, ?, ?)')
    .run('provider-a', JSON.stringify({ type: 'api', key: 'sk-no-id' }), 1, 1000)
  missingIdDb.close()
  await assert.rejects(
    () => importProfile(sharedScope, { engine: 'opencode', account: 'astra-r4-no-id' }, { from: missingIdSrc, provider: 'provider-a' }),
    /missing id/,
  )

  // (f) Destination merge rejection preserves existing WAL and does not create new sidecars
  const extraColSrc = join(root, 'astra-r4-extra-col-merge')
  mkdirSync(join(extraColSrc, '.local/share/opencode'), { recursive: true })
  const extraColDb = new DatabaseSync(join(extraColSrc, '.local/share/opencode/opencode.db'))
  extraColDb.exec(
    'CREATE TABLE credential (id TEXT PRIMARY KEY, integration_id TEXT, value TEXT, active INTEGER, time_updated INTEGER, extra_v2 TEXT);',
  )
  extraColDb
    .prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?, ?)')
    .run('c9', 'provider-a', JSON.stringify({ type: 'api', key: 'sk-extra' }), 1, 3000, 'v2')
  extraColDb.close()
  await assert.rejects(
    () => importProfile(sharedScope, r3Id, { from: extraColSrc, provider: 'provider-a' }),
    /Incompatible OpenCode credential table schema between source and destination/,
  )
  assert.equal(existsSync(join(destR3, '.local/share/opencode/opencode.db-wal')), false)
  assert.equal(existsSync(join(destR3, '.local/share/opencode/opencode.db-shm')), false)

  // (g) DB-only rotation strips stale auth.json entry so egress-proxy does not shadow opencode.db
  const dbRotateSrc = join(root, 'astra-r3-db-only-rotate')
  mkdirSync(join(dbRotateSrc, '.local/share/opencode'), { recursive: true })
  const dbRot = new DatabaseSync(join(dbRotateSrc, '.local/share/opencode/opencode.db'))
  dbRot.exec(`
    CREATE TABLE migration (id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE credential (
      id TEXT PRIMARY KEY,
      integration_id TEXT,
      value TEXT,
      active INTEGER,
      time_updated INTEGER
    );
  `)
  dbRot.prepare('INSERT INTO migration VALUES (?, ?)').run(1, '0001_init')
  dbRot.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run(
    'c1-v3',
    'provider-a',
    JSON.stringify({ type: 'api', key: 'sk-alpha-db-v3' }),
    1,
    2000,
  )
  dbRot.close()
  await importProfile(sharedScope, r3Id, { from: dbRotateSrc, provider: 'provider-a' })
  const authAfterDbRotate = JSON.parse(readFileSync(join(destR3, '.local/share/opencode/auth.json'), 'utf8'))
  assert.equal('provider-a' in authAfterDbRotate, false, 'stale auth.json key must be stripped on DB-only rotation')
  assert.equal(authAfterDbRotate['provider-b'].key, 'sk-beta-live')
  assert.equal(readFileSync(join(destR3, '.local/share/opencode/opencode.db')).includes('sk-alpha-db-v3'), true)
})

test('sandbox engineMounts: mounts executable codex-code-mode-host and fails closed on non-executable or directory helper', () => {
  const origPath = process.env.PATH
  const binDir = join(root, 'fake-codex-bin')
  mkdirSync(binDir, { recursive: true })
  const fakeCodex = join(binDir, 'codex')
  writeFileSync(fakeCodex, '#!/bin/sh\nexit 0\n', { mode: 0o755 })
  const helper = join(binDir, 'codex-code-mode-host')
  const codexIdentity = { engine: 'codex', account: 'helper-test' }

  try {
    process.env.PATH = binDir

    // 1. Missing helper -> mounts only /opt/engine
    const argsNoHelper = accountArgs(sharedScope, codexIdentity, ['login', 'status'])
    assert.equal(argsNoHelper.includes('/opt/codex-code-mode-host'), false)

    // 2. Executable regular file helper -> mounts at /opt/codex-code-mode-host
    writeFileSync(helper, '#!/bin/sh\nexit 0\n', { mode: 0o755 })
    const argsWithHelper = accountArgs(sharedScope, codexIdentity, ['login', 'status'])
    const mountIdx = argsWithHelper.indexOf('/opt/codex-code-mode-host')
    assert.ok(mountIdx >= 2)
    assert.equal(argsWithHelper[mountIdx - 2], '--ro-bind')
    assert.equal(argsWithHelper[mountIdx - 1], helper)

    // 3. Non-executable helper (0644) -> fails closed explicitly
    rmSync(helper)
    writeFileSync(helper, '#!/bin/sh\nexit 0\n', { mode: 0o644 })
    assert.throws(
      () => accountArgs(sharedScope, codexIdentity, ['login', 'status']),
      /Codex helper is not executable/,
    )

    // 4. Directory at helper path -> fails closed explicitly
    rmSync(helper)
    mkdirSync(helper)
    assert.throws(
      () => accountArgs(sharedScope, codexIdentity, ['login', 'status']),
      /Codex helper is not a regular file/,
    )
  } finally {
    process.env.PATH = origPath
  }
})

test('auth import macOS Keychain (agy): decodes raw JSON, go-keyring-base64, hex-encoded output, and fails closed on locked/invalid Keychain', async () => {
  const sampleObj = {
    token: { access_token: 'ya29.test-access', refresh_token: '1//test-refresh' },
    auth_method: 'oauth',
    unified: true,
    id_token_email: 'user@example.com',
  }
  const rawJson = JSON.stringify(sampleObj)
  const b64Payload = 'go-keyring-base64:' + Buffer.from(rawJson, 'utf8').toString('base64')
  const hexRawJson = Buffer.from(rawJson + '\n', 'utf8').toString('hex')
  const hexB64 = Buffer.from(b64Payload, 'utf8').toString('hex')

  // 1. Decoder handles all 4 Keychain representations cleanly
  assert.deepEqual(JSON.parse(decodeDarwinKeychainSecret(rawJson + '\n').toString('utf8')), sampleObj)
  assert.deepEqual(JSON.parse(decodeDarwinKeychainSecret(b64Payload + '\n').toString('utf8')), sampleObj)
  assert.deepEqual(JSON.parse(decodeDarwinKeychainSecret(hexRawJson).toString('utf8')), sampleObj)
  assert.deepEqual(JSON.parse(decodeDarwinKeychainSecret(hexB64).toString('utf8')), sampleObj)

  // 2. Decoder rejects empty, malformed, unusable token objects, malformed base64, and invalid UTF-8
  assert.throws(() => decodeDarwinKeychainSecret(''), /Empty macOS Keychain credential/)
  assert.throws(() => decodeDarwinKeychainSecret('not-json'), /Malformed JSON/)
  assert.throws(() => decodeDarwinKeychainSecret('{"auth_method":"oauth"}'), /does not contain an OAuth token/)
  assert.throws(
    () => decodeDarwinKeychainSecret('{"token":{"refresh_token":""}}'),
    /does not contain an OAuth token/,
  )
  assert.throws(
    () => decodeDarwinKeychainSecret('{"token":{"expiry":"2030-01-01T00:00:00Z"}}'),
    /does not contain an OAuth token/,
  )
  assert.throws(() => decodeDarwinKeychainSecret('go-keyring-base64:!!!bad!!!'), /Malformed go-keyring-base64/)
  assert.throws(
    () => decodeDarwinKeychainSecret('go-keyring-base64:e30=EXTRA'),
    /Malformed go-keyring-base64/,
  )
  assert.throws(
    () => decodeDarwinKeychainSecret('go-keyring-base64:e30=='),
    /Malformed go-keyring-base64/,
  )
  // Invalid UTF-8 bytes inside hex-encoded JSON MUST be rejected (no U+FFFD silent substitution)
  const invalidUtf8Hex = Buffer.concat([
    Buffer.from('{"refresh_token":"', 'utf8'),
    Buffer.from([0xff, 0xfe]),
    Buffer.from('"}', 'utf8'),
  ]).toString('hex')
  assert.throws(() => decodeDarwinKeychainSecret(invalidUtf8Hex), /Invalid UTF-8/)

  // Hex-encoded JSON > 4 MiB AND 8 MiB base64 / wrapped-hex MUST succeed (no regex stack overflow)
  const bigObj = { refresh_token: '1//big', pad: 'x'.repeat(4.5 * 1024 * 1024) }
  const bigJson = JSON.stringify(bigObj)
  const bigHex = Buffer.from(bigJson, 'utf8').toString('hex')
  const bigB64 = 'go-keyring-base64:' + Buffer.from(bigJson, 'utf8').toString('base64')
  const bigWrappedHex = Buffer.from(bigB64, 'utf8').toString('hex')
  assert.ok(bigHex.length > 8 * 1024 * 1024)
  assert.equal(JSON.parse(decodeDarwinKeychainSecret(bigHex).toString('utf8')).refresh_token, '1//big')
  assert.equal(JSON.parse(decodeDarwinKeychainSecret(bigB64).toString('utf8')).refresh_token, '1//big')
  assert.equal(JSON.parse(decodeDarwinKeychainSecret(bigWrappedHex).toString('utf8')).refresh_token, '1//big')
  // Exact 8 MiB decoded boundary succeeds, 8 MiB + 1 byte fails closed across raw/base64/hex
  const exactPrefix = '{"access_token":"t","p":"'
  const exactSuffix = '"}'
  const exact8mJson = exactPrefix + 'x'.repeat(8 * 1024 * 1024 - exactPrefix.length - exactSuffix.length) + exactSuffix
  assert.equal(Buffer.byteLength(exact8mJson, 'utf8'), 8 * 1024 * 1024)
  assert.equal(decodeDarwinKeychainSecret(exact8mJson).length, 8 * 1024 * 1024)
  assert.equal(
    decodeDarwinKeychainSecret('go-keyring-base64:' + Buffer.from(exact8mJson, 'utf8').toString('base64')).length,
    8 * 1024 * 1024,
  )
  assert.equal(
    decodeDarwinKeychainSecret(
      Buffer.from('go-keyring-base64:' + Buffer.from(exact8mJson, 'utf8').toString('base64'), 'utf8').toString('hex'),
    ).length,
    8 * 1024 * 1024,
  )
  const over8mJson = exactPrefix + 'x'.repeat(8 * 1024 * 1024 + 1 - exactPrefix.length - exactSuffix.length) + exactSuffix
  assert.throws(() => decodeDarwinKeychainSecret(over8mJson), /exceeds 8 MiB/)
  assert.throws(
    () => decodeDarwinKeychainSecret('go-keyring-base64:' + Buffer.from(over8mJson, 'utf8').toString('base64')),
    /exceeds 8 MiB/,
  )
  assert.throws(
    () => decodeDarwinKeychainSecret(Buffer.from(over8mJson, 'utf8').toString('hex')),
    /exceeds 8 MiB/,
  )

  const origHome = process.env.HOME
  const fakeHome = join(root, 'darwin-kc-home')
  mkdirSync(join(fakeHome, '.gemini/antigravity-cli'), { recursive: true })
  writeFileSync(join(fakeHome, '.gemini/antigravity-cli/settings.json'), '{"model":"default"}\n')
  process.env.HOME = fakeHome
  try {
    const kcId = { engine: 'agy', account: 'darwin-kc-ok' }

    // 3. Successful Keychain import writes 0600 unified token file and passes projectProfile
    //    Even when a 0-byte placeholder unified file exists on disk, Keychain lookup STILL runs!
    writeFileSync(join(fakeHome, '.gemini/antigravity-cli/antigravity-oauth-token-unified'), '')
    const res = await importProfile(sharedScope, kcId, {
      readDarwinKeychain: () => ({ ok: true, data: decodeDarwinKeychainSecret(b64Payload) }),
    })
    assert.equal(res.importedFromKeychain, true)
    assert.ok(res.importedFiles.includes('.gemini/antigravity-cli/antigravity-oauth-token-unified'))
    assert.ok(res.importedFiles.includes('.gemini/antigravity-cli/antigravity-oauth-token-unified-session'))
    assert.equal(res.skippedMissing.includes('.gemini/antigravity-cli/antigravity-oauth-token-unified'), false)
    assert.equal(res.skippedMissing.includes('.gemini/antigravity-cli/antigravity-oauth-token-unified-session'), false)
    const destRoot = profileHome(sharedScope, kcId)
    const tokenDest = join(destRoot, '.gemini/antigravity-cli/antigravity-oauth-token-unified')
    const sessionDest = join(destRoot, '.gemini/antigravity-cli/antigravity-oauth-token-unified-session')
    assert.equal(lstatSync(tokenDest).mode & 0o777, 0o600)
    assert.equal(lstatSync(sessionDest).mode & 0o777, 0o600)
    assert.equal(lstatSync(sessionDest).size, 0)
    assert.deepEqual(JSON.parse(readFileSync(tokenDest, 'utf8')), sampleObj)
    const proj = await projectProfile(sharedScope, kcId)
    try {
      assert.ok(proj.files.some((f) => f.relative === '.gemini/antigravity-cli/antigravity-oauth-token-unified'))
      assert.ok(proj.files.some((f) => f.relative === '.gemini/antigravity-cli/antigravity-oauth-token-unified-session'))
    } finally {
      proj.close()
    }
    rmSync(join(fakeHome, '.gemini/antigravity-cli/antigravity-oauth-token-unified'))

    // 4. Explicit `--from` backup MUST NEVER consult host Keychain
    let kcCalledOnFrom = false
    await assert.rejects(
      importProfile(sharedScope, { engine: 'agy', account: 'darwin-kc-from' }, {
        from: fakeHome,
        readDarwinKeychain: () => {
          kcCalledOnFrom = true
          return { ok: true, data: decodeDarwinKeychainSecret(rawJson) }
        },
      }),
      /No credential files found for agy/,
    )
    assert.equal(kcCalledOnFrom, false, '--from must never touch host Keychain')

    // 5. Empty legacy `{}` oauth_creds.json MUST NOT erase existing unified token on locked/missing Keychain
    writeFileSync(join(fakeHome, '.gemini/oauth_creds.json'), '{}\n')
    const prevGen = generation(sharedScope, kcId)
    await assert.rejects(
      importProfile(sharedScope, kcId, {
        readDarwinKeychain: () => ({
          ok: false,
          kind: 'locked',
          message: 'macOS Keychain for agy is locked or requires GUI interaction (exit 36).',
        }),
      }),
      /macOS Keychain for agy is locked/,
    )
    await assert.rejects(
      importProfile(sharedScope, kcId, {
        readDarwinKeychain: () => ({ ok: false, kind: 'not_found' }),
      }),
      /No credential files found for agy/,
    )
    assert.equal(generation(sharedScope, kcId), prevGen)
    assert.deepEqual(JSON.parse(readFileSync(tokenDest, 'utf8')), sampleObj)

    // 6. Real legacy oauth_creds.json STILL fails closed if dest already has a working unified token
    //    and Keychain is locked (never wipes working unified token!)
    writeFileSync(join(fakeHome, '.gemini/oauth_creds.json'), '{"refresh_token":"1//legacy"}\n')
    await assert.rejects(
      importProfile(sharedScope, kcId, {
        readDarwinKeychain: () => ({
          ok: false,
          kind: 'locked',
          message: 'macOS Keychain for agy is locked or requires GUI interaction (exit 36).',
        }),
      }),
      /macOS Keychain for agy is locked/,
    )
    assert.equal(generation(sharedScope, kcId), prevGen)
    assert.deepEqual(JSON.parse(readFileSync(tokenDest, 'utf8')), sampleObj)

    // 7. On a fresh dest (no unified token), real legacy oauth_creds.json + locked Keychain warns
    const warnId = { engine: 'agy', account: 'darwin-kc-warn' }
    const warnRes = await importProfile(sharedScope, warnId, {
      readDarwinKeychain: () => ({
        ok: false,
        kind: 'locked',
        message: 'macOS Keychain for agy is locked or requires GUI interaction (exit 36).',
      }),
    })
    assert.equal(warnRes.importedFromKeychain, undefined)
    assert.ok(warnRes.warnings?.some((w) => w.includes('macOS Keychain for agy is locked')))

    // 8. atomic() cleans up its temporary secret file on rename failure (target is a directory)
    const atomicDir = join(root, 'atomic-cleanup-test')
    mkdirSync(join(atomicDir, 'target-is-dir'), { recursive: true })
    assert.throws(() => atomic(join(atomicDir, 'target-is-dir'), 'secret-data'))
    const { readdirSync } = await import('node:fs')
    assert.deepEqual(readdirSync(atomicDir), ['target-is-dir'])

    // 9. withDarwinSystemProxies ignores NO_PROXY-only env, strips empty/whitespace HTTPS_PROXY,
    //    and merges BOTH uppercase NO_PROXY and lowercase no_proxy consistently
    const mergedProxy = proxies(
      withDarwinSystemProxies(
        { NO_PROXY: 'corp.local', no_proxy: 'internal.test', HTTPS_PROXY: '   ' },
        { HTTP_PROXY: 'http://127.0.0.1:8080', HTTPS_PROXY: 'http://127.0.0.1:8080', NO_PROXY: '127.0.0.1,localhost,::1' },
      ),
    )
    assert.equal(mergedProxy.HTTPS_PROXY, 'http://127.0.0.1:8080')
    assert.equal(mergedProxy.HTTP_PROXY, 'http://127.0.0.1:8080')
    assert.ok(
      mergedProxy.NO_PROXY.includes('corp.local') &&
        mergedProxy.NO_PROXY.includes('internal.test') &&
        mergedProxy.NO_PROXY.includes('127.0.0.1'),
    )
    assert.equal(mergedProxy.no_proxy, mergedProxy.NO_PROXY)

    // 10. If invalidate() fails during discardProjection(), the generation marker is NEVER written
    //     at all (same inode + exact value, zero spurious scheduler observation) and destination
    //     credentials roll back cleanly!
    const rbId = { engine: 'agy', account: 'darwin-kc-rb-gen' }
    await importProfile(sharedScope, rbId, {
      readDarwinKeychain: () => ({ ok: true, data: decodeDarwinKeychainSecret(rawJson) }),
    })
    const rbDestToken = join(profileHome(sharedScope, rbId), '.gemini/antigravity-cli/antigravity-oauth-token-unified')
    const rbPrevGen = generation(sharedScope, rbId)
    const rbGenPath = join(state, 'account-' + hash(profileKey(sharedScope, rbId)) + '.generation')
    const rbGenInoBefore = lstatSync(rbGenPath).ino
    const projCacheEntry = join(state, 'projection-cache', hash(profileKey(sharedScope, rbId)))
    mkdirSync(join(state, 'projection-cache'), { recursive: true })
    rmSync(projCacheEntry, { recursive: true, force: true })
    writeFileSync(projCacheEntry, 'blocker-file-forces-discardProjection-failure')
    try {
      const rotatedObj = {
        ...sampleObj,
        token: { access_token: 'ya29.rotated-new', refresh_token: '1//rotated-new' },
      }
      await assert.rejects(
        importProfile(sharedScope, rbId, {
          readDarwinKeychain: () => ({
            ok: true,
            data: decodeDarwinKeychainSecret(JSON.stringify(rotatedObj)),
          }),
        }),
      )
      assert.equal(generation(sharedScope, rbId), rbPrevGen, 'generation marker must stay unchanged on invalidate() failure')
      assert.equal(
        lstatSync(rbGenPath).ino,
        rbGenInoBefore,
        'generation marker inode must NEVER be replaced before discardProjection() succeeds',
      )
      assert.deepEqual(
        JSON.parse(readFileSync(rbDestToken, 'utf8')),
        sampleObj,
        'destination token must roll back on invalidate() failure',
      )
    } finally {
      rmSync(projCacheEntry, { force: true })
    }

    // 11. Stranded `.omen-import-stage-*` recovery directory fails closed in projectProfile()
    //     (zero writes needed even on EROFS), NEVER deletes unrelated `.import-notes` files,
    //     and heals automatically after a subsequent recovery import — including isolated OpenCode!
    const unrelatedNote = join(profileHome(sharedScope, rbId), '.import-notes')
    writeFileSync(unrelatedNote, 'user-note-must-survive')
    const strandedDir = join(profileHome(sharedScope, rbId), IMPORT_STAGE_PREFIX + 'incomplete-rollback')
    mkdirSync(strandedDir, { mode: 0o700 })
    await assert.rejects(projectProfile(sharedScope, rbId), /Profile requires recovery after incomplete credential import/)
    await importProfile(sharedScope, rbId, {
      readDarwinKeychain: () => ({ ok: true, data: decodeDarwinKeychainSecret(rawJson) }),
    })
    assert.equal(existsSync(strandedDir), false, 'full re-import must clean up stranded recovery dir')
    assert.equal(readFileSync(unrelatedNote, 'utf8'), 'user-note-must-survive', 'unrelated .import-* file must never be deleted')
    const healedProj = await projectProfile(sharedScope, rbId)
    healedProj.close()

    // 11b. Isolated OpenCode profile rejects empty/null auth entries AND empty SQLite credential rows
    //      during recovery (never deletes existing state), and recovers cleanly with a valid credential!
    const isoScope = { accountScope: 'isolated', path: join(root, 'iso-repo') }
    const isoOcId = { engine: 'opencode', account: 'default' }
    const isoSrc = join(root, 'iso-oc-src')
    buildOpenCodeFixture(isoSrc)
    await importProfile(isoScope, isoOcId, { from: isoSrc, provider: 'provider-a' })
    // Also verify legacy `.import-XXXXXX/backup` staging dirs from previous versions are recognized
    // and projectProfile() emits the exact isolated recovery command hint!
    const isoStranded = join(profileHome(isoScope, isoOcId), '.import-Ab12Cd')
    mkdirSync(join(isoStranded, 'backup'), { recursive: true, mode: 0o700 })
    await assert.rejects(
      projectProfile(isoScope, isoOcId),
      /omen auth import <repo> <source>/,
    )
    const emptyAuthSrc = join(root, 'iso-oc-empty-auth')
    mkdirSync(join(emptyAuthSrc, '.local/share/opencode'), { recursive: true })
    writeFileSync(
      join(emptyAuthSrc, '.local/share/opencode/auth.json'),
      JSON.stringify({ 'provider-a': { key: 'sk-untyped-ignored' }, '': { type: 'api', key: 'sk-empty-prov' } }),
    )
    const emptySqlDb = new DatabaseSync(join(emptyAuthSrc, '.local/share/opencode/opencode.db'))
    emptySqlDb.exec(
      'CREATE TABLE credential (id TEXT PRIMARY KEY, integration_id TEXT, value TEXT, active INTEGER, time_updated INTEGER) WITHOUT ROWID;',
    )
    emptySqlDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run('c1', 'provider-a', '{}', 1, 1000)
    emptySqlDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run('c2', 'provider-a', '{"type":"api","key":""}', 1, 1000)
    emptySqlDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run('c3', 'provider-a', '{"type":"oauth","key":"placeholder"}', 1, 1000)
    emptySqlDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run('c4', 'provider-a', '{"type":"api","key":"sk-inactive-2"}', 2, 1000)
    emptySqlDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run('c5', 'provider-a', '{"type":"api","key":"sk-inactive-null"}', null, 1000)
    emptySqlDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run('c6', null, '{"type":"api","key":"sk-null-int"}', 1, 1000)
    emptySqlDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run('c7', '\t', '{"type":"api","key":"sk-tab-int"}', 1, 1000)
    emptySqlDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run('c8', 'provider-a', '{"key":"sk-untyped"}', 1, 1000)
    emptySqlDb.close()
    await assert.rejects(
      importProfile(isoScope, isoOcId, { from: emptyAuthSrc, provider: 'provider-a' }),
      /Provider credential not found/,
    )
    // Also verify full import rejects empty/tab provider names & null-ID SQLite rows
    const nullIdSrc = join(root, 'oc-null-id-src')
    mkdirSync(join(nullIdSrc, '.local/share/opencode'), { recursive: true })
    const nullIdDb = new DatabaseSync(join(nullIdSrc, '.local/share/opencode/opencode.db'))
    nullIdDb.exec(
      'CREATE TABLE credential (id TEXT PRIMARY KEY, integration_id TEXT, value TEXT, active INTEGER, time_updated INTEGER);',
    )
    nullIdDb.prepare('INSERT INTO credential VALUES (?, ?, ?, ?, ?)').run(null, 'provider-a', '{"type":"api","key":"sk-null-id"}', 1, 1000)
    nullIdDb.close()
    await assert.rejects(
      importProfile(sharedScope, { engine: 'opencode', account: 'null-id-reject' }, { from: nullIdSrc }),
      /No credential files found/,
    )
    assert.equal(existsSync(isoStranded), true, 'empty/inactive/malformed credentials must not clear stranded recovery dir')
    // Also verify dangling CODEX_HOME never blocks an unrelated Agy Keychain import
    const origCodexHome = process.env.CODEX_HOME
    const danglingCodex = join(root, 'dangling-codex-home')
    symlinkSync(join(root, 'nonexistent-codex-target'), danglingCodex)
    process.env.CODEX_HOME = danglingCodex
    try {
      await importProfile(sharedScope, { engine: 'agy', account: 'dangling-codex-ok' }, {
        readDarwinKeychain: () => ({ ok: true, data: decodeDarwinKeychainSecret(rawJson) }),
      })
    } finally {
      if (origCodexHome === undefined) delete process.env.CODEX_HOME
      else process.env.CODEX_HOME = origCodexHome
    }
    await importProfile(isoScope, isoOcId, { from: isoSrc, provider: 'provider-a' })
    assert.equal(existsSync(isoStranded), false, 'isolated OpenCode single-provider import must recover legacy stranded dir')
    const isoProj = await projectProfile(isoScope, isoOcId, undefined, { activeProvider: 'provider-a', scrubProviders: ['provider-a'] })
    isoProj.close()

    // 11c. Shared named OpenCode recovery error (both importProfile and projectProfile) includes `--account <name>`,
    //      and full OpenCode import strips malformed `{"type":"api"}` entries so worker projection never breaks!
    const namedOcId = { engine: 'opencode', account: 'work' }
    const mixedSrc = join(root, 'mixed-malformed-auth')
    buildOpenCodeFixture(mixedSrc)
    writeFileSync(
      join(mixedSrc, '.local/share/opencode/auth.json'),
      JSON.stringify({
        'provider-a': { type: 'api', key: 'sk-alpha-live' },
        'broken-prov': { type: 'api' },
      }),
    )
    await importProfile(sharedScope, namedOcId, { from: mixedSrc })
    const namedAuth = JSON.parse(
      readFileSync(join(profileHome(sharedScope, namedOcId), '.local/share/opencode/auth.json'), 'utf8'),
    )
    assert.equal('broken-prov' in namedAuth, false, 'malformed {"type":"api"} entry must be stripped on full import')
    assert.equal(namedAuth['provider-a'].key, 'sk-alpha-live')
    const namedStranded = join(profileHome(sharedScope, namedOcId), IMPORT_STAGE_PREFIX + 'work')
    mkdirSync(namedStranded, { mode: 0o700 })
    await assert.rejects(
      projectProfile(sharedScope, namedOcId),
      /omen auth import opencode --account work/,
    )
    await assert.rejects(
      importProfile(sharedScope, namedOcId, { from: isoSrc, provider: 'provider-a' }),
      /omen auth import opencode --account work/,
    )
    await importProfile(sharedScope, namedOcId, { from: isoSrc })
    assert.equal(existsSync(namedStranded), false)

    // 12. atomic() invokes onRenamed immediately after renameSync()
    let renamedFired = false
    atomic(join(atomicDir, 'commit-point-test'), 'ok', () => {
      renamedFired = existsSync(join(atomicDir, 'commit-point-test'))
    })
    assert.equal(renamedFired, true)
  } finally {
    process.env.HOME = origHome
  }
})
