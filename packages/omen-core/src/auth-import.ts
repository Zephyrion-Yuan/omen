import { spawnSync } from 'node:child_process'
import {
  chmodSync,
  closeSync,
  constants,
  copyFileSync,
  fstatSync,
  fsyncSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
} from 'node:fs'
import { homedir } from 'node:os'
import { dirname, isAbsolute, join, relative, sep } from 'node:path'
import { parse as parseJsonc, type ParseError } from 'jsonc-parser'
import { atomic, check, privateDir, stable } from './paths.js'
import { name as validName } from './types.js'
import {
  allowedProfileFiles,
  bumpGeneration,
  findStrandedImports,
  IMPORT_STAGE_PREFIX,
  invalidate,
  lockProfile,
  profileHome,
  type Identity,
  type Scope,
} from './profiles.js'

const MAX_FILE_BYTES = 8 * 1024 * 1024
const SENTINEL = 'omen-proxy-injected'
const RESERVED_KEYS = new Set(['__proto__', 'constructor', 'prototype'])
const GEMINI_AUTH_REL = '.local/state/gemini-run-mcp/auth.json'
const GEMINI_AUTH_ALLOWED_KEYS = new Set([
  'email',
  'gaiaId',
  'authuser',
  'cookie',
  'bl',
  'apiKey',
  'serverToken',
  'fSid',
  'snlm0e',
  'rpcPrefix',
  'uploadUrl',
  'uploadFeed',
  'uploadPctx',
  'gqlSignature',
  'graphqlXsrf',
  'xsrfValid',
  'locale',
  'models',
  'updatedAt',
  'authStatus',
])
const OPENCODE_CONFIG_TOP_KEYS = new Set(['$schema', 'providers', 'provider', 'model', 'small_model'])
const OPENCODE_KEEP_TABLES = new Set([
  'credential',
  'migration',
  'migrations',
  '__drizzle_migrations',
  'schema_migrations',
])
const REQUIRED_CREDENTIAL_COLS = ['id', 'integration_id', 'value', 'active', 'time_updated'] as const
const FORBIDDEN_SESSION_TABLES = [
  'session',
  'sessions',
  'session_v2',
  'session_message',
  'session_part',
  'session_inbox',
  'codemode_repl_session',
  'env_secret',
]
const CREDENTIAL_BEARING_FILES: Record<Identity['engine'], Set<string>> = {
  codex: new Set(['.codex/auth.json']),
  opencode: new Set(['.local/share/opencode/auth.json', '.local/share/opencode/opencode.db']),
  agy: new Set([
    '.gemini/oauth_creds.json',
    '.gemini/antigravity-cli/antigravity-oauth-token-unified',
    '.gemini/antigravity-cli/auth.json',
    '.gemini/antigravity-cli/oauth_creds.json',
    '.gemini/antigravity-cli/credentials.json',
  ]),
  gemini: new Set([GEMINI_AUTH_REL]),
}

function quoteIdent(name: string) {
  return '"' + name.replaceAll('"', '""') + '"'
}

function insideOrSame(parent: string, child: string) {
  const rel = relative(parent, child)
  return rel === '' || (!rel.startsWith('..') && !isAbsolute(rel))
}

function assertOwnedDirectory(dirPath: string, label: string) {
  const st = lstatSync(dirPath, { throwIfNoEntry: false })
  check(st && st.isDirectory() && !st.isSymbolicLink(), label + ' must be a real directory')
  if (typeof process.getuid === 'function')
    check(st.uid === process.getuid(), label + ' must be owned by current user')
  const canonical = realpathSync(dirPath)
  check(canonical === dirPath, label + ' must be canonical')
  return canonical
}

function resolveEnvDir(name: string): string | undefined {
  const raw = process.env[name]?.trim()
  if (!raw) return undefined
  check(isAbsolute(raw), name + ' must be an absolute path')
  if (!lstatSync(raw, { throwIfNoEntry: false })) return undefined
  const canonical = realpathSync(raw)
  const st = lstatSync(canonical)
  check(st.isDirectory(), name + ' must point to a directory')
  if (typeof process.getuid === 'function')
    check(st.uid === process.getuid(), name + ' must be owned by current user')
  return canonical
}

// Verify every path component under `root` is a non-symlink owned by current UID,
// preventing symlink traversal outside the validated root.
function assertNoSymlinkChain(root: string, target: string) {
  const rel = relative(root, target)
  check(rel !== '' && !rel.startsWith('..') && !isAbsolute(rel), 'Source path escapes root')
  const parts = rel.split(sep).filter(Boolean)
  let cur = root
  for (let i = 0; i < parts.length; i++) {
    cur = join(cur, parts[i])
    const st = lstatSync(cur, { throwIfNoEntry: false })
    if (!st) return false
    check(!st.isSymbolicLink(), 'Refusing symlink in credential path: ' + rel)
    if (typeof process.getuid === 'function')
      check(st.uid === process.getuid(), 'Refusing foreign-owned credential path: ' + rel)
    if (i < parts.length - 1) check(st.isDirectory(), 'Expected directory in path: ' + rel)
  }
  return true
}

function readSafeRegularFile(root: string, fullPath: string, label: string): Buffer | undefined {
  if (!assertNoSymlinkChain(root, fullPath)) return undefined
  const fd = openSync(fullPath, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const st = fstatSync(fd)
    check(st.isFile(), 'Credential source must be a regular file: ' + label)
    check(st.nlink === 1, 'Refusing hardlinked credential source: ' + label)
    if (typeof process.getuid === 'function')
      check(st.uid === process.getuid(), 'Refusing foreign-owned credential file: ' + label)
    check(st.size <= MAX_FILE_BYTES, 'Credential file exceeds 8 MiB limit: ' + label)
    const buf = readFileSync(fd)
    check(buf.length <= MAX_FILE_BYTES, 'Credential file exceeds 8 MiB limit: ' + label)
    return buf
  } finally {
    closeSync(fd)
  }
}

function assertSafeDbSource(root: string, dbPath: string): boolean {
  if (!assertNoSymlinkChain(root, dbPath)) return false
  const st = lstatSync(dbPath)
  check(st.isFile() && !st.isSymbolicLink(), 'OpenCode DB must be a regular file')
  check(st.nlink === 1, 'Refusing hardlinked OpenCode DB')
  if (typeof process.getuid === 'function')
    check(st.uid === process.getuid(), 'Refusing foreign-owned OpenCode DB')
  for (const suffix of ['-wal', '-shm']) {
    const sidecar = dbPath + suffix
    const sst = lstatSync(sidecar, { throwIfNoEntry: false })
    if (!sst) continue
    check(sst.isFile() && !sst.isSymbolicLink(), 'Refusing unsafe SQLite sidecar: ' + suffix)
    check(sst.nlink === 1, 'Refusing hardlinked SQLite sidecar: ' + suffix)
    if (typeof process.getuid === 'function')
      check(sst.uid === process.getuid(), 'Refusing foreign-owned SQLite sidecar: ' + suffix)
  }
  return true
}

function ensurePrivateSubdir(destRoot: string, relFile: string) {
  const relDir = dirname(relFile)
  if (relDir === '.' || relDir === '') return destRoot
  let cur = destRoot
  for (const part of relDir.split('/').filter(Boolean)) {
    cur = privateDir(join(cur, part))
  }
  return cur
}

function sourceMapping(eng: Identity['engine'], from?: string) {
  const explicit = from !== undefined
  const baseRoot = explicit
    ? assertOwnedDirectory(realpathSync(from), 'Source directory')
    : assertOwnedDirectory(realpathSync(homedir()), 'Home directory')
  const codexHome = !explicit && eng === 'codex' ? resolveEnvDir('CODEX_HOME') : undefined
  const xdgConfig =
    !explicit && (eng === 'opencode' || eng === 'agy')
      ? resolveEnvDir('XDG_CONFIG_HOME')
      : undefined
  const xdgData = !explicit && eng === 'opencode' ? resolveEnvDir('XDG_DATA_HOME') : undefined
  const geminiDataDir =
    !explicit && eng === 'gemini' ? resolveEnvDir('GEMINI_MCP_DATA_DIR') : undefined
  const xdgState =
    !explicit && eng === 'gemini' && !geminiDataDir ? resolveEnvDir('XDG_STATE_HOME') : undefined

  return allowedProfileFiles(eng).map((rel) => {
    let root = baseRoot
    let full = join(baseRoot, rel)
    if (eng === 'codex' && codexHome && rel.startsWith('.codex/')) {
      root = codexHome
      full = join(codexHome, rel.slice('.codex/'.length))
    } else if (eng === 'opencode' && xdgConfig && rel.startsWith('.config/opencode/')) {
      root = xdgConfig
      full = join(xdgConfig, rel.slice('.config/'.length))
    } else if (eng === 'opencode' && xdgData && rel.startsWith('.local/share/opencode/')) {
      root = xdgData
      full = join(xdgData, rel.slice('.local/share/'.length))
    } else if (eng === 'agy' && xdgConfig && rel.startsWith('.config/antigravity/')) {
      root = xdgConfig
      full = join(xdgConfig, rel.slice('.config/'.length))
    } else if (eng === 'gemini' && rel === GEMINI_AUTH_REL) {
      if (geminiDataDir) {
        root = geminiDataDir
        full = join(geminiDataDir, 'auth.json')
      } else if (xdgState) {
        root = xdgState
        full = join(xdgState, 'gemini-run-mcp', 'auth.json')
      }
    }
    return { rel, root, full }
  })
}

function parseJsonObject(buf: Buffer, label: string): Record<string, any> {
  let parsed: unknown
  try {
    parsed = JSON.parse(buf.toString('utf8'))
  } catch {
    throw Error('Malformed JSON in ' + label)
  }
  check(parsed && typeof parsed === 'object' && !Array.isArray(parsed), 'Expected JSON object in ' + label)
  return parsed as Record<string, any>
}

function parseJsoncObject(buf: Buffer, label: string): Record<string, any> {
  const errors: ParseError[] = []
  const parsed = parseJsonc(buf.toString('utf8'), errors, { allowTrailingComma: true })
  check(
    !errors.length && parsed && typeof parsed === 'object' && !Array.isArray(parsed),
    'Malformed JSONC in ' + label,
  )
  return parsed as Record<string, any>
}

function isRealInlineKey(v: unknown): boolean {
  return typeof v === 'string' && v.trim().length > 0 && v !== SENTINEL
}

function isUsableOpenCodeAuthEntry(v: unknown): boolean {
  if (!v || typeof v !== 'object' || Array.isArray(v)) return false
  const rec = v as Record<string, unknown>
  if (rec.type === 'api') return isRealInlineKey(rec.key)
  if (rec.type === 'oauth') {
    return (
      isNonEmptyString(rec.access) ||
      isNonEmptyString(rec.refresh) ||
      isNonEmptyString(rec.access_token) ||
      isNonEmptyString(rec.refresh_token) ||
      isNonEmptyString(rec.id_token)
    )
  }
  return false
}

function providerEntryInlineKey(entry: any, providerKey?: string): string | undefined {
  if (!entry || typeof entry !== 'object') return undefined
  const s = isRealInlineKey(entry.settings?.apiKey) ? (entry.settings.apiKey as string) : ''
  const o = isRealInlineKey(entry.options?.apiKey) ? (entry.options.apiKey as string) : ''
  if (s && o && providerKey) {
    check(s === o, 'Ambiguous duplicate OpenCode provider apiKey for ' + providerKey)
  }
  return s || o || undefined
}

function providerEntryHasInlineKey(entry: any): boolean {
  return Boolean(providerEntryInlineKey(entry))
}

function providerEntryBaseUrl(entry: any, providerKey: string): string | undefined {
  if (!entry || typeof entry !== 'object') return undefined
  const s = typeof entry.settings?.baseURL === 'string' ? entry.settings.baseURL.trim() : ''
  const o = typeof entry.options?.baseURL === 'string' ? entry.options.baseURL.trim() : ''
  if (s && o) {
    check(s === o, 'Ambiguous duplicate OpenCode provider baseURL for ' + providerKey)
  }
  return s || o || undefined
}

function preserveCompatibleBaseUrl(keeper: any, dropped: any, providerKey: string) {
  const keepUrl = providerEntryBaseUrl(keeper, providerKey)
  const dropUrl = providerEntryBaseUrl(dropped, providerKey)
  if (!dropUrl) return
  if (keepUrl) {
    check(keepUrl === dropUrl, 'Ambiguous duplicate OpenCode provider baseURL for ' + providerKey)
    return
  }
  if (keeper && typeof keeper === 'object') {
    if (keeper.settings && typeof keeper.settings === 'object') {
      keeper.settings.baseURL = dropUrl
    } else if (keeper.options && typeof keeper.options === 'object') {
      keeper.options.baseURL = dropUrl
    } else {
      keeper.options = { baseURL: dropUrl }
    }
  }
}

function reconcileDuplicateProviderPair(out: Record<string, any>, providerKey: string) {
  if (
    !out.providers ||
    typeof out.providers !== 'object' ||
    !out.provider ||
    typeof out.provider !== 'object' ||
    !Object.hasOwn(out.providers, providerKey) ||
    !Object.hasOwn(out.provider, providerKey)
  ) {
    return
  }
  const pluralKey = providerEntryInlineKey(out.providers[providerKey], providerKey)
  const singularKey = providerEntryInlineKey(out.provider[providerKey], providerKey)
  if (pluralKey && singularKey) {
    check(
      pluralKey === singularKey,
      'Ambiguous duplicate OpenCode provider apiKey for ' + providerKey,
    )
  }
  const keeperKey = singularKey && !pluralKey ? 'provider' : 'providers'
  const droppedKey = keeperKey === 'provider' ? 'providers' : 'provider'
  const keeper = out[keeperKey][providerKey]
  const dropped = out[droppedKey][providerKey]
  preserveCompatibleBaseUrl(keeper, dropped, providerKey)
  for (const [prop, val] of Object.entries(dropped)) {
    if (prop === 'settings' || prop === 'options' || RESERVED_KEYS.has(prop)) continue
    if (!Object.hasOwn(keeper, prop)) {
      keeper[prop] = structuredClone(val)
    } else {
      check(
        stable(keeper[prop]) === stable(val),
        'Ambiguous duplicate OpenCode provider configuration for ' + providerKey,
      )
    }
  }
  for (const bag of ['settings', 'options'] as const) {
    const droppedBag = dropped[bag]
    if (!droppedBag || typeof droppedBag !== 'object' || Array.isArray(droppedBag)) continue
    for (const [subProp, subVal] of Object.entries(droppedBag)) {
      if (subProp === 'apiKey' || subProp === 'baseURL' || RESERVED_KEYS.has(subProp)) continue
      const keeperBag = keeper[bag]
      if (keeperBag && typeof keeperBag === 'object' && Object.hasOwn(keeperBag, subProp)) {
        check(
          stable(keeperBag[subProp]) === stable(subVal),
          'Ambiguous duplicate OpenCode provider configuration for ' + providerKey,
        )
      } else {
        if (!keeper[bag] || typeof keeper[bag] !== 'object' || Array.isArray(keeper[bag])) {
          keeper[bag] = Object.create(null)
        }
        keeper[bag][subProp] = structuredClone(subVal)
      }
    }
  }
  delete out[droppedKey][providerKey]
}

function cloneAllowedTopKeys(obj: Record<string, any>): Record<string, any> {
  const out: Record<string, any> = Object.create(null)
  for (const [k, v] of Object.entries(obj)) {
    if (OPENCODE_CONFIG_TOP_KEYS.has(k) && !RESERVED_KEYS.has(k)) out[k] = structuredClone(v)
  }
  return out
}

function hasAnyProviderApiKey(obj: Record<string, any>): boolean {
  for (const containerKey of ['providers', 'provider'] as const) {
    const c = obj[containerKey]
    if (!c || typeof c !== 'object' || Array.isArray(c)) continue
    for (const [k, val] of Object.entries(c)) {
      if (validName.safeParse(k).success && providerEntryHasInlineKey(val)) return true
    }
  }
  return false
}

function providerHasInlineKeyInObj(obj: Record<string, any> | undefined, provider: string): boolean {
  if (!obj) return false
  for (const containerKey of ['providers', 'provider'] as const) {
    const c = obj[containerKey]
    if (c && typeof c === 'object' && !Array.isArray(c) && Object.hasOwn(c, provider)) {
      if (providerEntryHasInlineKey(c[provider])) return true
    }
  }
  return false
}

function stripInlineApiKeyInContainer(
  obj: Record<string, any>,
  containerKey: 'providers' | 'provider',
  provider: string,
): boolean {
  const c = obj[containerKey]
  if (!c || typeof c !== 'object' || Array.isArray(c) || !Object.hasOwn(c, provider)) return false
  const entry = c[provider]
  if (!entry || typeof entry !== 'object') return false
  let stripped = false
  if (entry.settings && typeof entry.settings === 'object' && 'apiKey' in entry.settings) {
    delete entry.settings.apiKey
    stripped = true
  }
  if (entry.options && typeof entry.options === 'object' && 'apiKey' in entry.options) {
    delete entry.options.apiKey
    stripped = true
  }
  return stripped
}

function stripInlineApiKeyForProvider(obj: Record<string, any>, provider: string): boolean {
  const a = stripInlineApiKeyInContainer(obj, 'providers', provider)
  const b = stripInlineApiKeyInContainer(obj, 'provider', provider)
  return a || b
}

function normalizeProviderEntry(entry: any, providerKey: string) {
  check(
    Boolean(entry && typeof entry === 'object' && !Array.isArray(entry)),
    'Expected OpenCode provider object for ' + providerKey,
  )
  const clone = structuredClone(entry)
  if (clone.settings !== undefined) {
    check(
      Boolean(clone.settings && typeof clone.settings === 'object' && !Array.isArray(clone.settings)),
      'Expected OpenCode provider settings object for ' + providerKey,
    )
    if ('apiKey' in clone.settings && !isRealInlineKey(clone.settings.apiKey)) {
      delete clone.settings.apiKey
    }
    if ('baseURL' in clone.settings) {
      if (typeof clone.settings.baseURL === 'string' && clone.settings.baseURL.trim()) {
        clone.settings.baseURL = clone.settings.baseURL.trim()
      } else {
        delete clone.settings.baseURL
      }
    }
  }
  if (clone.options !== undefined) {
    check(
      Boolean(clone.options && typeof clone.options === 'object' && !Array.isArray(clone.options)),
      'Expected OpenCode provider options object for ' + providerKey,
    )
    if ('apiKey' in clone.options && !isRealInlineKey(clone.options.apiKey)) {
      delete clone.options.apiKey
    }
    if ('baseURL' in clone.options) {
      if (typeof clone.options.baseURL === 'string' && clone.options.baseURL.trim()) {
        clone.options.baseURL = clone.options.baseURL.trim()
      } else {
        delete clone.options.baseURL
      }
    }
  }
  providerEntryBaseUrl(clone, providerKey)
  providerEntryInlineKey(clone, providerKey)
  return clone
}

function sanitizeOpenCodeConfig(
  srcObj: Record<string, any>,
  provider?: string,
  existingDest?: Record<string, any>,
): { obj: Record<string, any>; foundProvider: boolean; providerHasInlineKey: boolean } {
  const out: Record<string, any> = Object.create(null)
  const base = provider && existingDest ? existingDest : undefined
  if (base) {
    for (const [k, v] of Object.entries(base)) {
      if (OPENCODE_CONFIG_TOP_KEYS.has(k) && !RESERVED_KEYS.has(k)) out[k] = structuredClone(v)
    }
  }
  for (const [k, v] of Object.entries(srcObj)) {
    if (!OPENCODE_CONFIG_TOP_KEYS.has(k) || RESERVED_KEYS.has(k)) continue
    if (k === 'providers' || k === 'provider') continue
    if (!provider || !Object.hasOwn(out, k)) out[k] = structuredClone(v)
  }
  let foundProvider = !provider
  let providerHasInlineKey = false
  const updatedContainers = new Set<'providers' | 'provider'>()
  for (const containerKey of ['providers', 'provider'] as const) {
    const srcContainer = srcObj[containerKey]
    if (!srcContainer || typeof srcContainer !== 'object' || Array.isArray(srcContainer)) continue
    if (!provider) {
      const cleanContainer: Record<string, any> = Object.create(null)
      for (const [k, v] of Object.entries(srcContainer)) {
        if (validName.safeParse(k).success) cleanContainer[k] = normalizeProviderEntry(v, k)
      }
      out[containerKey] = cleanContainer
    } else if (Object.hasOwn(srcContainer, provider)) {
      const dstContainer: Record<string, any> = Object.create(null)
      const prev = out[containerKey]
      if (prev && typeof prev === 'object' && !Array.isArray(prev)) {
        for (const [k, v] of Object.entries(prev)) {
          if (!RESERVED_KEYS.has(k)) dstContainer[k] = structuredClone(v)
        }
      }
      const normalized = normalizeProviderEntry(srcContainer[provider], provider)
      dstContainer[provider] = normalized
      out[containerKey] = dstContainer
      updatedContainers.add(containerKey)
      foundProvider = true
      if (providerEntryHasInlineKey(normalized)) providerHasInlineKey = true
    }
  }
  // Ensure `egress-proxy` (`cfg.providers?.[p] ?? cfg.provider?.[p]`) can never pick a shadowed
  // entry: remove duplicate sibling container entries that lack a real inline key (or were not
  // updated in this single-container rotation).
  if (provider) {
    if (updatedContainers.size === 2) {
      reconcileDuplicateProviderPair(out, provider)
    } else if (updatedContainers.size === 1) {
      for (const containerKey of ['providers', 'provider'] as const) {
        if (!updatedContainers.has(containerKey)) {
          const sibling = out[containerKey]
          if (sibling && typeof sibling === 'object' && Object.hasOwn(sibling, provider)) {
            delete sibling[provider]
          }
        }
      }
    }
  } else if (
    out.providers &&
    typeof out.providers === 'object' &&
    out.provider &&
    typeof out.provider === 'object'
  ) {
    // Reconcile every duplicate provider pair across `providers` and `provider` independently of
    // inline-key presence (preserving sole baseURL and rejecting conflicting URLs or API keys).
    for (const key of Object.keys(out.providers)) {
      reconcileDuplicateProviderPair(out, key)
    }
  }
  return { obj: out, foundProvider, providerHasInlineKey }
}

function serializeBoundedJson(obj: Record<string, any>, label: string): Buffer {
  const buf = Buffer.from(JSON.stringify(obj) + '\n', 'utf8')
  check(buf.length <= MAX_FILE_BYTES, 'Serialized credential file exceeds 8 MiB limit: ' + label)
  return buf
}

function assertCredentialSchema(cols: string[], context: string) {
  const missing = REQUIRED_CREDENTIAL_COLS.filter((c) => !cols.includes(c))
  check(
    missing.length === 0,
    'Incompatible OpenCode credential table schema (' +
      context +
      '): missing ' +
      missing.join(', '),
  )
}

async function sanitizeOpenCodeDb(
  srcDbPath: string,
  stageDir: string,
  provider?: string,
  existingDestDbPath?: string,
): Promise<{ stagedPath: string; matchedRows: number }> {
  const { DatabaseSync, backup } = await import('node:sqlite')
  const rawCopy = join(stageDir, 'source.db')
  const srcDb = new DatabaseSync(srcDbPath, { readOnly: true })
  try {
    if (backup) await backup(srcDb, rawCopy)
    else srcDb.prepare('VACUUM INTO ?').run(rawCopy)
  } finally {
    srcDb.close()
  }

  const cleanDb = (dbPath: string, filterProvider?: string, keepExisting = false) => {
    const db = new DatabaseSync(dbPath)
    let matchedRows = 0
    try {
      db.exec('PRAGMA foreign_keys = OFF')
      db.exec('PRAGMA journal_mode = DELETE')
      const tables = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")
        .all() as { name: string }[]
      for (const { name } of tables) {
        if (!OPENCODE_KEEP_TABLES.has(name)) {
          db.exec('DELETE FROM ' + quoteIdent(name))
        }
      }
      const hasCred = tables.some((t) => t.name === 'credential')
      if (hasCred) {
        const cols = (db.prepare('PRAGMA table_info(credential)').all() as { name: string }[]).map(
          (c) => c.name,
        )
        assertCredentialSchema(cols, keepExisting ? 'destination' : 'source')
        db.exec(
          "DELETE FROM credential WHERE id IS NULL OR active IS NOT 1 OR integration_id IS NULL OR typeof(integration_id) != 'text'",
        )
        if (filterProvider && !keepExisting) {
          db.prepare('DELETE FROM credential WHERE integration_id != ?').run(filterProvider)
        }
        const rows = db.prepare('SELECT id, integration_id, value FROM credential').all() as {
          id: unknown
          integration_id: string
          value: unknown
        }[]
        const delRow = db.prepare(
          'DELETE FROM credential WHERE id IS ? AND integration_id IS ? AND value IS ?',
        )
        for (const r of rows) {
          let usable = false
          if (validName.safeParse(r.integration_id).success && typeof r.value === 'string') {
            try {
              usable = isUsableOpenCodeAuthEntry(JSON.parse(r.value))
            } catch {}
          }
          if (!usable) delRow.run(r.id as any, r.integration_id, r.value as any)
        }
        if (filterProvider) {
          matchedRows = Number(
            (
              db
                .prepare('SELECT COUNT(*) AS n FROM credential WHERE integration_id = ?')
                .get(filterProvider) as { n: number }
            ).n,
          )
        } else {
          matchedRows = Number(
            (db.prepare('SELECT COUNT(*) AS n FROM credential').get() as { n: number }).n,
          )
        }
      }
      db.exec('VACUUM')
      for (const forbidden of FORBIDDEN_SESSION_TABLES) {
        const exists = db
          .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?")
          .get(forbidden)
        if (exists) {
          check(
            !db.prepare('SELECT 1 FROM ' + quoteIdent(forbidden) + ' LIMIT 1').get(),
            'Sanitization failed: residual rows in ' + forbidden,
          )
        }
      }
    } finally {
      db.close()
    }
    for (const suffix of ['-wal', '-shm']) rmSync(dbPath + suffix, { force: true })
    return matchedRows
  }

  const matchedRows = cleanDb(rawCopy, provider, false)
  let finalPath = rawCopy

  if (
    provider &&
    existingDestDbPath &&
    lstatSync(existingDestDbPath, { throwIfNoEntry: false }) &&
    matchedRows > 0
  ) {
    // Copy destination DB (and existing WAL if present) into stageDir BEFORE opening SQLite,
    // so staging NEVER creates new -wal/-shm sidecars in destRoot if merge/validation fails.
    const destStageInput = join(stageDir, 'dest-input.db')
    copyFileSync(existingDestDbPath, destStageInput, constants.COPYFILE_EXCL)
    chmodSync(destStageInput, 0o600)
    if (lstatSync(existingDestDbPath + '-wal', { throwIfNoEntry: false })) {
      copyFileSync(existingDestDbPath + '-wal', destStageInput + '-wal', constants.COPYFILE_EXCL)
      chmodSync(destStageInput + '-wal', 0o600)
    }

    const mergedCopy = join(stageDir, 'merged.db')
    const dstDb = new DatabaseSync(destStageInput, { readOnly: true })
    try {
      if (backup) await backup(dstDb, mergedCopy)
      else dstDb.prepare('VACUUM INTO ?').run(mergedCopy)
    } finally {
      dstDb.close()
    }
    cleanDb(mergedCopy, undefined, true)
    const dst = new DatabaseSync(mergedCopy)
    const src = new DatabaseSync(rawCopy, { readOnly: true })
    try {
      const dstHasCred = dst
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='credential'")
        .get()
      const srcHasCred = src
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='credential'")
        .get()
      check(
        Boolean(dstHasCred && srcHasCred),
        'Incompatible OpenCode credential table schema between source and destination',
      )
      const dstCols = (dst.prepare('PRAGMA table_info(credential)').all() as { name: string }[]).map(
        (c) => c.name,
      )
      const srcCols = (src.prepare('PRAGMA table_info(credential)').all() as { name: string }[]).map(
        (c) => c.name,
      )
      assertCredentialSchema(dstCols, 'destination')
      assertCredentialSchema(srcCols, 'source')
      const sortedDst = [...dstCols].sort()
      const sortedSrc = [...srcCols].sort()
      check(
        sortedDst.length === sortedSrc.length &&
          sortedDst.every((c, idx) => c === sortedSrc[idx]),
        'Incompatible OpenCode credential table schema between source and destination',
      )
      dst.exec('PRAGMA foreign_keys = OFF')
      dst.exec('PRAGMA journal_mode = DELETE')
      dst.prepare('DELETE FROM credential WHERE integration_id = ?').run(provider)
      const rows = src
        .prepare(
          'SELECT ' +
            dstCols.map(quoteIdent).join(', ') +
            ' FROM credential WHERE integration_id = ?',
        )
        .all(provider) as Record<string, unknown>[]
      const insert = dst.prepare(
        'INSERT INTO credential (' +
          dstCols.map(quoteIdent).join(', ') +
          ') VALUES (' +
          dstCols.map(() => '?').join(', ') +
          ')',
      )
      for (const row of rows) {
        insert.run(...(dstCols.map((c) => row[c]) as any[]))
      }
      dst.exec('VACUUM')
      finalPath = mergedCopy
    } finally {
      src.close()
      dst.close()
    }
    for (const suffix of ['-wal', '-shm']) rmSync(finalPath + suffix, { force: true })
  }

  chmodSync(finalPath, 0o600)
  const finalSize = lstatSync(finalPath).size
  check(finalSize <= MAX_FILE_BYTES, 'Sanitized OpenCode DB exceeds 8 MiB limit')
  return { stagedPath: finalPath, matchedRows }
}

function fsyncParentDir(path: string) {
  const dirFd = openSync(dirname(path), 'r')
  try {
    fsyncSync(dirFd)
  } finally {
    closeSync(dirFd)
  }
}

function replaceFileDurable(stagedSrc: string, destPath: string) {
  const fd = openSync(stagedSrc, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    fsyncSync(fd)
  } finally {
    closeSync(fd)
  }
  chmodSync(stagedSrc, 0o600)
  renameSync(stagedSrc, destPath)
  fsyncParentDir(destPath)
}

const DARWIN_SECURITY_BIN = '/usr/bin/security'
const DARWIN_AGY_KEYCHAIN_SERVICE = 'gemini'
const DARWIN_AGY_KEYCHAIN_ACCOUNT = 'antigravity-unified'
const AGY_UNIFIED_TOKEN_REL = '.gemini/antigravity-cli/antigravity-oauth-token-unified'
const AGY_UNIFIED_SESSION_REL = '.gemini/antigravity-cli/antigravity-oauth-token-unified-session'
const GO_KEYRING_B64_PREFIX = 'go-keyring-base64:'
const utf8Fatal = new TextDecoder('utf-8', { fatal: true })

export type DarwinKeychainReadResult =
  | { ok: true; data: Buffer }
  | { ok: false; kind: 'not_found' }
  | { ok: false; kind: 'locked' | 'error'; message: string }

function decodeStrictUtf8(buf: Buffer, label: string): string {
  try {
    return utf8Fatal.decode(buf)
  } catch {
    throw Error('Invalid UTF-8 encoding in ' + label)
  }
}

function decodeStrictBase64(b64: string, label: string): Buffer {
  check(b64.length > 0, 'Malformed go-keyring-base64 payload in ' + label)
  const norm = b64.replaceAll('-', '+').replaceAll('_', '/')
  let padded = norm
  if (!norm.includes('=') && norm.length % 4 !== 0) {
    check(norm.length % 4 !== 1, 'Malformed go-keyring-base64 payload in ' + label)
    padded = norm + '='.repeat(4 - (norm.length % 4))
  }
  check(
    padded.length % 4 === 0 && /^[A-Za-z0-9+/]+={0,2}$/.test(padded),
    'Malformed go-keyring-base64 payload in ' + label,
  )
  const decoded = Buffer.from(padded, 'base64')
  check(decoded.toString('base64') === padded, 'Malformed go-keyring-base64 payload in ' + label)
  return decoded
}

function isNonEmptyString(v: unknown): boolean {
  return typeof v === 'string' && v.trim().length > 0
}

function hasRecognizedOAuthToken(parsed: Record<string, any>): boolean {
  if (
    isNonEmptyString(parsed.access_token) ||
    isNonEmptyString(parsed.refresh_token) ||
    isNonEmptyString(parsed.id_token)
  ) {
    return true
  }
  if (isNonEmptyString(parsed.token)) return true
  if (parsed.token && typeof parsed.token === 'object' && !Array.isArray(parsed.token)) {
    const t = parsed.token as Record<string, unknown>
    return (
      isNonEmptyString(t.access_token) ||
      isNonEmptyString(t.refresh_token) ||
      isNonEmptyString(t.id_token)
    )
  }
  return false
}

function parseStrictJsonObject(buf: Buffer, label: string): Record<string, any> {
  const text = decodeStrictUtf8(buf, label)
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch {
    throw Error('Malformed JSON in ' + label)
  }
  check(
    parsed && typeof parsed === 'object' && !Array.isArray(parsed),
    'Expected JSON object in ' + label,
  )
  return parsed as Record<string, any>
}

export function sanitizeGeminiAuth(buf: Buffer, label: string): Buffer {
  const parsed = parseStrictJsonObject(buf, label)
  check(
    typeof parsed.cookie === 'string' && parsed.cookie.trim().length > 0,
    'Gemini auth.json missing non-empty cookie',
  )
  check(
    parsed.authStatus === 'ok',
    'Gemini auth.json is not authenticated (authStatus !== "ok")',
  )
  check(
    Boolean(
      isNonEmptyString(parsed.email) ||
        isNonEmptyString(parsed.gaiaId) ||
        isNonEmptyString(parsed.snlm0e),
    ),
    'Gemini auth.json missing account identity (email, gaiaId, or snlm0e)',
  )
  const clean: Record<string, any> = Object.create(null)
  for (const [k, v] of Object.entries(parsed)) {
    if (!GEMINI_AUTH_ALLOWED_KEYS.has(k) || RESERVED_KEYS.has(k)) continue
    if (k === 'models') {
      check(Array.isArray(v), 'Gemini auth.json models must be an array')
      clean.models = v.map((entry, idx) => {
        check(
          Boolean(entry && typeof entry === 'object' && !Array.isArray(entry)),
          `Gemini auth.json models[${idx}] must be an object`,
        )
        const rec = entry as Record<string, unknown>
        check(
          typeof rec.id === 'string' && typeof rec.displayName === 'string',
          `Gemini auth.json models[${idx}] must have string id and displayName`,
        )
        const cleanModel: Record<string, unknown> = Object.create(null)
        for (const [mk, mv] of Object.entries(rec)) {
          if (!RESERVED_KEYS.has(mk)) cleanModel[mk] = structuredClone(mv)
        }
        return cleanModel
      })
      continue
    }
    clean[k] = structuredClone(v)
  }
  return serializeBoundedJson(clean, label)
}

function unwrapGoKeyringPayload(text: string, label: string): Buffer {
  if (text.startsWith(GO_KEYRING_B64_PREFIX)) {
    const b64 = text.slice(GO_KEYRING_B64_PREFIX.length)
    const decoded = decodeStrictBase64(b64, label)
    check(decoded.length <= MAX_FILE_BYTES, 'macOS Keychain credential for agy exceeds 8 MiB limit')
    return decoded
  }
  const buf = Buffer.from(text, 'utf8')
  check(buf.length <= MAX_FILE_BYTES, 'macOS Keychain credential for agy exceeds 8 MiB limit')
  return buf
}

// Decodes macOS `/usr/bin/security find-generic-password -w` output for Agy (`zalando/go-keyring`),
// handling direct JSON, `go-keyring-base64:` payloads, and hex-encoded UTF-8 output (emitted by
// `security` whenever stored values contain newlines or non-ASCII bytes).
export function decodeDarwinKeychainSecret(raw: string): Buffer {
  const label = 'macOS Keychain gemini/antigravity-unified'
  const trimmed = raw.replace(/[\r\n]+$/, '')
  check(trimmed.length > 0, 'Empty macOS Keychain credential for agy')
  // Outer cap allows up to 8 MiB decoded JSON -> ~10.7 MiB base64 -> ~21.4 MiB hex-encoded base64.
  check(
    Buffer.byteLength(trimmed, 'utf8') <= MAX_FILE_BYTES * 3 + 128,
    'macOS Keychain credential for agy exceeds 8 MiB limit',
  )
  let buf: Buffer
  if (
    !trimmed.trimStart().startsWith('{') &&
    !trimmed.startsWith(GO_KEYRING_B64_PREFIX) &&
    trimmed.length % 2 === 0 &&
    /^[0-9a-fA-F]+$/.test(trimmed)
  ) {
    const hexBytes = Buffer.from(trimmed, 'hex')
    const hexText = decodeStrictUtf8(hexBytes, label)
    buf = unwrapGoKeyringPayload(hexText, label)
  } else {
    buf = unwrapGoKeyringPayload(trimmed, label)
  }
  check(buf.length <= MAX_FILE_BYTES, 'macOS Keychain credential for agy exceeds 8 MiB limit')
  const parsed = parseStrictJsonObject(buf, label)
  check(
    hasRecognizedOAuthToken(parsed),
    'macOS Keychain entry for agy does not contain an OAuth token',
  )
  return buf
}

export function readDarwinAgyKeychainToken(): DarwinKeychainReadResult {
  if (
    process.platform !== 'darwin' ||
    !lstatSync(DARWIN_SECURITY_BIN, { throwIfNoEntry: false })
  ) {
    return { ok: false, kind: 'not_found' }
  }
  const res = spawnSync(
    DARWIN_SECURITY_BIN,
    [
      'find-generic-password',
      '-s',
      DARWIN_AGY_KEYCHAIN_SERVICE,
      '-a',
      DARWIN_AGY_KEYCHAIN_ACCOUNT,
      '-w',
    ],
    {
      encoding: 'utf8',
      timeout: 15000,
      killSignal: 'SIGKILL',
      maxBuffer: MAX_FILE_BYTES * 3 + 4096,
      stdio: ['ignore', 'pipe', 'pipe'],
    },
  )
  if (res.error) {
    return {
      ok: false,
      kind: 'error',
      message: 'Failed to execute macOS security tool for agy Keychain lookup',
    }
  }
  if (res.status === 0 && res.signal === null) {
    return { ok: true, data: decodeDarwinKeychainSecret(String(res.stdout ?? '')) }
  }
  const stderr = String(res.stderr ?? '')
  if (res.status === 44) {
    return { ok: false, kind: 'not_found' }
  }
  if (res.status === 36 || /user interaction is not allowed/i.test(stderr)) {
    return {
      ok: false,
      kind: 'locked',
      message:
        'macOS Keychain for agy is locked or requires GUI interaction (exit 36). Run `omen auth import agy` directly in a local macOS terminal (not over SSH), or run `omen auth login agy`.',
    }
  }
  return {
    ok: false,
    kind: 'error',
    message:
      'macOS Keychain access denied or failed for agy (' +
      (res.signal ? 'signal ' + res.signal : 'exit ' + String(res.status)) +
      '). Run `omen auth import agy` in a local macOS terminal and allow Keychain access, or run `omen auth login agy`.',
  }
}

export interface ImportResult {
  engine: Identity['engine']
  account: string
  scope: Scope['accountScope']
  provider?: string
  importedFiles: string[]
  skippedMissing: string[]
  importedFromKeychain?: boolean
  warnings?: string[]
}

export async function importProfile(
  scope: Scope,
  identity: Identity,
  options: {
    from?: string
    provider?: string
    /** Internal test hook invoked before committing each destination file. */
    onBeforeCommitFile?: (rel: string, index: number) => void
    /** Internal test hook to inject macOS Keychain lookup without OS dependency. */
    readDarwinKeychain?: () => DarwinKeychainReadResult
  } = {},
): Promise<ImportResult> {
  const { from, provider, onBeforeCommitFile, readDarwinKeychain } = options
  if (provider !== undefined) {
    check(identity.engine === 'opencode', 'Provider filter is only supported for opencode')
    check(validName.safeParse(provider).success, 'Invalid provider name')
  }
  const destRoot = profileHome(scope, identity)
  const mappings = sourceMapping(identity.engine, from)
  for (const m of mappings) {
    check(
      !insideOrSame(destRoot, m.root) && !insideOrSame(destRoot, m.full),
      'Refusing to import credentials from destination Omen profile directory',
    )
  }

  const release = lockProfile(scope, identity, 4)
  try {
    let stageDir: string | undefined
    let preserveStageDir = false
    let committed = false
    const priorStranded = findStrandedImports(destRoot)
    const isolatedRecovery = priorStranded.length > 0 && scope.accountScope === 'isolated'
    if (priorStranded.length && provider !== undefined && !isolatedRecovery) {
      const accountFlag = identity.account !== 'default' ? ' --account ' + identity.account : ''
      throw Error(
        'Profile requires full recovery after incomplete credential import; re-run `omen auth import ' +
          identity.engine +
          accountFlag +
          '` without a provider filter',
      )
    }
    try {
      stageDir = mkdtempSync(join(destRoot, IMPORT_STAGE_PREFIX))
      chmodSync(stageDir, 0o700)

      const importedFiles: string[] = []
      const skippedMissing: string[] = []
      const warnings: string[] = []
      const plannedWrites: { rel: string; data?: Buffer; stagedPath?: string }[] = []
      let hasCredentialArtifact = false
      let importedFromKeychain = false

      if (identity.engine === 'opencode') {
        let providerHits = 0
        let configWritten = false
        let sourceConfigProvidedInlineKey = false
        let sourceAuthProvidedProvider = false
        let rotatedExternalCredential = false
        let rotatedDbCredential = false
        let existingDestCfg: Record<string, any> | undefined
        let existingDestCfgRel: string | undefined

        if (provider && !isolatedRecovery) {
          for (const destCfgRel of ['.config/opencode/opencode.json', '.config/opencode/opencode.jsonc']) {
            const p = join(destRoot, destCfgRel)
            const existingBuf = readSafeRegularFile(destRoot, p, destCfgRel)
            if (existingBuf) {
              existingDestCfg = parseJsoncObject(existingBuf, destCfgRel)
              existingDestCfgRel = destCfgRel
              break
            }
          }
        }

        for (const m of mappings) {
          if (m.rel === '.config/opencode/opencode.json' || m.rel === '.config/opencode/opencode.jsonc') {
            if (configWritten) continue
            const buf = readSafeRegularFile(m.root, m.full, m.rel)
            if (!buf) {
              skippedMissing.push(m.rel)
              continue
            }
            const srcObj = parseJsoncObject(buf, m.rel)
            const { obj, foundProvider, providerHasInlineKey } = sanitizeOpenCodeConfig(
              srcObj,
              provider,
              existingDestCfg,
            )
            if (!provider || foundProvider) {
              if (provider && foundProvider) providerHits++
              if (provider ? providerHasInlineKey : hasAnyProviderApiKey(obj)) {
                hasCredentialArtifact = true
              }
              if (providerHasInlineKey) sourceConfigProvidedInlineKey = true
              plannedWrites.push({
                rel: '.config/opencode/opencode.json',
                data: serializeBoundedJson(obj, '.config/opencode/opencode.json'),
              })
              configWritten = true
            }
          } else if (m.rel === '.local/share/opencode/auth.json') {
            const buf = readSafeRegularFile(m.root, m.full, m.rel)
            if (!buf) {
              skippedMissing.push(m.rel)
              continue
            }
            const srcAuth = parseJsonObject(buf, m.rel)
            if (provider) {
              if (Object.hasOwn(srcAuth, provider) && isUsableOpenCodeAuthEntry(srcAuth[provider])) {
                providerHits++
                hasCredentialArtifact = true
                sourceAuthProvidedProvider = true
                rotatedExternalCredential = true
                const destAuthPath = join(destRoot, m.rel)
                const existingBuf = isolatedRecovery
                  ? undefined
                  : readSafeRegularFile(destRoot, destAuthPath, m.rel)
                const destAuth: Record<string, any> = Object.create(null)
                if (existingBuf) {
                  for (const [k, v] of Object.entries(parseJsonObject(existingBuf, m.rel))) {
                    if (!RESERVED_KEYS.has(k)) destAuth[k] = v
                  }
                }
                destAuth[provider] = structuredClone(srcAuth[provider])
                plannedWrites.push({
                  rel: m.rel,
                  data: serializeBoundedJson(destAuth, m.rel),
                })
              }
            } else {
              const cleanAuth: Record<string, any> = Object.create(null)
              for (const [k, v] of Object.entries(srcAuth)) {
                if (validName.safeParse(k).success && isUsableOpenCodeAuthEntry(v)) {
                  cleanAuth[k] = v
                }
              }
              if (Object.keys(cleanAuth).length > 0) {
                hasCredentialArtifact = true
                plannedWrites.push({
                  rel: m.rel,
                  data: serializeBoundedJson(cleanAuth, m.rel),
                })
              }
            }
          } else if (m.rel === '.local/share/opencode/opencode.db') {
            if (!assertSafeDbSource(m.root, m.full)) {
              skippedMissing.push(m.rel)
              continue
            }
            const destDbPath = join(destRoot, m.rel)
            const hasExistingDestDb = !isolatedRecovery && assertSafeDbSource(destRoot, destDbPath)
            const { stagedPath, matchedRows } = await sanitizeOpenCodeDb(
              m.full,
              stageDir,
              provider,
              hasExistingDestDb ? destDbPath : undefined,
            )
            if (matchedRows > 0) hasCredentialArtifact = true
            if (!provider || matchedRows > 0) {
              if (provider && matchedRows > 0) {
                providerHits++
                rotatedExternalCredential = true
                rotatedDbCredential = true
              }
              plannedWrites.push({ rel: m.rel, stagedPath })
            }
          }
        }

        // When rotating a provider via auth.json or opencode.db without a new inline apiKey,
        // strip any stale inline apiKey on that provider in destination opencode.json so the
        // egress proxy does not keep selecting the older inline key.
        if (
          provider &&
          !isolatedRecovery &&
          rotatedExternalCredential &&
          !sourceConfigProvidedInlineKey &&
          existingDestCfg &&
          providerHasInlineKeyInObj(existingDestCfg, provider)
        ) {
          const existingPlanned = plannedWrites.find(
            (w) => w.rel === '.config/opencode/opencode.json',
          )
          const targetObj = existingPlanned?.data
            ? parseJsoncObject(existingPlanned.data, '.config/opencode/opencode.json')
            : cloneAllowedTopKeys(existingDestCfg)
          if (stripInlineApiKeyForProvider(targetObj, provider)) {
            const data = serializeBoundedJson(targetObj, '.config/opencode/opencode.json')
            if (existingPlanned) {
              existingPlanned.data = data
            } else {
              plannedWrites.push({ rel: '.config/opencode/opencode.json', data })
              if (existingDestCfgRel === '.config/opencode/opencode.jsonc') configWritten = true
            }
          }
        }

        // Similarly, when rotating a provider via opencode.db without a new auth.json entry,
        // remove any stale auth.json entry for that provider so it does not shadow opencode.db.
        if (provider && !isolatedRecovery && rotatedDbCredential && !sourceAuthProvidedProvider) {
          const destAuthPath = join(destRoot, '.local/share/opencode/auth.json')
          const existingAuthBuf = readSafeRegularFile(
            destRoot,
            destAuthPath,
            '.local/share/opencode/auth.json',
          )
          if (existingAuthBuf) {
            const parsedDestAuth = parseJsonObject(existingAuthBuf, '.local/share/opencode/auth.json')
            if (Object.hasOwn(parsedDestAuth, provider)) {
              const cleanDestAuth: Record<string, any> = Object.create(null)
              for (const [k, v] of Object.entries(parsedDestAuth)) {
                if (!RESERVED_KEYS.has(k) && k !== provider) cleanDestAuth[k] = v
              }
              plannedWrites.push({
                rel: '.local/share/opencode/auth.json',
                data: serializeBoundedJson(cleanDestAuth, '.local/share/opencode/auth.json'),
              })
            }
          }
        }

        if (provider) {
          check(
            providerHits > 0 && hasCredentialArtifact,
            'Provider credential not found in source OpenCode profile: ' + provider,
          )
        } else {
          check(
            plannedWrites.length > 0 && hasCredentialArtifact,
            'No credential files found for opencode in source directory',
          )
        }
      } else {
        for (const m of mappings) {
          const buf = readSafeRegularFile(m.root, m.full, m.rel)
          if (!buf) {
            skippedMissing.push(m.rel)
            continue
          }
          if (identity.engine === 'gemini' && m.rel === GEMINI_AUTH_REL) {
            const sanitized = sanitizeGeminiAuth(buf, m.rel)
            hasCredentialArtifact = true
            plannedWrites.push({ rel: m.rel, data: sanitized })
            continue
          }
          if (identity.engine === 'agy' && m.rel === AGY_UNIFIED_TOKEN_REL) {
            // A zero-byte / whitespace-only placeholder on disk is not a real credential and
            // must not suppress macOS Keychain lookup or overwrite an existing working token.
            if (buf.toString('utf8').trim().length === 0) {
              skippedMissing.push(m.rel)
              continue
            }
            const parsed = parseStrictJsonObject(buf, m.rel)
            check(
              hasRecognizedOAuthToken(parsed),
              'Agy credential file does not contain an OAuth token: ' + m.rel,
            )
            hasCredentialArtifact = true
            plannedWrites.push({ rel: m.rel, data: buf })
            continue
          }
          if (m.rel.endsWith('.json')) {
            const parsed = parseStrictJsonObject(buf, m.rel)
            if (CREDENTIAL_BEARING_FILES[identity.engine].has(m.rel)) {
              if (identity.engine === 'agy') {
                if (hasRecognizedOAuthToken(parsed)) hasCredentialArtifact = true
              } else {
                hasCredentialArtifact = true
              }
            }
          } else if (CREDENTIAL_BEARING_FILES[identity.engine].has(m.rel)) {
            hasCredentialArtifact = true
          }
          plannedWrites.push({ rel: m.rel, data: buf })
        }
        // On macOS, `agy` stores its unified OAuth token in login Keychain (`gemini / antigravity-unified`)
        // rather than on disk. When importing from the live host (not `--from`) and no non-empty file-based
        // unified token exists, transparently read and validate the Keychain entry into Omen's isolated store.
        const hasUnifiedTokenFile = plannedWrites.some((w) => w.rel === AGY_UNIFIED_TOKEN_REL)
        if (
          identity.engine === 'agy' &&
          from === undefined &&
          !hasUnifiedTokenFile &&
          (process.platform === 'darwin' || readDarwinKeychain !== undefined)
        ) {
          const kc = (readDarwinKeychain ?? readDarwinAgyKeychainToken)()
          if (kc.ok) {
            const validated = parseStrictJsonObject(kc.data, 'macOS Keychain gemini/antigravity-unified')
            check(
              hasRecognizedOAuthToken(validated),
              'macOS Keychain entry for agy does not contain an OAuth token',
            )
            plannedWrites.push({ rel: AGY_UNIFIED_TOKEN_REL, data: kc.data })
            const skipIdx = skippedMissing.indexOf(AGY_UNIFIED_TOKEN_REL)
            if (skipIdx >= 0) skippedMissing.splice(skipIdx, 1)
            // macOS Keychain mode does not write the file-based session marker on disk,
            // whereas `agy` under file-based storage (`SSH_CONNECTION`) requires this
            // 0-byte companion marker to recognize the imported unified token as signed in.
            if (!plannedWrites.some((w) => w.rel === AGY_UNIFIED_SESSION_REL)) {
              plannedWrites.push({ rel: AGY_UNIFIED_SESSION_REL, data: Buffer.alloc(0) })
              const sessSkipIdx = skippedMissing.indexOf(AGY_UNIFIED_SESSION_REL)
              if (sessSkipIdx >= 0) skippedMissing.splice(sessSkipIdx, 1)
            }
            hasCredentialArtifact = true
            importedFromKeychain = true
          } else if (kc.kind === 'locked' || kc.kind === 'error') {
            // NEVER erase an existing working unified token in destRoot when host Keychain is locked/denied!
            // Use lstatSync(..., { throwIfNoEntry: false }) so transient EIO/EACCES fails closed instead of
            // misclassifying an existing destination credential as absent.
            const destHasUnified = Boolean(
              lstatSync(join(destRoot, AGY_UNIFIED_TOKEN_REL), { throwIfNoEntry: false }),
            )
            if (destHasUnified || !hasCredentialArtifact) throw Error(kc.message)
            warnings.push(kc.message)
          }
        }
        check(
          plannedWrites.length > 0 && hasCredentialArtifact,
          'No credential files found for ' + identity.engine + ' in source directory',
        )
      }

      // Build recoverable backups of every destination file that will be overwritten or removed.
      // All backups live on the same filesystem inside stageDir so rollback uses zero-allocation
      // renameSync (resilient even under persistent ENOSPC).
      const writtenSet = new Set(plannedWrites.map((w) => w.rel))
      const toRemove = new Set<string>()
      if (identity.engine === 'opencode' && writtenSet.has('.config/opencode/opencode.json')) {
        toRemove.add('.config/opencode/opencode.jsonc')
      }
      if (!provider || isolatedRecovery) {
        for (const rel of allowedProfileFiles(identity.engine)) {
          if (!writtenSet.has(rel)) toRemove.add(rel)
        }
      }
      // Only remove OpenCode SQLite sidecars when opencode.db itself is being replaced or removed.
      if (
        identity.engine === 'opencode' &&
        (writtenSet.has('.local/share/opencode/opencode.db') ||
          toRemove.has('.local/share/opencode/opencode.db'))
      ) {
        toRemove.add('.local/share/opencode/opencode.db-wal')
        toRemove.add('.local/share/opencode/opencode.db-shm')
      }

      const touchedRels = [...new Set([...writtenSet, ...toRemove])]
      const backupDir = join(stageDir, 'backup')
      mkdirSync(backupDir, { mode: 0o700 })
      const backups = new Map<string, string | null>()
      for (const [idx, rel] of touchedRels.entries()) {
        const destPath = join(destRoot, rel)
        // Use lstatSync(..., { throwIfNoEntry: false }) so only confirmed ENOENT records a null backup;
        // transient EIO/EACCES aborts staging before any mutation instead of causing rollback deletion.
        if (lstatSync(destPath, { throwIfNoEntry: false })) {
          const bPath = join(backupDir, String(idx))
          copyFileSync(destPath, bPath, constants.COPYFILE_EXCL)
          chmodSync(bPath, 0o600)
          const fd = openSync(bPath, constants.O_RDONLY | constants.O_NOFOLLOW)
          try {
            fsyncSync(fd)
          } finally {
            closeSync(fd)
          }
          backups.set(rel, bPath)
        } else {
          backups.set(rel, null)
        }
      }
      fsyncParentDir(join(backupDir, '0'))

      // Exclusive profile lock fences all readers during commit; run `invalidate()` INSIDE the
      // commit try/catch. Because `invalidate()` discards cached projections BEFORE atomically
      // updating the generation marker, any cache or ENOSPC error leaves the generation marker
      // untouched (never observed as a spurious bump by the lockless scheduler) and rolls back
      // destination files cleanly on the same filesystem.
      try {
        for (const [idx, w] of plannedWrites.entries()) {
          onBeforeCommitFile?.(w.rel, idx)
          ensurePrivateSubdir(destRoot, w.rel)
          const destPath = join(destRoot, w.rel)
          if (w.stagedPath) {
            replaceFileDurable(w.stagedPath, destPath)
          } else if (w.data !== undefined) {
            atomic(destPath, w.data)
          }
          importedFiles.push(w.rel)
        }
        for (const rel of toRemove) {
          rmSync(join(destRoot, rel), { force: true })
        }
        // Generation marker rename is the atomic commit point; once published, never roll back
        // already-committed credentials if post-rename parent-directory fsync fails.
        invalidate(scope, identity, () => {
          committed = true
        })
      } catch (commitErr) {
        if (committed) throw commitErr
        const rollbackErrors: string[] = []
        for (const [rel, bPath] of backups.entries()) {
          const destPath = join(destRoot, rel)
          try {
            if (bPath !== null) {
              ensurePrivateSubdir(destRoot, rel)
              // Same-filesystem rename requires zero additional disk blocks (safe under ENOSPC).
              // If backup is missing/unreadable, renameSync throws into rollbackErrors instead of
              // silently deleting the destination file.
              renameSync(bPath, destPath)
              fsyncParentDir(destPath)
            } else {
              rmSync(destPath, { force: true })
            }
          } catch (rbErr) {
            rollbackErrors.push(rel + ': ' + (rbErr instanceof Error ? rbErr.message : String(rbErr)))
          }
        }
        if (rollbackErrors.length) {
          preserveStageDir = true
          // Partially restored credentials must not remain paired with the previous generation.
          // Preserving `.omen-import-stage-*` inside `destRoot` also fails closed in
          // `projectProfile()` even if the filesystem became read-only (zero extra writes required).
          try {
            invalidate(scope, identity)
          } catch {
            try {
              bumpGeneration(scope, identity)
            } catch {}
          }
          throw Error(
            'Import commit failed (' +
              (commitErr instanceof Error ? commitErr.message : String(commitErr)) +
              ') and rollback was incomplete (backups preserved in ' +
              backupDir +
              '): ' +
              rollbackErrors.join('; '),
          )
        }
        throw commitErr
      }

      // Clean up both our staging dir and any prior stranded recovery dirs BEFORE reporting success.
      // If cleanup fails after commit, surface the error without rolling back published credentials
      // so the CLI never falsely reports `import: 'completed'` while `projectProfile()` stays blocked.
      const cleanupErrors: string[] = []
      const currentStage = stageDir
      stageDir = undefined
      if (currentStage) {
        try {
          rmSync(currentStage, { recursive: true, force: true })
        } catch (e) {
          cleanupErrors.push(currentStage + ': ' + (e instanceof Error ? e.message : String(e)))
        }
      }
      for (const stale of priorStranded) {
        try {
          rmSync(join(destRoot, stale), { recursive: true, force: true })
        } catch (e) {
          cleanupErrors.push(stale + ': ' + (e instanceof Error ? e.message : String(e)))
        }
      }
      if (cleanupErrors.length) {
        throw Error(
          'Credentials were committed, but recovery cleanup of staging directories failed (profile remains locked until cleared): ' +
            cleanupErrors.join('; '),
        )
      }

      return {
        engine: identity.engine,
        account: identity.account,
        scope: scope.accountScope,
        ...(provider ? { provider } : {}),
        importedFiles,
        skippedMissing,
        ...(importedFromKeychain ? { importedFromKeychain: true } : {}),
        ...(warnings.length ? { warnings } : {}),
      }
    } finally {
      if (stageDir && !preserveStageDir) {
        try {
          rmSync(stageDir, { recursive: true, force: true })
        } catch {}
      }
    }
  } finally {
    release()
  }
}
