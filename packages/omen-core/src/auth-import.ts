import {
  chmodSync,
  closeSync,
  constants,
  copyFileSync,
  existsSync,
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
import { atomic, check, privateDir } from './paths.js'
import {
  allowedProfileFiles,
  invalidate,
  lockProfile,
  profileHome,
  type Identity,
  type Scope,
} from './profiles.js'

const MAX_FILE_BYTES = 8 * 1024 * 1024
const SENTINEL = 'omen-proxy-injected'
const RESERVED_KEYS = new Set(['__proto__', 'constructor', 'prototype'])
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
  if (!existsSync(raw)) return undefined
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
  const codexHome = explicit ? undefined : resolveEnvDir('CODEX_HOME')
  const xdgConfig = explicit ? undefined : resolveEnvDir('XDG_CONFIG_HOME')
  const xdgData = explicit ? undefined : resolveEnvDir('XDG_DATA_HOME')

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

function providerEntryHasInlineKey(entry: any): boolean {
  if (!entry || typeof entry !== 'object') return false
  return isRealInlineKey(entry.settings?.apiKey) || isRealInlineKey(entry.options?.apiKey)
}

function hasAnyProviderApiKey(obj: Record<string, any>): boolean {
  for (const containerKey of ['providers', 'provider'] as const) {
    const c = obj[containerKey]
    if (!c || typeof c !== 'object' || Array.isArray(c)) continue
    for (const val of Object.values(c)) {
      if (providerEntryHasInlineKey(val)) return true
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

function normalizeProviderEntry(entry: any) {
  const clone = structuredClone(entry)
  if (clone && typeof clone === 'object') {
    if (clone.settings && typeof clone.settings === 'object' && 'apiKey' in clone.settings) {
      if (!isRealInlineKey(clone.settings.apiKey)) delete clone.settings.apiKey
    }
    if (clone.options && typeof clone.options === 'object' && 'apiKey' in clone.options) {
      if (!isRealInlineKey(clone.options.apiKey)) delete clone.options.apiKey
    }
  }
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
        if (!RESERVED_KEYS.has(k)) cleanContainer[k] = normalizeProviderEntry(v)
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
      const normalized = normalizeProviderEntry(srcContainer[provider])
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
    if (providerHasInlineKey) {
      for (const containerKey of ['providers', 'provider'] as const) {
        const c = out[containerKey]
        if (
          c &&
          typeof c === 'object' &&
          Object.hasOwn(c, provider) &&
          (!updatedContainers.has(containerKey) || !providerEntryHasInlineKey(c[provider]))
        ) {
          delete c[provider]
        }
      }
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
        db.exec('DELETE FROM credential WHERE active = 0')
        if (filterProvider && !keepExisting) {
          db.prepare('DELETE FROM credential WHERE integration_id != ?').run(filterProvider)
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

  if (provider && existingDestDbPath && existsSync(existingDestDbPath) && matchedRows > 0) {
    // Copy destination DB (and existing WAL if present) into stageDir BEFORE opening SQLite,
    // so staging NEVER creates new -wal/-shm sidecars in destRoot if merge/validation fails.
    const destStageInput = join(stageDir, 'dest-input.db')
    copyFileSync(existingDestDbPath, destStageInput, constants.COPYFILE_EXCL)
    chmodSync(destStageInput, 0o600)
    if (existsSync(existingDestDbPath + '-wal')) {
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

export interface ImportResult {
  engine: Identity['engine']
  account: string
  scope: Scope['accountScope']
  provider?: string
  importedFiles: string[]
  skippedMissing: string[]
}

export async function importProfile(
  scope: Scope,
  identity: Identity,
  options: {
    from?: string
    provider?: string
    /** Internal test hook invoked before committing each destination file. */
    onBeforeCommitFile?: (rel: string, index: number) => void
  } = {},
): Promise<ImportResult> {
  const { from, provider, onBeforeCommitFile } = options
  if (provider !== undefined) {
    check(identity.engine === 'opencode', 'Provider filter is only supported for opencode')
    check(!RESERVED_KEYS.has(provider), 'Invalid provider name')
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
  let stageDir: string | undefined
  let preserveStageDir = false
  try {
    stageDir = mkdtempSync(join(destRoot, '.import-'))
    chmodSync(stageDir, 0o700)

    const importedFiles: string[] = []
    const skippedMissing: string[] = []
    const plannedWrites: { rel: string; data?: Buffer; stagedPath?: string }[] = []
    let hasCredentialArtifact = false

    if (identity.engine === 'opencode') {
      let providerHits = 0
      let configWritten = false
      let sourceConfigProvidedInlineKey = false
      let sourceAuthProvidedProvider = false
      let rotatedExternalCredential = false
      let rotatedDbCredential = false
      let existingDestCfg: Record<string, any> | undefined
      let existingDestCfgRel: string | undefined

      if (provider) {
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
            if (Object.hasOwn(srcAuth, provider)) {
              providerHits++
              hasCredentialArtifact = true
              sourceAuthProvidedProvider = true
              rotatedExternalCredential = true
              const destAuthPath = join(destRoot, m.rel)
              const existingBuf = readSafeRegularFile(destRoot, destAuthPath, m.rel)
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
              if (!RESERVED_KEYS.has(k)) cleanAuth[k] = v
            }
            if (Object.keys(cleanAuth).length > 0) hasCredentialArtifact = true
            plannedWrites.push({
              rel: m.rel,
              data: serializeBoundedJson(cleanAuth, m.rel),
            })
          }
        } else if (m.rel === '.local/share/opencode/opencode.db') {
          if (!assertSafeDbSource(m.root, m.full)) {
            skippedMissing.push(m.rel)
            continue
          }
          const destDbPath = join(destRoot, m.rel)
          const hasExistingDestDb = assertSafeDbSource(destRoot, destDbPath)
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
          : sanitizeOpenCodeConfig(existingDestCfg).obj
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
      if (provider && rotatedDbCredential && !sourceAuthProvidedProvider) {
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
        if (m.rel.endsWith('.json')) {
          parseJsonObject(buf, m.rel)
        }
        if (CREDENTIAL_BEARING_FILES[identity.engine].has(m.rel)) {
          hasCredentialArtifact = true
        }
        plannedWrites.push({ rel: m.rel, data: buf })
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
    if (!provider) {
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
      if (existsSync(destPath)) {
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
    // commit try/catch so even an ENOSPC during invalidation rolls back destination files cleanly
    // (or preserves backups on incomplete rollback).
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
      invalidate(scope, identity)
    } catch (commitErr) {
      const rollbackErrors: string[] = []
      for (const [rel, bPath] of backups.entries()) {
        const destPath = join(destRoot, rel)
        try {
          if (bPath && existsSync(bPath)) {
            ensurePrivateSubdir(destRoot, rel)
            // Same-filesystem rename requires zero additional disk blocks (safe under ENOSPC).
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
        // Best-effort cache invalidation without masking the combined rollback error.
        try {
          invalidate(scope, identity)
        } catch {}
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

    return {
      engine: identity.engine,
      account: identity.account,
      scope: scope.accountScope,
      ...(provider ? { provider } : {}),
      importedFiles,
      skippedMissing,
    }
  } finally {
    if (stageDir && !preserveStageDir) rmSync(stageDir, { recursive: true, force: true })
    release()
  }
}
