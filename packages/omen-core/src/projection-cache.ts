import {
  chmodSync,
  closeSync,
  constants,
  copyFileSync,
  existsSync,
  lstatSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs'
import { spawnSync } from 'node:child_process'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { parse as parseJsonc, type ParseError } from 'jsonc-parser'
import { check, hash, privateDir, state } from './paths.js'

const SENTINEL = 'omen-proxy-injected'
const builds = new Map<string, Promise<void>>()
function folder(key: string) {
  return privateDir(join(privateDir(state), 'projection-cache', hash(key)))
}
export function discardProjection(key: string) {
  const parent = folder(key)
  for (const file of readdirSync(parent))
    rmSync(join(parent, file), { recursive: true, force: true })
}

function stamp(path: string) {
  const st = lstatSync(path, { bigint: true, throwIfNoEntry: false })
  if (!st) return ''
  check(st.isFile() && st.nlink === 1n && realpathSync(path) === path, 'Unsafe profile source')
  if (path.endsWith('-wal') && st.size === 0n) return ''
  return [st.dev, st.ino, st.size, st.mtimeNs, st.ctimeNs].join('.')
}

export type ProjectionPolicy = {
  scrubProviders?: string[]
  activeProvider?: string
}

// Fail-closed OpenCode credential isolation & API-key scrubbing:
// 1. Unrelated providers are stripped from the projected auth.json, opencode.json, and opencode.db.
// 2. For scrubProviders, every API-key credential (active or historical) is replaced with SENTINEL.
// 3. Any parse/scrub error fails closed (NEVER falls back to copying raw credentials).
async function capture(src: string, dest: string, relative: string, policy: ProjectionPolicy) {
  const scrub = policy.scrubProviders ?? []
  const active = policy.activeProvider
  const isolate = Boolean(active || scrub.length)

  if (!src.endsWith('.db')) {
    check(lstatSync(src).size <= 8 * 1024 * 1024, 'Profile file exceeds projection limit')
    if (isolate && relative === '.local/share/opencode/auth.json') {
      const parsed = JSON.parse(readFileSync(src, 'utf8'))
      check(parsed && typeof parsed === 'object' && !Array.isArray(parsed), 'Invalid OpenCode auth.json')
      const minimal: Record<string, any> = {}
      for (const [prov, entry] of Object.entries<any>(parsed)) {
        if (active && prov !== active) continue
        if (scrub.includes(prov) && entry?.type === 'api') {
          check(typeof entry.key === 'string', 'Malformed OpenCode API credential')
          minimal[prov] = { ...entry, key: SENTINEL }
        } else {
          minimal[prov] = entry
        }
      }
      writeFileSync(dest, JSON.stringify(minimal), { mode: 0o600, flag: 'wx' })
    } else if (
      isolate &&
      (relative === '.config/opencode/opencode.json' || relative === '.config/opencode/opencode.jsonc')
    ) {
      const errors: ParseError[] = []
      const parsed = parseJsonc(readFileSync(src, 'utf8'), errors, { allowTrailingComma: true })
      check(!errors.length && parsed && typeof parsed === 'object', 'Invalid OpenCode config JSONC')
      for (const containerKey of ['providers', 'provider'] as const) {
        const container = parsed[containerKey]
        if (!container || typeof container !== 'object') continue
        const filtered: Record<string, any> = {}
        for (const [prov, val] of Object.entries<any>(container)) {
          if (active && prov !== active) continue
          const clone = structuredClone(val)
          if (scrub.includes(prov)) {
            if (typeof clone?.settings?.apiKey === 'string') clone.settings.apiKey = SENTINEL
            if (typeof clone?.options?.apiKey === 'string') clone.options.apiKey = SENTINEL
          }
          filtered[prov] = clone
        }
        parsed[containerKey] = filtered
      }
      writeFileSync(dest, JSON.stringify(parsed), { mode: 0o600, flag: 'wx' })
    } else {
      copyFileSync(src, dest, constants.COPYFILE_FICLONE | constants.COPYFILE_EXCL)
    }
  } else {
    const { DatabaseSync, backup } = await import('node:sqlite')
    const db = new DatabaseSync(src, { readOnly: true })
    try {
      if (backup) await backup(db, dest)
      else db.prepare('VACUUM INTO ?').run(dest)
    } finally {
      db.close()
    }
    // Validate the exact coherent image, including all committed WAL data.
    const snapshot = new DatabaseSync(dest)
    try {
      snapshot.exec('PRAGMA journal_mode=DELETE')
      for (const { name } of snapshot
        .prepare(
          "SELECT name FROM sqlite_schema WHERE type='table' AND name IN ('session','sessions','session_v2','session_message','session_part','session_inbox','codemode_repl_session')",
        )
        .all())
        check(
          !snapshot.prepare('SELECT 1 FROM "' + name + '" LIMIT 1').get(),
          'Use a login-only OpenCode profile without task history',
        )
      if (isolate) {
        const hasCred = snapshot
          .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='credential'")
          .get()
        if (hasCred) {
          if (active) {
            snapshot.prepare('DELETE FROM credential WHERE integration_id != ?').run(active)
          }
          // Scrub ALL remaining rows (both active=1 and inactive/historical rows) fail-closed.
          const rows = snapshot
            .prepare('SELECT id, integration_id, value FROM credential')
            .all() as { id: string; integration_id: string; value: string }[]
          const upd = snapshot.prepare('UPDATE credential SET value=? WHERE id=?')
          for (const row of rows) {
            if (!scrub.includes(row.integration_id)) continue
            const parsed = JSON.parse(row.value)
            if (parsed?.type === 'api') {
              check(typeof parsed.key === 'string', 'Malformed SQLite API credential')
              parsed.key = SENTINEL
              upd.run(JSON.stringify(parsed), row.id)
            }
          }
          // Post-scrub verification: confirm zero un-scrubbed API keys remain for scrubProviders.
          for (const row of snapshot
            .prepare('SELECT integration_id, value FROM credential')
            .all() as { integration_id: string; value: string }[]) {
            if (active) check(row.integration_id === active, 'Unrelated provider remained in projection')
            if (scrub.includes(row.integration_id)) {
              const parsed = JSON.parse(row.value)
              check(parsed?.type !== 'api' || parsed.key === SENTINEL, 'API key scrub verification failed')
            }
          }
        }
        // Never project host env_secret rows into isolated task sandboxes.
        const hasEnvSecret = snapshot
          .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='env_secret'")
          .get()
        if (hasEnvSecret) snapshot.exec('DELETE FROM env_secret')
        // Reclaim deleted pages so removed credentials cannot linger in SQLite freelist pages.
        snapshot.exec('VACUUM')
      }
    } finally {
      snapshot.close()
    }
  }
  chmodSync(dest, 0o400)
}

// The caller holds a shared login lock. A separate cross-process builder lock
// serializes cache misses only. Waiting for it must not block a local backup.
async function build(
  parent: string,
  target: string,
  sources: string[],
  relative: string[],
  policy: ProjectionPolicy,
  signature: () => string,
) {
  const fd = openSync(
    parent + '.lock',
    constants.O_CREAT | constants.O_RDWR | constants.O_NOFOLLOW,
    0o600,
  )
  try {
    while (!existsSync(target)) {
      const p = spawnSync('flock', ['-n', '-E', '75', '3'], {
        stdio: ['ignore', 'ignore', 'ignore', fd],
      })
      if (p.status === 0) break
      check(p.status === 75, 'Projection lock failed')
      await sleep(30)
    }
    if (existsSync(target)) return
    const temp = mkdtempSync(join(parent, '.building-'))
    try {
      for (const [i, src] of sources.entries())
        await capture(src, join(temp, String(i)), relative[i], policy)
      check(signature() === target, 'Profile changed during projection')
      renameSync(temp, target)
      // Keep at most the newest 8 variants (per-provider isolated projections + unscrubbed auth check).
      const entries = readdirSync(parent)
        .filter((n) => !n.startsWith('.') && join(parent, n) !== target)
        .map((n) => ({ name: n, mtime: lstatSync(join(parent, n)).mtimeMs }))
        .sort((a, b) => b.mtime - a.mtime)
      for (const stale of entries.slice(7))
        rmSync(join(parent, stale.name), { recursive: true, force: true })
    } finally {
      if (existsSync(temp)) rmSync(temp, { recursive: true, force: true })
    }
  } finally {
    closeSync(fd)
  }
}
export async function projectCached(
  key: string,
  generation: string,
  root: string,
  relative: string[],
  files: { fd: number; relative: string }[],
  policy: ProjectionPolicy = {},
) {
  const parent = folder(key)
  const sources = relative.map((file) => join(root, file))
  const sortedScrub = [...new Set(policy.scrubProviders ?? [])].sort()
  const normalizedPolicy: ProjectionPolicy = {
    scrubProviders: sortedScrub,
    ...(policy.activeProvider ? { activeProvider: policy.activeProvider } : {}),
  }
  const signature = () =>
    join(
      parent,
      hash(
        JSON.stringify([
          generation,
          normalizedPolicy.activeProvider ?? null,
          sortedScrub,
          sources.map((src) => [src, stamp(src), src.endsWith('.db') ? stamp(src + '-wal') : '']),
        ]),
      ),
    )
  const target = signature()
  if (!existsSync(target)) {
    let pending = builds.get(target)
    if (!pending) {
      pending = build(parent, target, sources, relative, normalizedPolicy, signature).finally(() =>
        builds.delete(target),
      )
      builds.set(target, pending)
    }
    await pending
  }
  check(realpathSync(target) === target, 'Unsafe snapshot directory')
  for (const [i, file] of relative.entries()) {
    const path = join(target, String(i)),
      st = lstatSync(path)
    check(
      st.isFile() && st.nlink === 1 && st.uid === process.getuid?.() && (st.mode & 0o777) === 0o400,
      'Unsafe projection',
    )
    // Independent open file descriptions give every bwrap --file its own offset.
    files.push({ fd: openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW), relative: file })
  }
}
