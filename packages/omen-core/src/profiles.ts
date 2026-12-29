import { discardProjection, projectCached, type ProjectionPolicy } from './projection-cache.js'
import { closeSync, lstatSync, openSync, readdirSync } from 'node:fs'
import { setTimeout as sleep } from 'node:timers/promises'
import { join } from 'node:path'
import { check, hash, privateDir, state, atomic, id } from './paths.js'
import { flockSync } from './flock.js'
import { name, engine, type Endpoint, type Repo } from './types.js'
import { OperationalFsError, readRegularFileNonBlockingSync } from './fs-errors.js'

export {
  OperationalFsError,
  isTransientFsError,
  isTransientGitSubprocessError,
  isTransientDbError,
  probeFileExistsStrict,
  probeRegularFileExistsStrict,
  type NonBlockingReadResult,
  readRegularFileNonBlockingSync,
} from './fs-errors.js'

export type Identity = Pick<Endpoint, 'engine' | 'account'>
export type Scope = Pick<Repo, 'accountScope' | 'path'>

// Never interpret a project path or provider name as a component of a shared HOME.
export function profileKey(repo: Scope, e: Identity) {
  const identity = [engine.parse(e.engine), name.parse(e.account)]
  if (repo.accountScope === 'isolated')
    return 'isolated/' + hash(JSON.stringify([repo.path, ...identity]))
  check((repo.accountScope ?? 'shared') === 'shared', 'Unknown account scope')
  return 'shared/' + identity.join('/')
}

export function profileHome(repo: Scope, e: Identity) {
  const key = profileKey(repo, e)
  const root = privateDir(join(privateDir(state), 'accounts'))
  // Existing isolated directories retain their original location.
  if (repo.accountScope === 'isolated') return privateDir(join(root, key.split('/')[1]))
  return key.split('/').reduce((dir, part) => privateDir(join(dir, part)), root)
}

// Authentication, probe and worker processes must agree even outside the daemon.
// The lock file is intentionally outside the bind mount.
export class ProfileBusy extends Error {}
export function lockProfile(
  repo: Scope,
  e: Identity,
  waitSeconds = 0,
  mode: 'read' | 'write' = 'write',
) {
  const key = profileKey(repo, e)
  const path = join(privateDir(state), 'account-' + hash(key) + '.lock')
  const fd = openSync(path, 'a+', 0o600)
  try {
    const res = flockSync(fd, { shared: mode === 'read', waitSeconds })
    if (res.status === 75) throw new ProfileBusy('Account busy: ' + key)
    check(res.status === 0, 'Account lock unavailable: ' + key)
    return () => closeSync(fd)
  } catch (error) {
    closeSync(fd)
    throw error
  }
}

// A login generation is outside both host account data and the sandbox. It also
// invalidates a channel whose first request was in flight during a new login.
function marker(repo: Scope, e: Identity) {
  return join(state, 'account-' + hash(profileKey(repo, e)) + '.generation')
}

export function generation(repo: Scope, e: Identity) {
  // R47 P1-05: Nonblocking regular-file read (`O_NONBLOCK | O_NOFOLLOW` + `fstatSync`) so a FIFO
  // or special file at the auth generation marker can never stall admission or SQLite transactions!
  const r = readRegularFileNonBlockingSync(marker(repo, e), 4096, { throwTransient: true })
  if (r.ok) return r.data.toString('utf8')
  if (r.missing) return 'initial'
  throw new OperationalFsError('Failed to read auth generation marker: ' + r.reason, r.code)
}
export function bumpGeneration(repo: Scope, e: Identity, onCommitted?: () => void) {
  atomic(marker(repo, e), id(), onCommitted)
}
// Discard cached projections BEFORE advancing the generation marker so a failed
// cache invalidation never publishes a spurious generation bump to the scheduler
// (which reads the generation marker without taking the profile lock).
export function invalidate(repo: Scope, e: Identity, onCommitted?: () => void) {
  discardProjection(profileKey(repo, e))
  bumpGeneration(repo, e, onCommitted)
}
export interface Projection {
  generation: string
  files: { fd: number; relative: string }[]
  close: () => void
}
export function allowedProfileFiles(eng: Identity['engine']): readonly string[] {
  return eng === 'codex'
    ? ['.codex/auth.json', '.codex/config.toml']
    : eng === 'opencode'
      ? [
          '.local/share/opencode/opencode.db',
          '.local/share/opencode/auth.json',
          '.config/opencode/opencode.json',
          '.config/opencode/opencode.jsonc',
        ]
      : eng === 'gemini'
        ? ['.local/state/gemini-run-mcp/auth.json']
        : [
            '.gemini/oauth_creds.json',
            '.gemini/google_accounts.json',
            '.gemini/config/config.json',
            '.config/antigravity/credential-user-scope',
            '.gemini/antigravity-cli/antigravity-oauth-token-unified',
            '.gemini/antigravity-cli/antigravity-oauth-token-unified-session',
            '.gemini/antigravity-cli/settings.json',
            '.gemini/antigravity-cli/auth.json',
            '.gemini/antigravity-cli/oauth_creds.json',
            '.gemini/antigravity-cli/credentials.json',
          ]
}
export const IMPORT_STAGE_PREFIX = '.omen-import-stage-'
export function findStrandedImports(root: string): string[] {
  return readdirSync(root).filter((entry) => {
    const isCurrent = entry.startsWith(IMPORT_STAGE_PREFIX)
    const isLegacy = /^\.import-[A-Za-z0-9._-]{6}$/.test(entry)
    if (!isCurrent && !isLegacy) return false
    const entryPath = join(root, entry)
    const st = lstatSync(entryPath, { throwIfNoEntry: false })
    if (!st || !st.isDirectory() || st.isSymbolicLink()) return false
    if (isCurrent) return true
    const backupSt = lstatSync(join(entryPath, 'backup'), { throwIfNoEntry: false })
    return Boolean(backupSt && backupSt.isDirectory() && !backupSt.isSymbolicLink())
  })
}
function selected(root: string, e: Identity) {
  return allowedProfileFiles(e.engine).filter((file) =>
    Boolean(lstatSync(join(root, file), { throwIfNoEntry: false })),
  )
}
// A burst in the same Node process holds just one shared kernel lock. Every
// caller still receives an independent set of file descriptions.
const readers = new Map<string, { users: number; release: () => void }>()
function readLock(repo: Scope, e: Identity) {
  const key = profileKey(repo, e)
  let lock = readers.get(key)
  if (!lock) {
    lock = { users: 0, release: lockProfile(repo, e, 0, 'read') }
    readers.set(key, lock)
  }
  lock.users++
  return () => {
    if (!--lock.users) {
      readers.delete(key)
      lock.release()
    }
  }
}
export async function projectProfile(
  repo: Scope,
  e: Identity,
  signal?: AbortSignal,
  policy: ProjectionPolicy | string[] = {},
): Promise<Projection> {
  const normalizedPolicy: ProjectionPolicy = Array.isArray(policy)
    ? { scrubProviders: policy }
    : policy
  let unlock: () => void
  for (;;) {
    signal?.throwIfAborted()
    try {
      unlock = readLock(repo, e)
      break
    } catch (error) {
      if (!signal || !(error instanceof ProfileBusy)) throw error
      await sleep(150, undefined, { signal })
    }
  }
  const files: Projection['files'] = []
  const close = () => {
    for (const f of files.splice(0)) closeSync(f.fd)
  }
  try {
    const root = profileHome(repo, e)
    const stranded = findStrandedImports(root)[0]
    if (stranded) {
      const hint =
        repo.accountScope === 'isolated'
          ? 're-run `omen auth import <repo> <source>` for this isolated profile'
          : 're-run `omen auth import ' +
            e.engine +
            (e.account !== 'default' ? ' --account ' + e.account : '') +
            '`'
      throw Error(
        'Profile requires recovery after incomplete credential import (' + stranded + '); ' + hint,
      )
    }
    const gen = generation(repo, e)
    await projectCached(
      profileKey(repo, e),
      gen,
      root,
      selected(root, e),
      files,
      normalizedPolicy,
    )
    signal?.throwIfAborted()
    check(generation(repo, e) === gen, 'Account generation changed')
    return { generation: gen, files, close }
  } catch (error) {
    close()
    throw error
  } finally {
    unlock()
  }
}
