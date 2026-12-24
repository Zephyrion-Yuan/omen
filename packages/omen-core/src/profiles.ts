import { discardProjection, projectCached, type ProjectionPolicy } from './projection-cache.js'
import { closeSync, openSync, readFileSync, existsSync } from 'node:fs'
import { setTimeout as sleep } from 'node:timers/promises'
import { spawnSync } from 'node:child_process'
import { join } from 'node:path'
import { check, hash, privateDir, state, atomic, id } from './paths.js'
import { name, engine, type Endpoint, type Repo } from './types.js'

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
    const result = spawnSync(
      'flock',
      [mode === 'read' ? '-s' : '-x', '-E', '75', '-w', String(waitSeconds), '3'],
      {
        stdio: ['ignore', 'ignore', 'pipe', fd],
      },
    )
    if (result.status === 75) throw new ProfileBusy('Account busy: ' + key)
    check(result.status === 0, 'Account lock unavailable: ' + key)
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
  try {
    return readFileSync(marker(repo, e), 'utf8')
  } catch (error: any) {
    if (error.code !== 'ENOENT') throw error
    return 'initial'
  }
}
export function invalidate(repo: Scope, e: Identity) {
  atomic(marker(repo, e), id())
  discardProjection(profileKey(repo, e))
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
function selected(root: string, e: Identity) {
  return allowedProfileFiles(e.engine).filter((file) => existsSync(join(root, file)))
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
