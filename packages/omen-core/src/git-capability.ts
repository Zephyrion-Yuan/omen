import { execFileSync, spawnSync } from 'node:child_process'
import { lstatSync, realpathSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { check } from './paths.js'
// Keep zero external package dependencies: transitively imported inside `engine.js` sandbox.
import {
  isTransientFsError,
  isTransientGitSubprocessError,
  OperationalFsError,
} from './fs-errors.js'
export const gitEnv = () => ({
  PATH: process.env.PATH,
  GIT_CONFIG_NOSYSTEM: '1',
  GIT_CONFIG_GLOBAL: '/dev/null',
  GIT_OPTIONAL_LOCKS: '0',
})
export function git(root: string, ...args: string[]) {
  try {
    return execFileSync(
      'git',
      ['-C', root, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false', ...args],
      {
        encoding: 'utf8',
        maxBuffer: 32 * 1024 * 1024,
        timeout: 30000,
        env: gitEnv(),
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    )
  } catch (e: any) {
    // R58 P1-03: Normalize transient Git subprocess I/O errors (`Input/output error`, `EMFILE`,
    // etc.) into `OperationalFsError` right at the subprocess boundary so workers & callers retry
    // cleanly while preserving deterministic failures (`spawnSync ENOBUFS`, non-I/O Git errors)!
    if (isTransientGitSubprocessError(e)) {
      if (isTransientFsError(e)) throw e
      throw new OperationalFsError(
        'Transient Git subprocess error (' +
          args.slice(0, 3).join(' ') +
          '): ' +
          (e?.message ?? String(e)),
        e?.code ?? 'EIO',
      )
    }
    throw e
  }
}
export function gitRaw(root: string, ...args: string[]): Buffer {
  try {
    return execFileSync(
      'git',
      ['-C', root, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false', ...args],
      {
        maxBuffer: 32 * 1024 * 1024,
        timeout: 30000,
        env: gitEnv(),
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    )
  } catch (e: any) {
    if (isTransientGitSubprocessError(e)) {
      if (isTransientFsError(e)) throw e
      throw new OperationalFsError(
        'Transient Git subprocess error (' +
          args.slice(0, 3).join(' ') +
          '): ' +
          (e?.message ?? String(e)),
        e?.code ?? 'EIO',
      )
    }
    throw e
  }
}
const strictUtf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
export function decodeStrictUtf8Path(raw: Buffer): string {
  let decoded: string
  try {
    decoded = strictUtf8Decoder.decode(raw)
  } catch {
    throw Error(
      'NON_UTF8_PATH: repository or worktree contains a non-UTF-8 filename (hex: ' +
        raw.subarray(0, 64).toString('hex') +
        '); refusing lossy path decoding',
    )
  }
  check(
    Buffer.from(decoded, 'utf8').equals(raw),
    'LOSSY_GIT_PATH: repository or worktree path did not round-trip losslessly as UTF-8 (hex: ' +
      raw.subarray(0, 64).toString('hex') +
      ')',
  )
  return decoded
}
export function splitRawNulBuffers(buf: Buffer): Buffer[] {
  const out: Buffer[] = []
  let start = 0
  for (let i = 0; i < buf.length; i++) {
    if (buf[i] === 0) {
      if (i > start) out.push(buf.subarray(start, i))
      start = i + 1
    }
  }
  if (start < buf.length) out.push(buf.subarray(start))
  return out
}
export function decodeStrictUtf8Records(buf: Buffer): string[] {
  return splitRawNulBuffers(buf).map(decodeStrictUtf8Path)
}
// R53 P2-08: Yielding strict UTF-8 validation/decoding for large NUL-delimited Git output buffers
// so multi-megabyte staged diffs or file lists never block the scheduler event loop!
export async function validateStrictUtf8RecordsAsync(buf: Buffer): Promise<void> {
  let start = 0
  let records = 0
  let bytesSinceYield = 0
  while (start < buf.length) {
    const nul = buf.indexOf(0, start)
    const end = nul === -1 ? buf.length : nul
    if (end > start) {
      const rec = buf.subarray(start, end)
      decodeStrictUtf8Path(rec)
      bytesSinceYield += rec.length
      if (++records >= 128 || bytesSinceYield >= 128 * 1024) {
        records = 0
        bytesSinceYield = 0
        await new Promise<void>((r) => setImmediate(r))
      }
    }
    start = nul === -1 ? buf.length : nul + 1
  }
}
export async function decodeStrictUtf8RecordsAsync(buf: Buffer): Promise<string[]> {
  const out: string[] = []
  let start = 0
  let records = 0
  let bytesSinceYield = 0
  while (start < buf.length) {
    const nul = buf.indexOf(0, start)
    const end = nul === -1 ? buf.length : nul
    if (end > start) {
      const rec = buf.subarray(start, end)
      out.push(decodeStrictUtf8Path(rec))
      bytesSinceYield += rec.length
      if (++records >= 128 || bytesSinceYield >= 128 * 1024) {
        records = 0
        bytesSinceYield = 0
        await new Promise<void>((r) => setImmediate(r))
      }
    }
    start = nul === -1 ? buf.length : nul + 1
  }
  return out
}
export type GitState = 'NONE' | 'VALID' | 'UNBORN' | 'BROKEN'
export function gitState(root: string): GitState {
  // R40 P2-08: Propagate transient operational FS/spawn errors (`EAGAIN`, `EMFILE`, `EIO`,
  // `ETIMEDOUT`, etc.) as `OperationalFsError` instead of collapsing them into permanent `BROKEN`!
  let meta
  try {
    meta = lstatSync(join(root, '.git'))
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') return 'NONE'
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient error probing .git in ' + root + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    return 'BROKEN'
  }
  if (!meta.isFile() && !meta.isDirectory()) return 'BROKEN'
  try {
    if (realpathSync(git(root, 'rev-parse', '--show-toplevel').trim()) !== realpathSync(root))
      return 'BROKEN'
    try {
      git(root, 'rev-parse', '--verify', 'HEAD^{commit}')
      return 'VALID'
    } catch (e: any) {
      if (isTransientGitSubprocessError(e)) {
        throw new OperationalFsError(
          'Transient error probing Git HEAD in ' + root + ': ' + (e?.message ?? String(e)),
          e?.code ?? 'EIO',
        )
      }
      const ref = git(root, 'symbolic-ref', '-q', 'HEAD').trim()
      if (!ref.startsWith('refs/heads/')) return 'BROKEN'
      try {
        git(root, 'show-ref', '--verify', '--quiet', ref)
      } catch (e2: any) {
        if (isTransientGitSubprocessError(e2)) {
          throw new OperationalFsError(
            'Transient error probing Git ref in ' + root + ': ' + (e2?.message ?? String(e2)),
            e2?.code ?? 'EIO',
          )
        }
        if (e2.status === 1 && !git(root, 'rev-list', '--all', '--max-count=1').trim())
          return 'UNBORN'
      }
    }
  } catch (e: any) {
    if (isTransientGitSubprocessError(e)) {
      throw new OperationalFsError(
        'Transient error inspecting Git state in ' + root + ': ' + (e?.message ?? String(e)),
        e?.code ?? 'EIO',
      )
    }
  }
  return 'BROKEN'
}
export function writerKind(root: string) {
  const state = gitState(root)
  check(state !== 'BROKEN', 'REPO_GIT_BROKEN: repair invalid Git metadata before writing')
  return state === 'VALID' ? 'git' : 'copy'
}
// Maps every checked-out full branch ref (`refs/heads/...`) to the canonical worktree path(s).
// Fails closed (throws) if `git worktree list` cannot be inspected.
export function checkedOutBranches(root: string): Map<string, string[]> {
  const raw = git(root, 'worktree', 'list', '--porcelain', '-z')
  const map = new Map<string, string[]>()
  let curPath: string | undefined
  for (const token of raw.split('\0')) {
    if (!token) {
      curPath = undefined
      continue
    }
    if (token.startsWith('worktree ')) {
      const p = token.slice(9)
      try {
        curPath = realpathSync(p)
      } catch {
        curPath = p
      }
    } else if (token.startsWith('branch ') && curPath) {
      const ref = token.slice(7)
      const list = map.get(ref) ?? []
      list.push(curPath)
      map.set(ref, list)
    }
  }
  return map
}
export type WorktreeRecord = {
  path: string
  head?: string
  branch?: string
  locked: boolean
  prunable: boolean
}
export function listWorktrees(root: string): WorktreeRecord[] {
  const raw = git(root, 'worktree', 'list', '--porcelain', '-z')
  const out: WorktreeRecord[] = []
  let cur: WorktreeRecord | undefined
  for (const token of raw.split('\0')) {
    if (!token) {
      if (cur) out.push(cur)
      cur = undefined
      continue
    }
    if (token.startsWith('worktree ')) {
      const p = token.slice(9)
      let real = p
      try {
        real = realpathSync(p)
      } catch {}
      cur = { path: real, locked: false, prunable: false }
    } else if (cur) {
      if (token.startsWith('HEAD ')) cur.head = token.slice(5)
      else if (token.startsWith('branch ')) cur.branch = token.slice(7)
      else if (token === 'locked' || token.startsWith('locked ')) cur.locked = true
      else if (token === 'prunable' || token.startsWith('prunable ')) cur.prunable = true
    }
  }
  if (cur) out.push(cur)
  return out
}
// Atomic Git branch deletion via local receive-pack (P0-02):
// Enforces BOTH checked-out branch refusal (primary & linked worktrees) AND exact OID CAS
// in a single Git ref transaction, with hooks disabled.
export function deleteBranchRefAtomic(
  repoPath: string,
  fullRef: string,
  expectedOid: string,
): { ok: true } | { ok: false; checkedOut: boolean; stderr: string } {
  const res = spawnSync(
    'git',
    [
      '-C',
      repoPath,
      '-c',
      'core.hooksPath=/dev/null',
      '-c',
      'core.fsmonitor=false',
      '-c',
      'protocol.file.allow=always',
      'push',
      '--porcelain',
      '--no-verify',
      '--no-signed',
      '--receive-pack=git -c core.hooksPath=/dev/null -c receive.denyCurrentBranch=refuse -c receive.denyDeleteCurrent=refuse -c receive.denyDeletes=false receive-pack',
      '--force-with-lease=' + fullRef + ':' + expectedOid,
      '.',
      ':' + fullRef,
    ],
    { encoding: 'utf8', env: gitEnv(), timeout: 30000 },
  )
  if (res.status === 0) return { ok: true }
  const stderr = (res.stderr || '').trim()
  const checkedOut =
    /branch is currently checked out|refusing to update checked out branch|refusing to delete the current branch/i.test(
      stderr,
    )
  return { ok: false, checkedOut, stderr }
}
export type GitProjectionIdentity =
  | { state: 'NONE' }
  | { state: 'UNBORN' | 'BROKEN'; metaType: string; metaIdentity: string }
  | { state: 'VALID'; commonIdentity: string; headOid: string; symbolicHead: string }
export function gitProjectionIdentity(root: string): GitProjectionIdentity {
  const meta = lstatSync(join(root, '.git'), { bigint: true, throwIfNoEntry: false })
  if (!meta) return { state: 'NONE' }
  const metaType = meta.isDirectory()
    ? 'dir'
    : meta.isFile()
      ? 'file'
      : meta.isSymbolicLink()
        ? 'symlink'
        : 'other'
  const metaIdentity = `${meta.dev}-${meta.ino}`
  if (meta.isDirectory() || meta.isFile()) {
    const res = spawnSync(
      'git',
      [
        '-C',
        root,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'rev-parse',
        '--path-format=absolute',
        '--show-toplevel',
        '--git-common-dir',
        'HEAD^{commit}',
        '--symbolic-full-name',
        'HEAD',
      ],
      { encoding: 'utf8', env: gitEnv(), timeout: 10000 },
    )
    if (res.status === 0) {
      const lines = (res.stdout || '').trimEnd().split('\n')
      if (lines.length === 4) {
        try {
          if (realpathSync(lines[0]) === realpathSync(root)) {
            const commonReal = realpathSync(lines[1])
            const st = statSync(commonReal, { bigint: true })
            return {
              state: 'VALID',
              commonIdentity: `${st.dev}-${st.ino}`,
              headOid: lines[2].trim(),
              symbolicHead: lines[3].trim(),
            }
          }
        } catch {}
      }
    }
  }
  const st = gitState(root)
  return st === 'NONE'
    ? { state: 'NONE' }
    : { state: st === 'VALID' ? 'BROKEN' : st, metaType, metaIdentity }
}
