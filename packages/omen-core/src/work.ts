import {
  mkdirSync,
  chmodSync,
  readSync,
  writeSync,
  closeSync,
  fstatSync,
  linkSync,
  renameSync,
  rmSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
  fsyncSync,
  constants,
  realpathSync,
  readdirSync,
  lstatSync,
  readlinkSync,
  existsSync,
  statSync,
  openSync,
} from 'node:fs'
import { lstat, open as openAsync, readdir, readlink as readlinkAsync } from 'node:fs/promises'
import { createHash, randomUUID } from 'node:crypto'
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { join, dirname, sep, resolve } from 'node:path'
import { createRequire } from 'node:module'
import type { DatabaseSync as DatabaseSyncType } from 'node:sqlite'
import { check, hash, atomic, dir, privateDir, state, stable } from './paths.js'
import type { Repo, WorkspaceLease, Job } from './types.js'

import {
  decodeStrictUtf8Path,
  decodeStrictUtf8Records,
  git,
  gitEnv,
  gitRaw,
  gitState,
  splitRawNulBuffers,
  writerKind,
} from './git-capability.js'
export { git, gitState } from './git-capability.js'
import {
  allocateCopy,
  copySnapshot,
  copySnapshotAsync,
  copyCheckpoint,
  identity,
  readDirStrictUtf8Sync,
} from './copy.js'
export function overlap(a: string, b: string) {
  return a === b || a.startsWith(b + sep) || b.startsWith(a + sep)
}
export function common(root: string) {
  return realpathSync(git(root, 'rev-parse', '--path-format=absolute', '--git-common-dir').trim())
}
export function inferReaderOriginKind(repoPath: string, workPath: string): 'repo' | 'git' | 'copy' {
  if (workPath === repoPath) return 'repo'
  if (workPath.startsWith(join(state, 'copies') + sep)) return 'copy'
  if (gitState(workPath) === 'VALID') return 'git'
  return 'repo'
}
export function normalizeReaderLease(w: WorkspaceLease, repoPath: string): WorkspaceLease {
  if (w.kind !== 'reader') return w
  if (w.originKind) return w
  return { ...w, originKind: inferReaderOriginKind(repoPath, w.path) }
}
export function inspect(
  repo: Repo,
  path: string,
  writer: boolean,
  branch = '',
  readerMeta?: {
    originKind?: 'repo' | 'git' | 'copy'
    sourceTask?: string
    copyBaseline?: string
    copyOriginIdentity?: string
  },
): WorkspaceLease {
  check(path === realpathSync(path) && statSync(path).isDirectory(), 'Invalid cwd')
  check(!overlap(repo.path, state), 'Repository must be outside Omen state')
  if (!writer) {
    const originKind = readerMeta?.originKind ?? inferReaderOriginKind(repo.path, path)
    return {
      kind: 'reader',
      path,
      identity: identity(path),
      writer,
      originKind,
      ...(readerMeta?.sourceTask ? { sourceTask: readerMeta.sourceTask } : {}),
      ...(readerMeta?.copyBaseline ? { copyBaseline: readerMeta.copyBaseline } : {}),
      ...(readerMeta?.copyOriginIdentity ? { copyOriginIdentity: readerMeta.copyOriginIdentity } : {}),
    }
  }
  check(
    repo.write && path !== repo.path && realpathSync(repo.path) === repo.path,
    'No writer grant',
  )
  const root = realpathSync(git(path, 'rev-parse', '--show-toplevel').trim())
  const admin = realpathSync(git(path, 'rev-parse', '--absolute-git-dir').trim())
  const shared = common(repo.path)
  check(
    root === path &&
      admin !== shared &&
      common(path) === shared &&
      admin.startsWith(join(shared, 'worktrees') + sep),
    'Expected linked worktree',
  )
  check(git(path, 'symbolic-ref', 'HEAD').trim() === 'refs/heads/' + branch, 'Wrong branch')
  check(lstatSync(join(path, '.git')).isFile(), 'Invalid worktree pointer')
  return {
    path,
    kind: 'git',
    identity: identity(path),
    common: identity(shared),
    writer,
    branch,
    base: git(path, 'rev-parse', 'HEAD').trim(),
  }
}

// Create a clean single-parent deterministic commit capturing uncommitted tracked
// changes via `git stash create` without modifying the user's index, tree, or refs/stash.
function dirtyBaseline(repoPath: string): string {
  const stashOid = git(repoPath, 'stash', 'create').trim()
  if (!stashOid) return 'HEAD'
  const headOid = git(repoPath, 'rev-parse', 'HEAD').trim()
  const headTree = git(repoPath, 'rev-parse', 'HEAD^{tree}').trim()
  const stashTree = git(repoPath, 'rev-parse', stashOid + '^{tree}').trim()
  if (stashTree === headTree) return 'HEAD'
  return execFileSync(
    'git',
    [
      '-C',
      repoPath,
      '-c',
      'core.hooksPath=/dev/null',
      '-c',
      'core.fsmonitor=false',
      '-c',
      'user.name=omen-baseline',
      '-c',
      'user.email=omen@local',
      'commit-tree',
      stashTree,
      '-p',
      headOid,
      '-m',
      'omen baseline (uncommitted tracked working tree)',
    ],
    {
      encoding: 'utf8',
      timeout: 30000,
      env: {
        ...gitEnv(),
        GIT_AUTHOR_DATE: '1970-01-01T00:00:00Z',
        GIT_COMMITTER_DATE: '1970-01-01T00:00:00Z',
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    },
  ).trim()
}

export function allocate(repo: Repo, task: string, write: boolean) {
  if (!write) return inspect(repo, repo.path, false)
  check(repo.write, 'Writer not approved')
  check(
    !overlap(repo.path, state) && realpathSync(repo.path) === repo.path,
    'Invalid source directory',
  )
  if (writerKind(repo.path) === 'copy') return allocateCopy(repo, task)
  const path = join(privateDir(join(state, 'worktrees')), task),
    branch = 'omen/' + task
  const shared = common(repo.path)
  const fd = kernelLock(join(state, 'lock-' + hash('git-admin:' + identity(shared))), 90)
  try {
    check(common(repo.path) === shared, 'Git common directory changed')
    if (!existsSync(path)) {
      const startRef = dirtyBaseline(repo.path)
      git(repo.path, 'worktree', 'add', '-b', branch, path, startRef)
    }
  } finally {
    closeSync(fd)
  }
  const lease = inspect(repo, path, true, branch)
  // P1-08: Persist initial physical byte/mode inventory of the allocated Git worktree so even
  // no-checkpoint failed worktrees prove physical disk equivalence before GC deletion.
  try {
    const metaDir = privateDir(join(state, 'worktree-meta'))
    const metaPath = join(metaDir, task + '.json')
    if (!existsSync(metaPath)) {
      const initInv = computeGitGcInventory(path)
      atomic(
        metaPath,
        JSON.stringify({
          identity: lease.identity,
          gcInventoryState: initInv.state,
          ...(initInv.state === 'ready'
            ? { gcInventory: initInv.digest }
            : { gcInventoryReason: initInv.reason }),
        }),
      )
    }
  } catch {}
  return lease
}
export function verifyWorkspace(job: Job) {
  const w = job.workspace
  check(w.kind !== 'preparing', 'Cannot execute an unprepared workspace')
  if (w.kind === 'copy') {
    check(
      identity(job.repo.path) === w.originIdentity && realpathSync(job.repo.path) === job.repo.path,
      'Copy origin changed',
    )
    check(
      job.repo.write &&
        w.origin === job.repo.path &&
        w.path === join(state, 'copies', job.task, 'work') &&
        realpathSync(w.path) === w.path &&
        identity(w.path) === w.identity,
      'Copy identity changed',
    )
  } else if (w.kind === 'reader') {
    const normW = normalizeReaderLease(w, job.repo.path) as Extract<
      WorkspaceLease,
      { kind: 'reader' }
    >
    const live = inspect(job.repo, normW.path, false, '', {
      originKind: normW.originKind,
      sourceTask: normW.sourceTask,
      copyBaseline: normW.copyBaseline,
      copyOriginIdentity: normW.copyOriginIdentity,
    })
    check(stable(normW) === stable(live), 'Workspace identity changed')
  } else
    check(
      stable(w) === stable(inspect(job.repo, w.path, w.writer, w.writer ? w.branch : undefined)),
      'Workspace identity changed',
    )
  if (job.expected) check(snapshot(w, false).digest === job.expected, 'Checkpoint mismatch')
}
function gitAsyncRaw(cwd: string, ...args: string[]): Promise<Buffer> {
  return new Promise((res, rej) => {
    const child = spawn(
      'git',
      ['-C', cwd, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false', ...args],
      { env: gitEnv(), stdio: ['ignore', 'pipe', 'pipe'] },
    )
    const out: Buffer[] = []
    const errChunks: Buffer[] = []
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL')
      } catch {}
    }, 60000)
    timer.unref?.()
    child.stdout.on('data', (c: Buffer) => out.push(c))
    child.stderr.on('data', (c: Buffer) => errChunks.push(c))
    child.on('error', (e) => {
      clearTimeout(timer)
      rej(e)
    })
    child.on('close', (code, signal) => {
      clearTimeout(timer)
      if (code !== 0 || signal !== null) {
        rej(
          Error(
            Buffer.concat(errChunks).toString('utf8').trim() ||
              'git failed (status=' + String(code) + (signal ? ', signal=' + signal : '') + ')',
          ),
        )
      } else res(Buffer.concat(out))
    })
  })
}

// P1-04: Shared top-down memoized ancestor boundary checks!
// Inspects every ancestor component from `wtPath` downward BEFORE any child `lstat`/`open` so an
// intermediate symlink pointing to a real external directory can NEVER be traversed outside `wtPath`!
export type AncestorKind = 'dir' | 'file' | 'symlink' | 'missing' | 'special'
export type AncestorCheck =
  | { ok: true }
  | { ok: false; displacedBy: string; kind: Exclude<AncestorKind, 'dir'> }

export function checkWorktreeAncestorBoundarySync(
  wtPath: string,
  rel: string,
  cache: Map<string, AncestorKind>,
): AncestorCheck {
  const segs = rel.split('/')
  let cur = wtPath
  let ancRel = ''
  for (let i = 0; i < segs.length - 1; i++) {
    cur = join(cur, segs[i])
    ancRel = ancRel ? ancRel + '/' + segs[i] : segs[i]
    let kind = cache.get(ancRel)
    if (!kind) {
      const st = lstatSync(cur, { bigint: true, throwIfNoEntry: false })
      if (!st) kind = 'missing'
      else if (st.isSymbolicLink()) kind = 'symlink'
      else if (st.isDirectory()) kind = 'dir'
      else if (st.isFile()) kind = 'file'
      else kind = 'special'
      cache.set(ancRel, kind)
    }
    if (kind !== 'dir') return { ok: false, displacedBy: ancRel, kind }
  }
  return { ok: true }
}

async function checkWorktreeAncestorBoundaryAsync(
  wtPath: string,
  rel: string,
  cache: Map<string, AncestorKind>,
): Promise<AncestorCheck> {
  const segs = rel.split('/')
  let cur = wtPath
  let ancRel = ''
  for (let i = 0; i < segs.length - 1; i++) {
    cur = join(cur, segs[i])
    ancRel = ancRel ? ancRel + '/' + segs[i] : segs[i]
    let kind = cache.get(ancRel)
    if (!kind) {
      let st
      try {
        st = await lstat(cur, { bigint: true })
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') st = undefined
        else throw e
      }
      if (!st) kind = 'missing'
      else if (st.isSymbolicLink()) kind = 'symlink'
      else if (st.isDirectory()) kind = 'dir'
      else if (st.isFile()) kind = 'file'
      else kind = 'special'
      cache.set(ancRel, kind)
    }
    if (kind !== 'dir') return { ok: false, displacedBy: ancRel, kind }
  }
  return { ok: true }
}

async function streamBlobAsync(path: string): Promise<string> {
  const fh = await openAsync(path, constants.O_RDONLY | constants.O_NOFOLLOW)
  const sha = createHash('sha256')
  const b = Buffer.allocUnsafe(128 * 1024)
  let chunks = 0
  try {
    for (;;) {
      const { bytesRead } = await fh.read(b, 0, b.length, null)
      if (!bytesRead) break
      sha.update(b.subarray(0, bytesRead))
      if (++chunks % 4 === 0) await new Promise<void>((r) => setImmediate(r))
    }
    return sha.digest('hex')
  } finally {
    await fh.close()
  }
}
// P0-01: Parse `git ls-files --stage -z` with lossless UTF-8 decoding to extract BOTH all
// tracked paths AND all submodule gitlink (`160000`) paths independently of `.git` presence!
function parseStageTrackedAndGitlinks(stageRaw: Buffer): {
  tracked: string[]
  gitlinks: Set<string>
} {
  const trackedSet = new Set<string>()
  const gitlinks = new Set<string>()
  for (const rec of splitRawNulBuffers(stageRaw)) {
    const tab = rec.indexOf(0x09)
    check(tab > 6, 'Malformed ls-files --stage record')
    const mode = rec.subarray(0, 6).toString('ascii')
    const path = decodeStrictUtf8Path(rec.subarray(tab + 1))
    trackedSet.add(path)
    if (mode === '160000') gitlinks.add(path)
  }
  return { tracked: [...trackedSet], gitlinks }
}
export async function snapshotAsync(w: WorkspaceLease, physicalPath = w.path) {
  if (w.kind === 'copy') return copySnapshotAsync(w, physicalPath)
  // P0-03 & P0-01: Strict raw-Buffer UTF-8 decoding + genuine `--exclude-standard` ignore policy
  // + uninitialized non-empty submodule gitlink guard!
  const [stagedBuf, diffHeadBuf, diffCachedBuf, othersBuf, stageIndexBuf] = await Promise.all([
    gitAsyncRaw(physicalPath, 'diff', '--cached', ...options, '--raw', '--no-abbrev', '-z', 'HEAD'),
    gitAsyncRaw(physicalPath, 'diff', ...options, '--name-only', '-z', 'HEAD'),
    gitAsyncRaw(physicalPath, 'diff', '--cached', ...options, '--name-only', '-z', 'HEAD'),
    gitAsyncRaw(physicalPath, 'ls-files', '--others', '--exclude-standard', '-z'),
    gitAsyncRaw(physicalPath, 'ls-files', '--stage', '-z'),
  ])
  const { gitlinks } = parseStageTrackedAndGitlinks(stageIndexBuf)
  // Validate UTF-8 strictly across ALL emitted Git paths (including staged raw diff)!
  decodeStrictUtf8Records(stagedBuf)
  const staged = stagedBuf.toString('utf8')
  const names = [
    ...new Set([
      ...decodeStrictUtf8Records(diffHeadBuf),
      ...decodeStrictUtf8Records(diffCachedBuf),
      ...decodeStrictUtf8Records(othersBuf),
    ]),
  ].sort()
  const files: any[] = []
  const ancCache = new Map<string, AncestorKind>()
  // P0-01: Reject any uninitialized submodule gitlink (`160000`) directory containing real files/subdirs!
  for (const gl of gitlinks) {
    const anc = await checkWorktreeAncestorBoundaryAsync(physicalPath, gl, ancCache)
    if (!anc.ok) continue
    const glFull = resolve(physicalPath, gl)
    check(glFull.startsWith(physicalPath + sep), 'Path outside worktree')
    let glSt
    try {
      glSt = await lstat(glFull)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') glSt = undefined
      else throw e
    }
    if (glSt && glSt.isDirectory() && !glSt.isSymbolicLink()) {
      let hasDotGit = false
      try {
        await lstat(join(glFull, '.git'))
        hasDotGit = true
      } catch {}
      if (!hasDotGit) {
        const glEntries = await readdir(glFull, { encoding: 'buffer' })
        if (glEntries.length > 0) {
          throw Error(
            'UNSUPPORTED_SUBMODULE_CHANGE: uninitialized submodule gitlink "' +
              gl +
              '" contains files or subdirectories',
          )
        }
      }
    }
  }
  for (let i = 0; i < names.length; i++) {
    if (i > 0 && i % 16 === 0) await new Promise<void>((r) => setImmediate(r))
    const path = names[i]
    const file = resolve(physicalPath, path)
    check(file.startsWith(physicalPath + sep), 'Path outside worktree')
    const anc = await checkWorktreeAncestorBoundaryAsync(physicalPath, path, ancCache)
    if (!anc.ok) {
      files.push({ path, deleted: true })
      continue
    }
    let st
    try {
      st = await lstat(file)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') st = undefined
      else throw e
    }
    if (!st) {
      files.push({ path, deleted: true })
      continue
    }
    if (st.isSymbolicLink()) {
      const link = await readlinkAsync(file, { encoding: 'buffer' })
      files.push({ path, mode: st.mode, digest: hash(link) })
      continue
    }
    if (st.isDirectory()) {
      files.push({ path, mode: st.mode, directory: true })
      continue
    }
    check(st.isFile(), 'Unsupported special file: ' + path)
    files.push({ path, mode: st.mode, digest: await streamBlobAsync(file) })
  }
  return { files, staged, digest: hash(stable([w, staged, files])) }
}
async function inspectGitWriterAsync(repo: Repo, path: string, branch = ''): Promise<WorkspaceLease> {
  check(path === realpathSync(path) && statSync(path).isDirectory(), 'Invalid cwd')
  check(!overlap(repo.path, state), 'Repository must be outside Omen state')
  check(
    repo.write && path !== repo.path && realpathSync(repo.path) === repo.path,
    'No writer grant',
  )
  const [rootRaw, adminRaw, repoCommonRaw, pathCommonRaw, symRaw, baseRaw] = await Promise.all([
    gitAsyncRaw(path, 'rev-parse', '--show-toplevel'),
    gitAsyncRaw(path, 'rev-parse', '--absolute-git-dir'),
    gitAsyncRaw(repo.path, 'rev-parse', '--path-format=absolute', '--git-common-dir'),
    gitAsyncRaw(path, 'rev-parse', '--path-format=absolute', '--git-common-dir'),
    gitAsyncRaw(path, 'symbolic-ref', 'HEAD'),
    gitAsyncRaw(path, 'rev-parse', 'HEAD'),
  ])
  const root = realpathSync(rootRaw.toString('utf8').trim())
  const admin = realpathSync(adminRaw.toString('utf8').trim())
  const shared = realpathSync(repoCommonRaw.toString('utf8').trim())
  const pathCommon = realpathSync(pathCommonRaw.toString('utf8').trim())
  check(
    root === path &&
      admin !== shared &&
      pathCommon === shared &&
      admin.startsWith(join(shared, 'worktrees') + sep),
    'Expected linked worktree',
  )
  check(symRaw.toString('utf8').trim() === 'refs/heads/' + branch, 'Wrong branch')
  check(lstatSync(join(path, '.git')).isFile(), 'Invalid worktree pointer')
  return {
    path,
    kind: 'git',
    identity: identity(path),
    common: identity(shared),
    writer: true,
    branch,
    base: baseRaw.toString('utf8').trim(),
  }
}
export async function verifyWorkspaceAsync(job: Job) {
  const w = job.workspace
  check(w.kind !== 'preparing', 'Cannot execute an unprepared workspace')
  if (w.kind === 'copy') {
    check(
      identity(job.repo.path) === w.originIdentity && realpathSync(job.repo.path) === job.repo.path,
      'Copy origin changed',
    )
    check(
      job.repo.write &&
        w.origin === job.repo.path &&
        w.path === join(state, 'copies', job.task, 'work') &&
        realpathSync(w.path) === w.path &&
        identity(w.path) === w.identity,
      'Copy identity changed',
    )
  } else if (w.kind === 'reader') {
    const normW = normalizeReaderLease(w, job.repo.path) as Extract<
      WorkspaceLease,
      { kind: 'reader' }
    >
    const live = inspect(job.repo, normW.path, false, '', {
      originKind: normW.originKind,
      sourceTask: normW.sourceTask,
      copyBaseline: normW.copyBaseline,
      copyOriginIdentity: normW.copyOriginIdentity,
    })
    check(stable(normW) === stable(live), 'Workspace identity changed')
  } else {
    const live = await inspectGitWriterAsync(job.repo, w.path, w.branch)
    check(stable(w) === stable(live), 'Workspace identity changed')
  }
  if (!job.expected) return undefined
  const snap = await snapshotAsync(w)
  check(snap.digest === job.expected, 'Checkpoint mismatch')
  return snap
}
export function resources(w: WorkspaceLease) {
  if (!w.writer) return []
  const locks = ['path:' + w.path, 'inode:' + w.identity]
  if (w.kind === 'preparing') return locks
  if (w.kind === 'copy') return [...locks, 'path:' + w.origin, 'inode:' + w.originIdentity]
  return [...locks, 'branch:' + w.common + ':' + w.branch]
}
// P1-04, P2-01, N3 & N6: Persistent, self-healing CAS registration + crash-recoverable `cas_pending` protocol!
// - Creates `.pending-*` exclusively (`'wx'`), records ONE `cas_pending` active row with `file_identity`,
//   performs ALL existing-object SHA-256 verification OUTSIDE `BEGIN IMMEDIATE` (zero SQLite lock
//   contention even on multi-GB files!), then atomically installs/reuses, updates `cas_objects` +
//   `cas_refs`, and deletes the `cas_pending` row in ONE microsecond `BEGIN IMMEDIATE` transaction!
export type CasFileMeta = {
  curId: string
  curSize: number
  curMtime: string
  curCtime: string
}
type CasObjRecord = {
  verified_identity?: string | null
  verified_size?: number | null
  verified_mtime_ns?: string | null
  verified_ctime_ns?: string | null
}
type CasDbSession = {
  db: DatabaseSyncType
  selectObj: ReturnType<DatabaseSyncType['prepare']>
  upsertObj: ReturnType<DatabaseSyncType['prepare']>
  insertRef: ReturnType<DatabaseSyncType['prepare']>
  insertPending: ReturnType<DatabaseSyncType['prepare']>
  setPendingClaim: ReturnType<DatabaseSyncType['prepare']>
  clearPendingClaim: ReturnType<DatabaseSyncType['prepare']>
  preservePending: ReturnType<DatabaseSyncType['prepare']>
  deletePending: ReturnType<DatabaseSyncType['prepare']>
}
function isTrustedCasRecord(rec: CasObjRecord | undefined, cur: CasFileMeta): boolean {
  return (
    Boolean(rec) &&
    rec!.verified_identity === cur.curId &&
    Number(rec!.verified_size) === cur.curSize &&
    rec!.verified_mtime_ns === cur.curMtime &&
    rec!.verified_ctime_ns === cur.curCtime
  )
}
let cachedDatabaseSyncCtor: typeof DatabaseSyncType | undefined
function getDatabaseSyncCtor(): typeof DatabaseSyncType {
  if (!cachedDatabaseSyncCtor) {
    const req = createRequire(import.meta.url)
    cachedDatabaseSyncCtor = (req('node:sqlite') as typeof import('node:sqlite')).DatabaseSync
  }
  return cachedDatabaseSyncCtor
}
export function casMetaFromStat(st: {
  dev: bigint
  ino: bigint
  size: bigint
  mtimeNs: bigint
  ctimeNs: bigint
}): CasFileMeta {
  return {
    curId: `${st.dev}-${st.ino}`,
    curSize: Number(st.size),
    curMtime: String(st.mtimeNs),
    curCtime: String(st.ctimeNs),
  }
}
export function casMetaMatches(a: CasFileMeta, b: CasFileMeta): boolean {
  return (
    a.curId === b.curId &&
    a.curSize === b.curSize &&
    a.curMtime === b.curMtime &&
    a.curCtime === b.curCtime
  )
}
function openCasDbSession(): CasDbSession | undefined {
  const dbPath = join(state, 'omen.db')
  if (!existsSync(dbPath)) return undefined
  const DatabaseSyncCtor = getDatabaseSyncCtor()
  const db = new DatabaseSyncCtor(dbPath)
  db.exec(
    "PRAGMA busy_timeout=5000; CREATE TABLE IF NOT EXISTS cas_objects(digest TEXT PRIMARY KEY,state TEXT NOT NULL DEFAULT 'live',created INTEGER NOT NULL,updated INTEGER NOT NULL,pending_since INTEGER,verified_identity TEXT,verified_size INTEGER,verified_mtime_ns TEXT,verified_ctime_ns TEXT); CREATE TABLE IF NOT EXISTS cas_refs(attempt TEXT NOT NULL,digest TEXT NOT NULL,created INTEGER NOT NULL,PRIMARY KEY(attempt,digest)); CREATE INDEX IF NOT EXISTS cas_refs_by_digest ON cas_refs(digest); CREATE TABLE IF NOT EXISTS cas_pending(path TEXT PRIMARY KEY,attempt TEXT,file_identity TEXT,state TEXT NOT NULL DEFAULT 'planned',created INTEGER NOT NULL,updated INTEGER NOT NULL,claim_path TEXT); CREATE INDEX IF NOT EXISTS cas_pending_active ON cas_pending(state) WHERE state IN ('planned','active');",
  )
  const cols = new Set(
    (db.prepare('PRAGMA table_info(cas_objects)').all() as any[]).map((r) => String(r.name)),
  )
  for (const [col, def] of [
    ['verified_identity', 'TEXT'],
    ['verified_size', 'INTEGER'],
    ['verified_mtime_ns', 'TEXT'],
    ['verified_ctime_ns', 'TEXT'],
  ] as const) {
    if (!cols.has(col)) db.exec(`ALTER TABLE cas_objects ADD COLUMN ${col} ${def}`)
  }
  const pendingCols = new Set(
    (db.prepare('PRAGMA table_info(cas_pending)').all() as any[]).map((r) => String(r.name)),
  )
  if (!pendingCols.has('claim_path')) {
    db.exec('ALTER TABLE cas_pending ADD COLUMN claim_path TEXT')
  }
  db.exec(
    'CREATE INDEX IF NOT EXISTS cas_pending_by_claim ON cas_pending(claim_path) WHERE claim_path IS NOT NULL',
  )
  return {
    db,
    selectObj: db.prepare(
      'SELECT verified_identity, verified_size, verified_mtime_ns, verified_ctime_ns FROM cas_objects WHERE digest=?',
    ),
    upsertObj: db.prepare(
      "INSERT INTO cas_objects(digest,state,created,updated,pending_since,verified_identity,verified_size,verified_mtime_ns,verified_ctime_ns) VALUES(?,'live',?,?,NULL,?,?,?,?) ON CONFLICT(digest) DO UPDATE SET state='live',updated=excluded.updated,pending_since=NULL,verified_identity=excluded.verified_identity,verified_size=excluded.verified_size,verified_mtime_ns=excluded.verified_mtime_ns,verified_ctime_ns=excluded.verified_ctime_ns",
    ),
    insertRef: db.prepare('INSERT OR IGNORE INTO cas_refs(attempt,digest,created) VALUES(?,?,?)'),
    insertPending: db.prepare(
      "INSERT OR REPLACE INTO cas_pending(path,attempt,file_identity,state,created,updated,claim_path) VALUES(?,?,?,'active',?,?,NULL)",
    ),
    setPendingClaim: db.prepare(
      "UPDATE cas_pending SET claim_path=?,updated=? WHERE path=? AND state!='preserved' AND claim_path IS NULL",
    ),
    clearPendingClaim: db.prepare(
      'UPDATE cas_pending SET claim_path=NULL,updated=? WHERE path=? AND claim_path=?',
    ),
    preservePending: db.prepare("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?"),
    deletePending: db.prepare('DELETE FROM cas_pending WHERE path=?'),
  }
}
// P0-02 & B2: Atomic rename-claim + identity check before unlinking a CAS `.pending-*` file!
// Persists `claim_path` in `cas_pending` BEFORE `renameSync` whenever `casDb` is provided so
// an interrupted rename-claim (SIGKILL or EACCES on `lstatSync(claim)`) NEVER orphans an
// externally replaced inode as an untracked `.rm-*` file!
// Always returns boolean (never throws on EACCES/metadata errors) so batch cleanup cannot abort early.
function safeUnlinkOwnedPending(
  tempPath: string,
  expectedIdentity: string | null,
  casDb?: CasDbSession,
): boolean {
  try {
    if (!expectedIdentity) return !existsSync(tempPath)
    const st = lstatSync(tempPath, { bigint: true, throwIfNoEntry: false })
    if (!st) return true
    if (!st.isFile() || st.isSymbolicLink()) return false
    if (`${st.dev}-${st.ino}` !== expectedIdentity) return false
    const claim = join(dirname(tempPath), '.rm-' + randomUUID())
    if (casDb) {
      try {
        const res = casDb.setPendingClaim.run(claim, Date.now(), tempPath) as {
          changes?: number | bigint
        }
        if (Number(res.changes ?? 0) !== 1) return false
      } catch {
        // Cannot durably record claim_path before rename: leave tempPath protected under its
        // existing `cas_pending.path` row instead of renaming into an untracked `.rm-*` name!
        return false
      }
    }
    try {
      renameSync(tempPath, claim)
    } catch (e: any) {
      if (casDb) {
        try {
          casDb.clearPendingClaim.run(Date.now(), tempPath, claim)
        } catch {}
      }
      if (e?.code === 'ENOENT') return true
      return false
    }
    const claimSt = lstatSync(claim, { bigint: true, throwIfNoEntry: false })
    if (!claimSt) return true
    if (
      !claimSt.isFile() ||
      claimSt.isSymbolicLink() ||
      `${claimSt.dev}-${claimSt.ino}` !== expectedIdentity
    ) {
      // Non-clobbering rollback if slot is still vacant; clear claim_path ONLY if rollback succeeds.
      let rolledBack = false
      try {
        linkSync(claim, tempPath)
        unlinkSync(claim)
        rolledBack = true
      } catch {}
      if (rolledBack && casDb) {
        try {
          casDb.clearPendingClaim.run(Date.now(), tempPath, claim)
        } catch {}
      }
      return false
    }
    try {
      unlinkSync(claim)
      return true
    } catch {
      return false
    }
  } catch {
    return false
  }
}
// P1-01: Bracketed post-fsync FD re-read verification on a newly written `.pending-*` object!
// Proves the ACTUAL flushed disk bytes match `expectedDigest` and stat remained invariant before
// recording trusted `verified_*` metadata!
function verifyWrittenPendingFd(fd: number, tempPath: string, expectedDigest: string): CasFileMeta {
  fsyncSync(fd)
  const preMeta = casMetaFromStat(fstatSync(fd, { bigint: true }))
  const sha = createHash('sha256')
  const buf = Buffer.allocUnsafe(64 * 1024)
  let pos = 0
  for (;;) {
    const n = readSync(fd, buf, 0, buf.length, pos)
    if (!n) break
    sha.update(buf.subarray(0, n))
    pos += n
  }
  const actualDigest = sha.digest('hex')
  check(
    actualDigest === expectedDigest && pos === preMeta.curSize,
    'CAS_INTEGRITY_FAILED: temporary CAS object content mismatch after fsync: ' + expectedDigest,
  )
  const postFdMeta = casMetaFromStat(fstatSync(fd, { bigint: true }))
  check(
    casMetaMatches(preMeta, postFdMeta),
    'CAS_INTEGRITY_FAILED: temporary CAS object mutated during post-fsync verification: ' +
      expectedDigest,
  )
  const pathSt = lstatSync(tempPath, { bigint: true, throwIfNoEntry: false })
  check(
    Boolean(
      pathSt &&
        pathSt.isFile() &&
        !pathSt.isSymbolicLink() &&
        casMetaMatches(casMetaFromStat(pathSt), preMeta),
    ),
    'CAS_INTEGRITY_FAILED: temporary CAS path replaced during post-fsync verification: ' +
      expectedDigest,
  )
  return preMeta
}
// N3: Pre-verify existing CAS object OUTSIDE SQLite write lock, capturing pre/post stat metadata!
export function preVerifyExistingCasObject(
  objectPath: string,
  expectedDigest: string,
): CasFileMeta | null {
  const preSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
  if (!preSt || !preSt.isFile() || preSt.isSymbolicLink()) return null
  const preMeta = casMetaFromStat(preSt)
  let fd = -1
  try {
    fd = openSync(objectPath, constants.O_RDONLY | constants.O_NOFOLLOW)
    const fdSt = fstatSync(fd, { bigint: true })
    if (!casMetaMatches(casMetaFromStat(fdSt), preMeta)) return null
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    for (;;) {
      const n = readSync(fd, buf, 0, buf.length, null)
      if (!n) break
      sha.update(buf.subarray(0, n))
    }
    if (sha.digest('hex') !== expectedDigest) return null
    const postSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
    if (!postSt || !postSt.isFile() || postSt.isSymbolicLink()) return null
    const postMeta = casMetaFromStat(postSt)
    return casMetaMatches(postMeta, preMeta) ? postMeta : null
  } catch {
    return null
  } finally {
    if (fd !== -1) closeSync(fd)
  }
}
function installOrReuseCasObjectLocked(
  objectPath: string,
  tempPath: string,
  tempMeta: CasFileMeta,
  digest: string,
  preVerifiedMeta: CasFileMeta | null,
  recorded?: {
    verified_identity?: string | null
    verified_size?: number | null
    verified_mtime_ns?: string | null
    verified_ctime_ns?: string | null
  },
): { meta: CasFileMeta; reused: boolean } {
  const st = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
  if (st && st.isFile() && !st.isSymbolicLink()) {
    const curMeta = casMetaFromStat(st)
    const trustedDbMatch =
      Boolean(recorded) &&
      recorded!.verified_identity === curMeta.curId &&
      Number(recorded!.verified_size) === curMeta.curSize &&
      recorded!.verified_mtime_ns === curMeta.curMtime &&
      recorded!.verified_ctime_ns === curMeta.curCtime
    const preVerifiedMatch = Boolean(preVerifiedMeta && casMetaMatches(curMeta, preVerifiedMeta))
    if (trustedDbMatch || preVerifiedMatch) return { meta: curMeta, reused: true }
  }
  // Absent, corrupt, or changed concurrently -> atomically install/self-heal from our verified & fsync'd `tempPath`!
  if (st && st.isDirectory() && !st.isSymbolicLink()) {
    throw Error('CAS_REPAIR_FAILED: target CAS object path is a directory: ' + digest)
  }
  const liveTempSt = lstatSync(tempPath, { bigint: true, throwIfNoEntry: false })
  check(
    Boolean(
      liveTempSt &&
        liveTempSt.isFile() &&
        !liveTempSt.isSymbolicLink() &&
        casMetaMatches(casMetaFromStat(liveTempSt), tempMeta),
    ),
    'CAS_REPAIR_FAILED: temporary CAS object changed before install: ' + digest,
  )
  try {
    renameSync(tempPath, objectPath)
  } catch (e) {
    throw Error('CAS_REPAIR_FAILED: unable to install verified CAS object ' + digest + ': ' + String(e))
  }
  const postSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
  check(
    Boolean(
      postSt &&
        postSt.isFile() &&
        !postSt.isSymbolicLink() &&
        postSt.dev === liveTempSt!.dev &&
        postSt.ino === liveTempSt!.ino &&
        Number(postSt.size) === tempMeta.curSize &&
        String(postSt.mtimeNs) === tempMeta.curMtime,
    ),
    'CAS_REPAIR_FAILED: installed CAS object failed post-rename identity verification: ' + digest,
  )
  return { meta: casMetaFromStat(postSt!), reused: false }
}
// P1-02 & A4: Lock-free atomic self-heal of a missing/corrupt CAS object directly from verified
// live workspace content (ONLY if live workspace bytes hash cryptographically to `expectedDigest`!).
export function repairCasObjectFromWorkspace(
  workPath: string,
  relPath: string,
  expectedMode: number,
  expectedDigest: string,
): CasFileMeta | null {
  try {
    const anc = checkWorktreeAncestorBoundarySync(workPath, relPath, new Map())
    if (!anc.ok) return null
    const full = resolve(workPath, relPath)
    if (!full.startsWith(workPath + sep)) return null
    const st = lstatSync(full, { throwIfNoEntry: false })
    if (!st) return null
    const casDir = privateDir(join(state, 'objects'))
    const objectPath = join(casDir, expectedDigest)
    const targetSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
    if (targetSt && targetSt.isDirectory() && !targetSt.isSymbolicLink()) return null

    const ftype = expectedMode & 0o170000
    const temp = join(casDir, '.pending-' + randomUUID())
    let tempExpectedIdentity: string | null = null
    let dest = -1
    let src = -1
    try {
      dest = openSync(temp, 'wx+', 0o600)
      const dst0 = fstatSync(dest, { bigint: true })
      tempExpectedIdentity = `${dst0.dev}-${dst0.ino}`
      if (ftype === 0o120000) {
        if (!st.isSymbolicLink()) return null
        const linkBytes = readlinkSync(full, { encoding: 'buffer' })
        if (hash(linkBytes) !== expectedDigest) return null
        for (let off = 0; off < linkBytes.length; )
          off += writeSync(dest, linkBytes, off, linkBytes.length - off)
      } else if (ftype === 0o100000) {
        if (!st.isFile() || st.isSymbolicLink()) return null
        src = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW)
        const sha = createHash('sha256')
        const buf = Buffer.allocUnsafe(128 * 1024)
        for (;;) {
          const n = readSync(src, buf, 0, buf.length, null)
          if (!n) break
          sha.update(buf.subarray(0, n))
          for (let off = 0; off < n; ) off += writeSync(dest, buf, off, n - off)
        }
        if (sha.digest('hex') !== expectedDigest) return null
      } else {
        return null
      }
      const tempMeta = verifyWrittenPendingFd(dest, temp, expectedDigest)
      closeSync(dest)
      dest = -1
      const liveTempSt = lstatSync(temp, { bigint: true, throwIfNoEntry: false })
      if (
        !liveTempSt ||
        !liveTempSt.isFile() ||
        liveTempSt.isSymbolicLink() ||
        !casMetaMatches(casMetaFromStat(liveTempSt), tempMeta)
      ) {
        return null
      }
      renameSync(temp, objectPath)
      const postSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
      if (
        !postSt ||
        !postSt.isFile() ||
        postSt.isSymbolicLink() ||
        postSt.dev !== liveTempSt.dev ||
        postSt.ino !== liveTempSt.ino ||
        Number(postSt.size) !== tempMeta.curSize ||
        String(postSt.mtimeNs) !== tempMeta.curMtime
      ) {
        return null
      }
      return casMetaFromStat(postSt)
    } finally {
      if (src !== -1) closeSync(src)
      if (dest !== -1) closeSync(dest)
      safeUnlinkOwnedPending(temp, tempExpectedIdentity)
    }
  } catch {
    return null
  }
}
function commitCasObject(
  casDb: CasDbSession | undefined,
  digest: string,
  tempPath: string,
  tempMeta: CasFileMeta,
  objectPath: string,
  attemptId?: string,
): { reused: boolean } {
  // Check & hash existing object OUTSIDE `BEGIN IMMEDIATE` so large files NEVER hold SQLite write lock (N3)!
  let preVerifiedMeta: CasFileMeta | null = null
  const preSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
  if (preSt && preSt.isFile() && !preSt.isSymbolicLink()) {
    const preCur = casMetaFromStat(preSt)
    let alreadyTrusted = false
    if (casDb) {
      const rec = casDb.selectObj.get(digest) as
        | {
            verified_identity?: string | null
            verified_size?: number | null
            verified_mtime_ns?: string | null
            verified_ctime_ns?: string | null
          }
        | undefined
      alreadyTrusted =
        Boolean(rec) &&
        rec!.verified_identity === preCur.curId &&
        Number(rec!.verified_size) === preCur.curSize &&
        rec!.verified_mtime_ns === preCur.curMtime &&
        rec!.verified_ctime_ns === preCur.curCtime
    }
    if (!alreadyTrusted) {
      preVerifiedMeta = preVerifyExistingCasObject(objectPath, digest)
    }
  }
  if (!casDb) {
    const { reused } = installOrReuseCasObjectLocked(
      objectPath,
      tempPath,
      tempMeta,
      digest,
      preVerifiedMeta,
    )
    return { reused }
  }
  const now = Date.now()
  casDb.db.exec('BEGIN IMMEDIATE')
  try {
    const existing = casDb.selectObj.get(digest) as
      | {
          verified_identity?: string | null
          verified_size?: number | null
          verified_mtime_ns?: string | null
          verified_ctime_ns?: string | null
        }
      | undefined
    const { meta, reused } = installOrReuseCasObjectLocked(
      objectPath,
      tempPath,
      tempMeta,
      digest,
      preVerifiedMeta,
      existing,
    )
    casDb.upsertObj.run(
      digest,
      now,
      now,
      meta.curId,
      meta.curSize,
      meta.curMtime,
      meta.curCtime,
    )
    if (attemptId) casDb.insertRef.run(attemptId, digest, now)
    // Only delete `cas_pending` inside COMMIT when `tempPath` was atomically renamed away;
    // when an existing CAS object was reused, retain durable ownership until proven unlink (B2)!
    if (!reused) casDb.deletePending.run(tempPath)
    casDb.db.exec('COMMIT')
    return { reused }
  } catch (e) {
    try {
      casDb.db.exec('ROLLBACK')
    } catch {}
    throw e
  }
}

function streamBlob(path: string, save: boolean, casDb?: CasDbSession, attemptId?: string) {
  const temp = join(state, 'objects', '.pending-' + randomUUID())
  const src = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW)
  let dest = -1
  let tempExpectedIdentity: string | null = null
  let pendingRegistered = false
  let pendingDeletedInCommit = false
  const sha = createHash('sha256'),
    b = Buffer.allocUnsafe(128 * 1024)
  try {
    if (save) {
      dest = openSync(temp, 'wx+', 0o600)
      const st = fstatSync(dest, { bigint: true })
      tempExpectedIdentity = `${st.dev}-${st.ino}`
      if (casDb) {
        const ts = Date.now()
        casDb.insertPending.run(temp, attemptId ?? null, tempExpectedIdentity, ts, ts)
        pendingRegistered = true
      }
    }
    for (;;) {
      const n = readSync(src, b, 0, b.length, null)
      if (!n) break
      sha.update(b.subarray(0, n))
      if (save) for (let off = 0; off < n; ) off += writeSync(dest, b, off, n - off)
    }
    const digest = sha.digest('hex')
    const object = join(state, 'objects', digest)
    if (save) {
      // P1-01: Bracketed post-fsync FD re-read verification BEFORE trusting `tempMeta`!
      const tempMeta = verifyWrittenPendingFd(dest, temp, digest)
      closeSync(dest)
      dest = -1
      const { reused } = commitCasObject(casDb, digest, temp, tempMeta, object, attemptId)
      pendingDeletedInCommit = !reused
    }
    return digest
  } finally {
    try {
      closeSync(src)
    } catch {}
    if (dest !== -1) {
      try {
        closeSync(dest)
      } catch {}
      dest = -1
    }
    if (save && !pendingDeletedInCommit) {
      // P0-02 & B2: Atomic rename-claim + inode identity check; NEVER delete a replaced path!
      const cleaned = safeUnlinkOwnedPending(
        temp,
        tempExpectedIdentity,
        pendingRegistered ? casDb : undefined,
      )
      if (pendingRegistered && casDb) {
        try {
          if (cleaned) casDb.deletePending.run(temp)
          else casDb.preservePending.run(Date.now(), temp)
        } catch {}
      }
    }
  }
}
function saveSymlinkBlob(
  casDir: string,
  linkBytes: Buffer,
  digest: string,
  casDb?: CasDbSession,
  attemptId?: string,
) {
  const temp = join(casDir, '.pending-' + randomUUID())
  const object = join(casDir, digest)
  let tempExpectedIdentity: string | null = null
  let pendingRegistered = false
  let pendingDeletedInCommit = false
  let fd = -1
  try {
    fd = openSync(temp, 'wx+', 0o600)
    const st = fstatSync(fd, { bigint: true })
    tempExpectedIdentity = `${st.dev}-${st.ino}`
    if (casDb) {
      const ts = Date.now()
      casDb.insertPending.run(temp, attemptId ?? null, tempExpectedIdentity, ts, ts)
      pendingRegistered = true
    }
    for (let off = 0; off < linkBytes.length; )
      off += writeSync(fd, linkBytes, off, linkBytes.length - off)
    const tempMeta = verifyWrittenPendingFd(fd, temp, digest)
    closeSync(fd)
    fd = -1
    const { reused } = commitCasObject(casDb, digest, temp, tempMeta, object, attemptId)
    pendingDeletedInCommit = !reused
  } finally {
    if (fd !== -1) {
      try {
        closeSync(fd)
      } catch {}
      fd = -1
    }
    if (!pendingDeletedInCommit) {
      const cleaned = safeUnlinkOwnedPending(
        temp,
        tempExpectedIdentity,
        pendingRegistered ? casDb : undefined,
      )
      if (pendingRegistered && casDb) {
        try {
          if (cleaned) casDb.deletePending.run(temp)
          else casDb.preservePending.run(Date.now(), temp)
        } catch {}
      }
    }
  }
}
const CAS_BATCH_SIZE = 16
const CAS_BUFFER_MAX_FILE = 1024 * 1024
const CAS_BUFFER_MAX_BATCH = 8 * 1024 * 1024

type CasBatchPayload = { digest: string; bytes: Buffer; objectPath: string }
type CasReuseCandidate = CasBatchPayload & { preVerifiedMeta: CasFileMeta | null }
type CasWriteItem = CasBatchPayload & {
  temp: string
  fd: number
  tempExpectedIdentity: string | null
  pendingRegistered: boolean
  pendingDeletedInCommit: boolean
  tempMeta: CasFileMeta | null
}

function readBoundedRegularFile(
  path: string,
  maxBytes: number,
): { bytes: Buffer; digest: string } | null {
  const src = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW)
  const chunks: Buffer[] = []
  const sha = createHash('sha256')
  const buf = Buffer.allocUnsafe(64 * 1024)
  let total = 0
  try {
    check(fstatSync(src).isFile(), 'Unsupported special file: ' + path)
    for (;;) {
      const n = readSync(src, buf, 0, buf.length, null)
      if (!n) break
      total += n
      if (total > maxBytes) return null
      const slice = Buffer.from(buf.subarray(0, n))
      chunks.push(slice)
      sha.update(slice)
    }
    return {
      bytes: chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, total),
      digest: sha.digest('hex'),
    }
  } finally {
    closeSync(src)
  }
}

// 3.0.1: Bounded CAS transaction batching + zero-write reuse of verified existing objects.
// Preserves 100% of Round 1-26 CAS invariants:
// - Durable `cas_pending` registration strictly precedes content writing for every new blob.
// - Every written blob retains `fsyncSync`, post-fsync FD re-read SHA-256 verification, and
//   identity checks completely outside any SQLite write lock.
// - Already-trusted existing CAS objects are re-verified via `lstat` inside `BEGIN IMMEDIATE`
//   with zero temp file writes and automatic fallback to full write+fsync if evicted concurrently.
// - Partial failure / external temp replacement preserves `cas_pending` ownership boundaries (B2).
function executeCasBatchWriteAndCommit(
  reuseCandidates: CasReuseCandidate[],
  writeQueue: CasBatchPayload[],
  casDir: string,
  casDb: CasDbSession | undefined,
  attemptId?: string,
): CasBatchPayload[] {
  const writeItems: CasWriteItem[] = writeQueue.map((entry) => ({
    ...entry,
    temp: join(casDir, '.pending-' + randomUUID()),
    fd: -1,
    tempExpectedIdentity: null,
    pendingRegistered: false,
    pendingDeletedInCommit: false,
    tempMeta: null,
  }))
  const fallbackWrites: CasBatchPayload[] = []
  try {
    if (writeItems.length > 0) {
      for (const wi of writeItems) {
        wi.fd = openSync(wi.temp, 'wx+', 0o600)
        const st = fstatSync(wi.fd, { bigint: true })
        wi.tempExpectedIdentity = `${st.dev}-${st.ino}`
      }
      if (casDb) {
        const ts = Date.now()
        casDb.db.exec('BEGIN IMMEDIATE')
        try {
          for (const wi of writeItems) {
            casDb.insertPending.run(wi.temp, attemptId ?? null, wi.tempExpectedIdentity, ts, ts)
          }
          casDb.db.exec('COMMIT')
          for (const wi of writeItems) wi.pendingRegistered = true
        } catch (e) {
          try {
            casDb.db.exec('ROLLBACK')
          } catch {}
          throw e
        }
      }
      for (const wi of writeItems) {
        for (let off = 0; off < wi.bytes.length; ) {
          off += writeSync(wi.fd, wi.bytes, off, wi.bytes.length - off)
        }
        wi.tempMeta = verifyWrittenPendingFd(wi.fd, wi.temp, wi.digest)
        closeSync(wi.fd)
        wi.fd = -1
      }
    }

    if (!casDb) {
      for (const rc of reuseCandidates) {
        const st = lstatSync(rc.objectPath, { bigint: true, throwIfNoEntry: false })
        if (
          !st ||
          !st.isFile() ||
          st.isSymbolicLink() ||
          !rc.preVerifiedMeta ||
          !casMetaMatches(casMetaFromStat(st), rc.preVerifiedMeta)
        ) {
          fallbackWrites.push({ digest: rc.digest, bytes: rc.bytes, objectPath: rc.objectPath })
        }
      }
      for (const wi of writeItems) {
        const { reused } = installOrReuseCasObjectLocked(
          wi.objectPath,
          wi.temp,
          wi.tempMeta!,
          wi.digest,
          null,
        )
        wi.pendingDeletedInCommit = !reused
      }
      return fallbackWrites
    }

    const now = Date.now()
    casDb.db.exec('BEGIN IMMEDIATE')
    try {
      const validReuses: { rc: CasReuseCandidate; curMeta: CasFileMeta }[] = []
      for (const rc of reuseCandidates) {
        const st = lstatSync(rc.objectPath, { bigint: true, throwIfNoEntry: false })
        const rec = casDb.selectObj.get(rc.digest) as CasObjRecord | undefined
        if (st && st.isFile() && !st.isSymbolicLink()) {
          const curMeta = casMetaFromStat(st)
          if (
            isTrustedCasRecord(rec, curMeta) ||
            (rc.preVerifiedMeta && casMetaMatches(curMeta, rc.preVerifiedMeta))
          ) {
            validReuses.push({ rc, curMeta })
            continue
          }
        }
        fallbackWrites.push({ digest: rc.digest, bytes: rc.bytes, objectPath: rc.objectPath })
      }

      // Pre-validate every write item BEFORE executing any `renameSync` so precondition errors
      // roll back cleanly with zero partial filesystem mutations.
      const existingByDigest = new Map<string, CasObjRecord | undefined>()
      for (const wi of writeItems) {
        const rec = casDb.selectObj.get(wi.digest) as CasObjRecord | undefined
        existingByDigest.set(wi.digest, rec)
        const st = lstatSync(wi.objectPath, { bigint: true, throwIfNoEntry: false })
        if (st && st.isDirectory() && !st.isSymbolicLink()) {
          throw Error('CAS_REPAIR_FAILED: target CAS object path is a directory: ' + wi.digest)
        }
        const alreadyReusable = Boolean(
          st && st.isFile() && !st.isSymbolicLink() && isTrustedCasRecord(rec, casMetaFromStat(st)),
        )
        if (!alreadyReusable) {
          const liveTempSt = lstatSync(wi.temp, { bigint: true, throwIfNoEntry: false })
          check(
            Boolean(
              liveTempSt &&
                liveTempSt.isFile() &&
                !liveTempSt.isSymbolicLink() &&
                casMetaMatches(casMetaFromStat(liveTempSt), wi.tempMeta!),
            ),
            'CAS_REPAIR_FAILED: temporary CAS object changed before install: ' + wi.digest,
          )
        }
      }

      for (const { rc, curMeta } of validReuses) {
        casDb.upsertObj.run(
          rc.digest,
          now,
          now,
          curMeta.curId,
          curMeta.curSize,
          curMeta.curMtime,
          curMeta.curCtime,
        )
        if (attemptId) casDb.insertRef.run(attemptId, rc.digest, now)
      }
      const deletedInTx: CasWriteItem[] = []
      for (const wi of writeItems) {
        const { meta, reused } = installOrReuseCasObjectLocked(
          wi.objectPath,
          wi.temp,
          wi.tempMeta!,
          wi.digest,
          null,
          existingByDigest.get(wi.digest),
        )
        casDb.upsertObj.run(
          wi.digest,
          now,
          now,
          meta.curId,
          meta.curSize,
          meta.curMtime,
          meta.curCtime,
        )
        if (attemptId) casDb.insertRef.run(attemptId, wi.digest, now)
        // Retain durable `cas_pending` ownership across COMMIT whenever an existing CAS object
        // was reused (so `wi.temp` stays protected against SIGKILL/SQLITE_BUSY before unlink!).
        if (!reused) {
          casDb.deletePending.run(wi.temp)
          deletedInTx.push(wi)
        }
      }
      casDb.db.exec('COMMIT')
      for (const wi of deletedInTx) wi.pendingDeletedInCommit = true
    } catch (e) {
      try {
        casDb.db.exec('ROLLBACK')
      } catch {}
      throw e
    }
    return fallbackWrites
  } finally {
    // Pass 1: Unconditionally close EVERY open pending FD before any filesystem cleanup.
    for (const wi of writeItems) {
      if (wi.fd !== -1) {
        try {
          closeSync(wi.fd)
        } catch {}
        wi.fd = -1
      }
    }
    // Pass 2: Isolated per-item identity-checked cleanup for any unrenamed pending files.
    const pendingOps: { kind: 'delete' | 'preserve'; path: string }[] = []
    for (const wi of writeItems) {
      if (wi.pendingDeletedInCommit) continue
      let cleaned = false
      try {
        cleaned = safeUnlinkOwnedPending(
          wi.temp,
          wi.tempExpectedIdentity,
          wi.pendingRegistered ? casDb : undefined,
        )
      } catch {
        cleaned = false
      }
      if (wi.pendingRegistered && casDb) {
        pendingOps.push({ kind: cleaned ? 'delete' : 'preserve', path: wi.temp })
      }
    }
    // Pass 3: Update durable `cas_pending` rows ONLY after proven cleanup (or mark preserved).
    if (pendingOps.length > 0 && casDb) {
      try {
        const ts = Date.now()
        casDb.db.exec('BEGIN IMMEDIATE')
        try {
          for (const op of pendingOps) {
            if (op.kind === 'delete') casDb.deletePending.run(op.path)
            else casDb.preservePending.run(ts, op.path)
          }
          casDb.db.exec('COMMIT')
        } catch {
          try {
            casDb.db.exec('ROLLBACK')
          } catch {}
        }
      } catch {}
    }
  }
}

function flushCasBatch(
  byDigest: Map<string, Buffer>,
  casDir: string,
  casDb: CasDbSession | undefined,
  attemptId?: string,
) {
  if (!byDigest.size) return
  const reuseCandidates: CasReuseCandidate[] = []
  const writeQueue: CasBatchPayload[] = []
  for (const [digest, bytes] of byDigest) {
    const objectPath = join(casDir, digest)
    const preSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
    if (preSt && preSt.isFile() && !preSt.isSymbolicLink()) {
      const preCur = casMetaFromStat(preSt)
      if (
        casDb &&
        isTrustedCasRecord(casDb.selectObj.get(digest) as CasObjRecord | undefined, preCur)
      ) {
        reuseCandidates.push({ digest, bytes, objectPath, preVerifiedMeta: null })
        continue
      }
      const preVerified = preVerifyExistingCasObject(objectPath, digest)
      if (preVerified) {
        reuseCandidates.push({ digest, bytes, objectPath, preVerifiedMeta: preVerified })
        continue
      }
    }
    writeQueue.push({ digest, bytes, objectPath })
  }
  const fallbackWrites = executeCasBatchWriteAndCommit(
    reuseCandidates,
    writeQueue,
    casDir,
    casDb,
    attemptId,
  )
  if (fallbackWrites.length > 0) {
    executeCasBatchWriteAndCommit([], fallbackWrites, casDir, casDb, attemptId)
  }
  byDigest.clear()
}

const options = ['--no-ext-diff', '--no-textconv', '--no-renames', '--ignore-submodules=none']
export function snapshot(w: WorkspaceLease, save = true, physicalPath = w.path, attemptId?: string) {
  if (w.kind === 'copy') return copySnapshot(w, physicalPath)
  // Use both index and working changes. A staged edit can be undone in the working file.
  // Always hash with the logical immutable lease `w` so quarantined worktree re-verification
  // produces the exact checkpoint digest (P0-02, P1-01).
  // P0-03 & P0-01: Strict raw-Buffer UTF-8 decoding + genuine `--exclude-standard` ignore policy
  // + uninitialized non-empty submodule gitlink guard!
  const { gitlinks } = parseStageTrackedAndGitlinks(gitRaw(physicalPath, 'ls-files', '--stage', '-z'))
  const stagedBuf = gitRaw(
    physicalPath,
    'diff',
    '--cached',
    ...options,
    '--raw',
    '--no-abbrev',
    '-z',
    'HEAD',
  )
  decodeStrictUtf8Records(stagedBuf)
  const staged = stagedBuf.toString('utf8')
  const names = [
    ...new Set([
      ...decodeStrictUtf8Records(gitRaw(physicalPath, 'diff', ...options, '--name-only', '-z', 'HEAD')),
      ...decodeStrictUtf8Records(
        gitRaw(physicalPath, 'diff', '--cached', ...options, '--name-only', '-z', 'HEAD'),
      ),
      ...decodeStrictUtf8Records(
        gitRaw(physicalPath, 'ls-files', '--others', '--exclude-standard', '-z'),
      ),
    ]),
  ].sort()
  const cas = save ? privateDir(join(state, 'objects')) : ''
  const casDb = save ? openCasDbSession() : undefined
  const ancCache = new Map<string, AncestorKind>()
  try {
    // P0-01: Reject any uninitialized submodule gitlink (`160000`) directory containing real files/subdirs!
    for (const gl of gitlinks) {
      const anc = checkWorktreeAncestorBoundarySync(physicalPath, gl, ancCache)
      if (!anc.ok) continue
      const glFull = resolve(physicalPath, gl)
      check(glFull.startsWith(physicalPath + sep), 'Path outside worktree')
      let glSt
      try {
        glSt = lstatSync(glFull, { throwIfNoEntry: false })
      } catch (e: any) {
        if (e?.code === 'ENOTDIR') glSt = undefined
        else throw e
      }
      if (glSt && glSt.isDirectory() && !glSt.isSymbolicLink()) {
        if (!lstatSync(join(glFull, '.git'), { throwIfNoEntry: false })) {
          const glEntries = readdirSync(glFull, { encoding: 'buffer' })
          if (glEntries.length > 0) {
            throw Error(
              'UNSUPPORTED_SUBMODULE_CHANGE: uninitialized submodule gitlink "' +
                gl +
                '" contains files or subdirectories',
            )
          }
        }
      }
    }
    const batch = new Map<string, Buffer>()
    let batchBytes = 0
    const flushIfNeeded = (incomingBytes = 0, force = false) => {
      if (
        batch.size > 0 &&
        (force ||
          batch.size >= CAS_BATCH_SIZE ||
          batchBytes + incomingBytes > CAS_BUFFER_MAX_BATCH)
      ) {
        flushCasBatch(batch, cas, casDb, attemptId)
        batchBytes = 0
      }
    }
    const files = names.map((path) => {
      const file = resolve(physicalPath, path)
      check(file.startsWith(physicalPath + sep), 'Path outside worktree')
      // P1-04: Top-down ancestor boundary check BEFORE touching child path!
      const anc = checkWorktreeAncestorBoundarySync(physicalPath, path, ancCache)
      if (!anc.ok) return { path, deleted: true }
      let st
      try {
        st = lstatSync(file, { throwIfNoEntry: false })
      } catch (e: any) {
        if (e?.code === 'ENOTDIR') return { path, deleted: true }
        throw e
      }
      if (!st) return { path, deleted: true }
      if (st.isSymbolicLink()) {
        const link = readlinkSync(file, { encoding: 'buffer' }),
          digest = hash(link)
        if (save) {
          if (link.length > CAS_BUFFER_MAX_FILE) {
            flushIfNeeded(0, true)
            saveSymlinkBlob(cas, link, digest, casDb, attemptId)
          } else {
            flushIfNeeded(link.length)
            if (!batch.has(digest)) {
              batch.set(digest, link)
              batchBytes += link.length
            }
          }
        }
        return { path, mode: st.mode, digest }
      }
      if (st.isDirectory()) return { path, mode: st.mode, directory: true }
      check(st.isFile(), 'Unsupported special file: ' + path)
      if (!save) return { path, mode: st.mode, digest: streamBlob(file, false) }
      if (st.size <= CAS_BUFFER_MAX_FILE) {
        const loaded = readBoundedRegularFile(file, CAS_BUFFER_MAX_FILE)
        if (loaded) {
          flushIfNeeded(loaded.bytes.length)
          if (!batch.has(loaded.digest)) {
            batch.set(loaded.digest, loaded.bytes)
            batchBytes += loaded.bytes.length
          }
          return { path, mode: st.mode, digest: loaded.digest }
        }
      }
      flushIfNeeded(0, true)
      return { path, mode: st.mode, digest: streamBlob(file, true, casDb, attemptId) }
    })
    flushIfNeeded(0, true)
    return { files, staged, digest: hash(stable([w, staged, files])) }
  } finally {
    try {
      casDb?.db.close()
    } catch {}
  }
}
function lowerBoundPath(sorted: string[], prefix: string): number {
  let lo = 0
  let hi = sorted.length
  while (lo < hi) {
    const mid = (lo + hi) >>> 1
    if (sorted[mid] < prefix) lo = mid + 1
    else hi = mid
  }
  return lo
}
function forEachPathWithPrefix(sorted: string[], prefix: string, fn: (item: string) => void) {
  for (let i = lowerBoundPath(sorted, prefix); i < sorted.length && sorted[i].startsWith(prefix); i++) {
    fn(sorted[i])
  }
}
function hasPathWithPrefix(sorted: string[], prefix: string): boolean {
  const i = lowerBoundPath(sorted, prefix)
  return i < sorted.length && sorted[i].startsWith(prefix)
}
// P0-01: Materialize an isolated, frozen Git verification directory directly from `HEAD` + verified
// `liveFiles` so `verifyResult()` NEVER mounts the mutable live Git worktree (eliminates ABA!).
export type FrozenGitVerifyContext = {
  shared: string
  commonIdentity: string
  headOid: string
  headTreeOid: string
  vidxPath: string
  preFiles: Map<string, { type: 'file' | 'symlink'; mode: number; digest: string }>
  preFilesSorted?: string[]
  policy: {
    candidateTracked: Set<string>
    baselineTracked: Set<string>
    deletedPaths: Set<string>
  }
}
function collectFrozenVerifyEntries(
  root: string,
  relPrefix: string,
  out: Map<string, { type: 'file' | 'symlink'; mode: number; digest: string }>,
) {
  for (const name of readDirStrictUtf8Sync(relPrefix ? join(root, relPrefix) : root)) {
    if (!relPrefix && name === '.git') continue
    const rel = relPrefix ? relPrefix + '/' + name : name
    const full = join(root, rel)
    const st = lstatSync(full)
    if (st.isSymbolicLink()) {
      const link = readlinkSync(full, { encoding: 'buffer' })
      out.set(rel, { type: 'symlink', mode: st.mode & 0o777, digest: hash(link) })
    } else if (st.isDirectory()) {
      collectFrozenVerifyEntries(root, rel, out)
    } else if (st.isFile()) {
      const fd = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW)
      const sha = createHash('sha256')
      const buf = Buffer.allocUnsafe(64 * 1024)
      try {
        for (;;) {
          const n = readSync(fd, buf, 0, buf.length, null)
          if (!n) break
          sha.update(buf.subarray(0, n))
        }
      } finally {
        closeSync(fd)
      }
      out.set(rel, { type: 'file', mode: st.mode & 0o777, digest: sha.digest('hex') })
    }
  }
}
export function materializeFrozenGitVerifyDir(
  w: Extract<WorkspaceLease, { kind: 'git' }>,
  liveFiles: any[],
  vdir: string,
  vidxDir: string,
  onCreated?: (ids: { vdirIdentity?: string; vidxDirIdentity?: string }) => void,
): FrozenGitVerifyContext {
  mkdirSync(vdir, { recursive: false, mode: 0o700 })
  onCreated?.({ vdirIdentity: identity(vdir) })
  mkdirSync(vidxDir, { recursive: false, mode: 0o700 })
  onCreated?.({ vidxDirIdentity: identity(vidxDir) })
  const ancCache = new Map<string, AncestorKind>()
  const shared = common(w.path)
  const commonIdentity = identity(shared)
  const headOid = git(w.path, 'rev-parse', '--verify', 'HEAD').trim()
  const headTreeOid = git(w.path, 'rev-parse', '--verify', 'HEAD^{tree}').trim()
  const vidxPath = join(vidxDir, 'index')
  const vIdxEnv = { ...gitEnv(), GIT_INDEX_FILE: vidxPath }
  execFileSync(
    'git',
    [
      '--git-dir=' + shared,
      '-c',
      'core.hooksPath=/dev/null',
      '-c',
      'core.fsmonitor=false',
      'read-tree',
      headOid,
    ],
    { env: vIdxEnv, stdio: ['ignore', 'pipe', 'pipe'], timeout: 60000 },
  )
  const baselineTracked = new Set(
    decodeStrictUtf8Records(gitRaw(w.path, 'ls-tree', '-r', '-z', '--name-only', headOid)),
  )
  if (baselineTracked.size > 0) {
    execFileSync(
      'git',
      [
        '--git-dir=' + shared,
        '--work-tree=' + vdir,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'checkout-index',
        '-a',
        '-f',
      ],
      { env: vIdxEnv, stdio: ['ignore', 'pipe', 'pipe'], timeout: 60000 },
    )
  }
  const candidateTracked = new Set(baselineTracked)
  const deletedPaths = new Set<string>()
  const deletedEntries = liveFiles.filter((f) => f.deleted)
  const dirEntries = liveFiles.filter((f) => !f.deleted && f.directory)
  const fileEntries = liveFiles.filter((f) => !f.deleted && !f.directory)
  // 3.0.1: Pre-sort the union of baseline + incoming candidate paths once so D/F child cleanup
  // runs in O(log N + K) per edited file instead of scanning `[...candidateTracked]` every time.
  const allCandidatePathsSorted = [
    ...new Set([...baselineTracked, ...fileEntries.map((f) => f.path)]),
  ].sort()

  for (const f of deletedEntries) {
    const target = resolve(vdir, f.path)
    check(target.startsWith(vdir + sep), 'Path outside frozen verify dir')
    rmSync(target, { recursive: true, force: true })
    candidateTracked.delete(f.path)
    deletedPaths.add(f.path)
  }
  for (const f of dirEntries) {
    const p = resolve(vdir, f.path)
    check(p.startsWith(vdir + sep), 'Path outside frozen verify dir')
    const st = lstatSync(p, { throwIfNoEntry: false })
    if (st && !st.isDirectory()) rmSync(p, { force: true })
    candidateTracked.delete(f.path)
    if (baselineTracked.has(f.path)) deletedPaths.add(f.path)
  }
  for (const f of fileEntries) {
    const dst = resolve(vdir, f.path)
    check(dst.startsWith(vdir + sep), 'Path outside frozen verify dir')
    const anc = checkWorktreeAncestorBoundarySync(w.path, f.path, ancCache)
    check(anc.ok, 'Workspace ancestor changed during frozen Git verification materialization: ' + f.path)
    // Clear D/F conflicts along ancestors and at target
    let slash = f.path.indexOf('/')
    while (slash !== -1) {
      const parentRel = f.path.slice(0, slash)
      const parentFull = join(vdir, parentRel)
      const pst = lstatSync(parentFull, { throwIfNoEntry: false })
      if (pst && !pst.isDirectory()) {
        rmSync(parentFull, { force: true })
        candidateTracked.delete(parentRel)
        if (baselineTracked.has(parentRel)) deletedPaths.add(parentRel)
      }
      slash = f.path.indexOf('/', slash + 1)
    }
    const existingSt = lstatSync(dst, { throwIfNoEntry: false })
    if (existingSt) rmSync(dst, { recursive: true, force: true })
    forEachPathWithPrefix(allCandidatePathsSorted, f.path + '/', (p) => {
      if (candidateTracked.delete(p) && baselineTracked.has(p)) {
        deletedPaths.add(p)
      }
    })
    mkdirSync(dirname(dst), { recursive: true, mode: 0o700 })
    const src = resolve(w.path, f.path)
    check(src.startsWith(w.path + sep), 'Source path outside worktree')
    const ftype = f.mode & 0o170000
    if (ftype === 0o120000) {
      const linkBytes = readlinkSync(src, { encoding: 'buffer' })
      check(
        hash(linkBytes) === f.digest,
        'Workspace changed during frozen Git verification materialization: ' + f.path,
      )
      symlinkSync(linkBytes, dst)
    } else if (ftype === 0o100000) {
      const fd = openSync(src, constants.O_RDONLY | constants.O_NOFOLLOW)
      let data: Buffer
      try {
        const chunks: Buffer[] = []
        const buf = Buffer.allocUnsafe(64 * 1024)
        for (;;) {
          const n = readSync(fd, buf, 0, buf.length, null)
          if (!n) break
          chunks.push(Buffer.from(buf.subarray(0, n)))
        }
        data = Buffer.concat(chunks)
      } finally {
        closeSync(fd)
      }
      check(
        hash(data) === f.digest,
        'Workspace changed during frozen Git verification materialization: ' + f.path,
      )
      writeFileSync(dst, data, { mode: 0o600 })
      chmodSync(dst, f.mode & 0o777)
    }
    candidateTracked.add(f.path)
    deletedPaths.delete(f.path)
  }

  const preFiles = new Map<string, { type: 'file' | 'symlink'; mode: number; digest: string }>()
  collectFrozenVerifyEntries(vdir, '', preFiles)
  const preFilesSorted = [...preFiles.keys()].sort()
  // Create 0-byte `.git` placeholder so bwrap binds frozen read-only `verifyFrozenGit` cleanly!
  writeFileSync(join(vdir, '.git'), '', { mode: 0o600 })
  return {
    shared,
    commonIdentity,
    headOid,
    headTreeOid,
    vidxPath,
    preFiles,
    preFilesSorted,
    policy: { candidateTracked, baselineTracked, deletedPaths },
  }
}
export function verifyFrozenGitVerifyDir(vdir: string, ctx: FrozenGitVerifyContext): boolean {
  try {
    // 1. Every materialized source file/symlink MUST still exist with identical type, mode, and SHA-256!
    for (const [rel, exp] of ctx.preFiles) {
      const full = join(vdir, rel)
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st) return false
      if (exp.type === 'symlink') {
        if (!st.isSymbolicLink()) return false
        if ((st.mode & 0o777) !== exp.mode) return false
        if (hash(readlinkSync(full, { encoding: 'buffer' })) !== exp.digest) return false
      } else {
        if (!st.isFile() || st.isSymbolicLink()) return false
        if ((st.mode & 0o777) !== exp.mode) return false
        const fd = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW)
        const sha = createHash('sha256')
        const buf = Buffer.allocUnsafe(64 * 1024)
        try {
          for (;;) {
            const n = readSync(fd, buf, 0, buf.length, null)
            if (!n) break
            sha.update(buf.subarray(0, n))
          }
        } finally {
          closeSync(fd)
        }
        if (sha.digest('hex') !== exp.digest) return false
      }
    }
    // 2. Deleted tracked paths MUST NOT be recreated by the verifier (except:
    //    (a) when an ancestor was legitimately replaced by a verified file or symlink in `ctx.preFiles`,
    //        e.g., replacing directory `old/` with symlink `old -> new`, or
    //    (b) as a non-symlink directory that is a strict ancestor of at least one materialized file
    //        in `ctx.preFiles`, e.g., replacing tracked file `foo` with directory `foo/bar`).
    const delAncCache = new Map<string, AncestorKind>()
    let sortedPreFiles = ctx.preFilesSorted
    for (const rel of ctx.policy.deletedPaths) {
      const anc = checkWorktreeAncestorBoundarySync(vdir, rel, delAncCache)
      if (!anc.ok) {
        if (anc.kind === 'missing') continue
        if ((anc.kind === 'file' || anc.kind === 'symlink') && ctx.preFiles.has(anc.displacedBy)) {
          continue
        }
        return false
      }
      const full = join(vdir, rel)
      let st
      try {
        st = lstatSync(full)
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') st = undefined
        else return false
      }
      if (!st) continue
      if (st.isDirectory() && !st.isSymbolicLink()) {
        sortedPreFiles ??= [...ctx.preFiles.keys()].sort()
        if (hasPathWithPrefix(sortedPreFiles, rel + '/')) continue
      }
      return false
    }
    // 3. Zero new non-ignored files may have been created inside `vdir`!
    const vIdxEnv = { ...gitEnv(), GIT_INDEX_FILE: ctx.vidxPath }
    const othersRaw = execFileSync(
      'git',
      [
        '--git-dir=' + ctx.shared,
        '--work-tree=' + vdir,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'ls-files',
        '--others',
        '--exclude-standard',
        '-z',
      ],
      { env: vIdxEnv, stdio: ['ignore', 'pipe', 'pipe'], timeout: 30000 },
    )
    for (const rel of decodeStrictUtf8Records(othersRaw)) {
      if (!ctx.preFiles.has(rel)) return false
    }
    return true
  } catch {
    return false
  }
}
function patchFile(w: WorkspaceLease, target: string, index: boolean) {
  const fd = openSync(target, 'w', 0o600)
  try {
    execFileSync(
      'git',
      [
        '-C',
        w.path,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'diff',
        ...options,
        '--binary',
        '--full-index',
        ...(index ? ['--cached'] : []),
        'HEAD',
      ],
      {
        env: gitEnv(),
        stdio: ['ignore', fd, 'pipe'],
        timeout: 120000,
      },
    )
    fsyncSync(fd)
  } finally {
    closeSync(fd)
  }
}
export type GcInventoryResult =
  | { state: 'ready'; digest: string }
  | { state: 'unknown'; reason: string }

const GC_UNTRACKED_MAX_FILES = 10000
const GC_UNTRACKED_MAX_TOTAL_BYTES = 32 * 1024 * 1024
const GC_UNTRACKED_MAX_SINGLE_FILE = 4 * 1024 * 1024
// P2-02: Separate generous streaming bounds for tracked repository files so repos with
// normal large tracked assets (e.g. >4 MiB fixtures/bundles) remain cleanly GC-eligible.
const GC_TRACKED_MAX_FILES = 100000
const GC_TRACKED_MAX_TOTAL_BYTES = 2 * 1024 * 1024 * 1024
const GC_TRACKED_MAX_SINGLE_FILE = 256 * 1024 * 1024

// P0-03: Detect `assume-unchanged` ('h'), `skip-worktree` ('S'/'s'), or any non-standard index
// bit (plus non-UTF-8 paths!) via raw-Buffer `git ls-files -v -z`.
export function hasSpecialGitIndexFlags(
  wtPath: string,
): { ok: true } | { ok: false; flag: string; path: string } {
  const entries = decodeStrictUtf8Records(gitRaw(wtPath, 'ls-files', '-v', '-z'))
  for (const entry of entries) {
    const flag = entry[0]
    if (flag !== 'H') {
      return { ok: false, flag: flag ?? '?', path: entry.slice(2) }
    }
  }
  return { ok: true }
}

export async function hasSpecialGitIndexFlagsAsync(
  wtPath: string,
): Promise<{ ok: true } | { ok: false; flag: string; path: string }> {
  const entries = decodeStrictUtf8Records(await gitAsyncRaw(wtPath, 'ls-files', '-v', '-z'))
  for (const entry of entries) {
    const flag = entry[0]
    if (flag !== 'H') {
      return { ok: false, flag: flag ?? '?', path: entry.slice(2) }
    }
  }
  return { ok: true }
}

// Bounded, streaming physical content + raw metadata inventory of ALL files in a Git worktree
// (BOTH tracked `git ls-files -z` AND untracked/ignored `git ls-files --others -z`) for GC safety!
// - Strict raw-Buffer UTF-8 decoding (P0-03): any non-UTF-8 filename returns `state: 'unknown'`.
// - Top-down ancestor symlink/file boundary check BEFORE any child `lstat`/`open` (P1-04 & P2-01):
//   NEVER traverses an intermediate symlink to an external directory!
// - Defeats Git normalization (`ident`, `core.filemode=false`, `text eol=lf`/`autocrlf`) and
//   `assume-unchanged`/`skip-worktree`.
export function computeGitGcInventory(wtPath: string): GcInventoryResult {
  try {
    const idxCheck = hasSpecialGitIndexFlags(wtPath)
    if (!idxCheck.ok) {
      return {
        state: 'unknown',
        reason:
          'Worktree contains assume-unchanged/skip-worktree index entry (' +
          idxCheck.flag +
          '): ' +
          idxCheck.path,
      }
    }
    const { tracked, gitlinks } = parseStageTrackedAndGitlinks(
      gitRaw(wtPath, 'ls-files', '--stage', '-z'),
    )
    const others = decodeStrictUtf8Records(gitRaw(wtPath, 'ls-files', '--others', '-z'))
    if (tracked.length > GC_TRACKED_MAX_FILES) {
      return { state: 'unknown', reason: 'Tracked file count exceeds auto-GC inventory bound' }
    }
    if (others.length > GC_UNTRACKED_MAX_FILES) {
      return { state: 'unknown', reason: 'Untracked file count exceeds auto-GC inventory bound' }
    }
    const otherSet = new Set(others)
    const names = [...new Set([...tracked, ...others])].sort()
    const nameSet = new Set(names)
    const ancCache = new Map<string, AncestorKind>()
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    let trackedBytes = 0n
    let untrackedBytes = 0n
    for (const rel of names) {
      const full = resolve(wtPath, rel)
      if (!full.startsWith(wtPath + sep)) return { state: 'unknown', reason: 'Path outside worktree' }
      const isUntracked = otherSet.has(rel)
      const cls = isUntracked ? 'U' : 'T'
      // P1-04 & P2-01: Top-down ancestor check FIRST — NEVER follow a symlinked directory outside `wtPath`!
      const anc = checkWorktreeAncestorBoundarySync(wtPath, rel, ancCache)
      if (!anc.ok) {
        if (anc.kind === 'missing') {
          sha.update(`${cls}M\0${rel}\0`)
          continue
        }
        if ((anc.kind === 'file' || anc.kind === 'symlink') && nameSet.has(anc.displacedBy)) {
          sha.update(`${cls}X\0${rel}\0${anc.displacedBy}\0`)
          continue
        }
        return {
          state: 'unknown',
          reason: 'Worktree ancestor replaced by untracked or special entry: ' + anc.displacedBy,
        }
      }
      const st = lstatSync(full, { bigint: true, throwIfNoEntry: false })
      if (!st) {
        sha.update(`${cls}M\0${rel}\0`)
        continue
      }
      if (st.isSymbolicLink()) {
        sha.update(`${cls}L\0${rel}\0`)
        sha.update(readlinkSync(full, { encoding: 'buffer' }))
        sha.update('\0')
      } else if (st.isDirectory()) {
        if (gitlinks.has(rel)) {
          // P0-01: Submodule gitlink (`160000`) is ONLY safe for auto-GC if physically EMPTY!
          const glEntries = readdirSync(full, { encoding: 'buffer' })
          if (glEntries.length > 0) {
            return {
              state: 'unknown',
              reason: 'Worktree contains non-empty submodule gitlink directory: ' + rel,
            }
          }
          sha.update(`TGL_EMPTY\0${rel}\0${st.mode}\0`)
        } else {
          if (isUntracked || existsSync(join(full, '.git'))) {
            return {
              state: 'unknown',
              reason: 'Worktree contains nested Git repository or unexpanded directory: ' + rel,
            }
          }
          sha.update(`${cls}D\0${rel}\0${st.mode}\0`)
        }
      } else if (st.isFile()) {
        if (isUntracked) {
          if (st.size > BigInt(GC_UNTRACKED_MAX_SINGLE_FILE)) {
            return {
              state: 'unknown',
              reason: 'Untracked file exceeds auto-GC hash size bound: ' + rel,
            }
          }
          untrackedBytes += st.size
          if (untrackedBytes > BigInt(GC_UNTRACKED_MAX_TOTAL_BYTES)) {
            return { state: 'unknown', reason: 'Untracked bytes exceed auto-GC inventory bound' }
          }
        } else {
          if (st.size > BigInt(GC_TRACKED_MAX_SINGLE_FILE)) {
            return {
              state: 'unknown',
              reason: 'Tracked file exceeds auto-GC hash size bound: ' + rel,
            }
          }
          trackedBytes += st.size
          if (trackedBytes > BigInt(GC_TRACKED_MAX_TOTAL_BYTES)) {
            return { state: 'unknown', reason: 'Tracked bytes exceed auto-GC inventory bound' }
          }
        }
        sha.update(
          `${cls}F\0${rel}\0${st.mode}\0${st.size}\0${st.dev}-${st.ino}\0${st.ctimeNs}\0${st.mtimeNs}\0`,
        )
        const fd = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW)
        try {
          let readTotal = 0n
          for (;;) {
            const n = readSync(fd, buf, 0, buf.length, null)
            if (!n) break
            readTotal += BigInt(n)
            sha.update(buf.subarray(0, n))
          }
          if (readTotal !== st.size) return { state: 'unknown', reason: 'File changed during inventory' }
        } finally {
          closeSync(fd)
        }
        sha.update('\0')
      } else {
        return { state: 'unknown', reason: 'Special file in worktree: ' + rel }
      }
    }
    return { state: 'ready', digest: sha.digest('hex') }
  } catch (e) {
    return { state: 'unknown', reason: 'GC inventory unavailable: ' + String(e) }
  }
}

// P2-02: Non-blocking, event-loop-yielding async physical inventory for `runGcAsync()`!
// Produces the EXACT byte-for-byte identical digest as `computeGitGcInventory()`, yielding to the
// event loop every 16 files and every 256 KiB so large 2,000–100,000 file repos never stall scheduling!
export async function computeGitGcInventoryAsync(wtPath: string): Promise<GcInventoryResult> {
  try {
    const idxCheck = await hasSpecialGitIndexFlagsAsync(wtPath)
    if (!idxCheck.ok) {
      return {
        state: 'unknown',
        reason:
          'Worktree contains assume-unchanged/skip-worktree index entry (' +
          idxCheck.flag +
          '): ' +
          idxCheck.path,
      }
    }
    const [stageBuf, othersBuf] = await Promise.all([
      gitAsyncRaw(wtPath, 'ls-files', '--stage', '-z'),
      gitAsyncRaw(wtPath, 'ls-files', '--others', '-z'),
    ])
    const { tracked, gitlinks } = parseStageTrackedAndGitlinks(stageBuf)
    const others = decodeStrictUtf8Records(othersBuf)
    if (tracked.length > GC_TRACKED_MAX_FILES) {
      return { state: 'unknown', reason: 'Tracked file count exceeds auto-GC inventory bound' }
    }
    if (others.length > GC_UNTRACKED_MAX_FILES) {
      return { state: 'unknown', reason: 'Untracked file count exceeds auto-GC inventory bound' }
    }
    const otherSet = new Set(others)
    const names = [...new Set([...tracked, ...others])].sort()
    const nameSet = new Set(names)
    const ancCache = new Map<string, AncestorKind>()
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    let trackedBytes = 0n
    let untrackedBytes = 0n
    for (let i = 0; i < names.length; i++) {
      if (i > 0 && i % 16 === 0) await new Promise<void>((r) => setImmediate(r))
      const rel = names[i]
      const full = resolve(wtPath, rel)
      if (!full.startsWith(wtPath + sep)) return { state: 'unknown', reason: 'Path outside worktree' }
      const isUntracked = otherSet.has(rel)
      const cls = isUntracked ? 'U' : 'T'
      const anc = await checkWorktreeAncestorBoundaryAsync(wtPath, rel, ancCache)
      if (!anc.ok) {
        if (anc.kind === 'missing') {
          sha.update(`${cls}M\0${rel}\0`)
          continue
        }
        if ((anc.kind === 'file' || anc.kind === 'symlink') && nameSet.has(anc.displacedBy)) {
          sha.update(`${cls}X\0${rel}\0${anc.displacedBy}\0`)
          continue
        }
        return {
          state: 'unknown',
          reason: 'Worktree ancestor replaced by untracked or special entry: ' + anc.displacedBy,
        }
      }
      let st
      try {
        st = await lstat(full, { bigint: true })
      } catch (e: any) {
        if (e?.code === 'ENOENT') st = undefined
        else throw e
      }
      if (!st) {
        sha.update(`${cls}M\0${rel}\0`)
        continue
      }
      if (st.isSymbolicLink()) {
        sha.update(`${cls}L\0${rel}\0`)
        sha.update(await readlinkAsync(full, { encoding: 'buffer' }))
        sha.update('\0')
      } else if (st.isDirectory()) {
        if (gitlinks.has(rel)) {
          // P0-01: Submodule gitlink (`160000`) is ONLY safe for auto-GC if physically EMPTY!
          const glEntries = await readdir(full, { encoding: 'buffer' })
          if (glEntries.length > 0) {
            return {
              state: 'unknown',
              reason: 'Worktree contains non-empty submodule gitlink directory: ' + rel,
            }
          }
          sha.update(`TGL_EMPTY\0${rel}\0${st.mode}\0`)
        } else {
          if (isUntracked || existsSync(join(full, '.git'))) {
            return {
              state: 'unknown',
              reason: 'Worktree contains nested Git repository or unexpanded directory: ' + rel,
            }
          }
          sha.update(`${cls}D\0${rel}\0${st.mode}\0`)
        }
      } else if (st.isFile()) {
        if (isUntracked) {
          if (st.size > BigInt(GC_UNTRACKED_MAX_SINGLE_FILE)) {
            return {
              state: 'unknown',
              reason: 'Untracked file exceeds auto-GC hash size bound: ' + rel,
            }
          }
          untrackedBytes += st.size
          if (untrackedBytes > BigInt(GC_UNTRACKED_MAX_TOTAL_BYTES)) {
            return { state: 'unknown', reason: 'Untracked bytes exceed auto-GC inventory bound' }
          }
        } else {
          if (st.size > BigInt(GC_TRACKED_MAX_SINGLE_FILE)) {
            return {
              state: 'unknown',
              reason: 'Tracked file exceeds auto-GC hash size bound: ' + rel,
            }
          }
          trackedBytes += st.size
          if (trackedBytes > BigInt(GC_TRACKED_MAX_TOTAL_BYTES)) {
            return { state: 'unknown', reason: 'Tracked bytes exceed auto-GC inventory bound' }
          }
        }
        sha.update(
          `${cls}F\0${rel}\0${st.mode}\0${st.size}\0${st.dev}-${st.ino}\0${st.ctimeNs}\0${st.mtimeNs}\0`,
        )
        const fh = await openAsync(full, constants.O_RDONLY | constants.O_NOFOLLOW)
        try {
          let readTotal = 0n
          let chunks = 0
          for (;;) {
            const { bytesRead } = await fh.read(buf, 0, buf.length, null)
            if (!bytesRead) break
            readTotal += BigInt(bytesRead)
            sha.update(buf.subarray(0, bytesRead))
            if (++chunks % 4 === 0) await new Promise<void>((r) => setImmediate(r))
          }
          if (readTotal !== st.size) return { state: 'unknown', reason: 'File changed during inventory' }
        } finally {
          await fh.close()
        }
        sha.update('\0')
      } else {
        return { state: 'unknown', reason: 'Special file in worktree: ' + rel }
      }
    }
    return { state: 'ready', digest: sha.digest('hex') }
  } catch (e) {
    return { state: 'unknown', reason: 'GC inventory unavailable: ' + String(e) }
  }
}
export function checkpoint(job: Job) {
  const w = job.workspace,
    root = dir(job.attempt)
  if (w.kind === 'copy') return copyCheckpoint(job)
  const snap = snapshot(w, true, w.path, job.attempt)
  const inv = computeGitGcInventory(w.path)
  atomic(join(root, 'changes'), JSON.stringify(snap.files))
  const status = git(w.path, 'status', '--porcelain=v2', '-z', '--untracked-files=no')
  patchFile(w, join(root, 'diff'), false)
  patchFile(w, join(root, 'staged'), true)
  atomic(
    join(root, 'checkpoint'),
    JSON.stringify({
      workspace: w,
      status,
      stagedRef: 'staged',
      filesDigest: hash(stable(snap.files)),
      gcInventoryState: inv.state,
      ...(inv.state === 'ready' ? { gcInventory: inv.digest } : { gcInventoryReason: inv.reason }),
      ...snap,
    }),
  )
  return { digest: snap.digest, paths: snap.files.slice(0, 12).map((f) => f.path.slice(0, 100)) }
}
// Expose HEAD and index through a private Git directory. Never mount the repository's
// hooks, config, remote URLs or mutable refs. Objects are read-only.
export function gitView(w: WorkspaceLease, root: string) {
  const view = join(root, 'git')
  const oid = git(w.path, 'rev-parse', '--verify', 'HEAD').trim()
  const shared = common(w.path)
  const commonIdentity = identity(shared)
  const objects = realpathSync(join(shared, 'objects'))
  const symRes = spawnSync('git', ['-C', w.path, 'symbolic-ref', '-q', 'HEAD'], {
    encoding: 'utf8',
    env: gitEnv(),
  })
  const symbolicHead = symRes.status === 0 ? symRes.stdout.trim() : 'HEAD'
  const branch = symbolicHead.startsWith('refs/heads/') ? symbolicHead.slice(11) : 'HEAD'
  const readyTag = hash(stable([oid, symbolicHead, commonIdentity])).slice(0, 16)
  if (existsSync(join(view, 'index')) && existsSync(join(view, 'ready-' + readyTag)))
    return { view, objects, oid, symbolicHead, commonIdentity }
  mkdirSync(join(view, 'refs', 'heads'), { recursive: true, mode: 0o700 })
  mkdirSync(join(view, 'objects'), { recursive: true, mode: 0o700 })
  writeFileSync(join(view, 'pointer'), 'gitdir: /run/omen/git\n')
  writeFileSync(join(view, 'HEAD'), oid + '\n', { mode: 0o600 })
  if (branch !== 'HEAD') {
    git(w.path, 'check-ref-format', 'refs/heads/' + branch)
    const ref = join(view, 'refs', 'heads', branch)
    mkdirSync(dirname(ref), { recursive: true, mode: 0o700 })
    writeFileSync(ref, oid + '\n')
    writeFileSync(join(view, 'HEAD'), 'ref: refs/heads/' + branch + '\n')
  }
  writeFileSync(
    join(view, 'config'),
    oid.length === 64
      ? '[core]\n repositoryformatversion=1\n[extensions]\n objectformat=sha256\n'
      : '[core]\n repositoryformatversion=0\n',
  )
  execFileSync('git', ['--git-dir=' + view, '--work-tree=' + w.path, 'read-tree', oid], {
    env: {
      PATH: process.env.PATH,
      GIT_OBJECT_DIRECTORY: objects,
      GIT_CONFIG_GLOBAL: '/dev/null',
      GIT_CONFIG_NOSYSTEM: '1',
    },
  })
  writeFileSync(join(view, 'ready-' + readyTag), '1')
  return { view, objects, oid, symbolicHead, commonIdentity }
}

// P0-02: Build an immutable, read-only private Git projection DIRECTLY from a frozen commit OID
// and verified tree OID — NEVER reading dynamic HEAD from any mutable worktree!
export function gitViewFromCommit(opts: {
  commonDir: string
  expectedCommonIdentity: string
  commitOid: string
  treeOid: string
  projectionRoot: string
}) {
  const shared = realpathSync(opts.commonDir)
  check(shared === opts.commonDir, 'Frozen Git common-dir path mismatch')
  const commonIdentity = identity(shared)
  check(commonIdentity === opts.expectedCommonIdentity, 'Frozen Git common-dir identity changed')
  const objects = realpathSync(join(shared, 'objects'))
  const gitBaseEnv = {
    PATH: process.env.PATH,
    GIT_OBJECT_DIRECTORY: objects,
    GIT_CONFIG_GLOBAL: '/dev/null',
    GIT_CONFIG_NOSYSTEM: '1',
  }
  const verifiedCommit = execFileSync(
    'git',
    ['--git-dir=' + shared, 'rev-parse', '--verify', opts.commitOid + '^{commit}'],
    { encoding: 'utf8', env: gitEnv(), stdio: ['ignore', 'pipe', 'pipe'] },
  ).trim()
  check(verifiedCommit === opts.commitOid, 'Frozen Git commit OID mismatch')
  const verifiedTree = execFileSync(
    'git',
    ['--git-dir=' + shared, 'rev-parse', '--verify', opts.commitOid + '^{tree}'],
    { encoding: 'utf8', env: gitEnv(), stdio: ['ignore', 'pipe', 'pipe'] },
  ).trim()
  check(verifiedTree === opts.treeOid, 'Frozen Git tree OID mismatch')

  const view = join(opts.projectionRoot, 'git')
  const readyTag = hash(stable(['frozen', opts.commitOid, opts.treeOid, commonIdentity])).slice(
    0,
    16,
  )
  if (existsSync(join(view, 'index')) && existsSync(join(view, 'ready-' + readyTag))) {
    return { view, objects, oid: opts.commitOid, symbolicHead: 'HEAD', commonIdentity }
  }
  mkdirSync(join(view, 'refs', 'heads'), { recursive: true, mode: 0o700 })
  mkdirSync(join(view, 'objects'), { recursive: true, mode: 0o700 })
  writeFileSync(join(view, 'pointer'), 'gitdir: /run/omen/git\n')
  writeFileSync(join(view, 'HEAD'), opts.commitOid + '\n', { mode: 0o600 })
  writeFileSync(
    join(view, 'config'),
    opts.commitOid.length === 64
      ? '[core]\n repositoryformatversion=1\n[extensions]\n objectformat=sha256\n'
      : '[core]\n repositoryformatversion=0\n',
  )
  execFileSync('git', ['--git-dir=' + view, 'read-tree', opts.treeOid], {
    env: gitBaseEnv,
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  writeFileSync(join(view, 'ready-' + readyTag), '1')
  return { view, objects, oid: opts.commitOid, symbolicHead: 'HEAD', commonIdentity }
}
// P1-01: Unified in-process FIFO async lock manager + cross-process non-blocking `flock`!
// Prevents single-event-loop self-deadlock when concurrent async tasks (or sync callers) access
// the same `git-admin` lock: in-process tasks serialize via FIFO promises, cross-process waits
// run in an async child `flock` process (never blocking Node's event loop), and synchronous
// `kernelLock()` fails fast if the same lock is currently held by an async task in this process.
const asyncLockQueues = new Map<string, Promise<void>>()
const activeAsyncLockCounts = new Map<string, number>()

export function isAsyncLockHeld(path: string): boolean {
  return (activeAsyncLockCounts.get(path) ?? 0) > 0
}

export async function waitForAllAsyncLocksIdle(): Promise<void> {
  while (asyncLockQueues.size > 0) {
    await Promise.allSettled([...asyncLockQueues.values()])
  }
}

function acquireKernelLockAsync(path: string, waitSeconds = 90): Promise<number> {
  return new Promise((resolvePromise, rejectPromise) => {
    let fd = -1
    try {
      fd = openSync(path, 'a+', 0o600)
    } catch (e) {
      rejectPromise(e)
      return
    }
    const args = waitSeconds > 0 ? ['-w', String(waitSeconds), '3'] : ['-n', '3']
    const child = spawn('flock', args, {
      stdio: ['ignore', 'ignore', 'ignore', fd],
    })
    let settled = false
    const fail = (msg: string) => {
      if (settled) return
      settled = true
      try {
        closeSync(fd)
      } catch {}
      rejectPromise(Error(msg))
    }
    child.on('error', (e) => fail('Lock failed: ' + String(e)))
    child.on('close', (code, signal) => {
      if (settled) return
      if (code === 0 && signal === null) {
        settled = true
        resolvePromise(fd)
      } else {
        fail('Lock busy: ' + path)
      }
    })
  })
}

export async function withKernelLockAsync<T>(
  path: string,
  fn: () => Promise<T> | T,
  waitSeconds = 90,
): Promise<T> {
  const prev = asyncLockQueues.get(path) ?? Promise.resolve()
  let releaseTurn!: () => void
  const myTurn = new Promise<void>((r) => {
    releaseTurn = r
  })
  const tail = prev.then(() => myTurn)
  asyncLockQueues.set(path, tail)
  activeAsyncLockCounts.set(path, (activeAsyncLockCounts.get(path) ?? 0) + 1)

  await prev
  let fd = -1
  try {
    fd = await acquireKernelLockAsync(path, waitSeconds)
    return await fn()
  } finally {
    if (fd !== -1) {
      try {
        closeSync(fd)
      } catch {}
    }
    const next = (activeAsyncLockCounts.get(path) ?? 1) - 1
    if (next <= 0) activeAsyncLockCounts.delete(path)
    else activeAsyncLockCounts.set(path, next)
    if (asyncLockQueues.get(path) === tail) asyncLockQueues.delete(path)
    releaseTurn()
  }
}

export function withGitAdminLockAsync<T>(
  sharedId: string,
  fn: () => Promise<T> | T,
  waitSeconds = 90,
): Promise<T> {
  return withKernelLockAsync(join(state, 'lock-' + hash('git-admin:' + sharedId)), fn, waitSeconds)
}

export function kernelLock(path: string, waitSeconds = 0) {
  if (isAsyncLockHeld(path)) {
    throw Error('Lock busy (held by active async operation in current process): ' + path)
  }
  const fd = openSync(path, 'a+', 0o600)
  const lock = spawnSync('flock', [...(waitSeconds ? ['-w', String(waitSeconds)] : ['-n']), '3'], {
    stdio: ['ignore', 'ignore', 'ignore', fd],
  })
  if (lock.status !== 0) {
    closeSync(fd)
    throw Error('Lock busy: ' + path)
  }
  return fd
}
