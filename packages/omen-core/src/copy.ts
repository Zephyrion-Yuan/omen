import {
  constants,
  chmodSync,
  closeSync,
  existsSync,
  fchmodSync,
  fstatSync,
  fsyncSync,
  linkSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  readlinkSync,
  readSync,
  readdirSync,
  realpathSync,
  renameSync,
  rmSync,
  rmdirSync,
  statSync,
  unlinkSync,
  writeFileSync,
  writeSync,
} from 'node:fs'
import {
  lstat,
  open as openAsync,
  readdir,
  readlink as readlinkAsync,
  realpath as realpathAsync,
} from 'node:fs/promises'
import { createHash } from 'node:crypto'
import { basename, dirname, join, relative, sep } from 'node:path'
import { spawnSync } from 'node:child_process'
import { atomic, check, dir, hash, id, json, privateDir, stable, state } from './paths.js'
import {
  isTransientFsError,
  isTransientGitSubprocessError,
  OperationalFsError,
  readRegularFileNonBlockingSync,
} from './profiles.js'
import { decodeStrictUtf8Path, gitState } from './git-capability.js'
import { checkOpenInodeHandles } from './proc-handles.js'
import type { WorkspaceLease, Job, Repo } from './types.js'

const ignore = new Set([
  '.git',
  'node_modules',
  '.venv',
  'venv',
  'target',
  '__pycache__',
  '.pytest_cache',
  '.mypy_cache',
  '.ruff_cache',
  '.cache',
  '.next',
  'dist',
  'build',
  'coverage',
  '.gradle',
  '.tox',
  '.turbo',
])
export const limits = { entries: 20000, total: 512 * 1024 ** 2, file: 128 * 1024 ** 2 }
// R39 P2-15: Shared serialized Copy manifest byte limit enforced BOTH before publishing a new
// Copy container in `allocateCopy()` AND when validating/recovering it!
export const MAX_COPY_MANIFEST_BYTES = 64 * 1024 * 1024
type Entry = { path: string; digest: string; mode: number; size: number }
type Manifest = Entry[]
export function identity(path: string) {
  const s = statSync(path, { bigint: true })
  return s.dev + '-' + s.ino
}

// R36 P1-02: Require the immutable allocated Copy baseline (`<copyDir>/base`) and propagate
// operational FS lookup errors instead of silently falling back to mutable `work/` or live origin!
export function resolveCopyBaselineDir(workPath: string): string {
  const baseDir = join(dirname(workPath), 'base')
  let st
  try {
    st = lstatSync(baseDir)
  } catch (e: any) {
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient filesystem error inspecting Copy baseline ' + baseDir + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    throw Error('COPY_BASELINE_MISSING: immutable Copy baseline missing at ' + baseDir)
  }
  if (!st.isDirectory() || st.isSymbolicLink()) {
    throw Error('COPY_BASELINE_INVALID: Copy baseline is not a directory at ' + baseDir)
  }
  return baseDir
}

const COPY_VERIFY_FILE_MARKERS = [
  'package.json',
  'pnpm-lock.yaml',
  'yarn.lock',
  'Cargo.toml',
  'go.mod',
  'pytest.ini',
  'pyproject.toml',
] as const

export type ValidatedCopyBaselineSnapshot = {
  baseDir: string
  packageJson: { ok: true; text: string } | { ok: false; unsupported: boolean }
  pnpmLock: boolean
  yarnLock: boolean
  cargoToml: boolean
  goMod: boolean
  pytestIni: boolean
  pyprojectToml: boolean
  tests: boolean
  verifyDiscoverySig: string
}

// R37 P1-04, R38 P1-04/P1-08 & P2-01: Validate Copy baseline verification-discovery inputs
// against the allocated Copy manifest in ONE nonblocking descriptor-validated pass (rejecting
// size mismatches BEFORE reading bytes and rejecting FIFOs via `O_NONBLOCK | O_NOFOLLOW` +
// `fstatSync`), and return the complete manifest-validated snapshot + `verifyDiscoverySig` so
// verification discovery NEVER re-opens the markers a second time!
export function validateCopyBaselineVerifyManifest(
  copyWorkPath: string,
  repoPath: string,
  expectedLease?: WorkspaceLease,
): ValidatedCopyBaselineSnapshot {
  const baseDir = resolveCopyBaselineDir(copyWorkPath)
  const manifestFiles = loadValidatedCopyManifest(copyWorkPath, repoPath, expectedLease)
  const byPath = new Map<string, Entry>()
  let hasTestsDirEntry = false
  for (const f of manifestFiles) {
    byPath.set(f.path, f)
    if (f.path.startsWith('tests/')) hasTestsDirEntry = true
  }
  let packageJson: { ok: true; text: string } | { ok: false; unsupported: boolean } = {
    ok: false,
    unsupported: false,
  }
  const markerTags: string[] = []
  const present: Record<string, boolean> = {}

  const verifyFileMarker = (rel: string, entry: Entry | undefined): string => {
    const full = join(baseDir, rel)
    if (!entry) {
      let st
      try {
        st = lstatSync(full)
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') {
          present[rel] = false
          return `${rel}=missing`
        }
        if (isTransientFsError(e)) {
          throw new OperationalFsError(
            'Transient filesystem error inspecting Copy baseline file ' +
              full +
              ': ' +
              (e?.message ?? String(e)),
            e?.code,
          )
        }
        throw Error(
          'COPY_BASELINE_CORRUPT: unable to inspect baseline verification manifest "' + rel + '"',
        )
      }
      if (st) {
        throw Error(
          'COPY_BASELINE_CORRUPT: unexpected verification manifest "' +
            rel +
            '" present in Copy baseline',
        )
      }
    }
    const readRes = readRegularFileNonBlockingSync(full, Math.min(limits.file, entry!.size), {
      throwTransient: true,
      expectExactSize: entry!.size,
    })
    if (!readRes.ok) {
      if (readRes.missing) {
        throw Error('COPY_BASELINE_CORRUPT: baseline verification manifest "' + rel + '" is missing')
      }
      if (readRes.sizeMismatch) {
        throw Error(
          'COPY_BASELINE_CORRUPT: baseline verification manifest "' +
            rel +
            '" content digest mismatch (size changed)',
        )
      }
      throw Error(
        'COPY_BASELINE_CORRUPT: baseline verification manifest "' +
          rel +
          '" invalid: ' +
          readRes.reason,
      )
    }
    const digest = createHash('sha256').update(readRes.data).digest('hex')
    if (readRes.data.length !== entry!.size || digest !== entry!.digest) {
      throw Error(
        'COPY_BASELINE_CORRUPT: baseline verification manifest "' +
          rel +
          '" content digest mismatch',
      )
    }
    present[rel] = true
    if (rel === 'package.json') {
      if (readRes.data.length <= 1024 * 1024) {
        const text = readRes.data.toString('utf8').trim()
        packageJson = { ok: true, text }
        return 'package.json=file:' + hash(text)
      }
      packageJson = { ok: false, unsupported: true }
      return 'package.json=file:unsupported'
    }
    return `${rel}=file:${entry!.size}`
  }

  for (const rel of COPY_VERIFY_FILE_MARKERS) {
    markerTags.push(verifyFileMarker(rel, byPath.get(rel)))
  }

  const testsFileEntry = byPath.get('tests')
  if (testsFileEntry) {
    markerTags.push(verifyFileMarker('tests', testsFileEntry))
  } else {
    const testsFull = join(baseDir, 'tests')
    let st
    try {
      st = lstatSync(testsFull)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') {
        if (hasTestsDirEntry) {
          throw Error('COPY_BASELINE_CORRUPT: baseline verification directory "tests" is missing')
        }
        present['tests'] = false
        markerTags.push('tests=missing')
      } else if (isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient filesystem error inspecting Copy baseline tests directory: ' +
            (e?.message ?? String(e)),
          e?.code,
        )
      } else {
        throw Error('COPY_BASELINE_CORRUPT: unable to inspect baseline verification directory "tests"')
      }
    }
    if (st) {
      if (!hasTestsDirEntry) {
        throw Error(
          'COPY_BASELINE_CORRUPT: unexpected verification directory "tests" present in Copy baseline',
        )
      }
      if (!st.isDirectory() || st.isSymbolicLink()) {
        throw Error('COPY_BASELINE_CORRUPT: baseline "tests" entry is not a directory')
      }
      present['tests'] = true
      markerTags.push('tests=dir')
    }
  }

  return {
    baseDir,
    packageJson,
    pnpmLock: Boolean(present['pnpm-lock.yaml']),
    yarnLock: Boolean(present['yarn.lock']),
    cargoToml: Boolean(present['Cargo.toml']),
    goMod: Boolean(present['go.mod']),
    pytestIni: Boolean(present['pytest.ini']),
    pyprojectToml: Boolean(present['pyproject.toml']),
    tests: Boolean(present['tests']),
    verifyDiscoverySig: hash(stable(markerTags)),
  }
}
// R41 P2-09: Nonblocking, descriptor-validated regular-file read (`O_NONBLOCK | O_NOFOLLOW` +
// `fstatSync` regular-file check) so a substituted FIFO can NEVER hang scans or frozen Copy
// materialization indefinitely!
function regular(path: string, expectedSize?: number): Buffer {
  const res = readRegularFileNonBlockingSync(path, limits.file, {
    throwTransient: true,
    expectExactSize: expectedSize,
  })
  check(
    res.ok,
    res.ok
      ? ''
      : res.sizeMismatch
        ? 'File changed during copy read: ' + path
        : 'Unsupported or unreadable file in copy: ' + path + ' (' + res.reason + ')',
  )
  return res.data
}
function fsyncDirSync(dirPath: string): void {
  const fd = openSync(dirPath, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    fsyncSync(fd)
  } finally {
    closeSync(fd)
  }
}
function fsyncTreeDirsSync(rootDir: string): void {
  for (const name of readDirStrictUtf8Sync(rootDir)) {
    const child = join(rootDir, name)
    const st = lstatSync(child)
    if (st.isDirectory() && !st.isSymbolicLink()) {
      fsyncTreeDirsSync(child)
    }
  }
  fsyncDirSync(rootDir)
}
// R41 P1-05 & R42 P1-09: Ensure the published Copy container's rename boundary (`container`,
// `copies/` parent, AND `state/` root owning a newly created `copies/` entry) is durably synced!
export function ensureCopyContainerDurable(workPath: string): void {
  const container = dirname(workPath)
  const parent = dirname(container)
  fsyncDirSync(container)
  fsyncDirSync(parent)
  fsyncDirSync(dirname(parent))
}
// P0-01: Lossless raw-Buffer directory enumeration for Copy workspaces.
// Refuses lossy UTF-8 replacement (`U+FFFD`) and duplicate decoded names!
export function readDirStrictUtf8Sync(folder: string): string[] {
  const rawNames = readdirSync(folder, { encoding: 'buffer' })
  const seen = new Set<string>()
  const out: string[] = []
  for (const raw of rawNames) {
    const name = decodeStrictUtf8Path(raw)
    check(!seen.has(name), 'DUPLICATE_COPY_PATH: duplicate decoded filename in ' + folder + ': ' + name)
    seen.add(name)
    out.push(name)
  }
  return out.sort()
}
export async function readDirStrictUtf8Async(folder: string): Promise<string[]> {
  const rawNames = await readdir(folder, { encoding: 'buffer' })
  const seen = new Set<string>()
  const out: string[] = []
  for (const raw of rawNames) {
    const name = decodeStrictUtf8Path(raw)
    check(!seen.has(name), 'DUPLICATE_COPY_PATH: duplicate decoded filename in ' + folder + ': ' + name)
    seen.add(name)
    out.push(name)
  }
  return out.sort()
}
function scan(root: string): Manifest {
  const result: Manifest = []
  const seenPaths = new Set<string>()
  let bytes = 0,
    count = 0
  function walk(folder: string) {
    check(realpathSync(folder) === folder, 'Copy directory changed')
    for (const f of readDirStrictUtf8Sync(folder)) {
      const src = join(folder, f),
        path = relative(root, src)
      if (ignore.has(f)) continue
      check(!seenPaths.has(path), 'DUPLICATE_COPY_PATH: duplicate path in copy workspace: ' + path)
      seenPaths.add(path)
      check(++count <= limits.entries, 'Copy entry limit exceeded')
      const st = lstatSync(src)
      if (st.isDirectory()) {
        walk(src)
        continue
      }
      check(st.isFile(), 'Unsupported link or special file in copy: ' + path)
      check(
        st.size <= limits.file && (bytes += st.size) <= limits.total,
        'Copy size limit exceeded',
      )
      const data = regular(src, st.size)
      check(data.length === st.size, 'File changed during scan')
      result.push({ path, digest: hash(data), mode: st.mode & 0o777, size: data.length })
    }
  }
  walk(root)
  return result
}
function duplicate(src: string, dst: string, f: Entry) {
  mkdirSync(dirname(dst), { recursive: true, mode: 0o700 })
  // R41 P1-05 & R42 P1-07: Read source nonblockingly (`O_NONBLOCK | O_NOFOLLOW` + `fstatSync`
  // regular-file check) so a substituted FIFO on `src` can NEVER block `allocateCopy()`, then
  // write `dst` exclusively and fsync its descriptor BEFORE publication!
  const data = regular(src, f.size)
  check(data.length === f.size && hash(data) === f.digest, 'File changed during copy')
  const fd = openSync(
    dst,
    constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW,
    0o600,
  )
  try {
    let off = 0
    while (off < data.length) {
      off += writeSync(fd, data, off, data.length - off)
    }
    // R43 P1-11: Apply final file permissions BEFORE `fsyncSync(fd)` so executable bits and mode
    // changes are durably persisted alongside file bytes!
    fchmodSync(fd, f.mode)
    fsyncSync(fd)
  } finally {
    closeSync(fd)
  }
}
export function allocateCopy(repo: Repo, task: string): WorkspaceLease {
  check(/^[\w-]+$/.test(task), 'Invalid copy id')
  const parent = privateDir(join(state, 'copies')),
    container = join(parent, task)
  const origin = repo.path
  if (!existsSync(container)) {
    const kind = gitState(origin)
    check(kind === 'NONE' || kind === 'UNBORN', 'Invalid copy source')
    const tmp = mkdtempSync(join(parent, '.building-'))
    try {
      const originIdentity = identity(origin),
        files = scan(origin)
      const base = privateDir(join(tmp, 'base')),
        work = privateDir(join(tmp, 'work'))
      for (const f of files) {
        duplicate(join(origin, f.path), join(base, f.path), f)
        duplicate(join(base, f.path), join(work, f.path), f)
      }
      const baseline = hash(stable(files))
      check(
        hash(stable(scan(origin))) === baseline && identity(origin) === originIdentity,
        'Source changed during initialization',
      )
      // P2-02 & P0-03: Persist initial GC inventories of BOTH `work/` and `base/` so GC
      // covers every byte inside the Copy container before deletion.
      const initInv = computeCopyGcInventory(work)
      const baseInv = computeCopyGcInventory(base)
      const manifestJson = JSON.stringify({
        files,
        origin,
        originIdentity,
        baseline,
        kind,
        identity: identity(work),
        initialGcInventoryState: initInv.state,
        ...(initInv.state === 'ready'
          ? { initialGcInventory: initInv.digest }
          : { initialGcInventoryReason: initInv.reason }),
        baseGcInventoryState: baseInv.state,
        ...(baseInv.state === 'ready'
          ? { baseGcInventory: baseInv.digest }
          : { baseGcInventoryReason: baseInv.reason }),
      })
      check(
        Buffer.byteLength(manifestJson, 'utf8') <= MAX_COPY_MANIFEST_BYTES,
        'COPY_MANIFEST_TOO_LARGE: serialized Copy manifest exceeds maximum permitted size',
      )
      // R41 P1-05 & R42 P1-09: Synchronize all nested `base/` and `work/` directories BEFORE
      // writing the durable manifest and publishing `tmp -> container`, then fsync BOTH `copies/`
      // parent AND `state/` root (so even the very first Copy allocation is power-loss durable)!
      fsyncTreeDirsSync(base)
      fsyncTreeDirsSync(work)
      atomic(join(tmp, 'manifest'), manifestJson)
      renameSync(tmp, container)
      fsyncDirSync(dirname(container))
      fsyncDirSync(dirname(dirname(container)))
    } finally {
      if (existsSync(tmp)) rmSync(tmp, { recursive: true, force: true })
    }
  }
  const path = join(container, 'work')
  const m = json(join(container, 'manifest'))
  check(
    m.origin === origin &&
      identity(origin) === m.originIdentity &&
      realpathSync(path) === path &&
      identity(path) === m.identity,
    'Copy identity mismatch',
  )
  return {
    kind: 'copy',
    writer: true,
    path,
    identity: m.identity,
    origin,
    originIdentity: m.originIdentity,
    baseline: m.baseline,
  }
}
function baseline(w: WorkspaceLease) {
  check(w.kind === 'copy', 'Expected copy')
  return loadValidatedCopyManifest(w.path, w.origin, w)
}

export type ValidatedCopyManifestEnvelope = {
  files: Manifest
  origin: string
  originIdentity: string
  baseline: string
  identity: string
  initialGcInventoryState?: string
  initialGcInventory?: string
  baseGcInventoryState?: string
  baseGcInventory?: string
}

// P1-04, B5, R39 P2-11, P2-14, P2-15 & R52 P1-05: Strictly validate a Copy workspace's container
// boundary, manifest structure, origin/workspace identities, baseline hash, unique paths, and
// optional lease bindings in ONE single nonblocking bounded read — translating permanent identity/
// path lookup failures into `COPY_BASELINE_CORRUPT:` while propagating transient FS errors!
function copyBaselineFsOp<T>(fn: () => T, label: string): T {
  try {
    return fn()
  } catch (e) {
    if (isTransientGitSubprocessError(e)) {
      if (isTransientFsError(e)) throw e
      throw new OperationalFsError(
        'Transient Git error during ' + label + ': ' + (e instanceof Error ? e.message : String(e)),
        'EIO',
      )
    }
    throw Error('COPY_BASELINE_CORRUPT: ' + label + ': ' + (e instanceof Error ? e.message : String(e)))
  }
}

export function loadValidatedCopyManifestEnvelope(
  copyWorkPath: string,
  repoPath: string,
  expectedLease?: WorkspaceLease,
  opts?: { checkSourceGitState?: boolean },
): ValidatedCopyManifestEnvelope {
  const realWork = copyBaselineFsOp(() => realpathSync(copyWorkPath), 'copy work path lookup failed')
  check(
    realWork === copyWorkPath && basename(realWork) === 'work',
    'COPY_BASELINE_CORRUPT: Invalid copy work path',
  )
  const container = dirname(realWork)
  const copiesRoot = join(state, 'copies')
  const canonicalCopiesRoot = copyBaselineFsOp(
    () => realpathSync(copiesRoot),
    'copies root lookup failed',
  )
  check(
    dirname(container) === canonicalCopiesRoot,
    'COPY_BASELINE_CORRUPT: Copy container outside state/copies',
  )
  if (expectedLease?.kind === 'reader' && expectedLease.sourceTask) {
    check(
      basename(container) === expectedLease.sourceTask,
      'COPY_BASELINE_CORRUPT: Copy sourceTask mismatch',
    )
  }
  const mPath = join(container, 'manifest')
  // R38 P1-08 & R39 P2-15: Nonblocking descriptor-validated bounded read matching publish limit!
  const mRead = readRegularFileNonBlockingSync(mPath, MAX_COPY_MANIFEST_BYTES, {
    throwTransient: true,
  })
  check(
    mRead.ok,
    'COPY_BASELINE_CORRUPT: Missing or invalid copy manifest file: ' + (mRead.ok ? '' : mRead.reason),
  )
  let m: any
  try {
    m = JSON.parse(mRead.data.toString('utf8'))
  } catch {
    throw Error('COPY_BASELINE_CORRUPT: Corrupt copy manifest JSON')
  }
  check(
    Boolean(m && typeof m === 'object' && !Array.isArray(m)),
    'COPY_BASELINE_CORRUPT: Corrupt copy manifest JSON',
  )
  // R54 P2-10 & R55 P2-14: Validate original Git state kind (`NONE` or `UNBORN`) AND verify it
  // matches the live source repository's actual Git state BEFORE launching the provider (matching
  // `applyCopy()`'s exact precondition so contradictory kinds fail closed with zero spend)!
  check(
    m.kind === 'NONE' || m.kind === 'UNBORN',
    'COPY_BASELINE_CORRUPT: Copy manifest missing or invalid Git state kind',
  )
  if (opts?.checkSourceGitState !== false) {
    const liveOriginGitState = copyBaselineFsOp(
      () => gitState(repoPath),
      'copy origin Git state lookup failed',
    )
    check(
      liveOriginGitState === m.kind,
      'COPY_BASELINE_CORRUPT: Copy manifest Git state kind mismatch with source repository',
    )
  }
  const liveOriginId = copyBaselineFsOp(
    () => identity(repoPath),
    'copy origin identity lookup failed',
  )
  check(
    typeof m.origin === 'string' &&
      m.origin === repoPath &&
      typeof m.originIdentity === 'string' &&
      liveOriginId === m.originIdentity,
    'COPY_BASELINE_CORRUPT: Copy manifest origin mismatch',
  )
  const liveWorkId = copyBaselineFsOp(
    () => identity(realWork),
    'copy workspace identity lookup failed',
  )
  check(
    typeof m.identity === 'string' && m.identity === liveWorkId,
    'COPY_BASELINE_CORRUPT: Copy manifest workspace identity mismatch',
  )
  check(
    Array.isArray(m.files) &&
      typeof m.baseline === 'string' &&
      /^[0-9a-f]{64}$/.test(m.baseline) &&
      hash(stable(m.files)) === m.baseline,
    'COPY_BASELINE_CORRUPT: Copy manifest baseline digest mismatch',
  )
  if (expectedLease?.kind === 'copy') {
    check(
      m.baseline === expectedLease.baseline &&
        m.origin === expectedLease.origin &&
        m.originIdentity === expectedLease.originIdentity &&
        m.identity === expectedLease.identity,
      'COPY_BASELINE_CORRUPT: Copy lease baseline mismatch',
    )
  } else if (expectedLease?.kind === 'reader') {
    check(
      m.identity === expectedLease.identity,
      'COPY_BASELINE_CORRUPT: Copy reader workspace identity mismatch',
    )
    if (expectedLease.copyBaseline) {
      check(
        m.baseline === expectedLease.copyBaseline,
        'COPY_BASELINE_CORRUPT: Copy reader baseline mismatch',
      )
    }
    if (expectedLease.copyOriginIdentity) {
      check(
        m.originIdentity === expectedLease.copyOriginIdentity,
        'COPY_BASELINE_CORRUPT: Copy reader originIdentity mismatch',
      )
    }
  }
  const seen = new Set<string>()
  for (const f of m.files as Manifest) {
    check(
      Boolean(
        f &&
          typeof f.path === 'string' &&
          f.path.length > 0 &&
          typeof f.digest === 'string' &&
          /^[0-9a-f]{64}$/.test(f.digest) &&
          typeof f.mode === 'number' &&
          typeof f.size === 'number' &&
          !seen.has(f.path),
      ),
      'COPY_BASELINE_CORRUPT: DUPLICATE_COPY_PATH: invalid or duplicate path in manifest',
    )
    seen.add(f.path)
  }
  return {
    files: m.files as Manifest,
    origin: m.origin,
    originIdentity: m.originIdentity,
    baseline: m.baseline,
    identity: m.identity,
    ...(typeof m.initialGcInventoryState === 'string'
      ? { initialGcInventoryState: m.initialGcInventoryState }
      : {}),
    ...(typeof m.initialGcInventory === 'string'
      ? { initialGcInventory: m.initialGcInventory }
      : {}),
    ...(typeof m.baseGcInventoryState === 'string'
      ? { baseGcInventoryState: m.baseGcInventoryState }
      : {}),
    ...(typeof m.baseGcInventory === 'string' ? { baseGcInventory: m.baseGcInventory } : {}),
  }
}

export function loadValidatedCopyManifest(
  copyWorkPath: string,
  repoPath: string,
  expectedLease?: WorkspaceLease,
  opts?: { checkSourceGitState?: boolean },
): Manifest {
  return loadValidatedCopyManifestEnvelope(copyWorkPath, repoPath, expectedLease, opts).files
}

// R49 P1-01: Launch-time exact baseline verification decoupled from auto-GC's 4 MiB / 32 MiB
// caps! Walks EVERY entry under `dirPath` WITHOUT skipping excluded directories (`dist/`,
// `build/`, `node_modules/`, etc.), verifying exact file set, mode, size, and streaming SHA-256
// against the validated allocation manifest (supporting full `limits` up to 128 MiB / 512 MiB!).
export function verifyCopyTreeExactAgainstManifest(
  dirPath: string,
  manifestFiles: Manifest,
): string | null {
  const expected = new Map<string, Entry>()
  const allowedDirs = new Set<string>([''])
  for (const f of manifestFiles) {
    expected.set(f.path, f)
    let cur = dirname(f.path)
    while (cur && cur !== '.' && cur !== '/') {
      allowedDirs.add(cur)
      const next = dirname(cur)
      if (next === cur) break
      cur = next
    }
  }
  let matched = 0
  let failure: string | null = null
  const buf = Buffer.allocUnsafe(64 * 1024)
  const walk = (folder: string) => {
    if (failure) return
    if (realpathSync(folder) !== folder) {
      failure = 'Copy directory canonical path changed'
      return
    }
    for (const name of readDirStrictUtf8Sync(folder)) {
      if (failure) return
      const full = join(folder, name)
      const rel = relative(dirPath, full)
      const st = lstatSync(full)
      if (st.isSymbolicLink()) {
        failure = 'Unexpected symlink in unlaunched Copy workspace: ' + rel
        return
      }
      if (st.isDirectory()) {
        if (!allowedDirs.has(rel)) {
          failure = 'Unexpected directory (including excluded entry) in unlaunched Copy workspace: ' + rel
          return
        }
        walk(full)
        continue
      }
      if (!st.isFile()) {
        failure = 'Unexpected special file in unlaunched Copy workspace: ' + rel
        return
      }
      const exp = expected.get(rel)
      if (!exp) {
        failure = 'Unexpected file in unlaunched Copy workspace: ' + rel
        return
      }
      if ((st.mode & 0o777) !== (exp.mode & 0o777) || st.size !== exp.size) {
        failure = 'Unlaunched Copy workspace file metadata differs from baseline: ' + rel
        return
      }
      let fd = -1
      try {
        fd = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
        const fst = fstatSync(fd)
        if (!fst.isFile() || fst.size !== exp.size) {
          failure = 'Unlaunched Copy workspace file changed during verification: ' + rel
          return
        }
        const sha = createHash('sha256')
        let total = 0
        for (;;) {
          const remaining = exp.size - total
          const toRead = remaining >= buf.length ? buf.length : remaining + 1
          const n = readSync(fd, buf, 0, Math.min(buf.length, Math.max(1, toRead)), null)
          if (!n) break
          total += n
          if (total > exp.size) {
            failure = 'Unlaunched Copy workspace file grew during verification: ' + rel
            return
          }
          sha.update(buf.subarray(0, n))
        }
        if (total !== exp.size || sha.digest('hex') !== exp.digest) {
          failure = 'Unlaunched Copy workspace file contents differ from baseline: ' + rel
          return
        }
      } finally {
        if (fd !== -1) closeSync(fd)
      }
      matched++
    }
  }
  walk(dirPath)
  if (failure) return failure
  if (matched !== expected.size) {
    return 'Unlaunched Copy workspace is missing baseline files'
  }
  return null
}
export function copyChanges(prev: Manifest, next: Manifest) {
  const a = new Map<string, Entry>()
  for (const f of prev) {
    check(!a.has(f.path), 'DUPLICATE_COPY_PATH: duplicate baseline path: ' + f.path)
    a.set(f.path, f)
  }
  const b = new Map<string, Entry>()
  for (const f of next) {
    check(!b.has(f.path), 'DUPLICATE_COPY_PATH: duplicate snapshot path: ' + f.path)
    b.set(f.path, f)
  }
  return [...new Set([...a.keys(), ...b.keys()])]
    .filter((k) => stable(a.get(k)) !== stable(b.get(k)))
    .sort()
    .map((path) => {
      const old = a.get(path)
      const file = b.get(path)
      return {
        path,
        ...(old !== undefined ? { old } : {}),
        ...(file !== undefined ? { file } : {}),
      }
    })
}
// Separate physical read path from immutable logical WorkspaceLease `w` so post-quarantine
// verification hashes the exact original checkpoint identity (P1-01).
export function copySnapshot(w: WorkspaceLease, physicalPath = w.path) {
  // R52 P1-06: Tag Copy writer boundary violations (e.g., `.git` introduced or `work/` vanished
  // before launch) with `UNVERIFIABLE_ALLOCATION: WRITER_GIT_STATE_CHANGED:` so retained Copy
  // writers escalate to zero-charge `reconcile` preserving workspace ownership!
  const boundaryErr = w.writer
    ? 'UNVERIFIABLE_ALLOCATION: WRITER_GIT_STATE_CHANGED: Copy boundary changed'
    : 'Copy boundary changed'
  let realPath: string
  let physId: string
  try {
    realPath = realpathSync(physicalPath)
    physId = identity(physicalPath)
  } catch (e) {
    if (isTransientFsError(e) || !w.writer) throw e
    throw Error(boundaryErr + ': ' + (e instanceof Error ? e.message : String(e)))
  }
  check(
    realPath === physicalPath &&
      physId === w.identity &&
      !lstatSync(join(physicalPath, '.git'), { throwIfNoEntry: false }),
    boundaryErr,
  )
  const files = scan(physicalPath)
  return { files, digest: hash(stable([w, files])) }
}
// P2-02: Non-blocking, event-loop-yielding async Copy snapshot & GC inventory for `runGcAsync()`!
async function scanAsync(root: string): Promise<Manifest> {
  const result: Manifest = []
  const seenPaths = new Set<string>()
  let bytes = 0
  let count = 0
  const buf = Buffer.allocUnsafe(64 * 1024)
  async function walk(folder: string) {
    check((await realpathAsync(folder)) === folder, 'Copy directory changed')
    const names = await readDirStrictUtf8Async(folder)
    for (const f of names) {
      const src = join(folder, f)
      const path = relative(root, src)
      if (ignore.has(f)) continue
      check(!seenPaths.has(path), 'DUPLICATE_COPY_PATH: duplicate path in copy workspace: ' + path)
      seenPaths.add(path)
      check(++count <= limits.entries, 'Copy entry limit exceeded')
      if (count % 16 === 0) await new Promise<void>((r) => setImmediate(r))
      const st = await lstat(src)
      if (st.isDirectory()) {
        await walk(src)
        continue
      }
      check(st.isFile(), 'Unsupported link or special file in copy: ' + path)
      check(
        st.size <= limits.file && (bytes += st.size) <= limits.total,
        'Copy size limit exceeded',
      )
      const fh = await openAsync(
        src,
        constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
      )
      const sha = createHash('sha256')
      let readTotal = 0
      let chunks = 0
      try {
        const fst = await fh.stat()
        check(fst.isFile() && fst.size === st.size, 'File changed or replaced during scan: ' + path)
        for (;;) {
          // R43 P2-16: Enforce byte limit inside EVERY loop iteration so concurrent file growth
          // terminates immediately instead of reading unbounded data!
          const toRead = Math.min(buf.length, Math.max(1, st.size - readTotal + 1))
          const { bytesRead } = await fh.read(buf, 0, toRead, null)
          if (!bytesRead) break
          readTotal += bytesRead
          check(
            readTotal <= st.size && readTotal <= limits.file,
            'File grew during scan: ' + path,
          )
          sha.update(buf.subarray(0, bytesRead))
          if (++chunks % 4 === 0) await new Promise<void>((r) => setImmediate(r))
        }
      } finally {
        await fh.close()
      }
      check(readTotal === st.size, 'File changed during scan')
      result.push({ path, digest: sha.digest('hex'), mode: st.mode & 0o777, size: readTotal })
    }
  }
  await walk(root)
  return result
}
export async function copySnapshotAsync(w: WorkspaceLease, physicalPath = w.path) {
  const boundaryErr = w.writer
    ? 'UNVERIFIABLE_ALLOCATION: WRITER_GIT_STATE_CHANGED: Copy boundary changed'
    : 'Copy boundary changed'
  let realPath: string
  let physId: string
  try {
    realPath = await realpathAsync(physicalPath)
    physId = identity(physicalPath)
  } catch (e) {
    if (isTransientFsError(e) || !w.writer) throw e
    throw Error(boundaryErr + ': ' + (e instanceof Error ? e.message : String(e)))
  }
  check(
    realPath === physicalPath &&
      physId === w.identity &&
      !lstatSync(join(physicalPath, '.git'), { throwIfNoEntry: false }),
    boundaryErr,
  )
  const files = await scanAsync(physicalPath)
  // R52 P2-10: Compute BOTH `hash(stable([w, files]))` AND `hash(stable(files))` incrementally
  // in ONE single `setImmediate`-yielding SHA-256 pass without serializing the full manifest!
  const hFull = createHash('sha256')
  const hFiles = createHash('sha256')
  hFull.update('[' + stable(w) + ',[')
  hFiles.update('[')
  for (let i = 0; i < files.length; i++) {
    const item = stable(files[i])
    if (i > 0) {
      hFull.update(',')
      hFiles.update(',')
    }
    hFull.update(item)
    hFiles.update(item)
    if ((i & 127) === 127) await new Promise<void>((r) => setImmediate(r))
  }
  hFull.update(']]')
  hFiles.update(']')
  return { files, digest: hFull.digest('hex'), filesDigest: hFiles.digest('hex') }
}
export async function computeCopyGcInventoryAsync(root: string): Promise<CopyGcInventoryResult> {
  try {
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    let count = 0
    let totalBytes = 0n
    let stopReason: string | undefined

    async function walk(folder: string) {
      if (stopReason) return
      if ((await realpathAsync(folder)) !== folder) {
        stopReason = 'Copy directory changed'
        return
      }
      const names = await readDirStrictUtf8Async(folder)
      for (const f of names) {
        if (stopReason) return
        if (++count > COPY_GC_MAX_ENTRIES) {
          stopReason = 'Copy inventory entry count exceeds auto-GC bound'
          return
        }
        if (count % 16 === 0) await new Promise<void>((r) => setImmediate(r))
        const full = join(folder, f)
        const rel = relative(root, full)
        const st = await lstat(full, { bigint: true })
        if (st.isDirectory()) {
          sha.update(`D\0${rel}\0${st.dev}-${st.ino}-${st.ctimeNs}-${st.mtimeNs}\0`)
          await walk(full)
        } else if (st.isSymbolicLink()) {
          sha.update(`L\0${rel}\0`)
          sha.update(await readlinkAsync(full, { encoding: 'buffer' }))
          sha.update('\0')
        } else if (st.isFile()) {
          if (st.size > BigInt(COPY_GC_MAX_SINGLE_FILE)) {
            stopReason = 'Copy file exceeds auto-GC hash size bound: ' + rel
            return
          }
          totalBytes += st.size
          if (totalBytes > BigInt(COPY_GC_MAX_TOTAL_BYTES)) {
            stopReason = 'Copy bytes exceed auto-GC inventory bound'
            return
          }
          sha.update(
            `F\0${rel}\0${st.mode}\0${st.size}\0${st.dev}-${st.ino}\0${st.ctimeNs}\0${st.mtimeNs}\0`,
          )
          const fh = await openAsync(
            full,
            constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
          )
          try {
            const fst = await fh.stat({ bigint: true })
            if (
              !fst.isFile() ||
              fst.dev !== st.dev ||
              fst.ino !== st.ino ||
              fst.size !== st.size ||
              fst.ctimeNs !== st.ctimeNs ||
              fst.mtimeNs !== st.mtimeNs
            ) {
              stopReason = 'Copy file changed or replaced during inventory: ' + rel
              return
            }
            let readTotal = 0n
            let chunks = 0
            for (;;) {
              // R43 P2-16: Bound reads inside EVERY iteration to abort immediately on file growth!
              const remaining = st.size - readTotal
              const toRead =
                remaining >= BigInt(buf.length) ? buf.length : Number(remaining) + 1
              const { bytesRead } = await fh.read(buf, 0, Math.min(buf.length, Math.max(1, toRead)), null)
              if (!bytesRead) break
              readTotal += BigInt(bytesRead)
              if (readTotal > st.size || readTotal > BigInt(COPY_GC_MAX_SINGLE_FILE)) {
                stopReason = 'Copy file grew during inventory: ' + rel
                return
              }
              sha.update(buf.subarray(0, bytesRead))
              if (++chunks % 4 === 0) await new Promise<void>((r) => setImmediate(r))
            }
            const postSt = await fh.stat({ bigint: true })
            if (
              readTotal !== st.size ||
              postSt.dev !== st.dev ||
              postSt.ino !== st.ino ||
              postSt.size !== st.size ||
              postSt.ctimeNs !== st.ctimeNs ||
              postSt.mtimeNs !== st.mtimeNs
            ) {
              stopReason = 'Copy file changed during inventory: ' + rel
              return
            }
          } finally {
            await fh.close()
          }
          sha.update('\0')
        } else {
          stopReason = 'Special file in copy workspace: ' + rel
          return
        }
      }
    }
    await walk(root)
    if (stopReason) return { state: 'unknown', reason: stopReason }
    return { state: 'ready', digest: sha.digest('hex') }
  } catch (e) {
    return { state: 'unknown', reason: 'Copy GC inventory unavailable: ' + String(e) }
  }
}
export type CopyGcInventoryResult =
  | { state: 'ready'; digest: string }
  | { state: 'unknown'; reason: string }

const COPY_GC_MAX_ENTRIES = 10000
const COPY_GC_MAX_TOTAL_BYTES = 32 * 1024 * 1024
const COPY_GC_MAX_SINGLE_FILE = 4 * 1024 * 1024

// Bounded, streaming content-hashed full recursive inventory of a Copy workspace
// WITHOUT skipping excluded directories (P0-03, P1-04, P1-06).
// Never throws during checkpointing: exceeding bounds returns `state: 'unknown'` so the
// Writer succeeds normally while automatic GC preserves the workspace.
export function computeCopyGcInventory(root: string): CopyGcInventoryResult {
  try {
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    let count = 0
    let totalBytes = 0n
    let stopReason: string | undefined

    function walk(folder: string) {
      if (stopReason) return
      if (realpathSync(folder) !== folder) {
        stopReason = 'Copy directory changed'
        return
      }
      for (const f of readDirStrictUtf8Sync(folder)) {
        if (stopReason) return
        if (++count > COPY_GC_MAX_ENTRIES) {
          stopReason = 'Copy inventory entry count exceeds auto-GC bound'
          return
        }
        const full = join(folder, f)
        const rel = relative(root, full)
        const st = lstatSync(full, { bigint: true })
        if (st.isDirectory()) {
          sha.update(`D\0${rel}\0${st.dev}-${st.ino}-${st.ctimeNs}-${st.mtimeNs}\0`)
          walk(full)
        } else if (st.isSymbolicLink()) {
          sha.update(`L\0${rel}\0`)
          sha.update(readlinkSync(full, { encoding: 'buffer' }))
          sha.update('\0')
        } else if (st.isFile()) {
          if (st.size > BigInt(COPY_GC_MAX_SINGLE_FILE)) {
            stopReason = 'Copy file exceeds auto-GC hash size bound: ' + rel
            return
          }
          totalBytes += st.size
          if (totalBytes > BigInt(COPY_GC_MAX_TOTAL_BYTES)) {
            stopReason = 'Copy bytes exceed auto-GC inventory bound'
            return
          }
          sha.update(
            `F\0${rel}\0${st.mode}\0${st.size}\0${st.dev}-${st.ino}\0${st.ctimeNs}\0${st.mtimeNs}\0`,
          )
          const fd = openSync(
            full,
            constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
          )
          try {
            const fst = fstatSync(fd, { bigint: true })
            if (
              !fst.isFile() ||
              fst.dev !== st.dev ||
              fst.ino !== st.ino ||
              fst.size !== st.size ||
              fst.ctimeNs !== st.ctimeNs ||
              fst.mtimeNs !== st.mtimeNs
            ) {
              stopReason = 'Copy file changed or replaced during inventory: ' + rel
              return
            }
            let readTotal = 0n
            for (;;) {
              // R43 P2-16: Bound reads inside EVERY iteration so continuous appending cannot stall
              // synchronous GC inventory or exceed configured byte bounds!
              const remaining = st.size - readTotal
              const toRead =
                remaining >= BigInt(buf.length) ? buf.length : Number(remaining) + 1
              const n = readSync(fd, buf, 0, Math.min(buf.length, Math.max(1, toRead)), null)
              if (!n) break
              readTotal += BigInt(n)
              if (readTotal > st.size || readTotal > BigInt(COPY_GC_MAX_SINGLE_FILE)) {
                stopReason = 'Copy file grew during inventory: ' + rel
                return
              }
              sha.update(buf.subarray(0, n))
            }
            const postSt = fstatSync(fd, { bigint: true })
            if (
              readTotal !== st.size ||
              postSt.dev !== st.dev ||
              postSt.ino !== st.ino ||
              postSt.size !== st.size ||
              postSt.ctimeNs !== st.ctimeNs ||
              postSt.mtimeNs !== st.mtimeNs
            ) {
              stopReason = 'Copy file changed during inventory: ' + rel
              return
            }
          } finally {
            closeSync(fd)
          }
          sha.update('\0')
        } else {
          stopReason = 'Special file in copy workspace: ' + rel
          return
        }
      }
    }
    walk(root)
    if (stopReason) return { state: 'unknown', reason: stopReason }
    return { state: 'ready', digest: sha.digest('hex') }
  } catch (e) {
    return { state: 'unknown', reason: 'Copy GC inventory unavailable: ' + String(e) }
  }
}
export function copyCheckpoint(job: Job) {
  const w = job.workspace,
    root = dir(job.attempt)
  check(w.kind === 'copy', 'Expected copy')
  const snap = copySnapshot(w)
  const inv = computeCopyGcInventory(w.path)
  const delta = copyChanges(
    loadValidatedCopyManifest(w.path, w.origin, w, { checkSourceGitState: false }),
    snap.files,
  )
  const lines: string[] = []
  let left = 4 * 1024 ** 2,
    previews = 0
  for (const { path, file, old } of delta) {
    const label = (old ? (file ? 'M' : 'D') : 'A') + ' ' + JSON.stringify(path)
    lines.push(label + ' ' + (old?.digest ?? '-') + ' -> ' + (file?.digest ?? '-'))
    if (old && file && old.mode !== file.mode)
      lines.push('mode ' + old.mode.toString(8) + ' -> ' + file.mode.toString(8))
    if (left <= 0 || previews++ >= 256 || Math.max(file?.size ?? 0, old?.size ?? 0) > 1024 ** 2) {
      lines.push('[diff preview omitted]')
      continue
    }
    const quoted = JSON.stringify(path)
    const res = spawnSync(
      'diff',
      [
        '-u',
        '--label',
        'a/' + quoted,
        '--label',
        'b/' + quoted,
        old ? join(dirname(w.path), 'base', path) : '/dev/null',
        file ? join(w.path, path) : '/dev/null',
      ],
      {
        encoding: 'utf8',
        maxBuffer: Math.max(left, 1),
        timeout: 5000,
        env: { PATH: '/usr/bin:/bin' },
      },
    )
    if (res.status === 1 && res.stdout) {
      lines.push(res.stdout)
      left -= Buffer.byteLength(res.stdout)
    } else if (res.status !== 0) lines.push('[binary or unavailable diff preview]')
  }
  const paths = delta.map((d) => d.path)
  const deltaJson = JSON.stringify(delta)
  const ckptJson = JSON.stringify({
    workspace: w,
    gcInventoryState: inv.state,
    ...(inv.state === 'ready' ? { gcInventory: inv.digest } : { gcInventoryReason: inv.reason }),
    ...snap,
    changes: paths,
  })
  // R51 P2-07: Enforce the same 64 MiB serialized ceiling BEFORE publishing `changes`/`checkpoint`
  // so no published Copy checkpoint can ever exceed recovery or CAS-pruning read limits!
  check(
    Buffer.byteLength(deltaJson, 'utf8') <= MAX_COPY_MANIFEST_BYTES &&
      Buffer.byteLength(ckptJson, 'utf8') <= MAX_COPY_MANIFEST_BYTES,
    'COPY_CHECKPOINT_TOO_LARGE: serialized Copy checkpoint or changes exceeds 64 MiB limit',
  )
  atomic(join(root, 'changes'), deltaJson)
  atomic(join(root, 'diff'), lines.join('\n'))
  atomic(join(root, 'checkpoint'), ckptJson)
  return { digest: snap.digest, paths: paths.slice(0, 12).map((p) => p.slice(0, 100)) }
}

type ApplyFileJournalEntry = {
  path: string
  dest: string
  tmp: string | null
  bak: string | null
  durableOrig: string | null
  oldDigest: string | null
  oldMode: number | null
  oldInode: string | null
  oldSize: string | null
  oldCtimeNs: string | null
  oldMtimeNs: string | null
  newDigest: string | null
  newMode: number | null
  tmpInode?: string | null
  tmpSize?: string | null
  tmpMtimeNs?: string | null
  step: 'pending' | 'backed_up' | 'install_intent' | 'installed'
  rbStep?: 'none' | 'removing_install' | 'install_removed' | 'restoring_original' | 'original_restored'
}

type ApplyTxState =
  | 'prepared'
  | 'originals_backed_up'
  | 'installing'
  | 'installed'
  | 'committed'
  | 'cleaning'
  | 'files_finalized'
  | 'applied_event_recorded'
  | 'completed'
  | 'rolled_back'
  | 'conflict'

type ApplyTxRecord = {
  id: string
  taskId?: string
  origin: string
  originIdentity: string
  copyPath: string
  state: ApplyTxState
  committedDisk?: boolean
  durableBackupDir: string
  createdDirs: string[]
  entries: ApplyFileJournalEntry[]
  conflicts?: { path: string; dest: string; preserved: string; reason: string }[]
  error?: string
  updated: number
}

// P1-07: Compact append-only progress log (O(1) per file step, O(N) total) paired with
// write-once `manifest.json` + tiny ~300-byte `tx.json` phase summary.
function writeSummaryJson(txDir: string, tx: ApplyTxRecord) {
  // Preserve full `entries` for legacy `tx.json`-only journals by durably materializing
  // `manifest.json` BEFORE replacing `tx.json` with the compact summary!
  const manifestPath = join(txDir, 'manifest.json')
  if (!existsSync(manifestPath) && Array.isArray(tx.entries)) {
    atomic(
      manifestPath,
      JSON.stringify({
        ...tx,
        createdDirs: Array.isArray(tx.createdDirs) ? tx.createdDirs : [],
      }),
    )
  }
  atomic(
    join(txDir, 'tx.json'),
    JSON.stringify({
      id: tx.id,
      ...(tx.taskId ? { taskId: tx.taskId } : {}),
      origin: tx.origin,
      originIdentity: tx.originIdentity,
      copyPath: tx.copyPath,
      state: tx.state,
      ...(tx.committedDisk ? { committedDisk: true } : {}),
      durableBackupDir: tx.durableBackupDir,
      entryCount: tx.entries.length,
      ...(tx.conflicts?.length ? { conflicts: tx.conflicts } : {}),
      ...(tx.error ? { error: tx.error } : {}),
      updated: tx.updated,
    }),
  )
}

function appendProgressLine(logFd: number, rec: Record<string, unknown>) {
  const line = Buffer.from(JSON.stringify(rec) + '\n', 'utf8')
  for (let off = 0; off < line.length; ) off += writeSync(logFd, line, off, line.length - off)
  fsyncSync(logFd)
}

function loadApplyTx(txDir: string): ApplyTxRecord | undefined {
  const manifestPath = join(txDir, 'manifest.json')
  const summaryPath = join(txDir, 'tx.json')
  const progressPath = join(txDir, 'progress.ndjson')
  let tx: ApplyTxRecord | undefined
  if (existsSync(manifestPath)) {
    try {
      tx = JSON.parse(readFileSync(manifestPath, 'utf8'))
    } catch {
      return undefined
    }
    if (existsSync(progressPath)) {
      const lines = readFileSync(progressPath, 'utf8').split('\n')
      for (const raw of lines) {
        if (!raw.trim()) continue
        let ev: any
        try {
          ev = JSON.parse(raw)
        } catch {
          // Ignore truncated trailing line from mid-write crash.
          break
        }
        if (typeof ev.s === 'string') {
          tx!.state = ev.s as ApplyTxState
          if (
            ['committed', 'cleaning', 'files_finalized', 'applied_event_recorded', 'completed'].includes(
              ev.s,
            )
          ) {
            tx!.committedDisk = true
          }
        }
        if (typeof ev.d === 'string' && !tx!.createdDirs.includes(ev.d)) tx!.createdDirs.push(ev.d)
        if (typeof ev.i === 'number' && tx!.entries[ev.i]) {
          const e = tx!.entries[ev.i]
          if (typeof ev.st === 'string') e.step = ev.st
          if (typeof ev.rb === 'string') e.rbStep = ev.rb
          if (typeof ev.oldInode === 'string') e.oldInode = ev.oldInode
          if (typeof ev.oldSize === 'string') e.oldSize = ev.oldSize
          if (typeof ev.oldCtimeNs === 'string') e.oldCtimeNs = ev.oldCtimeNs
          if (typeof ev.oldMtimeNs === 'string') e.oldMtimeNs = ev.oldMtimeNs
          if (typeof ev.tmpInode === 'string') e.tmpInode = ev.tmpInode
          if (typeof ev.tmpSize === 'string') e.tmpSize = ev.tmpSize
          if (typeof ev.tmpMtimeNs === 'string') e.tmpMtimeNs = ev.tmpMtimeNs
        }
      }
    }
    if (existsSync(summaryPath)) {
      try {
        const sum = JSON.parse(readFileSync(summaryPath, 'utf8'))
        if (sum?.state && ['completed', 'rolled_back', 'conflict'].includes(sum.state)) {
          tx!.state = sum.state
        }
        if (sum?.committedDisk) tx!.committedDisk = true
        if (sum?.conflicts) tx!.conflicts = sum.conflicts
        if (sum?.error) tx!.error = sum.error
      } catch {}
    }
    if (
      ['committed', 'cleaning', 'files_finalized', 'applied_event_recorded', 'completed'].includes(
        tx!.state,
      )
    ) {
      tx!.committedDisk = true
    }
    return tx
  }
  if (existsSync(summaryPath)) {
    try {
      const legacy = JSON.parse(readFileSync(summaryPath, 'utf8'))
      if (Array.isArray(legacy?.entries)) return legacy as ApplyTxRecord
    } catch {}
  }
  return undefined
}

// P0-01: Verify origin directory physical identity & containment before ANY recovery mutation!
function verifyOriginIdentityForRecovery(tx: ApplyTxRecord): boolean {
  try {
    if (!tx.origin || !tx.originIdentity) return false
    const st = lstatSync(tx.origin, { throwIfNoEntry: false })
    if (!st || !st.isDirectory() || st.isSymbolicLink()) return false
    if (realpathSync(tx.origin) !== tx.origin) return false
    return identity(tx.origin) === tx.originIdentity
  } catch {
    return false
  }
}

function isParentInsideOriginSafe(origin: string, targetPath: string): boolean {
  try {
    let p = dirname(targetPath)
    while (p !== origin) {
      if (!p.startsWith(origin + sep)) return false
      const st = lstatSync(p, { throwIfNoEntry: false })
      if (!st || !st.isDirectory() || st.isSymbolicLink()) return false
      p = dirname(p)
    }
    return true
  } catch {
    return false
  }
}

function matchesTmpFile(
  e: ApplyFileJournalEntry,
  st: { dev: bigint; ino: bigint; size?: bigint; mtimeNs: bigint },
): boolean {
  if (!e.tmpInode) return false
  if (st.dev + '-' + st.ino !== e.tmpInode) return false
  if (e.tmpSize && st.size !== undefined && st.size.toString() !== e.tmpSize) return false
  if (e.tmpMtimeNs && st.mtimeNs.toString() !== e.tmpMtimeNs) return false
  return true
}

// P0-04: Shared strict physical-identity, timestamp, mode, digest & open-write-handle checks
// used by BOTH normal `applyCopy()` cleanup AND crash recovery (`recoverCopyApplies` / `rollbackApplyTx`).
function verifyBakMatchesOriginalStrict(
  e: ApplyFileJournalEntry,
  openWriteInodes: Set<string>,
  openCheckOk: boolean,
): { ok: true } | { ok: false; reason: string } {
  if (!openCheckOk) return { ok: false, reason: 'cannot verify open writable handles for backup' }
  if (!e.bak || !e.oldInode || !e.oldDigest) {
    return { ok: false, reason: 'backup entry missing recorded original identity or digest' }
  }
  const st = lstatSync(e.bak, { bigint: true, throwIfNoEntry: false })
  if (!st || !st.isFile() || st.isSymbolicLink()) {
    return { ok: false, reason: 'backup file missing or not a regular file' }
  }
  const stId = st.dev + '-' + st.ino
  if (stId !== e.oldInode) return { ok: false, reason: 'backup inode changed' }
  if (openWriteInodes.has(stId)) {
    return { ok: false, reason: 'open writable file descriptor still references backup inode' }
  }
  if (e.oldMode != null && (Number(st.mode) & 0o777) !== e.oldMode) {
    return { ok: false, reason: 'backup POSIX mode changed' }
  }
  if (e.oldSize == null || st.size.toString() !== e.oldSize) {
    return { ok: false, reason: 'backup size changed' }
  }
  if (e.oldCtimeNs == null || st.ctimeNs.toString() !== e.oldCtimeNs) {
    return { ok: false, reason: 'backup ctime changed' }
  }
  if (e.oldMtimeNs == null || st.mtimeNs.toString() !== e.oldMtimeNs) {
    return { ok: false, reason: 'backup mtime changed' }
  }
  try {
    if (hash(regular(e.bak)) !== e.oldDigest) {
      return { ok: false, reason: 'backup content digest changed' }
    }
  } catch {
    return { ok: false, reason: 'failed to read backup file for digest verification' }
  }
  return { ok: true }
}

function verifyTmpMatchesStagedStrict(
  e: ApplyFileJournalEntry,
  openWriteInodes: Set<string>,
  openCheckOk: boolean,
): { ok: true } | { ok: false; reason: string } {
  if (!openCheckOk) return { ok: false, reason: 'cannot verify open writable handles for temp file' }
  if (!e.tmp || !e.newDigest) {
    return { ok: false, reason: 'temp file entry missing recorded digest' }
  }
  const st = lstatSync(e.tmp, { bigint: true, throwIfNoEntry: false })
  if (!st || !st.isFile() || st.isSymbolicLink()) {
    return { ok: false, reason: 'temp file missing or not a regular file' }
  }
  const stId = st.dev + '-' + st.ino
  if (e.tmpInode && !matchesTmpFile(e, st)) return { ok: false, reason: 'temp file identity changed' }
  if (openWriteInodes.has(stId)) {
    return { ok: false, reason: 'open writable file descriptor references staged temp file' }
  }
  if (e.newMode != null && (Number(st.mode) & 0o777) !== e.newMode) {
    return { ok: false, reason: 'temp file mode changed' }
  }
  try {
    if (hash(regular(e.tmp)) !== e.newDigest) {
      return { ok: false, reason: 'temp file content digest changed' }
    }
  } catch {
    return { ok: false, reason: 'failed to read temp file for digest verification' }
  }
  return { ok: true }
}

function preserveConflictFile(srcPath: string, destPath: string, txId: string): string {
  const preserved = destPath + '.omen-conflict-' + txId.slice(0, 8)
  try {
    if (existsSync(srcPath) && !existsSync(preserved)) {
      renameSync(srcPath, preserved)
      return preserved
    }
  } catch {}
  return srcPath
}

function ensureCopyAppliedEventRecorded(
  db: CopyApplyDbHook,
  taskId: string,
  entryCount: number,
): boolean {
  const applyDb = () => {
    const taskExists = db.row('SELECT 1 FROM tasks WHERE id=?', taskId)
    if (!taskExists) return false
    const hasApplied = Boolean(
      db.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", taskId),
    )
    const t = db.task(taskId)
    let changed = false
    if (!hasApplied) {
      db.event(t, 'applied', String(entryCount))
      changed = true
    }
    // If Schema v15->v16 migration temporarily placed a historical succeeded Copy Writer in
    // `blocked` + `needsReverify` solely because its committed apply event had not yet been
    // backfilled from `apply-backups`, restore it to `succeeded` now that committed apply is proven!
    if (t && t.phase === 'blocked' && t.needsReverify === true) {
      delete t.needsReverify
      if (typeof t.reason === 'string' && t.reason.startsWith('REVERIFY_REQUIRED:')) {
        delete t.reason
      }
      if (typeof db.persist === 'function') {
        db.persist(t, 'succeeded', 'Recovered committed copy apply after schema upgrade')
      }
      changed = true
    }
    return changed
  }
  return typeof db.tx === 'function' ? db.tx(applyDb) : applyDb()
}

function destMatchesOriginal(e: ApplyFileJournalEntry): boolean {
  if (!e.oldDigest) return !lstatSync(e.dest, { throwIfNoEntry: false })
  const st = lstatSync(e.dest, { bigint: true, throwIfNoEntry: false })
  if (!st || !st.isFile() || st.isSymbolicLink()) return false
  if (e.oldMode != null && (Number(st.mode) & 0o777) !== e.oldMode) return false
  // If this exact (inode + ctimeNs) is still our newly staged tmp file (and not already restored),
  // it is the installed file, NOT the original! Checking `rbStep !== 'original_restored'` + `tmpCtimeNs`
  // prevents false rejections from kernel inode reuse after unlink+recreate.
  if (e.rbStep !== 'original_restored' && matchesTmpFile(e, st)) return false
  try {
    return hash(regular(e.dest)) === e.oldDigest
  } catch {
    return false
  }
}

function destMatchesInstalled(e: ApplyFileJournalEntry): boolean {
  if (!e.newDigest) return false
  const st = lstatSync(e.dest, { bigint: true, throwIfNoEntry: false })
  if (!st || !st.isFile() || st.isSymbolicLink()) return false
  if (e.newMode != null && (Number(st.mode) & 0o777) !== e.newMode) return false
  const idStr = st.dev + '-' + st.ino
  if (e.tmpInode && !matchesTmpFile(e, st)) return false
  if (e.oldInode && !e.tmpInode && idStr === e.oldInode) return false
  try {
    return hash(regular(e.dest)) === e.newDigest
  } catch {
    return false
  }
}

// P0-01, P1-01 & P1-02: Crash-safe, re-entrant, idempotent rollback!
// - Refuses ALL mutations if origin directory identity changed (P0-01).
// - Persists per-file rollback transitions (`removing_install -> install_removed -> restoring_original -> original_restored`).
// - Verifies `tmpInode` + mode + digest before removing installed file so mode-only edits and
//   double SIGKILL NEVER delete an already-restored original file (P1-01).
// - Falls back to verified `durableOrig` if `.omen-old-*` was already unlinked before second crash (P1-01).
// - Recognizes `install_intent` + `tmpInode` equivalence for Window A crash recovery (P1-02).
function rollbackApplyTx(
  tx: ApplyTxRecord,
  txDir: string,
  logFd?: number,
): { clean: boolean; conflicts: { path: string; dest: string; preserved: string; reason: string }[] } {
  const conflicts: { path: string; dest: string; preserved: string; reason: string }[] = []

  // P0-01: Check origin identity BEFORE touching a single file on disk!
  if (!verifyOriginIdentityForRecovery(tx)) {
    conflicts.push({
      path: '.',
      dest: tx.origin,
      preserved: tx.durableBackupDir,
      reason: 'origin directory missing or identity changed; refusing recovery mutation',
    })
    tx.state = 'conflict'
    tx.conflicts = conflicts
    tx.updated = Date.now()
    writeSummaryJson(txDir, tx)
    return { clean: false, conflicts }
  }

  let ownedFd = -1
  const fd =
    logFd !== undefined
      ? logFd
      : (ownedFd = openSync(
          join(txDir, 'progress.ndjson'),
          constants.O_CREAT | constants.O_APPEND | constants.O_WRONLY,
          0o600,
        ))
  const logRb = (idx: number, rb: NonNullable<ApplyFileJournalEntry['rbStep']>) => {
    tx.entries[idx].rbStep = rb
    appendProgressLine(fd, { i: idx, rb })
  }

  try {
    // P0-04: Scan open writable FDs across ALL destinations, backups, and staged temps BEFORE
    // unlinking a single file during rollback!
    const rbInodes = new Set<string>()
    for (const e of tx.entries) {
      for (const p of [e.dest, e.bak, e.tmp]) {
        if (!p) continue
        const st = lstatSync(p, { bigint: true, throwIfNoEntry: false })
        if (st?.isFile() && !st.isSymbolicLink()) rbInodes.add(st.dev + '-' + st.ino)
      }
      if (e.oldInode) rbInodes.add(e.oldInode)
      if (e.tmpInode) rbInodes.add(e.tmpInode)
    }
    const openRb =
      rbInodes.size > 0
        ? checkOpenInodeHandles(rbInodes, { writeOnly: true })
        : ({ ok: true, handles: [] } as const)
    const openRbSet = new Set(openRb.ok ? openRb.handles.map((h) => h.identity) : [])

    for (let idx = tx.entries.length - 1; idx >= 0; idx--) {
      const e = tx.entries[idx]
      if (e.rbStep === 'original_restored') continue
      if (!isParentInsideOriginSafe(tx.origin, e.dest)) {
        conflicts.push({
          path: e.path,
          dest: e.dest,
          preserved: e.bak && existsSync(e.bak) ? e.bak : (e.durableOrig ?? e.dest),
          reason: 'destination parent path escaped origin or became symlink during rollback',
        })
        continue
      }

      // P1-01: If original is ALREADY restored on disk (and no leftover `.omen-old-*`), mark done immediately!
      if (destMatchesOriginal(e) && (!e.bak || !existsSync(e.bak))) {
        logRb(idx, 'original_restored')
        continue
      }

      // Step 1: Undo installed file ONLY if it matches our installed `tmpInode` + mode + digest
      // AND has NO open writable file descriptor (P0-04)!
      // Handles both `installed`, `install_intent`, AND Window A (`backed_up` where linkSync succeeded before log)!
      const mayHaveInstalled =
        e.newDigest !== null &&
        e.rbStep !== 'install_removed' &&
        e.rbStep !== 'restoring_original' &&
        (e.step === 'installed' ||
          e.step === 'install_intent' ||
          (e.step === 'backed_up' && Boolean(e.tmpInode) && destMatchesInstalled(e)))

      if (mayHaveInstalled) {
        const destSt = lstatSync(e.dest, { bigint: true, throwIfNoEntry: false })
        if (!destSt) {
          logRb(idx, 'install_removed')
        } else if (destMatchesInstalled(e)) {
          const destId = destSt.dev + '-' + destSt.ino
          if (!openRb.ok || openRbSet.has(destId)) {
            conflicts.push({
              path: e.path,
              dest: e.dest,
              preserved: e.dest,
              reason: !openRb.ok
                ? 'cannot verify open writable handles before rollback uninstall'
                : 'installed destination has an open writable file descriptor during rollback',
            })
          } else {
            logRb(idx, 'removing_install')
            unlinkSync(e.dest)
            logRb(idx, 'install_removed')
          }
        } else if (!destMatchesOriginal(e)) {
          conflicts.push({
            path: e.path,
            dest: e.dest,
            preserved: e.dest,
            reason: 'installed destination was concurrently modified before rollback',
          })
        }
      }

      // Step 2: Restore original from `.omen-old-*` (or verified `durableOrig` fallback on double crash!).
      if (e.oldDigest !== null) {
        if (e.bak && existsSync(e.bak)) {
          const destSt = lstatSync(e.dest, { bigint: true, throwIfNoEntry: false })
          if (!destSt) {
            try {
              logRb(idx, 'restoring_original')
              linkSync(e.bak, e.dest)
              unlinkSync(e.bak)
              logRb(idx, 'original_restored')
            } catch {
              const preserved = preserveConflictFile(e.bak, e.dest, tx.id)
              conflicts.push({
                path: e.path,
                dest: e.dest,
                preserved,
                reason: 'failed to restore original backup during rollback',
              })
            }
          } else if (destMatchesOriginal(e)) {
            const bakSt = lstatSync(e.bak, { bigint: true, throwIfNoEntry: false })
            const sameHardlink =
              Boolean(bakSt) && bakSt!.dev === destSt.dev && bakSt!.ino === destSt.ino
            if (sameHardlink) {
              // SIGKILL occurred right between `linkSync(bak, dest)` and `unlinkSync(bak)`!
              try {
                unlinkSync(e.bak)
              } catch {}
              logRb(idx, 'original_restored')
            } else {
              const bakCheck = verifyBakMatchesOriginalStrict(e, openRbSet, openRb.ok)
              if (bakCheck.ok) {
                try {
                  unlinkSync(e.bak)
                } catch {}
                logRb(idx, 'original_restored')
              } else {
                const preserved = preserveConflictFile(e.bak, e.dest, tx.id)
                conflicts.push({
                  path: e.path,
                  dest: e.dest,
                  preserved,
                  reason: 'original backup modified or held open during rollback: ' + bakCheck.reason,
                })
              }
            }
          } else {
            const preserved = preserveConflictFile(e.bak, e.dest, tx.id)
            conflicts.push({
              path: e.path,
              dest: e.dest,
              preserved,
              reason: 'destination occupied during rollback; original backup preserved',
            })
          }
        } else if (
          !lstatSync(e.dest, { throwIfNoEntry: false }) &&
          e.durableOrig &&
          existsSync(e.durableOrig)
        ) {
          // P1-01: Double-crash fallback — restore verified original from durableOrig!
          try {
            const durData = regular(e.durableOrig)
            if (hash(durData) === e.oldDigest) {
              logRb(idx, 'restoring_original')
              duplicate(e.durableOrig, e.dest, {
                path: e.path,
                digest: e.oldDigest,
                mode: e.oldMode ?? 0o644,
                size: durData.length,
              })
              logRb(idx, 'original_restored')
            }
          } catch {}
        }
      } else if (!lstatSync(e.dest, { throwIfNoEntry: false })) {
        logRb(idx, 'original_restored')
      }
    }

    // Step 3: Clean up our staged `.omen-new-*` temp files strictly verifying identity, digest,
    // and zero open writable handles (P0-04), then remove empty created dirs.
    for (const e of tx.entries) {
      if (!e.tmp || !existsSync(e.tmp)) continue
      try {
        if (!isParentInsideOriginSafe(tx.origin, e.tmp)) continue
        const tmpCheck = verifyTmpMatchesStagedStrict(e, openRbSet, openRb.ok)
        if (tmpCheck.ok) {
          unlinkSync(e.tmp)
        } else {
          conflicts.push({
            path: e.path,
            dest: e.dest,
            preserved: e.tmp,
            reason: 'staged temp file modified or held open during rollback: ' + tmpCheck.reason,
          })
        }
      } catch {}
    }
    for (const p of [...(tx.createdDirs ?? [])].reverse()) {
      try {
        if (p.startsWith(tx.origin + sep)) rmdirSync(p)
      } catch {}
    }

    // Step 4: Strictly verify EVERY entry is back in its exact original state before recording `rolled_back`!
    for (const e of tx.entries) {
      if (e.bak && existsSync(e.bak)) {
        conflicts.push({
          path: e.path,
          dest: e.dest,
          preserved: e.bak,
          reason: 'backup file remained unlinked after rollback',
        })
        continue
      }
      if (!destMatchesOriginal(e)) {
        conflicts.push({
          path: e.path,
          dest: e.dest,
          preserved: e.durableOrig ?? e.dest,
          reason: e.oldDigest
            ? 'destination did not match original digest/mode after rollback'
            : 'newly added destination still exists after rollback',
        })
      }
    }

    const clean = conflicts.length === 0
    tx.state = clean ? 'rolled_back' : 'conflict'
    if (!clean) tx.conflicts = conflicts
    tx.updated = Date.now()
    appendProgressLine(fd, { s: tx.state })
    writeSummaryJson(txDir, tx)
    return { clean, conflicts }
  } finally {
    if (ownedFd !== -1) closeSync(ownedFd)
  }
}

type CopyApplyDbHook = {
  row(sql: string, ...args: (number | string | null)[]): any
  task(t: string): any
  event(t: any, kind: string, detail?: string): void
  tx?<T>(f: () => T): T
  persist?(t: any, phase: any, detail?: string): void
}

// P0-01, P1-01 & P1-02: Crash recovery for interrupted `applyCopy()` transactions (called at daemon startup).
// - Verifies `originIdentity` BEFORE touching any file (P0-01).
// - Recovers `prepared` / `originals_backed_up` / `installing` / `installed` via re-entrant `rollbackApplyTx`.
// - Recovers Window B (`committed` / `cleaning`): cleans leftover `.omen-old-*`/`.omen-new-*` matching
//   recorded inodes, compensates missing SQLite `applied` event when `db` is provided, and marks `completed`!
export function recoverCopyApplies(db?: CopyApplyDbHook): {
  rolledBack: number
  completed: number
  conflicts: number
} {
  const txRoot = join(state, 'apply-backups')
  if (!existsSync(txRoot)) return { rolledBack: 0, completed: 0, conflicts: 0 }
  let rolledBack = 0
  let completed = 0
  let conflicts = 0
  for (const entry of readdirSync(txRoot)) {
    const txDir = join(txRoot, entry)
    const tx = loadApplyTx(txDir)
    if (!tx) continue
    if (tx.state === 'rolled_back') continue

    // P1-03: Backfill missing SQLite `applied` events even for historical `completed` (or
    // post-commit `conflict`) transactions when `db` is supplied! Never swallow DB errors.
    if (tx.state === 'completed') {
      if (db && tx.taskId) {
        try {
          if (ensureCopyAppliedEventRecorded(db, tx.taskId, tx.entries.length)) {
            completed++
          }
        } catch {}
      }
      continue
    }
    if (tx.state === 'conflict') {
      if (db && tx.taskId && tx.committedDisk) {
        try {
          ensureCopyAppliedEventRecorded(db, tx.taskId, tx.entries.length)
        } catch {}
      }
      continue
    }

    // P0-01: Verify origin identity BEFORE touching anything (needed for disk cleanup/rollback)!
    if (
      ['committed', 'cleaning', 'prepared', 'originals_backed_up', 'installing', 'installed'].includes(
        tx.state,
      ) &&
      !verifyOriginIdentityForRecovery(tx)
    ) {
      const wasCommitted = Boolean(
        tx.committedDisk || tx.state === 'committed' || tx.state === 'cleaning',
      )
      if (wasCommitted) {
        tx.committedDisk = true
        if (db && tx.taskId) {
          try {
            ensureCopyAppliedEventRecorded(db, tx.taskId, tx.entries.length)
          } catch {}
        }
      }
      tx.state = 'conflict'
      tx.conflicts = [
        {
          path: '.',
          dest: tx.origin,
          preserved: tx.durableBackupDir,
          reason: 'origin directory missing or identity changed; refusing recovery mutation',
        },
      ]
      tx.updated = Date.now()
      writeSummaryJson(txDir, tx)
      conflicts++
      continue
    }

    // P0-04 & P1-03: `committed -> cleaning -> files_finalized -> applied_event_recorded -> completed`!
    // - Strict physical identity, mode, size, mtime, ctime, digest & open-write-handle check before
    //   unlinking ANY `.omen-old-*` or `.omen-new-*` file (preserves post-commit human edits!).
    // - Dedicated DB confirmation stage: SQLite write failures keep `files_finalized` retryable!
    if (
      tx.state === 'committed' ||
      tx.state === 'cleaning' ||
      tx.state === 'files_finalized' ||
      tx.state === 'applied_event_recorded'
    ) {
      const logFd = openSync(
        join(txDir, 'progress.ndjson'),
        constants.O_CREAT | constants.O_APPEND | constants.O_WRONLY,
        0o600,
      )
      try {
        tx.committedDisk = true
        if (tx.state === 'committed' || tx.state === 'cleaning') {
          if (tx.state !== 'cleaning') {
            tx.state = 'cleaning'
            tx.updated = Date.now()
            appendProgressLine(logFd, { s: 'cleaning' })
            writeSummaryJson(txDir, tx)
          }
          const cleanInodes = new Set<string>()
          for (const e of tx.entries ?? []) {
            for (const p of [e.bak, e.tmp]) {
              if (!p || !existsSync(p)) continue
              const st = lstatSync(p, { bigint: true, throwIfNoEntry: false })
              if (st?.isFile() && !st.isSymbolicLink()) cleanInodes.add(st.dev + '-' + st.ino)
            }
            if (e.oldInode) cleanInodes.add(e.oldInode)
            if (e.tmpInode) cleanInodes.add(e.tmpInode)
          }
          const openClean =
            cleanInodes.size > 0
              ? checkOpenInodeHandles(cleanInodes, { writeOnly: true })
              : ({ ok: true, handles: [] } as const)
          const openCleanSet = new Set(openClean.ok ? openClean.handles.map((h) => h.identity) : [])
          const cleanConflicts: { path: string; dest: string; preserved: string; reason: string }[] = []

          for (const e of tx.entries ?? []) {
            if (e.bak && existsSync(e.bak)) {
              if (!isParentInsideOriginSafe(tx.origin, e.bak)) {
                cleanConflicts.push({
                  path: e.path,
                  dest: e.dest,
                  preserved: e.bak,
                  reason: 'backup parent escaped origin during cleanup',
                })
              } else {
                const bakCheck = verifyBakMatchesOriginalStrict(e, openCleanSet, openClean.ok)
                if (bakCheck.ok) {
                  try {
                    unlinkSync(e.bak)
                  } catch {
                    cleanConflicts.push({
                      path: e.path,
                      dest: e.dest,
                      preserved: e.bak,
                      reason: 'failed to unlink verified original backup',
                    })
                  }
                } else {
                  const preserved = preserveConflictFile(e.bak, e.dest, tx.id)
                  cleanConflicts.push({
                    path: e.path,
                    dest: e.dest,
                    preserved,
                    reason: 'post-commit modification or open handle on backup: ' + bakCheck.reason,
                  })
                }
              }
            }
            if (e.tmp && existsSync(e.tmp)) {
              if (!isParentInsideOriginSafe(tx.origin, e.tmp)) {
                cleanConflicts.push({
                  path: e.path,
                  dest: e.dest,
                  preserved: e.tmp,
                  reason: 'temp parent escaped origin during cleanup',
                })
              } else {
                const tmpCheck = verifyTmpMatchesStagedStrict(e, openCleanSet, openClean.ok)
                if (tmpCheck.ok) {
                  try {
                    unlinkSync(e.tmp)
                  } catch {
                    cleanConflicts.push({
                      path: e.path,
                      dest: e.dest,
                      preserved: e.tmp,
                      reason: 'failed to unlink verified staged temp file',
                    })
                  }
                } else {
                  const preserved = preserveConflictFile(e.tmp, e.dest, tx.id)
                  cleanConflicts.push({
                    path: e.path,
                    dest: e.dest,
                    preserved,
                    reason: 'post-commit modification or open handle on staged temp: ' + tmpCheck.reason,
                  })
                }
              }
            }
          }

          if (cleanConflicts.length > 0) {
            if (db && tx.taskId) {
              try {
                ensureCopyAppliedEventRecorded(db, tx.taskId, tx.entries.length)
              } catch {}
            }
            tx.state = 'conflict'
            tx.conflicts = cleanConflicts
            tx.updated = Date.now()
            appendProgressLine(logFd, { s: 'conflict' })
            writeSummaryJson(txDir, tx)
            conflicts++
            continue
          }

          tx.state = 'files_finalized'
          tx.updated = Date.now()
          appendProgressLine(logFd, { s: 'files_finalized' })
          writeSummaryJson(txDir, tx)
        }

        if (tx.state === 'files_finalized') {
          if (tx.taskId) {
            if (!db) {
              // Keep retryable `files_finalized` until a DB handle is available to confirm `applied`.
              continue
            }
            try {
              ensureCopyAppliedEventRecorded(db, tx.taskId, tx.entries.length)
            } catch (dbErr) {
              // P1-03: NEVER swallow DB failures into `completed` — keep `files_finalized` retryable!
              tx.error = String(dbErr)
              tx.updated = Date.now()
              writeSummaryJson(txDir, tx)
              continue
            }
          }
          tx.error = undefined
          tx.state = 'applied_event_recorded'
          tx.updated = Date.now()
          appendProgressLine(logFd, { s: 'applied_event_recorded' })
          writeSummaryJson(txDir, tx)
        }

        if (tx.state === 'applied_event_recorded') {
          tx.state = 'completed'
          tx.updated = Date.now()
          appendProgressLine(logFd, { s: 'completed' })
          writeSummaryJson(txDir, tx)
          completed++
        }
      } finally {
        closeSync(logFd)
      }
      continue
    }

    if (tx.state === 'prepared' || tx.state === 'originals_backed_up') {
      const prepInodes = new Set<string>()
      for (const e of tx.entries ?? []) {
        if (e.tmp && existsSync(e.tmp)) {
          const st = lstatSync(e.tmp, { bigint: true, throwIfNoEntry: false })
          if (st?.isFile() && !st.isSymbolicLink()) prepInodes.add(st.dev + '-' + st.ino)
        }
        if (e.tmpInode) prepInodes.add(e.tmpInode)
      }
      const openPrep =
        prepInodes.size > 0
          ? checkOpenInodeHandles(prepInodes, { writeOnly: true })
          : ({ ok: true, handles: [] } as const)
      const openPrepSet = new Set(openPrep.ok ? openPrep.handles.map((h) => h.identity) : [])
      const prepConflicts: { path: string; dest: string; preserved: string; reason: string }[] = []

      for (const e of tx.entries ?? []) {
        if (e.tmp && existsSync(e.tmp) && isParentInsideOriginSafe(tx.origin, e.tmp)) {
          const tmpCheck = verifyTmpMatchesStagedStrict(e, openPrepSet, openPrep.ok)
          if (tmpCheck.ok) {
            try {
              unlinkSync(e.tmp)
            } catch {}
          } else {
            prepConflicts.push({
              path: e.path,
              dest: e.dest,
              preserved: e.tmp,
              reason: 'staged temp modified or held open before rollback: ' + tmpCheck.reason,
            })
          }
        }
      }
      for (const p of [...(tx.createdDirs ?? [])].reverse()) {
        try {
          if (p.startsWith(tx.origin + sep)) rmdirSync(p)
        } catch {}
      }
      if (prepConflicts.length > 0) {
        tx.state = 'conflict'
        tx.conflicts = prepConflicts
        tx.updated = Date.now()
        writeSummaryJson(txDir, tx)
        conflicts++
      } else {
        tx.state = 'rolled_back'
        tx.updated = Date.now()
        writeSummaryJson(txDir, tx)
        rolledBack++
      }
      continue
    }

    // `installing` or `installed`: execute full re-entrant verified rollback!
    const res = rollbackApplyTx(tx, txDir)
    if (res.clean) rolledBack++
    else conflicts++
  }
  return { rolledBack, completed, conflicts }
}

// P0-01: Materialize an isolated, frozen verification directory DIRECTLY from a Copy snapshot
// so `verifyResult()` NEVER mounts the mutable live Copy workspace (completely eliminating ABA races!).
export function materializeFrozenCopyVerifyDir(
  w: Extract<WorkspaceLease, { kind: 'copy' }>,
  expectedFiles: Manifest,
  expectedDigest: string,
  vdir: string,
  onCreated?: (dirIdentity: string) => void,
) {
  mkdirSync(vdir, { recursive: false, mode: 0o700 })
  const dirIdentity = identity(vdir)
  onCreated?.(dirIdentity)
  for (const f of expectedFiles) {
    const src = join(w.path, f.path)
    const dst = join(vdir, f.path)
    mkdirSync(dirname(dst), { recursive: true, mode: 0o700 })
    const data = regular(src, f.size)
    check(
      data.length === f.size && hash(data) === f.digest,
      'Copy workspace changed during frozen verification materialization: ' + f.path,
    )
    writeFileSync(dst, data, { mode: 0o600 })
    chmodSync(dst, f.mode)
  }
  const frozenFiles = scan(vdir)
  check(
    hash(stable([w, frozenFiles])) === expectedDigest,
    'Frozen copy verification directory digest mismatch',
  )
  return { frozenFiles, dirIdentity }
}

export function verifyFrozenCopyVerifyDir(
  w: Extract<WorkspaceLease, { kind: 'copy' }>,
  expectedDigest: string,
  vdir: string,
): boolean {
  try {
    const frozenFiles = scan(vdir)
    return hash(stable([w, frozenFiles])) === expectedDigest
  } catch {
    return false
  }
}

// Only the daemon's local admin operation can call this. Never swap the whole user tree.
// O(N) write-once manifest + compact append-only progress journal (`prepared -> originals_backed_up
// -> installing (backed_up -> install_intent -> installed) -> installed -> committed -> cleaning -> completed`):
// crash-recoverable across double SIGKILL, identity-verified, post-install verified (P0-01, P1-01, P1-02, P1-07).
export function applyCopy(
  w: WorkspaceLease,
  expected: string,
  opts: { taskId: string; db: CopyApplyDbHook; verifiedDigest?: string },
) {
  check(w.kind === 'copy' && w.writer && w.origin, 'Expected an isolated copy')
  // P0-02 & P1-01: Require authoritative persisted DB verification proof — caller-supplied
  // `verifiedDigest` can ONLY add an extra consistency check, NEVER bypass or override DB state!
  check(
    Boolean(opts && opts.db && opts.taskId && typeof (opts.db as any).task === 'function'),
    'APPLY_UNAUTHORIZED: applyCopy requires persisted task and Store verification context',
  )
  const persisted = (opts.db as any).task(opts.taskId)
  check(
    Boolean(persisted && persisted.phase === 'succeeded'),
    'APPLY_UNAUTHORIZED: task is not in succeeded phase',
  )
  check(
    typeof persisted.expected === 'string' && persisted.expected === expected,
    'WORKSPACE_CHANGED_AFTER_VERIFICATION: task expected checkpoint mismatch',
  )
  check(
    typeof persisted.verifiedDigest === 'string' &&
      /^[0-9a-f]{64}$/.test(persisted.verifiedDigest) &&
      persisted.verifiedDigest === expected,
    'WORKSPACE_CHANGED_AFTER_VERIFICATION: persisted verified digest missing or mismatched',
  )
  check(
    stable(persisted.work) === stable(w),
    'APPLY_UNAUTHORIZED: task workspace lease mismatch',
  )
  if (opts.verifiedDigest !== undefined) {
    check(
      opts.verifiedDigest === expected,
      'WORKSPACE_CHANGED_AFTER_VERIFICATION: caller verifiedDigest does not match checkpoint digest',
    )
  }
  const root = w.origin,
    prior = baseline(w)
  const validate = () => {
    check(
      realpathSync(root) === root && identity(root) === w.originIdentity,
      'Source identity changed',
    )
    check(
      gitState(root) === json(join(dirname(w.path), 'manifest')).kind,
      'Source Git state changed',
    )
    check(hash(stable(scan(root))) === w.baseline, 'Source changed; refusing to overwrite')
  }
  validate()
  const next = copySnapshot(w)
  check(next.digest === expected, 'Copy changed after verification')
  const delta = copyChanges(prior, next.files)
  if (!delta.length) return []

  const destInodes = new Set<string>()
  for (const d of delta) {
    const dest = join(root, d.path)
    const st = lstatSync(dest, { bigint: true, throwIfNoEntry: false })
    check(d.old ? st?.isFile() : !st, 'Destination conflict: ' + d.path)
    if (d.old && st) destInodes.add(st.dev + '-' + st.ino)
    for (let parent = dirname(dest); parent !== root; parent = dirname(parent)) {
      check(parent.startsWith(root + sep), 'Invalid parent')
      const info = lstatSync(parent, { throwIfNoEntry: false })
      check(!info || info.isDirectory(), 'Parent conflict: ' + d.path)
    }
  }
  if (destInodes.size > 0) {
    const openPre = checkOpenInodeHandles(destInodes, { writeOnly: true })
    check(
      openPre.ok,
      'APPLY_CONFLICT: cannot verify open file handles before apply: ' +
        (openPre.ok ? '' : openPre.reason),
    )
    check(
      openPre.handles.length === 0,
      'APPLY_CONFLICT: destination file has an open writable handle (pid ' +
        openPre.handles[0]?.pid +
        '); refusing to overwrite',
    )
  }

  validate()
  const txId = id()
  const txRoot = privateDir(join(state, 'apply-backups'))
  const txDir = privateDir(join(txRoot, txId))
  const durableOrigRoot = privateDir(join(txDir, 'orig'))

  const entries: ApplyFileJournalEntry[] = delta.map((d) => {
    const dest = join(root, d.path)
    return {
      path: d.path,
      dest,
      tmp: d.file ? join(dirname(dest), '.omen-new-' + id()) : null,
      bak: d.old ? join(dirname(dest), '.omen-old-' + id()) : null,
      durableOrig: d.old ? join(durableOrigRoot, d.path) : null,
      oldDigest: d.old?.digest ?? null,
      oldMode: d.old?.mode ?? null,
      oldInode: null,
      oldSize: null,
      oldCtimeNs: null,
      oldMtimeNs: null,
      newDigest: d.file?.digest ?? null,
      newMode: d.file?.mode ?? null,
      tmpInode: null,
      step: 'pending',
    }
  })

  const tx: ApplyTxRecord = {
    id: txId,
    ...(opts.taskId ? { taskId: opts.taskId } : {}),
    origin: root,
    originIdentity: w.originIdentity,
    copyPath: w.path,
    state: 'prepared',
    durableBackupDir: durableOrigRoot,
    createdDirs: [],
    entries,
    updated: Date.now(),
  }

  const logFd = openSync(
    join(txDir, 'progress.ndjson'),
    constants.O_CREAT | constants.O_APPEND | constants.O_WRONLY,
    0o600,
  )
  try {
    // Write immutable manifest ONCE (O(N)) and tiny phase summary.
    atomic(join(txDir, 'manifest.json'), JSON.stringify(tx))
    writeSummaryJson(txDir, tx)

    // Phase 1 (`originals_backed_up`): Back up ALL original files durably AND stage ALL new temp
    // files BEFORE moving a single real file in `origin`!
    try {
      for (let i = 0; i < delta.length; i++) {
        const d = delta[i]
        const e = entries[i]
        const missing: string[] = []
        for (let p = dirname(e.dest); p !== root && !existsSync(p); p = dirname(p))
          missing.unshift(p)
        for (const p of missing) {
          mkdirSync(p, { mode: 0o700 })
          tx.createdDirs.push(p)
          appendProgressLine(logFd, { d: p })
        }
        check(realpathSync(dirname(e.dest)) === dirname(e.dest), 'Destination changed')
        if (d.old && e.durableOrig) {
          const st = lstatSync(e.dest, { bigint: true })
          check(
            st.isFile() &&
              !st.isSymbolicLink() &&
              (Number(st.mode) & 0o777) === d.old.mode &&
              hash(regular(e.dest)) === d.old.digest,
            'Destination changed before backup',
          )
          e.oldInode = st.dev + '-' + st.ino
          e.oldSize = st.size.toString()
          e.oldCtimeNs = st.ctimeNs.toString()
          e.oldMtimeNs = st.mtimeNs.toString()
          duplicate(e.dest, e.durableOrig, d.old)
          const durFd = openSync(e.durableOrig, constants.O_RDONLY | constants.O_NOFOLLOW)
          try {
            fsyncSync(durFd)
          } finally {
            closeSync(durFd)
          }
        }
        if (d.file && e.tmp) {
          duplicate(join(w.path, d.path), e.tmp, d.file)
          const tmpFd = openSync(e.tmp, constants.O_RDONLY | constants.O_NOFOLLOW)
          try {
            fsyncSync(tmpFd)
          } finally {
            closeSync(tmpFd)
          }
          const tSt = lstatSync(e.tmp, { bigint: true })
          e.tmpInode = tSt.dev + '-' + tSt.ino
          e.tmpSize = tSt.size.toString()
          e.tmpMtimeNs = tSt.mtimeNs.toString()
        }
      }
      // Rewrite manifest ONCE with all pre-install inodes & tmpInodes locked in before any origin rename!
      tx.state = 'originals_backed_up'
      tx.updated = Date.now()
      atomic(join(txDir, 'manifest.json'), JSON.stringify(tx))
      appendProgressLine(logFd, { s: 'originals_backed_up' })
      writeSummaryJson(txDir, tx)

      // Phase 2 (`installing`): Compact O(1) progress line per file step (`backed_up -> install_intent -> installed`)!
      tx.state = 'installing'
      tx.updated = Date.now()
      appendProgressLine(logFd, { s: 'installing' })
      writeSummaryJson(txDir, tx)

      for (let i = 0; i < delta.length; i++) {
        const d = delta[i]
        const e = entries[i]
        if (d.old && e.bak) {
          renameSync(e.dest, e.bak)
          const priorStat = lstatSync(e.bak, { bigint: true })
          e.oldInode = priorStat.dev + '-' + priorStat.ino
          e.oldSize = priorStat.size.toString()
          e.oldCtimeNs = priorStat.ctimeNs.toString()
          e.oldMtimeNs = priorStat.mtimeNs.toString()
          e.step = 'backed_up'
          appendProgressLine(logFd, {
            i,
            st: 'backed_up',
            oldInode: e.oldInode,
            oldSize: e.oldSize,
            oldCtimeNs: e.oldCtimeNs,
            oldMtimeNs: e.oldMtimeNs,
          })
          check(
            priorStat.isFile() &&
              (Number(priorStat.mode) & 0o777) === d.old.mode &&
              hash(regular(e.bak)) === d.old.digest,
            'Destination changed during apply',
          )
        }
        if (d.file && e.tmp) {
          e.step = 'install_intent'
          appendProgressLine(logFd, {
            i,
            st: 'install_intent',
            tmpInode: e.tmpInode,
            tmpSize: e.tmpSize,
            tmpMtimeNs: e.tmpMtimeNs,
          })
          linkSync(e.tmp, e.dest)
          e.step = 'installed'
          appendProgressLine(logFd, { i, st: 'installed' })
        }
      }
      tx.state = 'installed'
      tx.updated = Date.now()
      appendProgressLine(logFd, { s: 'installed' })
      writeSummaryJson(txDir, tx)
    } catch (applyErr) {
      tx.error = String(applyErr)
      const rb = rollbackApplyTx(tx, txDir, logFd)
      if (!rb.clean) {
        throw Error(
          'APPLY_CONFLICT: rollback incomplete after apply error (' +
            String(applyErr) +
            '); preserved conflicting files: ' +
            rb.conflicts.map((c) => c.preserved).join(', '),
        )
      }
      throw applyErr
    }

    // Phase 3: Post-install verification of BOTH old backups AND newly installed destinations!
    const checkInodes = new Set<string>()
    for (const e of entries) {
      if (e.oldInode) checkInodes.add(e.oldInode)
      if (e.tmpInode) checkInodes.add(e.tmpInode)
      if (e.tmp && existsSync(e.tmp)) {
        const tSt = lstatSync(e.tmp, { bigint: true, throwIfNoEntry: false })
        if (tSt?.isFile() && !tSt.isSymbolicLink()) checkInodes.add(tSt.dev + '-' + tSt.ino)
      }
      if (e.newDigest) {
        const st = lstatSync(e.dest, { bigint: true, throwIfNoEntry: false })
        if (st?.isFile()) checkInodes.add(st.dev + '-' + st.ino)
      }
    }
    const openPost =
      checkInodes.size > 0
        ? checkOpenInodeHandles(checkInodes, { writeOnly: true })
        : ({ ok: true, handles: [] } as const)
    const openInodeSet = new Set(openPost.ok ? openPost.handles.map((h) => h.identity) : [])
    const conflicts: { path: string; dest: string; preserved: string; reason: string }[] = []

    for (const e of entries) {
      if (!e.bak || !e.oldDigest) continue
      let reason: string | undefined
      if (!openPost.ok) {
        reason = 'cannot verify open handles after install: ' + openPost.reason
      } else if (e.oldInode && openInodeSet.has(e.oldInode)) {
        reason = 'open writable file descriptor still references original backup inode'
      } else {
        const postStat = lstatSync(e.bak, { bigint: true, throwIfNoEntry: false })
        if (
          !postStat ||
          !postStat.isFile() ||
          postStat.dev + '-' + postStat.ino !== e.oldInode ||
          postStat.size.toString() !== e.oldSize ||
          postStat.ctimeNs.toString() !== e.oldCtimeNs ||
          postStat.mtimeNs.toString() !== e.oldMtimeNs ||
          hash(regular(e.bak)) !== e.oldDigest
        ) {
          reason = 'original backup inode was concurrently modified after install'
        }
      }
      if (reason) {
        const preserved = e.dest + '.omen-conflict-' + txId.slice(0, 8)
        try {
          if (existsSync(e.bak) && !existsSync(preserved)) {
            renameSync(e.bak, preserved)
            conflicts.push({ path: e.path, dest: e.dest, preserved, reason })
          } else {
            conflicts.push({ path: e.path, dest: e.dest, preserved: e.bak, reason })
          }
        } catch {
          conflicts.push({ path: e.path, dest: e.dest, preserved: e.bak, reason })
        }
      }
    }

    for (const e of entries) {
      const st = lstatSync(e.dest, { bigint: true, throwIfNoEntry: false })
      if (e.newDigest) {
        const destId = st ? st.dev + '-' + st.ino : ''
        if (
          !openPost.ok ||
          !st ||
          !st.isFile() ||
          st.isSymbolicLink() ||
          (Number(st.mode) & 0o777) !== e.newMode ||
          (e.tmpInode && destId !== e.tmpInode) ||
          openInodeSet.has(destId) ||
          hash(regular(e.dest)) !== e.newDigest
        ) {
          let preserved = e.dest
          if (e.bak && existsSync(e.bak)) {
            const bakTarget = e.dest + '.omen-conflict-' + txId.slice(0, 8)
            try {
              if (!existsSync(bakTarget)) {
                renameSync(e.bak, bakTarget)
                preserved = bakTarget
              } else {
                preserved = e.bak
              }
            } catch {
              preserved = e.bak
            }
          }
          conflicts.push({
            path: e.path,
            dest: e.dest,
            preserved,
            reason: 'installed destination was concurrently modified or held open before commit',
          })
        }
      } else if (st) {
        conflicts.push({
          path: e.path,
          dest: e.dest,
          preserved: e.dest,
          reason: 'deleted destination reappeared before commit',
        })
      }
    }

    if (conflicts.length > 0) {
      for (const e of entries) {
        if (e.bak && existsSync(e.bak)) {
          const bakTarget = e.dest + '.omen-conflict-' + txId.slice(0, 8)
          try {
            if (!existsSync(bakTarget)) renameSync(e.bak, bakTarget)
          } catch {}
        }
        // P1-01: NEVER unconditionally unlink `e.tmp` — strictly verify identity, digest & open FDs!
        if (e.tmp && existsSync(e.tmp)) {
          const tmpCheck = verifyTmpMatchesStagedStrict(e, openInodeSet, openPost.ok)
          if (tmpCheck.ok) {
            try {
              unlinkSync(e.tmp)
            } catch {}
          } else {
            const preserved = preserveConflictFile(e.tmp, e.dest, txId)
            conflicts.push({
              path: e.path,
              dest: e.dest,
              preserved,
              reason: 'staged temp modified or held open during conflict handling: ' + tmpCheck.reason,
            })
          }
        }
      }
      tx.state = 'conflict'
      tx.conflicts = conflicts
      tx.updated = Date.now()
      appendProgressLine(logFd, { s: 'conflict' })
      writeSummaryJson(txDir, tx)
      throw Error(
        'APPLY_CONFLICT: concurrent modification or open writable handle detected on [' +
          conflicts.map((c) => c.path).join(', ') +
          ']; both versions preserved (' +
          conflicts.map((c) => c.preserved).join(', ') +
          ')',
      )
    }

    // P0-04, P1-01 & P1-03: `committed -> cleaning -> files_finalized -> applied_event_recorded -> completed`!
    // Unifies ALL `.omen-old-*` AND `.omen-new-*` cleanup into `cleaning` with strict physical checks!
    tx.committedDisk = true
    tx.state = 'committed'
    tx.updated = Date.now()
    appendProgressLine(logFd, { s: 'committed' })
    writeSummaryJson(txDir, tx)

    tx.state = 'cleaning'
    tx.updated = Date.now()
    appendProgressLine(logFd, { s: 'cleaning' })
    writeSummaryJson(txDir, tx)

    const cleanInodes = new Set<string>()
    for (const e of entries) {
      if (e.oldInode) cleanInodes.add(e.oldInode)
      if (e.tmpInode) cleanInodes.add(e.tmpInode)
      for (const p of [e.bak, e.tmp]) {
        if (!p || !existsSync(p)) continue
        const st = lstatSync(p, { bigint: true, throwIfNoEntry: false })
        if (st?.isFile() && !st.isSymbolicLink()) cleanInodes.add(st.dev + '-' + st.ino)
      }
    }
    const openClean =
      cleanInodes.size > 0
        ? checkOpenInodeHandles(cleanInodes, { writeOnly: true })
        : ({ ok: true, handles: [] } as const)
    const openCleanSet = new Set(openClean.ok ? openClean.handles.map((h) => h.identity) : [])
    const postCleanConflicts: { path: string; dest: string; preserved: string; reason: string }[] = []
    for (const e of entries) {
      if (e.bak && existsSync(e.bak)) {
        const bakCheck = verifyBakMatchesOriginalStrict(e, openCleanSet, openClean.ok)
        if (bakCheck.ok) {
          unlinkSync(e.bak)
        } else {
          const preserved = preserveConflictFile(e.bak, e.dest, txId)
          postCleanConflicts.push({
            path: e.path,
            dest: e.dest,
            preserved,
            reason: 'post-commit modification or open handle on backup: ' + bakCheck.reason,
          })
        }
      }
      if (e.tmp && existsSync(e.tmp)) {
        const tmpCheck = verifyTmpMatchesStagedStrict(e, openCleanSet, openClean.ok)
        if (tmpCheck.ok) {
          unlinkSync(e.tmp)
        } else {
          const preserved = preserveConflictFile(e.tmp, e.dest, txId)
          postCleanConflicts.push({
            path: e.path,
            dest: e.dest,
            preserved,
            reason: 'post-commit modification or open handle on staged temp: ' + tmpCheck.reason,
          })
        }
      }
    }
    if (postCleanConflicts.length > 0) {
      if (opts.db && opts.taskId) {
        try {
          ensureCopyAppliedEventRecorded(opts.db, opts.taskId, delta.length)
        } catch {}
      }
      tx.state = 'conflict'
      tx.conflicts = postCleanConflicts
      tx.updated = Date.now()
      appendProgressLine(logFd, { s: 'conflict' })
      writeSummaryJson(txDir, tx)
      throw Error(
        'APPLY_CONFLICT: post-commit backup or temp modification detected on [' +
          postCleanConflicts.map((c) => c.path).join(', ') +
          ']; preserved (' +
          postCleanConflicts.map((c) => c.preserved).join(', ') +
          ')',
      )
    }

    tx.state = 'files_finalized'
    tx.updated = Date.now()
    appendProgressLine(logFd, { s: 'files_finalized' })
    writeSummaryJson(txDir, tx)

    if (opts.db && opts.taskId) {
      // Throws on DB error -> leaves `files_finalized` retryable for `recoverCopyApplies(db)`!
      ensureCopyAppliedEventRecorded(opts.db, opts.taskId, delta.length)
      tx.state = 'applied_event_recorded'
      tx.updated = Date.now()
      appendProgressLine(logFd, { s: 'applied_event_recorded' })
      writeSummaryJson(txDir, tx)
    }

    tx.state = 'completed'
    tx.updated = Date.now()
    appendProgressLine(logFd, { s: 'completed' })
    writeSummaryJson(txDir, tx)
    return delta.map((x) => x.path)
  } finally {
    closeSync(logFd)
  }
}
