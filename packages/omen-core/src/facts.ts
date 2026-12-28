import {
  accessSync,
  closeSync,
  constants,
  existsSync,
  fstatSync,
  lstatSync,
  openSync,
  readSync,
  realpathSync,
  statSync,
} from 'node:fs'
import { dirname, isAbsolute, join, resolve } from 'node:path'
import { homedir } from 'node:os'
import { check, hash, stable } from './paths.js'
import { isTransientFsError, OperationalFsError } from './profiles.js'
import { gitProjectionIdentity, writerKind, type GitProjectionIdentity } from './git-capability.js'
import { inside, toolRoot } from './project.js'
import { projectTools } from './toolchain.js'
import {
  validateCopyBaselineVerifyManifest,
  type ValidatedCopyBaselineSnapshot,
} from './copy.js'
import type { Repo, RepoFacts, WorkspaceLease } from './types.js'

const LEGACY_INTEGRITY = '@integrity'
const NPM_DEFAULT_TEST_STUB = /error:\s*no test specified/i

export function normalizeVerify(verify?: string[]): string[] {
  if (!verify?.length) return []
  if (verify.length === 1 && verify[0] === LEGACY_INTEGRITY) return []
  return verify.filter((v) => v !== LEGACY_INTEGRITY)
}

export function detectDeps(root: string): string[] {
  const found: string[] = []
  for (const k of ['.venv', 'venv', 'node_modules']) {
    const full = join(root, k)
    try {
      if (realpathSync(full) === full) found.push(k)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') continue
      throw e
    }
  }
  return found
}

export function detectToolDirs(root: string): string[] {
  const found: string[] = []
  for (const variable of ['VIRTUAL_ENV', 'CONDA_PREFIX', 'NVM_BIN'] as const) {
    const d = process.env[variable]
    if (!d) continue
    if (!existsOrThrowTransient(d)) continue
    let candidate: string
    try {
      candidate = realpathSync(variable === 'NVM_BIN' ? dirname(d) : d)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') continue
      if (isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient filesystem error resolving ' + variable + ': ' + (e?.message ?? String(e)),
          e?.code,
        )
      }
      continue
    }
    if (
      inside(root, candidate) ||
      inside(candidate, root) ||
      inside(candidate, join(homedir(), '.local/bin'))
    )
      continue
    const marker = { VIRTUAL_ENV: 'pyvenv.cfg', CONDA_PREFIX: 'conda-meta', NVM_BIN: 'bin/node' }[
      variable
    ]
    if (existsOrThrowTransient(join(candidate, marker))) found.push(toolRoot(candidate))
  }
  return found
}

function existsOrThrowTransient(p: string): boolean {
  try {
    lstatSync(p)
    return true
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') return false
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient filesystem error checking ' + p + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    return false
  }
}

type VerifyManifestSnapshot = {
  packageJson: { ok: true; text: string } | { ok: false; unsupported: boolean }
  pnpmLock: boolean
  yarnLock: boolean
  cargoToml: boolean
  goMod: boolean
  pytestIni: boolean
  pyprojectToml: boolean
  tests: boolean
  sig: string
}

// R36 P1-01: Single bounded manifest snapshot shared by BOTH `detectVerify()` AND
// `computeVerifyDiscoverySig()` so verification discovery and its discovery signature ALWAYS
// describe the exact same filesystem state (eliminating TOCTOU and short-read divergence)!
function snapshotVerifyManifests(root: string): VerifyManifestSnapshot {
  let packageJson: { ok: true; text: string } | { ok: false; unsupported: boolean } = {
    ok: false,
    unsupported: false,
  }
  const present: Record<string, boolean> = {}
  const markerTags = [
    'package.json',
    'pnpm-lock.yaml',
    'yarn.lock',
    'Cargo.toml',
    'go.mod',
    'pytest.ini',
    'pyproject.toml',
    'tests',
  ].map((f) => {
    const full = join(root, f)
    try {
      const st = lstatSync(full, { bigint: true })
      present[f] = true
      if (st.isFile()) {
        if (f === 'package.json') {
          packageJson = readSmallRegularFileSync(full, 1024 * 1024, { throwTransient: true })
          return f + '=file:' + (packageJson.ok ? hash(packageJson.text) : 'unsupported')
        }
        return `${f}=file:${st.size}`
      }
      if (st.isDirectory()) return `${f}=dir`
      return `${f}=other`
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') {
        present[f] = false
        return `${f}=missing`
      }
      if (isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient filesystem error inspecting ' + full + ': ' + (e?.message ?? String(e)),
          e?.code,
        )
      }
      present[f] = false
      return `${f}=missing`
    }
  })
  return {
    packageJson,
    pnpmLock: Boolean(present['pnpm-lock.yaml']),
    yarnLock: Boolean(present['yarn.lock']),
    cargoToml: Boolean(present['Cargo.toml']),
    goMod: Boolean(present['go.mod']),
    pytestIni: Boolean(present['pytest.ini']),
    pyprojectToml: Boolean(present['pyproject.toml']),
    tests: Boolean(present['tests']),
    sig: hash(stable(markerTags)),
  }
}

function detectVerifyFromSnapshot(
  snap: VerifyManifestSnapshot,
  root: string,
  kindOverride?: 'git' | 'copy',
): {
  verify: string[]
  verifyKind: 'command' | 'integrity'
} {
  if (snap.packageJson.ok) {
    try {
      const pkg = JSON.parse(snap.packageJson.text)
      const testScript = typeof pkg.scripts?.test === 'string' ? pkg.scripts.test : ''
      if (testScript && !NPM_DEFAULT_TEST_STUB.test(testScript)) {
        return {
          verifyKind: 'command',
          verify: [snap.pnpmLock ? 'pnpm' : snap.yarnLock ? 'yarn' : 'npm', 'test'],
        }
      }
    } catch {}
  }
  if (snap.cargoToml) return { verifyKind: 'command', verify: ['cargo', 'test', '--offline'] }
  if (snap.goMod) return { verifyKind: 'command', verify: ['go', 'test', './...'] }
  if (snap.pytestIni || (snap.pyprojectToml && snap.tests))
    return { verifyKind: 'command', verify: ['python3', '-m', 'pytest', '-q'] }
  return (kindOverride ?? writerKind(root)) === 'copy'
    ? { verifyKind: 'integrity', verify: [] }
    : { verifyKind: 'command', verify: ['git', 'diff', '--check', 'HEAD'] }
}

export function detectVerify(
  root: string,
  kindOverride?: 'git' | 'copy',
): {
  verify: string[]
  verifyKind: 'command' | 'integrity'
} {
  return detectVerifyFromSnapshot(snapshotVerifyManifests(root), root, kindOverride)
}

const SHELL_META = /[;&|`$<>()\n\r\0]/
const SAFE_JS_TEST_FILE = /^[A-Za-z0-9_][A-Za-z0-9_./-]*\.(?:test|spec)\.[cm]?[jt]sx?$/
const SAFE_PYTEST_TARGET =
  /^(?:[A-Za-z0-9_][A-Za-z0-9_./-]*\.py(?:::[A-Za-z0-9_.\[\]-]+)?|tests(?:\/[A-Za-z0-9_.-]+)*)$/
const SAFE_GO_PKG = /^\.\/[A-Za-z0-9_.-]+(?:\/[A-Za-z0-9_.-]+)*(?:\/\.\.\.)?$/
const SAFE_CARGO_NAME = /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/

export function tokenizeSafeArgv(raw: string): string[] | undefined {
  const trimmed = raw.trim()
  if (!trimmed || SHELL_META.test(trimmed)) return undefined
  const out: string[] = []
  let cur = '',
    quote: "'" | '"' | null = null
  for (let i = 0; i < trimmed.length; i++) {
    const ch = trimmed[i]
    if (quote) {
      if (ch === quote) quote = null
      else if (ch === '\\' && quote === '"' && i + 1 < trimmed.length) cur += trimmed[++i]
      else cur += ch
    } else if (ch === "'" || ch === '"') {
      quote = ch
    } else if (/\s/.test(ch)) {
      if (cur) {
        out.push(cur)
        cur = ''
      }
    } else {
      cur += ch
    }
  }
  if (quote) return undefined
  if (cur) out.push(cur)
  return out.length ? out : undefined
}

function noTraversal(tok: string): boolean {
  return !tok.startsWith('/') && !tok.startsWith('-') && !/(^|\/)\.\.(\/|$)/.test(tok)
}

// Strict allowlist-only test target narrowing. Never permits arbitrary runner flags
// such as --help, --collect-only, --no-run, or -list=. Unsupported commands or
// flag-bearing inputs return undefined so the full trusted repoVerify runs instead.
export function resolveScopedVerify(repoVerify: string[], nodeVerify?: string): string[] | undefined {
  if (!nodeVerify || !repoVerify.length) return undefined
  const tokens = tokenizeSafeArgv(nodeVerify)
  if (!tokens || !tokens.length) return undefined

  // 1. npm/pnpm/yarn test -- <test-file>... (strictly relative *.test.* / *.spec.* files, zero flags)
  if (
    repoVerify.length === 2 &&
    ['npm', 'pnpm', 'yarn'].includes(repoVerify[0]) &&
    repoVerify[1] === 'test'
  ) {
    if (tokens.length < 4 || tokens[0] !== repoVerify[0] || tokens[1] !== 'test' || tokens[2] !== '--')
      return undefined
    const files = tokens.slice(3)
    if (files.every((f) => noTraversal(f) && SAFE_JS_TEST_FILE.test(f)))
      return [repoVerify[0], 'test', '--', ...files]
    return undefined
  }

  // 2. python3 -m pytest -q <target>... (strictly relative *.py[::nodeid] or tests/... dirs, zero flags)
  if (
    repoVerify.length === 4 &&
    repoVerify[0] === 'python3' &&
    repoVerify[1] === '-m' &&
    repoVerify[2] === 'pytest' &&
    repoVerify[3] === '-q'
  ) {
    if (
      tokens.length < 5 ||
      !repoVerify.every((t, i) => tokens[i] === t)
    )
      return undefined
    const targets = tokens.slice(4)
    if (targets.every((t) => noTraversal(t) && SAFE_PYTEST_TARGET.test(t)))
      return [...repoVerify, ...targets]
    return undefined
  }

  // 3. go test ./... -> go test ./pkg/... (strictly relative Go package paths, zero flags)
  if (
    repoVerify.length === 3 &&
    repoVerify[0] === 'go' &&
    repoVerify[1] === 'test' &&
    repoVerify[2] === './...'
  ) {
    if (tokens.length < 3 || tokens[0] !== 'go' || tokens[1] !== 'test') return undefined
    const pkgs = tokens.slice(2)
    if (pkgs.every((p) => noTraversal(p) && SAFE_GO_PKG.test(p)))
      return ['go', 'test', ...pkgs]
    return undefined
  }

  // 4. cargo test --offline -> cargo test --offline (--test NAME | -p CRATE) (zero --no-run / --list)
  if (
    repoVerify.length === 3 &&
    repoVerify[0] === 'cargo' &&
    repoVerify[1] === 'test' &&
    repoVerify[2] === '--offline'
  ) {
    if (tokens.length !== 5 || !repoVerify.every((t, i) => tokens[i] === t)) return undefined
    if ((tokens[3] === '--test' || tokens[3] === '-p') && SAFE_CARGO_NAME.test(tokens[4]))
      return [...repoVerify, tokens[3], tokens[4]]
    return undefined
  }

  return undefined
}

function pathIdentity(p: string): string {
  try {
    const real = realpathSync(p)
    const st = statSync(real, { bigint: true })
    return `${real}:${st.dev}-${st.ino}-${st.ctimeNs}-${st.mtimeNs}`
  } catch {
    return 'missing'
  }
}

function projectedToolIdentities(root: string): string[] {
  const args = projectTools(root)
  const out: string[] = []
  for (let i = 0; i + 2 < args.length; i += 3) {
    const flag = args[i]
    const src = args[i + 1]
    const dest = args[i + 2]
    let idStr = 'missing'
    try {
      const st = statSync(src, { bigint: true })
      idStr = `${st.dev}-${st.ino}-${st.size}-${st.mtimeNs}`
    } catch {}
    out.push(`${flag}:${src}->${dest}:${idStr}`)
  }
  return out.sort()
}

export function computeEnvFingerprint(
  repoPath: string,
  deps: string[],
  toolDirs: string[],
  inspectRoot = repoPath,
  gitProjectionOverride?: GitProjectionIdentity,
): string {
  const depIdentities = [...deps].sort().map((d) => d + '=' + pathIdentity(join(repoPath, d)))
  const toolDirectoryIdentities = [...toolDirs].sort().map((t) => t + '=' + pathIdentity(t))
  const projectedTools = projectedToolIdentities(inspectRoot)
  const gitProjection = gitProjectionOverride ?? gitProjectionIdentity(inspectRoot)
  return hash(
    stable({
      depIdentities,
      toolDirectoryIdentities,
      projectedTools,
      gitProjection,
    }),
  )
}

// R32 P1-04 & R36 P1-01: Bounded, nonblocking, descriptor-validated regular-file reader that loops
// to EOF and rejects concurrent truncation/growth (preventing short-read divergence between
// verification discovery and signature computation).
function readSmallRegularFileSync(
  p: string,
  maxBytes = 4096,
  opts?: { throwTransient?: boolean },
): { ok: true; text: string } | { ok: false; unsupported: boolean } {
  let fd: number | undefined
  try {
    const flags =
      constants.O_RDONLY |
      (constants.O_NONBLOCK ?? 0) |
      (constants.O_NOFOLLOW ?? 0)
    fd = openSync(p, flags)
    const st = fstatSync(fd)
    if (!st.isFile() || st.size > maxBytes) return { ok: false, unsupported: true }
    const chunks: Buffer[] = []
    let total = 0
    const chunkSize = Math.min(65536, Math.max(4096, st.size + 1))
    const tmp = Buffer.allocUnsafe(chunkSize)
    for (;;) {
      const n = readSync(fd, tmp, 0, tmp.length, null)
      if (n === 0) break
      total += n
      // R37 P2-08: Reject ANY concurrent growth beyond initial `st.size` (even if crossing
      // `maxBytes`!), preserving transient classification when `throwTransient` is enabled!
      if (total > st.size || total > maxBytes) {
        if (opts?.throwTransient) {
          throw new OperationalFsError('Concurrent file growth while reading ' + p, 'EAGAIN')
        }
        return { ok: false, unsupported: true }
      }
      chunks.push(Buffer.from(tmp.subarray(0, n)))
    }
    const stAfter = fstatSync(fd)
    if (total !== st.size || stAfter.size !== st.size) {
      if (opts?.throwTransient) {
        throw new OperationalFsError('Concurrent file size change while reading ' + p, 'EAGAIN')
      }
      return { ok: false, unsupported: true }
    }
    const buf = chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, total)
    return { ok: true, text: buf.toString('utf8').trim() }
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') {
      return { ok: false, unsupported: false }
    }
    if (opts?.throwTransient && isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient filesystem error reading ' + p + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    return { ok: false, unsupported: true }
  } finally {
    if (fd !== undefined) {
      try {
        closeSync(fd)
      } catch {}
    }
  }
}

// R31 P1-03 & R32 P1-04/P2-05/P2-07: Zero-subprocess signature covering EVERY dynamic input to
// read-only `computeEnvFingerprint()` — configured & auto-detected deps, configured & auto-detected
// tool directory identities, projected project tool binaries, and `.git` / `HEAD` / recursive
// symbolic loose refs (depth/cycle bounded) / `packed-refs` / `reftable` state. Returns `null`
// whenever metadata is unsupported (FIFO/symlink/oversized/cyclic/deep symref) or encounters a
// transient FS error so callers bypass cross-tick caching and resolve safely off-thread!
export function computeFastRoEnvSig(repo: Repo): string | null {
  try {
    const deps = [...new Set([...(repo.deps ?? []), ...detectDeps(repo.path)])]
    const toolDirs = [...new Set([...(repo.toolDirs ?? []), ...detectToolDirs(repo.path)])]
    const depIdentities = [...deps].sort().map((d) => d + '=' + pathIdentity(join(repo.path, d)))
    const toolDirectoryIdentities = [...toolDirs].sort().map((t) => t + '=' + pathIdentity(t))
    const projectedTools = projectedToolIdentities(repo.path)
    const dotGit = join(repo.path, '.git')
    const gitProbe: string[] = [pathIdentity(dotGit)]
    const st = lstatSync(dotGit, { bigint: true, throwIfNoEntry: false })
    if (st) {
      gitProbe.push(
        st.isDirectory()
          ? 'dir'
          : st.isFile()
            ? 'file'
            : st.isSymbolicLink()
              ? 'symlink'
              : 'other',
        `${st.dev}-${st.ino}-${st.size}-${st.ctimeNs}-${st.mtimeNs}`,
      )
      let gitDir: string | undefined
      if (st.isDirectory()) {
        gitDir = dotGit
      } else if (st.isFile()) {
        const dotGitRes = readSmallRegularFileSync(dotGit, 4096)
        if (!dotGitRes.ok) {
          if (dotGitRes.unsupported) return null
        } else {
          gitProbe.push(dotGitRes.text)
          if (dotGitRes.text.startsWith('gitdir:')) {
            gitDir = resolve(repo.path, dotGitRes.text.slice(7).trim())
          }
        }
      } else {
        // Symlinked or special `.git` entry -> bypass cross-tick cache and resolve off-thread.
        return null
      }
      if (gitDir) {
        gitProbe.push(pathIdentity(gitDir))
        let commonDir = gitDir
        const commonRes = readSmallRegularFileSync(join(gitDir, 'commondir'), 4096)
        if (commonRes.ok) {
          gitProbe.push(commonRes.text)
          if (commonRes.text) commonDir = resolve(gitDir, commonRes.text)
        } else if (commonRes.unsupported) {
          return null
        }
        gitProbe.push(pathIdentity(commonDir))
        const headPath = join(gitDir, 'HEAD')
        gitProbe.push(pathIdentity(headPath))
        const headRes = readSmallRegularFileSync(headPath, 1024)
        if (headRes.ok) {
          gitProbe.push(headRes.text)
          // R32 P2-05: Follow chained symbolic references iteratively with depth & cycle limits.
          const visitedRefs = new Set<string>()
          let curTarget: string | undefined = headRes.text
          for (let depth = 0; depth < 8 && curTarget?.startsWith('ref:'); depth++) {
            const refName = curTarget.slice(4).trim()
            if (
              !refName ||
              refName.includes('..') ||
              isAbsolute(refName) ||
              visitedRefs.has(refName)
            ) {
              return null
            }
            visitedRefs.add(refName)
            const localRef = join(gitDir, refName)
            const commonRef = join(commonDir, refName)
            gitProbe.push(pathIdentity(localRef), pathIdentity(commonRef))
            let nextTarget: string | undefined
            for (const rf of localRef === commonRef ? [localRef] : [localRef, commonRef]) {
              const rfRes = readSmallRegularFileSync(rf, 512)
              if (rfRes.ok) {
                gitProbe.push(rfRes.text)
                if (nextTarget === undefined) nextTarget = rfRes.text
              } else if (rfRes.unsupported) {
                return null
              }
            }
            curTarget = nextTarget
          }
          if (curTarget?.startsWith('ref:')) return null
        } else if (headRes.unsupported) {
          return null
        }
        gitProbe.push(
          pathIdentity(join(commonDir, 'packed-refs')),
          pathIdentity(join(commonDir, 'reftable', 'tables.list')),
          pathIdentity(join(commonDir, 'config')),
        )
      }
    }
    return hash(
      stable({
        repoPath: repo.path,
        depIdentities,
        toolDirectoryIdentities,
        projectedTools,
        gitProbe,
      }),
    )
  } catch {
    return null
  }
}

// R34 P2-05 & R36 P1-03: Probe resolved executable identity & mode for explicit or bare
// verification commands (matching `preflightVerify()`'s exact search order, including retained
// workspace `inspectRoot` when provided) without spawning any subprocesses.
function probeVerifyExecutable(
  cmd: string,
  repo: Repo,
  toolDirs: string[],
  inspectRoot = repo.path,
): string {
  if (!cmd || cmd === LEGACY_INTEGRITY) return 'none'
  const probeFile = (p: string): string | undefined => {
    try {
      const st = statSync(p, { bigint: true })
      if (!st.isFile()) return undefined
      accessSync(p, constants.X_OK)
      return `${pathIdentity(p)}:${st.mode}`
    } catch {
      return undefined
    }
  }
  if (isAbsolute(cmd)) {
    const target = cmd.startsWith('/work/') ? join(inspectRoot, cmd.slice(6)) : cmd
    return probeFile(target) ?? 'missing'
  }
  if (cmd.includes('/')) {
    const target = resolve(inspectRoot, cmd)
    return inside(inspectRoot, target) ? (probeFile(target) ?? 'missing') : 'outside'
  }
  if (cmd === 'node') return 'node'
  const projected = projectTools(inspectRoot)
  const projectedBin = '/opt/omen-bin/' + cmd
  for (let i = 0; i + 2 < projected.length; i += 3) {
    if (projected[i + 2] === projectedBin) {
      return 'proj:' + (probeFile(projected[i + 1]) ?? pathIdentity(projected[i + 1]))
    }
  }
  const searchDirs: string[] = [
    join(repo.path, '.venv/bin'),
    join(repo.path, 'venv/bin'),
    join(repo.path, 'node_modules/.bin'),
    ...(inspectRoot !== repo.path
      ? [
          join(inspectRoot, '.venv/bin'),
          join(inspectRoot, 'venv/bin'),
          join(inspectRoot, 'node_modules/.bin'),
        ]
      : []),
    ...toolDirs.map((d) => (existsSync(join(d, 'bin')) ? join(d, 'bin') : d)),
    ...(process.platform === 'darwin' ? ['/opt/homebrew/bin'] : []),
    '/usr/local/bin',
    '/usr/bin',
    '/bin',
  ]
  for (const dir of searchDirs) {
    const hit = probeFile(join(dir, cmd))
    if (hit) return hit
  }
  return 'missing'
}

// R33 P1-05, R34 P2-05 & R36 P1-03: Fast zero-subprocess signature for off-thread writer facts
// caching covering all read-only environment inputs, verifier discovery markers on the actual
// inspection root (origin or retained baseline), `.venv/bin` & `node_modules/.bin` directory
// identities, and exact resolved executable identity + mode!
export function computeFastRwEnvSig(
  repo: Repo,
  nodeVerify?: string,
  inspectRootOverride?: string,
): string | null {
  const roSig = computeFastRoEnvSig(repo)
  if (roSig === null) return null
  try {
    const inspectRoot = inspectRootOverride ?? repo.path
    const toolDirs = [...new Set([...(repo.toolDirs ?? []), ...detectToolDirs(repo.path)])]
    const markers = [
      'package.json',
      'pnpm-lock.yaml',
      'yarn.lock',
      'Cargo.toml',
      'go.mod',
      'pytest.ini',
      'pyproject.toml',
      'tests',
      '.venv/bin',
      'venv/bin',
      'node_modules/.bin',
    ].map((f) => f + '=' + pathIdentity(join(inspectRoot, f)))
    const explicitCmd = normalizeVerify(repo.verify)[0]
    const cmdsToProbe = explicitCmd
      ? [explicitCmd]
      : ['npm', 'pnpm', 'yarn', 'cargo', 'go', 'python3', 'git']
    const verifyBins = cmdsToProbe.map(
      (c) => c + '=' + probeVerifyExecutable(c, repo, toolDirs, inspectRoot),
    )
    return hash(
      stable([roSig, inspectRoot, repo.verify ?? [], nodeVerify ?? '', markers, verifyBins]),
    )
  } catch {
    return null
  }
}

// R35 P1-01 & R36 P1-01: Content/metadata signature derived from the exact same bounded manifest
// snapshot used by `detectVerify()`.
export function computeVerifyDiscoverySig(root: string): string {
  return snapshotVerifyManifests(root).sig
}

// R38 P1-04: Derive Copy writer verification facts directly from ONE manifest-validated snapshot
// (ZERO second file opens after `validateCopyBaselineVerifyManifest()`!), preserving explicit
// verification commands and forbidding scoped Copy verification!
export function resolveCopyFactsFromValidatedSnapshot(
  repo: Repo,
  snap: ValidatedCopyBaselineSnapshot,
): RepoFacts {
  const deps = [...new Set([...(repo.deps ?? []), ...detectDeps(repo.path)])]
  const toolDirs = [...new Set([...(repo.toolDirs ?? []), ...detectToolDirs(repo.path)])]
  const envFingerprint = computeEnvFingerprint(repo.path, deps, toolDirs, snap.baseDir)
  const explicit = normalizeVerify(repo.verify)
  const base = explicit.length
    ? { verify: explicit, verifyKind: 'command' as const }
    : detectVerifyFromSnapshot(
        {
          packageJson: snap.packageJson,
          pnpmLock: snap.pnpmLock,
          yarnLock: snap.yarnLock,
          cargoToml: snap.cargoToml,
          goMod: snap.goMod,
          pytestIni: snap.pytestIni,
          pyprojectToml: snap.pyprojectToml,
          tests: snap.tests,
          sig: snap.verifyDiscoverySig,
        },
        snap.baseDir,
        'copy',
      )
  return {
    writerKind: 'copy',
    deps,
    toolDirs,
    verify: base.verify,
    verifyKind: base.verifyKind,
    verifyExplicit: explicit.length > 0,
    verifyDiscoverySig: snap.verifyDiscoverySig,
    envFingerprint,
  }
}

export function resolveCopyBaselineFacts(
  repo: Repo,
  copyWorkPath: string,
  expectedLease?: WorkspaceLease,
): RepoFacts {
  const snap = validateCopyBaselineVerifyManifest(copyWorkPath, repo.path, expectedLease)
  return resolveCopyFactsFromValidatedSnapshot(repo, snap)
}

export function resolveFacts(
  repo: Repo,
  writer: boolean,
  nodeVerify?: string,
  rootOverride?: string,
  kindOverride?: 'git' | 'copy',
): RepoFacts {
  const inspectRoot = rootOverride ?? repo.path
  const deps = [...new Set([...(repo.deps ?? []), ...detectDeps(repo.path)])]
  const toolDirs = [...new Set([...(repo.toolDirs ?? []), ...detectToolDirs(repo.path)])]
  const envFingerprint = computeEnvFingerprint(repo.path, deps, toolDirs, inspectRoot)
  if (!writer) {
    return { deps, toolDirs, verify: [], verifyKind: 'integrity', envFingerprint }
  }
  const kind = kindOverride ?? (rootOverride ? 'git' : writerKind(repo.path))
  const explicit = normalizeVerify(repo.verify)
  const manifestSnap = snapshotVerifyManifests(inspectRoot)
  const base = explicit.length
    ? { verify: explicit, verifyKind: 'command' as const }
    : detectVerifyFromSnapshot(manifestSnap, inspectRoot, kind)
  // Scoped narrowing is only permitted for Git Writers (where `omen integrate` runs full repo verification).
  // Copy Writers always run full verification before succeeding so `omen apply` never applies partially verified code.
  const scopedVerify =
    kind === 'git' && base.verifyKind === 'command'
      ? resolveScopedVerify(base.verify, nodeVerify)
      : undefined
  return {
    writerKind: kind,
    deps,
    toolDirs,
    verify: base.verify,
    verifyKind: base.verifyKind,
    ...(scopedVerify ? { scopedVerify } : {}),
    verifyExplicit: explicit.length > 0,
    verifyDiscoverySig: manifestSnap.sig,
    envFingerprint,
  }
}

function isExecutable(p: string): boolean {
  try {
    const st = statSync(p)
    if (!st.isFile()) return false
    accessSync(p, constants.X_OK)
    return true
  } catch (e: any) {
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient filesystem error checking executable ' + p + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    return false
  }
}

export function preflightVerify(facts: RepoFacts, repo: Repo, rootOverride?: string): void {
  if (facts.verifyKind !== 'command') return
  const inspectRoot = rootOverride ?? repo.path
  const cmd = (facts.scopedVerify ?? facts.verify)[0]
  check(cmd && cmd !== LEGACY_INTEGRITY, 'VERIFY_UNAVAILABLE: missing verification command')
  if (isAbsolute(cmd)) {
    const hostTarget = cmd.startsWith('/work/') ? join(inspectRoot, cmd.slice(6)) : cmd
    check(
      isExecutable(hostTarget),
      'VERIFY_UNAVAILABLE: verification executable not found: ' + cmd,
    )
    return
  }
  if (cmd.includes('/')) {
    const hostTarget = resolve(inspectRoot, cmd)
    check(
      inside(inspectRoot, hostTarget) && isExecutable(hostTarget),
      'VERIFY_UNAVAILABLE: relative verification script not executable: ' + cmd,
    )
    return
  }
  if (cmd === 'node') return
  const projected = projectTools(inspectRoot)
  const projectedBin = '/opt/omen-bin/' + cmd
  for (let i = 0; i < projected.length; i++) {
    if (projected[i] === projectedBin) return
  }
  const searchDirs: string[] = [
    join(repo.path, '.venv/bin'),
    join(repo.path, 'venv/bin'),
    join(repo.path, 'node_modules/.bin'),
    ...(inspectRoot !== repo.path
      ? [
          join(inspectRoot, '.venv/bin'),
          join(inspectRoot, 'venv/bin'),
          join(inspectRoot, 'node_modules/.bin'),
        ]
      : []),
    ...facts.toolDirs.map((d) => (existsOrThrowTransient(join(d, 'bin')) ? join(d, 'bin') : d)),
    ...(process.platform === 'darwin' ? ['/opt/homebrew/bin'] : []),
    '/usr/local/bin',
    '/usr/bin',
    '/bin',
  ]
  for (const dir of searchDirs) {
    if (isExecutable(join(dir, cmd))) return
  }
  throw Error(
    'VERIFY_UNAVAILABLE: verification command "' +
      cmd +
      '" cannot be resolved in sandbox PATH. Register its directory with --tool-dir or configure --verify.',
  )
}
