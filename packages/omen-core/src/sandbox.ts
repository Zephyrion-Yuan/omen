import {
  accessSync,
  closeSync,
  constants,
  existsSync,
  fstatSync,
  openSync,
  realpathSync,
  lstatSync,
  readFileSync,
  readlinkSync,
  createWriteStream,
  appendFileSync,
  type WriteStream,
} from 'node:fs'
import { rename, unlink } from 'node:fs/promises'
import { basename, dirname, join, relative, resolve, sep } from 'node:path'
import { createRequire } from 'node:module'
import { fileURLToPath } from 'node:url'
import { spawn, spawnSync } from 'node:child_process'
import { createInterface } from 'node:readline'
import { childEnv, terminal } from './network.js'
import { registerVerifierPid, unregisterVerifierPid } from './resources.js'
import {
  isTransientFsError,
  isTransientGitSubprocessError,
  OperationalFsError,
  profileHome,
  projectProfile,
  type Projection,
  type Identity,
  type Scope,
} from './profiles.js'
import {
  inspectProviderEgress,
  startEgressProxy,
  type EgressProxy,
} from './egress-proxy.js'
import { check, dir, err, prepareFailure, privateDir, state } from './paths.js'
import { applyHostAbort } from './pool.js'
import { archivePath } from './sessions.js'
import {
  checkWorktreeAncestorBoundarySync,
  gitView,
  gitViewFromCommit,
  gitState,
  statStamp,
  verifyFrozenReaderViewBinding,
  verifyWorkspace,
  type AncestorKind,
} from './work.js'
import { loadValidatedCopyManifest, readDirStrictUtf8Sync } from './copy.js'
import {
  decodeStrictUtf8Path,
  decodeStrictUtf8Records,
  gitEnv,
  gitProjectionIdentity,
  gitRaw,
  type GitProjectionIdentity,
} from './git-capability.js'
import { projectTools } from './toolchain.js'
import { toolRoot, inside } from './project.js'
import { computeEnvFingerprint, detectDeps, detectToolDirs, resolveFacts } from './facts.js'
import { homedir } from 'node:os'
import { finished } from 'node:stream/promises'
import { startDarwinBox } from './sandbox-darwin.js'
import type { Engine, Job, Outcome } from './types.js'
const dist = dirname(fileURLToPath(import.meta.url))
export function resolveCodexNativeBinary(
  jsEntryPath: string,
  nodePlatform: NodeJS.Platform = process.platform,
  nodeArch: string = process.arch,
): string | undefined {
  const arch = nodeArch === 'arm64' ? 'aarch64' : 'x86_64'
  const isDarwin = nodePlatform === 'darwin'
  const triple = isDarwin ? arch + '-apple-darwin' : arch + '-unknown-linux-musl'
  const pkgPlatform = isDarwin ? 'darwin' : 'linux'
  const pkgName = `@openai/codex-${pkgPlatform}-${nodeArch}`
  const base = resolve(dirname(jsEntryPath), '..')
  const candidates = [
    join(base, 'node_modules', pkgName, 'vendor', triple, 'bin/codex'),
    join(base, 'vendor', triple, 'bin/codex'),
  ]
  try {
    const req = createRequire(jsEntryPath)
    const pkgJson = req.resolve(pkgName + '/package.json')
    candidates.unshift(join(dirname(pkgJson), 'vendor', triple, 'bin/codex'))
  } catch {}
  return candidates.find(existsSync)
}

export function engineBinaryName(eng: Engine): string {
  return eng === 'gemini' ? 'gemini-run-mcp' : eng
}

export function binary(engine: Engine) {
  const name = engineBinaryName(engine)
  const found = process.env.PATH?.split(':')
    .filter((x) => x.startsWith('/'))
    .map((x) => join(x, name))
    .find(existsSync)
  check(found, 'Engine missing: ' + name)
  const path = realpathSync(found)
  if (engine !== 'codex' || !path.endsWith('.js')) return path
  const native = resolveCodexNativeBinary(path)
  check(native, 'Native codex binary unavailable')
  return native
}

const globalProxySupportCache = new Map<string, boolean>()

export function nodeSupportsGlobalProxy(nodeBin: string): boolean {
  let key: string
  try {
    key = realpathSync(nodeBin)
    const st = lstatSync(key)
    if (!st.isFile()) return false
    accessSync(key, constants.X_OK)
  } catch {
    return false
  }
  const cached = globalProxySupportCache.get(key)
  if (cached !== undefined) return cached
  const res = spawnSync(
    key,
    [
      '-e',
      "const h=require('node:http');process.exit(typeof h.setGlobalProxyFromEnv==='function'?0:1)",
    ],
    { timeout: 5000, stdio: 'ignore' },
  )
  const ok = !res.error && res.status === 0
  if (!res.error || (res.error as NodeJS.ErrnoException).code !== 'ETIMEDOUT') {
    globalProxySupportCache.set(key, ok)
  }
  return ok
}

function readGeminiPackage(pkgDir: string) {
  const pkgPath = join(pkgDir, 'package.json')
  const st = lstatSync(pkgPath, { throwIfNoEntry: false })
  if (!st?.isFile() || st.size > 262144) return
  return JSON.parse(readFileSync(pkgPath, 'utf8'))
}

function packageJsonDeclaresEntry(pkgDir: string, entryPath: string): boolean {
  try {
    const parsed = readGeminiPackage(pkgDir)
    if (!parsed || typeof parsed !== 'object') return false
    let resolvedEntry = entryPath
    try {
      resolvedEntry = realpathSync(entryPath)
    } catch {}
    const candidates: string[] = []
    if (typeof parsed.bin === 'string') {
      candidates.push(parsed.bin)
    } else if (parsed.bin && typeof parsed.bin === 'object') {
      for (const v of Object.values(parsed.bin)) {
        if (typeof v === 'string') candidates.push(v)
      }
    }
    if (typeof parsed.main === 'string') candidates.push(parsed.main)
    for (const rel of candidates) {
      try {
        if (realpathSync(resolve(pkgDir, rel)) === resolvedEntry) return true
      } catch {}
    }
    return false
  } catch {
    return false
  }
}

export function findGeminiPackageRoot(entryPath: string): {
  packageDir: string
  entryRel: string
} {
  let cur = dirname(entryPath)
  let foundDir: string | undefined
  for (let depth = 0; depth <= 3; depth++) {
    const dirSt = lstatSync(cur, { throwIfNoEntry: false })
    if (!dirSt || !dirSt.isDirectory() || dirSt.isSymbolicLink()) break
    try {
      if (realpathSync(cur) !== cur) break
    } catch {
      break
    }
    if (packageJsonDeclaresEntry(cur, entryPath)) {
      foundDir = cur
      break
    }
    const parent = dirname(cur)
    if (parent === cur) break
    cur = parent
  }
  const packageDir = foundDir ?? dirname(entryPath)
  const st = lstatSync(packageDir, { throwIfNoEntry: false })
  check(
    Boolean(
      st &&
        st.isDirectory() &&
        !st.isSymbolicLink() &&
        realpathSync(packageDir) === packageDir,
    ),
    'Gemini package directory is not a real directory: ' + packageDir,
  )
  const entryRel = foundDir
    ? relative(packageDir, entryPath).split(sep).join('/')
    : basename(entryPath)
  check(
    Boolean(entryRel && !entryRel.startsWith('..') && !entryRel.startsWith('/')),
    'Gemini entry path escapes package directory: ' + entryPath,
  )
  return { packageDir, entryRel }
}

function geminiProxyMode(entryPath: string): 'global' | 'env' | 'none' {
  let guarded = false
  try {
    let resolvedEntry = entryPath
    try {
      resolvedEntry = realpathSync(entryPath)
    } catch {}
    const candidates = new Set<string>([join(dirname(resolvedEntry), 'transport.mjs')])
    try {
      const { packageDir } = findGeminiPackageRoot(resolvedEntry)
      for (const rel of [
        'transport.mjs',
        'src/transport.mjs',
        'dist/transport.mjs',
        'lib/transport.mjs',
      ]) {
        candidates.add(join(packageDir, rel))
      }
    } catch {}
    for (const transportPath of candidates) {
      const st = lstatSync(transportPath, { throwIfNoEntry: false })
      if (!st || !st.isFile()) continue
      const src = readFileSync(transportPath, 'utf8')
      if (!src.includes('setGlobalProxyFromEnv')) continue
      // Only exempt the guarded call. Any additional unguarded use still needs the API.
      const guard = /if\s*\(\s*(?:raw\s*&&\s*)?typeof\s+http\.setGlobalProxyFromEnv\s*===\s*['"]function['"]\s*\)\s*\{[^{}]*?http\.setGlobalProxyFromEnv\s*\(/
      if (src.replace(guard, '').includes('setGlobalProxyFromEnv')) return 'global'
      guarded = true
    }
    return guarded ? 'env' : 'none'
  } catch {
    return 'global'
  }
}

export function packageRequiresGlobalProxy(entryPath: string): boolean {
  return geminiProxyMode(entryPath) === 'global'
}

function geminiNodeRequirement(entryPath: string, mode: ReturnType<typeof geminiProxyMode>) {
  if (mode === 'none') return
  if (mode === 'global') return { description: 'http.setGlobalProxyFromEnv', supports: nodeSupportsGlobalProxy }

  const { packageDir } = findGeminiPackageRoot(realpathSync(entryPath))
  const range = readGeminiPackage(packageDir)?.engines?.node
  const min = typeof range === 'string' && /^>=\s*(\d+)\.(\d+)\.(\d+)$/.exec(range.trim())
  check(min, 'Unsupported gemini-run-mcp engines.node requirement: ' + range)
  const probe = `
    if (!process.allowedNodeEnvironmentFlags.has('--use-env-proxy')) process.exit(1)
    const version = process.versions.node.split('.').map(Number)
    const min = ${JSON.stringify(min.slice(1).map(Number))}
    if (!/^\\d+\\.\\d+\\.\\d+$/.test(process.versions.node)) process.exit(1)
    for (let i = 0; i < 3; i++) {
      if (version[i] !== min[i]) process.exit(version[i] > min[i] ? 0 : 1)
    }
  `
  return {
    description: 'Node.js ' + range + ' with NODE_USE_ENV_PROXY=1 support',
    supports(node: string) {
      const result = spawnSync(node, ['-e', probe], { stdio: 'ignore', timeout: 5000 })
      return !result.error && result.status === 0
    },
  }
}

export function resolveGeminiNode(entryPath: string): string {
  return selectGeminiNode(entryPath, geminiProxyMode(entryPath))
}

function selectGeminiNode(entryPath: string, mode: ReturnType<typeof geminiProxyMode>): string {
  const requirement = geminiNodeRequirement(entryPath, mode)
  const envNode = process.env.OMEN_GEMINI_NODE?.trim()
  if (envNode) {
    let cand: string
    try {
      cand = realpathSync(envNode)
    } catch {
      throw Error('OMEN_GEMINI_NODE does not exist or cannot be resolved: ' + envNode)
    }
    const st = lstatSync(cand, { throwIfNoEntry: false })
    if (!st || !st.isFile()) {
      throw Error('OMEN_GEMINI_NODE is not a regular file: ' + envNode)
    }
    try {
      accessSync(cand, constants.X_OK)
    } catch {
      throw Error('OMEN_GEMINI_NODE is not executable: ' + envNode)
    }
    if (requirement && !requirement.supports(cand)) {
      throw Error('OMEN_GEMINI_NODE requires ' + requirement.description + ': ' + envNode)
    }
    return cand
  }
  if (!requirement) return realpathSync(process.execPath)
  const rawCandidates: string[] = [process.execPath]
  for (const dirEntry of process.env.PATH?.split(':') ?? []) {
    if (dirEntry.startsWith('/')) rawCandidates.push(join(dirEntry, 'node'))
  }
  const seen = new Set<string>()
  for (const raw of rawCandidates) {
    let cand: string
    try {
      cand = realpathSync(raw)
      const st = lstatSync(cand)
      if (!st.isFile()) continue
      accessSync(cand, constants.X_OK)
    } catch {
      continue
    }
    if (seen.has(cand)) continue
    seen.add(cand)
    if (requirement.supports(cand)) return cand
  }
  throw Error(
    'Gemini engine requires ' + requirement.description + '. Set OMEN_GEMINI_NODE or install a compatible Node on PATH',
  )
}

export function inspectGeminiRuntime(): {
  available: boolean
  binary?: string
  node?: string
  requiresGlobalProxy?: boolean
  requiresEnvProxy?: boolean
  reason?: string
} {
  let entryPath: string | undefined
  let requirements = {}
  try {
    entryPath = binary('gemini')
    findGeminiPackageRoot(entryPath)
    const mode = geminiProxyMode(entryPath)
    requirements = { requiresGlobalProxy: mode === 'global', requiresEnvProxy: mode === 'env' }
    const node = selectGeminiNode(entryPath, mode)
    return { available: true, binary: entryPath, node, ...requirements }
  } catch (e) {
    return {
      available: false,
      ...(entryPath ? { binary: entryPath } : {}),
      ...requirements,
      reason: err(e),
    }
  }
}

export type GeminiEngineLaunchSpec = {
  engine: 'gemini'
  entryPath: string
  packageDir: string
  entryRel: string
  runtimeNode: string
}

export type StandardEngineLaunchSpec = {
  engine: Exclude<Engine, 'gemini'>
  entryPath: string
  packageDir?: undefined
  entryRel?: undefined
  runtimeNode?: undefined
}

export type EngineLaunchSpec = GeminiEngineLaunchSpec | StandardEngineLaunchSpec

export function resolveEngineLaunch(engine: 'gemini'): GeminiEngineLaunchSpec
export function resolveEngineLaunch(engine: Exclude<Engine, 'gemini'>): StandardEngineLaunchSpec
export function resolveEngineLaunch(engine: Engine): EngineLaunchSpec
export function resolveEngineLaunch(engine: Engine): EngineLaunchSpec {
  const entryPath = binary(engine)
  if (engine === 'gemini') {
    const { packageDir, entryRel } = findGeminiPackageRoot(entryPath)
    const runtimeNode = resolveGeminiNode(entryPath)
    return { engine, entryPath, packageDir, entryRel, runtimeNode }
  }
  return { engine, entryPath }
}
// One base namespace for login, quota and task execution. No host HOME or environment.
function namespace(keepEnv: boolean, interactive = false) {
  const args = [
    '--unshare-all',
    '--die-with-parent',
    ...(interactive ? [] : ['--new-session']),
    '--cap-drop',
    'ALL',
    ...(keepEnv ? [] : ['--clearenv']),
    '--setenv',
    'PATH',
    '/opt/omen-bin:/usr/local/bin:/usr/bin:/bin',
    '--setenv',
    'HOME',
    '/home/omen',
    '--setenv',
    'LANG',
    'C.UTF-8',
    '--setenv',
    'TERM',
    interactive ? terminal() : 'dumb',
    '--ro-bind',
    '/usr',
    '/usr',
    '--symlink',
    'usr/bin',
    'bin',
    '--symlink',
    'usr/lib',
    'lib',
    '--symlink',
    'usr/lib64',
    'lib64',
    '--dev',
    '/dev',
    '--proc',
    '/proc',
    '--tmpfs',
    '/tmp',
    '--tmpfs',
    '/home/omen',
    '--chmod',
    '0700',
    '/home/omen',
    '--ro-bind',
    realpathSync(process.execPath),
    '/opt/omen-bin/node',
  ]
  for (const f of [
    'ssl',
    'hosts',
    'resolv.conf',
    'nsswitch.conf',
    'passwd',
    'group',
    'ld.so.cache',
  ])
    if (existsSync('/etc/' + f)) args.push('--ro-bind', '/etc/' + f, '/etc/' + f)
  return args
}
function injectFiles(seed?: Projection) {
  const opts: string[] = []
  for (const [i, f] of (seed?.files ?? []).entries()) {
    const dest = join('/home/omen', f.relative)
    opts.push('--dir', dirname(dest), '--perms', '0600', '--file', String(3 + i), dest)
  }
  return opts
}
function engineMounts(engine: Engine) {
  if (engine === 'gemini') {
    const launch = resolveEngineLaunch('gemini')
    const mounts = [
      '--ro-bind',
      launch.packageDir,
      '/opt/gemini-run-mcp',
      '--setenv',
      'OMEN_ENGINE_BIN',
      '/opt/gemini-run-mcp/' + launch.entryRel,
      '--ro-bind',
      launch.runtimeNode,
      '/opt/omen-bin/gemini-node',
      '--setenv',
      'OMEN_GEMINI_NODE',
      '/opt/omen-bin/gemini-node',
    ]
    if (!inside('/usr', launch.runtimeNode)) {
      const nodePrefix = dirname(dirname(launch.runtimeNode))
      if (nodePrefix !== '/' && nodePrefix !== '/usr') {
        const siblingLib = join(nodePrefix, 'lib')
        try {
          const realLib = realpathSync(siblingLib)
          if (
            !inside('/usr', realLib) &&
            lstatSync(realLib, { throwIfNoEntry: false })?.isDirectory()
          ) {
            mounts.push(
              '--ro-bind',
              realLib,
              '/opt/omen-gemini-runtime/lib',
              '--setenv',
              'LD_LIBRARY_PATH',
              '/opt/omen-gemini-runtime/lib',
            )
          }
        } catch {}
      }
    }
    return mounts
  }
  const bin = binary(engine)
  const mounts = ['--ro-bind', bin, '/opt/engine']
  if (engine === 'codex') {
    const codeModeHost = join(dirname(bin), 'codex-code-mode-host')
    const st = lstatSync(codeModeHost, { throwIfNoEntry: false })
    if (st) {
      const real = realpathSync(codeModeHost)
      const rst = lstatSync(real)
      check(rst.isFile(), 'Codex helper is not a regular file: ' + codeModeHost)
      try {
        accessSync(real, constants.X_OK)
      } catch {
        throw Error('Codex helper is not executable: ' + codeModeHost)
      }
      mounts.push('--ro-bind', real, '/opt/codex-code-mode-host')
    }
  }
  return mounts
}
// Administrative account operations (login, auth status, quota probe) run without
// any project /work mount; online account flows keep --share-net + host proxy env.
export function accountArgs(
  repo: Scope,
  e: Identity,
  argv: string[],
  options: { interactive?: boolean; seed?: Projection; online?: boolean } = {},
) {
  check(e.engine !== 'gemini', 'accountArgs is not supported for gemini')
  const online = options.online ?? true
  const login = !!options.interactive
  return [
    ...namespace(online, login),
    ...(online ? ['--share-net'] : []),
    ...(options.seed
      ? injectFiles(options.seed)
      : ['--bind', profileHome(repo, e), '/home/omen']),
    ...engineMounts(e.engine),
    '--chdir',
    '/tmp',
    '--',
    '/opt/engine',
    ...argv,
  ]
}
// Proxy values travel only in a whitelisted child environment for admin account ops.
// Task sandboxes NEVER receive host proxy URLs; they talk exclusively through the
// kernel-isolated /run/omen/egress.sock Unix socket.
export function spawnBox(
  args: string[],
  online: boolean,
  seed?: Projection,
  timeout?: number,
  signal?: AbortSignal,
) {
  try {
    return spawn('bwrap', args, {
      signal,
      timeout,
      killSignal: 'SIGKILL',
      env: childEnv(online),
      stdio: ['pipe', 'pipe', 'pipe', ...(seed?.files.map((f) => f.fd) ?? [])],
    }) as import('node:child_process').ChildProcessWithoutNullStreams
  } finally {
    seed?.close()
  }
}
export type StartedBox = {
  process: import('node:child_process').ChildProcessWithoutNullStreams
  generation: string
  egress?: EgressProxy
  cleanup?: () => void
}
export async function startBox(job: Job, test: boolean, signal: AbortSignal): Promise<StartedBox> {
  if (process.platform === 'darwin') return startDarwinBox(job, test, signal)
  const online = job.repo.network && !test
  let egress: EgressProxy | undefined
  let seed: Projection | undefined
  try {
    if (online) {
      const spec = inspectProviderEgress(job.repo, job.endpoint)
      const proxyId = job.hostId ?? job.attempt
      egress = await startEgressProxy(proxyId, spec, join(dir(proxyId), 'egress-denied'))
      signal.throwIfAborted()
      seed = await projectProfile(job.repo, job.endpoint, signal, {
        scrubProviders: spec.scrubProviders,
        activeProvider: spec.activeProvider,
      })
    }
    signal.throwIfAborted()
    const args = sandbox(
      job,
      test,
      seed,
      egress ? { egressSocket: egress.socketPath, localPorts: egress.spec.localPorts } : undefined,
    )
    // R49 P1-05: Revalidate writer baseline/checkpoint AFTER all asynchronous sandbox preparation
    // (egress startup, profile projection, Git projection) right before spawning!
    if (!test && job.workspace.writer && job.workspace.kind !== 'preparing') {
      verifyWorkspace(job)
    }
    // Task sandboxes ALWAYS run with kernel --unshare-net and clean env (never host proxies).
    const gen = seed?.generation ?? 'offline'
    const proc = spawnBox(args, false, seed, undefined, signal)
    seed = undefined
    // R56 P1-05: Wait for OS `'spawn'` (or `'error'` such as `EMFILE`/`ENFILE`) BEFORE returning
    // `proc` so callers never dereference uninitialized streams or trigger unhandled `'error'`!
    await new Promise<void>((resolve, reject) => {
      const onErr = (e: unknown) => {
        proc.off('spawn', onSpawn)
        reject(e)
      }
      const onSpawn = () => {
        proc.off('error', onErr)
        resolve()
      }
      proc.once('error', onErr)
      proc.once('spawn', onSpawn)
    })
    return {
      process: proc,
      generation: gen,
      egress,
    }
  } catch (e) {
    seed?.close()
    await egress?.close()
    throw e
  }
}
export type EgressMount = {
  egressSocket: string
  localPorts: number[]
}
export interface CandidatePathPolicy {
  candidateTracked: Set<string>
  baselineTracked: Set<string>
  deletedPaths: Set<string>
}
export interface SafeDepMountPlan {
  mounts: { src: string; target: string; venvRoot?: string }[]
  allowCacheOverlay: Record<string, boolean>
  inspectedPaths: string[]
  inspectedStamps: { path: string; stamp: string }[]
}
const DEP_CACHE_SUBDIRS = ['.cache', '.vite'] as const
const MAX_SAFE_DEP_SIBLING_MOUNTS = 256
const MAX_SAFE_DEP_MERGE_DEPTH = 16

function normalizePathPolicy(policyOrTracked: CandidatePathPolicy | Set<string>): CandidatePathPolicy {
  if (policyOrTracked instanceof Set) {
    return {
      candidateTracked: new Set(policyOrTracked),
      baselineTracked: new Set(),
      deletedPaths: new Set(),
    }
  }
  const candidateTracked = new Set(policyOrTracked.candidateTracked)
  const baselineTracked = new Set(policyOrTracked.baselineTracked)
  const deletedPaths = new Set(policyOrTracked.deletedPaths)
  for (const p of baselineTracked) {
    if (!candidateTracked.has(p)) deletedPaths.add(p)
  }
  return { candidateTracked, baselineTracked, deletedPaths }
}

// P0-01, P0-02, P1-05 & F8: Unified O(1)-prefix host dependency mount & cache-overlay planner!
// - NEVER mounts a host file or directory that shadows a candidate tracked file OR resurrects
//   a baseline file explicitly deleted by the candidate.
// - Pre-computes `protectedAncestors` Set so `hasProtectedDescendant` is O(1) even on 100k-file trees!
// - Recursively filters overlapping dependency directories (bounded by depth & mount count);
//   unmergeable collisions, symlinks, special files, or overflows fail with `VERIFY_DEPENDENCY_COLLISION`.
// - Computes exact `allowCacheOverlay` for `node_modules/{.cache,.vite}` shared identically by
//   BOTH ordinary Git Writers AND final integration verifiers!
export function resolveSafeDepMounts(
  repoPath: string,
  mountWork: string,
  effectiveDeps: string[],
  policyOrTracked: CandidatePathPolicy | Set<string>,
  opts?: { onAfterReadDir?: (dirSrc: string, relPrefix: string, names: string[]) => void },
): SafeDepMountPlan {
  const policy = normalizePathPolicy(policyOrTracked)
  const protectedPaths = new Set<string>([...policy.candidateTracked, ...policy.deletedPaths])
  const protectedAncestors = new Set<string>()
  for (const p of protectedPaths) {
    let idx = p.indexOf('/')
    while (idx !== -1) {
      protectedAncestors.add(p.slice(0, idx))
      idx = p.indexOf('/', idx + 1)
    }
  }
  const hasProtectedDescendant = (prefix: string) => protectedAncestors.has(prefix)
  const mounts: { src: string; target: string; venvRoot?: string }[] = []
  const inspectedStampsMap = new Map<string, string>()
  const recordPreStamp = (p: string) => {
    if (!inspectedStampsMap.has(p)) inspectedStampsMap.set(p, statStamp(p))
  }
  const mountAncCache = new Map<string, AncestorKind>()

  const isHostDepDisplacement = (e: any): boolean =>
    e?.code === 'ENOENT' || e?.code === 'ENOTDIR'

  for (const rawDep of effectiveDeps) {
    const d = rawDep.replace(/\/+$/, '')
    if (!d) continue
    const src = join(repoPath, d)
    recordPreStamp(src)
    if (!existsSync(src)) continue
    let srcReal: string
    try {
      srcReal = realpathSync(src)
    } catch (e: any) {
      if (isHostDepDisplacement(e)) {
        throw Error(
          'ENV_FINGERPRINT_CHANGED: host dependency root "' +
            d +
            '" displaced concurrently during planning',
        )
      }
      throw e
    }
    check(
      srcReal === src && inside(repoPath, src) && !['.git', '.', '..'].includes(d),
      'Dependency root changed',
    )
    // B6 & P1-05: Check ancestor boundary of `d` in `mountWork` BEFORE `lstatSync(dest)`
    // so nested deps (e.g. `packages/a/node_modules`) where an ancestor became a file never throw ENOTDIR!
    const depAnc = checkWorktreeAncestorBoundarySync(mountWork, d, mountAncCache)
    if (!depAnc.ok) {
      if (depAnc.kind === 'file' || depAnc.kind === 'symlink') continue
      if (depAnc.kind === 'special') {
        throw Error(
          'MOUNT_PREPARE_FAILED: unsupported special ancestor "' +
            depAnc.displacedBy +
            '" for dependency "' +
            d +
            '"',
        )
      }
    }
    const dest = join(mountWork, d)
    if (depAnc.ok && lstatSync(dest, { throwIfNoEntry: false })?.isSymbolicLink()) {
      throw Error('Dependency destination changed')
    }
    const venvRoot = d === '.venv' || d === 'venv' ? src : undefined

    if (policy.candidateTracked.has(d)) {
      throw Error(
        'VERIFY_DEPENDENCY_COLLISION: host dependency "' +
          d +
          '" collides with tracked candidate file',
      )
    }
    if (policy.deletedPaths.has(d)) {
      // Candidate explicitly deleted this tracked baseline path: NEVER resurrect host copy!
      continue
    }
    if (!hasProtectedDescendant(d)) {
      mounts.push({ src, target: '/work/' + d, ...(venvRoot ? { venvRoot } : {}) })
      continue
    }

    // Overlap inside `d/` (tracked candidate files OR deleted baseline paths):
    // NEVER mount whole `src` over `/work/<d>`! Recursively select only safe disjoint siblings.
    let srcSt
    try {
      srcSt = lstatSync(src)
    } catch (e: any) {
      if (isHostDepDisplacement(e)) {
        throw Error(
          'ENV_FINGERPRINT_CHANGED: host dependency root "' +
            d +
            '" displaced concurrently during planning',
        )
      }
      throw e
    }
    if (!srcSt.isDirectory() || srcSt.isSymbolicLink()) {
      throw Error(
        'VERIFY_DEPENDENCY_COLLISION: host dependency "' +
          d +
          '" cannot be safely merged with tracked or deleted candidate entries',
      )
    }
    const siblingMounts: { src: string; target: string }[] = []
    const mergeDir = (dirSrc: string, relPrefix: string, depth: number) => {
      recordPreStamp(dirSrc)
      if (depth > MAX_SAFE_DEP_MERGE_DEPTH) {
        throw Error(
          'VERIFY_DEPENDENCY_COLLISION: host dependency "' +
            relPrefix +
            '" exceeds safe recursive merge depth around candidate paths',
        )
      }
      // P2-03: Strict raw-Buffer UTF-8 enumeration of host dependency directories (no U+FFFD loss)!
      let names: string[]
      try {
        names = readDirStrictUtf8Sync(dirSrc)
      } catch (e: any) {
        if (isHostDepDisplacement(e)) {
          throw Error(
            'ENV_FINGERPRINT_CHANGED: host dependency directory "' +
              relPrefix +
              '" displaced concurrently during planning',
          )
        }
        // R37 P2-10: Preserve transient FS errors (`EMFILE`/`EIO`) unchanged so the scheduler
        // retries instead of wrapping them into terminal `MOUNT_PREPARE_FAILED`!
        if (isTransientFsError(e)) throw e
        throw Error(
          'MOUNT_PREPARE_FAILED: failed to enumerate host dependency directory "' +
            relPrefix +
            '": ' +
            err(e),
        )
      }
      opts?.onAfterReadDir?.(dirSrc, relPrefix, names)
      for (const name of names) {
        const rel = relPrefix + '/' + name
        const entSrc = join(dirSrc, name)
        let entSt
        try {
          entSt = lstatSync(entSrc)
        } catch (e: any) {
          if (isHostDepDisplacement(e)) {
            throw Error(
              'ENV_FINGERPRINT_CHANGED: host dependency entry "' +
                rel +
                '" displaced concurrently during planning',
            )
          }
          throw e
        }
        if (policy.candidateTracked.has(rel)) {
          // Tracked candidate entry in `/work/<rel>` takes strict precedence over host copy!
          continue
        }
        if (policy.deletedPaths.has(rel)) {
          // Candidate explicitly deleted this baseline entry: NEVER mount host copy back in!
          continue
        }
        const sibAnc = checkWorktreeAncestorBoundarySync(mountWork, rel, mountAncCache)
        if (!sibAnc.ok) {
          if (sibAnc.kind === 'file' || sibAnc.kind === 'symlink') {
            if (policy.candidateTracked.has(sibAnc.displacedBy)) continue
            throw Error(
              'VERIFY_DEPENDENCY_COLLISION: host dependency "' +
                rel +
                '" collides with non-directory candidate ancestor "' +
                sibAnc.displacedBy +
                '"',
            )
          }
          if (sibAnc.kind === 'special') {
            throw Error(
              'MOUNT_PREPARE_FAILED: unsupported special ancestor "' +
                sibAnc.displacedBy +
                '" under dependency "' +
                d +
                '"',
            )
          }
        }
        if (hasProtectedDescendant(rel)) {
          if (!entSt.isDirectory() || entSt.isSymbolicLink()) {
            throw Error(
              'VERIFY_DEPENDENCY_COLLISION: host dependency "' +
                rel +
                '" collides with tracked or deleted candidate subtree',
            )
          }
          const sibDest = join(mountWork, rel)
          if (sibAnc.ok && lstatSync(sibDest, { throwIfNoEntry: false })?.isSymbolicLink()) {
            throw Error('Dependency destination changed')
          }
          mergeDir(entSrc, rel, depth + 1)
          continue
        }
        // Disjoint external dependency sibling: safe to mount individually if regular dir/file!
        if (entSt.isSymbolicLink() || (!entSt.isDirectory() && !entSt.isFile())) {
          throw Error(
            'VERIFY_DEPENDENCY_COLLISION: host dependency "' +
              rel +
              '" is a symlink or special file inside an overlapping dependency directory',
          )
        }
        const sibDest = join(mountWork, rel)
        if (sibAnc.ok && lstatSync(sibDest, { throwIfNoEntry: false })?.isSymbolicLink()) {
          throw Error('Dependency destination changed')
        }
        siblingMounts.push({ src: entSrc, target: '/work/' + rel })
        if (siblingMounts.length > MAX_SAFE_DEP_SIBLING_MOUNTS) {
          throw Error(
            'VERIFY_DEPENDENCY_COLLISION: host dependency "' +
              d +
              '" has too many siblings to merge safely around tracked or deleted candidate files',
          )
        }
      }
    }
    mergeDir(src, d, 0)
    for (const sm of siblingMounts) mounts.push(sm)
  }

  const mountedWholeNodeModules = mounts.some((m) => m.target === '/work/node_modules')
  const allowCacheOverlay: Record<string, boolean> = {}
  const hostModRoot = join(repoPath, 'node_modules')
  const hostModIsDir =
    effectiveDeps.some((d) => d.replace(/\/+$/, '') === 'node_modules') &&
    Boolean(lstatSync(hostModRoot, { throwIfNoEntry: false })?.isDirectory())
  for (const name of DEP_CACHE_SUBDIRS) {
    const cacheRel = 'node_modules/' + name
    const cacheFull = join(hostModRoot, name)
    if (hostModIsDir) recordPreStamp(cacheFull)
    const hasProtectedInCache =
      protectedPaths.has(cacheRel) || hasProtectedDescendant(cacheRel)
    const mountedSubdir =
      mountedWholeNodeModules || mounts.some((m) => m.target === '/work/' + cacheRel)
    allowCacheOverlay[name] =
      hostModIsDir &&
      !hasProtectedInCache &&
      mountedSubdir &&
      Boolean(lstatSync(cacheFull, { throwIfNoEntry: false })?.isDirectory())
  }
  const inspectedStamps = [...inspectedStampsMap.entries()].map(([path, stamp]) => ({
    path,
    stamp,
  }))
  return {
    mounts,
    allowCacheOverlay,
    inspectedPaths: [...inspectedStampsMap.keys()],
    inspectedStamps,
  }
}

// R32 P1-02 & R36 P2-18: Shared 3-pass frozen reader-view dependency planner (used directly by
// `snapshot-worker.ts` and deterministically testable with `onAfterReadDir` barriers!).
export function planFrozenReaderViewDeps(
  repoPath: string,
  viewPath: string,
  effectiveDeps: string[],
  depPolicy: { candidateTracked: string[]; baselineTracked: string[]; deletedPaths: string[] },
  opts?: { onAfterReadDir?: (dirSrc: string, relPrefix: string, names: string[]) => void },
): {
  depMounts: { src: string; target: string; venvRoot?: string }[]
  depCacheOverlays: Record<string, boolean>
  depStamps: { path: string; stamp: string }[]
} {
  let depMounts: { src: string; target: string; venvRoot?: string }[] = []
  let depCacheOverlays: Record<string, boolean> = {}
  let depStamps: { path: string; stamp: string }[] = []
  let settled = false
  let lastDriftReason =
    'ENV_FINGERPRINT_CHANGED: host dependency directory changed concurrently during planning'
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const plan = resolveSafeDepMounts(
        repoPath,
        viewPath,
        effectiveDeps,
        {
          candidateTracked: new Set(depPolicy.candidateTracked),
          baselineTracked: new Set(depPolicy.baselineTracked),
          deletedPaths: new Set(depPolicy.deletedPaths),
        },
        opts,
      )
      if (plan.inspectedStamps.every((s) => statStamp(s.path) === s.stamp)) {
        depMounts = plan.mounts
        depCacheOverlays = plan.allowCacheOverlay
        depStamps = plan.inspectedStamps
        settled = true
        break
      }
    } catch (e) {
      const msg = err(e)
      if (msg.includes('ENV_FINGERPRINT_CHANGED')) {
        lastDriftReason = msg
        continue
      }
      throw e
    }
  }
  check(settled, lastDriftReason)
  return { depMounts, depCacheOverlays, depStamps }
}

// P1-01 & P1-02: Build an isolated in-memory `--tmpfs /work/<d>` overlay combining candidate files
// under `mountWork/<d>` with safe disjoint host dependency siblings under `<d>`.
// Guarantees ZERO 0-byte stubs in host worktrees AND ZERO `EROFS` errors in read-only Readers!
function buildMergedDepOverlayArgs(
  mountWork: string,
  depRoot: string,
  depMountsForRoot: { src: string; target: string; venvRoot?: string }[],
  roOverlay: boolean,
): { args: string[]; remountRoTarget?: string } {
  const out: string[] = ['--tmpfs', '/work/' + depRoot]
  const hostTargets = new Set<string>()
  const hostAncestors = new Set<string>()
  for (const m of depMountsForRoot) {
    if (!m.target.startsWith('/work/')) continue
    const rel = m.target.slice(6)
    hostTargets.add(rel)
    let idx = rel.indexOf('/')
    while (idx !== -1) {
      hostAncestors.add(rel.slice(0, idx))
      idx = rel.indexOf('/', idx + 1)
    }
  }
  const candRoot = join(mountWork, depRoot)
  const candRootAnc = checkWorktreeAncestorBoundarySync(mountWork, depRoot, new Map())
  const candRootSt = candRootAnc.ok ? lstatSync(candRoot, { throwIfNoEntry: false }) : undefined
  let candMountCount = 0
  if (candRootSt && candRootSt.isDirectory() && !candRootSt.isSymbolicLink()) {
    const walkCand = (dirFull: string, relPrefix: string, depth: number) => {
      if (depth > MAX_SAFE_DEP_MERGE_DEPTH) {
        throw Error(
          'VERIFY_DEPENDENCY_COLLISION: candidate overlay "' +
            relPrefix +
            '" exceeds safe merge depth',
        )
      }
      let names: string[]
      try {
        names = readDirStrictUtf8Sync(dirFull)
      } catch (e) {
        throw Error('MOUNT_PREPARE_FAILED: failed to enumerate overlay directory "' + relPrefix + '": ' + err(e))
      }
      for (const name of names) {
        const rel = relPrefix + '/' + name
        const full = join(dirFull, name)
        const st = lstatSync(full)
        if (st.isSymbolicLink()) {
          let linkTarget: string
          try {
            linkTarget = decodeStrictUtf8Path(readlinkSync(full, { encoding: 'buffer' }))
          } catch (e) {
            throw Error('MOUNT_PREPARE_FAILED: non-UTF-8 symlink target in overlay "' + rel + '": ' + err(e))
          }
          out.push('--symlink', linkTarget, '/work/' + rel)
        } else if (st.isDirectory()) {
          if (hostAncestors.has(rel) || hostTargets.has(rel)) {
            walkCand(full, rel, depth + 1)
          } else {
            if (++candMountCount > 512) {
              throw Error(
                'VERIFY_DEPENDENCY_COLLISION: candidate overlay "' +
                  depRoot +
                  '" exceeds safe mount count',
              )
            }
            out.push('--ro-bind', full, '/work/' + rel)
          }
        } else if (st.isFile()) {
          if (++candMountCount > 512) {
            throw Error(
              'VERIFY_DEPENDENCY_COLLISION: candidate overlay "' +
                depRoot +
                '" exceeds safe mount count',
            )
          }
          out.push('--ro-bind', full, '/work/' + rel)
        }
      }
    }
    walkCand(candRoot, depRoot, 0)
  }
  for (const m of depMountsForRoot) {
    out.push('--ro-bind', m.src, m.target)
    if (m.venvRoot) {
      out.push('--setenv', 'VIRTUAL_ENV', m.target)
      if (!inside('/usr', m.venvRoot)) out.push('--ro-bind', m.venvRoot, m.venvRoot)
    }
  }
  return { args: out, remountRoTarget: roOverlay ? '/work/' + depRoot : undefined }
}

export type PlannedDepMount = { src: string; target: string; venvRoot?: string }

export type PlannedDepMountResult = {
  plannedDepMounts: PlannedDepMount[]
  depCacheOverlays: Record<string, boolean> | undefined
  useOverlayForMergedDeps: boolean
  directVenvRoots: { dep: string; src: string }[]
}

export function planDepMounts(
  job: Job,
  test: boolean,
  mountWork: string,
  effectiveDeps: string[],
  git: ReturnType<typeof gitState>,
  frozenGit: boolean,
): PlannedDepMountResult {
  const w = job.workspace
  const isCopyWorkspace =
    (w.writer && w.kind === 'copy') ||
    (!w.writer &&
      w.kind === 'reader' &&
      (w.originKind === 'copy' || mountWork.startsWith(join(state, 'copies') + sep)))

  const isLinkedGitWorkspace =
    !frozenGit &&
    git === 'VALID' &&
    ((w.writer && w.kind === 'git') || (!w.writer && mountWork !== job.repo.path))

  let plannedDepMounts: PlannedDepMount[] = []
  let depCacheOverlays: Record<string, boolean> | undefined
  let useOverlayForMergedDeps = false
  const directVenvRoots: { dep: string; src: string }[] = []

  if (test && job.verifyDepMounts) {
    plannedDepMounts = job.verifyDepMounts
    depCacheOverlays = job.verifyDepCacheOverlays ?? {}
  } else if (!test && !w.writer && job.readerView?.depMounts) {
    plannedDepMounts = job.readerView.depMounts
    depCacheOverlays = job.readerView.depCacheOverlays ?? {}
    useOverlayForMergedDeps = true
  } else if (isLinkedGitWorkspace) {
    const candidateTracked = new Set<string>()
    const baselineTracked = new Set<string>()
    const deletedPaths = new Set<string>()
    const ancCache = new Map<string, AncestorKind>()
    for (const d of effectiveDeps) {
      const clean = d.replace(/\/+$/, '')
      if (!clean || ['.', '..', '.git'].includes(clean)) continue
      try {
        for (const p of decodeStrictUtf8Records(
          gitRaw(w.path, 'ls-tree', '-r', '-z', '--name-only', 'HEAD', '--', clean),
        )) {
          baselineTracked.add(p)
        }
        // P1-05: Reuse shared ancestor boundary check so dir->file replacements never fail with ENOTDIR!
        for (const p of decodeStrictUtf8Records(gitRaw(w.path, 'ls-files', '-z', '--', clean))) {
          const anc = checkWorktreeAncestorBoundarySync(w.path, p, ancCache)
          if (!anc.ok) {
            if (anc.kind === 'missing') {
              deletedPaths.add(p)
            } else if (anc.kind === 'file' || anc.kind === 'symlink') {
              deletedPaths.add(p)
              candidateTracked.add(anc.displacedBy)
            } else {
              throw Error(
                'Unsupported special ancestor "' + anc.displacedBy + '" for tracked path "' + p + '"',
              )
            }
          } else if (lstatSync(join(w.path, p), { throwIfNoEntry: false })) {
            candidateTracked.add(p)
          } else {
            deletedPaths.add(p)
          }
        }
        for (const p of decodeStrictUtf8Records(
          gitRaw(w.path, 'ls-files', '--others', '--exclude-standard', '-z', '--', clean),
        )) {
          const anc = checkWorktreeAncestorBoundarySync(w.path, p, ancCache)
          if (!anc.ok) {
            if (anc.kind === 'special') {
              throw Error(
                'Unsupported special ancestor "' +
                  anc.displacedBy +
                  '" for untracked path "' +
                  p +
                  '"',
              )
            }
            continue
          }
          if (lstatSync(join(w.path, p), { throwIfNoEntry: false })) {
            candidateTracked.add(p)
          }
        }
      } catch (e) {
        // R56 P1-06: Preserve transient FS/Git errors instead of wrapping in `MOUNT_PREPARE_FAILED`!
        if (isTransientGitSubprocessError(e)) {
          if (isTransientFsError(e)) throw e
          throw new OperationalFsError('Transient Git error enumerating dep "' + clean + '": ' + err(e), 'EIO')
        }
        throw Error(
          'MOUNT_PREPARE_FAILED: failed to enumerate tracked paths under dependency "' +
            clean +
            '": ' +
            err(e),
        )
      }
    }
    for (const p of baselineTracked) {
      if (!candidateTracked.has(p)) deletedPaths.add(p)
    }
    const safePlan = resolveSafeDepMounts(job.repo.path, mountWork, effectiveDeps, {
      candidateTracked,
      baselineTracked,
      deletedPaths,
    })
    plannedDepMounts = safePlan.mounts
    depCacheOverlays = safePlan.allowCacheOverlay

    if (w.writer && !test && plannedDepMounts.length > 0) {
      // Live writable Git Writer: keep `/work/<d>` backed by real host worktree, but skip
      // non-ignored non-existent file siblings so `bwrap` NEVER creates 0-byte stubs in `w.path`!
      const newFileMountRels: string[] = []
      for (const m of plannedDepMounts) {
        if (!m.target.startsWith('/work/')) continue
        const rel = m.target.slice(6)
        if (!existsSync(join(mountWork, rel)) && lstatSync(m.src, { throwIfNoEntry: false })?.isFile()) {
          newFileMountRels.push(rel)
        }
      }
      if (newFileMountRels.length > 0) {
        const ignRes = spawnSync(
          'git',
          [
            '-C',
            w.path,
            '-c',
            'core.hooksPath=/dev/null',
            '-c',
            'core.fsmonitor=false',
            'check-ignore',
            '--stdin',
            '-z',
          ],
          {
            input: Buffer.from(newFileMountRels.join('\0') + '\0', 'utf8'),
            env: gitEnv(),
            timeout: 15000,
          },
        )
        if (ignRes.error && isTransientGitSubprocessError(ignRes.error)) {
          throw ignRes.error
        }
        if (ignRes.signal || (ignRes.status !== 0 && ignRes.status !== 1)) {
          const ignErr = Object.assign(Error('git check-ignore failed'), { stderr: ignRes.stderr })
          if (isTransientGitSubprocessError(ignErr)) {
            throw new OperationalFsError(
              'Transient git check-ignore error: ' + String(ignRes.stderr ?? ''),
              'EIO',
            )
          }
          throw Error(
            'MOUNT_PREPARE_FAILED: git check-ignore failed while filtering writer dependency mounts',
          )
        }
        const ignoredSet = new Set(
          ignRes.status === 0 && ignRes.stdout ? decodeStrictUtf8Records(ignRes.stdout) : [],
        )
        plannedDepMounts = plannedDepMounts.filter((m) => {
          if (!m.target.startsWith('/work/')) return true
          const rel = m.target.slice(6)
          if (!newFileMountRels.includes(rel)) return true
          return ignoredSet.has(rel)
        })
      }
    } else if (!w.writer || test) {
      // Linked Git Reader OR Writer `test=true` verification: isolate merged dependency dirs
      // inside in-memory `--tmpfs /work/<d>` overlays (zero host stubs, zero EROFS!).
      useOverlayForMergedDeps = true
    }
  } else if (isCopyWorkspace) {
    if (effectiveDeps.length > 0) {
      const candidateTracked = new Set<string>()
      const baselineTracked = new Set<string>()
      const deletedPaths = new Set<string>()
      const copyAncCache = new Map<string, AncestorKind>()
      // P1-04 & B5: Strictly load and validate the Copy manifest — NEVER silently degrade to an empty baseline!
      let manifestEntries
      try {
        manifestEntries = loadValidatedCopyManifest(mountWork, job.repo.path, w)
      } catch (e) {
        if (isTransientGitSubprocessError(e)) {
          if (isTransientFsError(e)) throw e
          throw new OperationalFsError('Transient error loading copy manifest: ' + err(e), 'EIO')
        }
        throw Error('MOUNT_PREPARE_FAILED: invalid or corrupt copy manifest: ' + err(e))
      }
      const collectCopyPaths = (relPrefix: string) => {
        const anc = checkWorktreeAncestorBoundarySync(mountWork, relPrefix, copyAncCache)
        if (!anc.ok) return
        const full = join(mountWork, relPrefix)
        const st = lstatSync(full, { throwIfNoEntry: false })
        if (!st) return
        if (st.isFile() || st.isSymbolicLink()) {
          candidateTracked.add(relPrefix)
        } else if (st.isDirectory()) {
          for (const name of readDirStrictUtf8Sync(full)) {
            collectCopyPaths(relPrefix + '/' + name)
          }
        }
      }
      for (const d of effectiveDeps) {
        const clean = d.replace(/\/+$/, '')
        if (!clean || ['.', '..', '.git'].includes(clean)) continue
        try {
          collectCopyPaths(clean)
        } catch (e) {
          if (isTransientFsError(e)) throw e
          throw Error(
            'MOUNT_PREPARE_FAILED: failed to enumerate copy paths under dependency "' +
              clean +
              '": ' +
              err(e),
          )
        }
      }
      for (const f of manifestEntries) {
        baselineTracked.add(f.path)
        if (!candidateTracked.has(f.path)) {
          const anc = checkWorktreeAncestorBoundarySync(mountWork, f.path, copyAncCache)
          if (!anc.ok) {
            deletedPaths.add(f.path)
            if (anc.kind === 'file' || anc.kind === 'symlink') candidateTracked.add(anc.displacedBy)
          } else if (!existsSync(join(mountWork, f.path))) {
            deletedPaths.add(f.path)
          }
        }
      }
      const safePlan = resolveSafeDepMounts(job.repo.path, mountWork, effectiveDeps, {
        candidateTracked,
        baselineTracked,
        deletedPaths,
      })
      plannedDepMounts = safePlan.mounts
      depCacheOverlays = safePlan.allowCacheOverlay
      if (w.writer && !test) {
        // Live writable Copy Writer: skip non-existent host file siblings so `bwrap` never creates
        // 0-byte stubs inside Copy `work/` that `copySnapshot()` would capture!
        plannedDepMounts = plannedDepMounts.filter((m) => {
          if (!m.target.startsWith('/work/')) return true
          const rel = m.target.slice(6)
          if (
            !existsSync(join(mountWork, rel)) &&
            lstatSync(m.src, { throwIfNoEntry: false })?.isFile()
          ) {
            return false
          }
          return true
        })
      } else if (!w.writer || test) {
        useOverlayForMergedDeps = true
      }
    }
  } else {
    for (const d of effectiveDeps) {
      const clean = d.replace(/\/+$/, '')
      if (!clean) continue
      const src = join(job.repo.path, clean),
        dest = join(mountWork, clean)
      if (!existsSync(src)) continue
      check(
        realpathSync(src) === src &&
          inside(job.repo.path, src) &&
          !['.git', '.', '..'].includes(clean),
        'Dependency root changed',
      )
      if (lstatSync(dest, { throwIfNoEntry: false })?.isSymbolicLink())
        throw Error('Dependency destination changed')
      const venvRoot = clean === '.venv' || clean === 'venv' ? src : undefined
      if (mountWork !== job.repo.path || w.writer) {
        plannedDepMounts.push({
          src,
          target: '/work/' + clean,
          ...(venvRoot ? { venvRoot } : {}),
        })
      } else if (venvRoot) {
        directVenvRoots.push({ dep: clean, src })
      }
    }
  }

  return { plannedDepMounts, depCacheOverlays, useOverlayForMergedDeps, directVenvRoots }
}

export function sandbox(job: Job, test = false, seed?: Projection, egress?: EgressMount) {
  const { workspace: w, endpoint: e } = job
  if (!test && e.engine === 'gemini') {
    check(
      !w.writer && job.repo.network,
      'Gemini engine is read-only and requires network authorization',
    )
  }
  const effectiveToolDirs =
    job.facts?.toolDirs ?? [...new Set([...(job.repo.toolDirs ?? []), ...detectToolDirs(job.repo.path)])]
  const effectiveDeps =
    job.facts?.deps ?? [...new Set([...(job.repo.deps ?? []), ...detectDeps(job.repo.path)])]
  const paths: string[] = []
  const tools: string[] = []
  const add = (root: string) => {
    if (root.startsWith('/usr/')) return
    check(toolRoot(root) === root, 'Toolchain identity changed')
    check(
      !inside(job.repo.path, root) && !inside(root, job.repo.path),
      'Toolchain cannot contain repository or alias its files',
    )
    tools.push('--ro-bind', root, root)
    paths.push(existsSync(join(root, 'bin')) ? join(root, 'bin') : root)
    if (existsSync(join(root, 'conda-meta'))) tools.push('--setenv', 'CONDA_PREFIX', root)
    if (existsSync(join(root, 'pyvenv.cfg'))) tools.push('--setenv', 'VIRTUAL_ENV', root)
    if (root.endsWith('/.cargo/bin')) {
      const rust = join(homedir(), '.rustup', 'toolchains')
      if (existsSync(rust)) {
        const toolchain =
          process.env.RUSTUP_TOOLCHAIN ||
          'stable-' + (process.arch === 'arm64' ? 'aarch64' : 'x86_64') + '-unknown-linux-gnu'
        if (existsSync(join(rust, toolchain))) {
          add(realpathSync(join(rust, toolchain)))
          paths.unshift(paths.pop()!)
        }
      }
    }
  }
  for (const tool of effectiveToolDirs) add(tool)

  // Every task sandbox runs --unshare-all (kernel --unshare-net) and --clearenv.
  const args = namespace(false)
  args.push(...tools, ...projectTools(job.repo.path))
  const isolatedVerifyWork = test && job.verifyWorkDir ? job.verifyWorkDir : undefined
  if (!test && !w.writer && job.expectedWriter) {
    verifyFrozenReaderViewBinding(job, false)
    if (job.readerView?.depStamps?.length) {
      check(
        job.readerView.depStamps.every((s) => statStamp(s.path) === s.stamp),
        'ENV_FINGERPRINT_CHANGED: host dependency directory changed before sandbox launch',
      )
    }
  }
  const frozenReaderWork = !test && !w.writer && job.readerView ? job.readerView.path : undefined
  const frozenGit =
    (test && job.verifyFrozenGit ? job.verifyFrozenGit : undefined) ??
    (!test && !w.writer && job.readerView?.frozenGit ? job.readerView.frozenGit : undefined)
  if (isolatedVerifyWork) {
    const vSt = lstatSync(isolatedVerifyWork, { throwIfNoEntry: false })
    check(
      Boolean(vSt && vSt.isDirectory() && !vSt.isSymbolicLink() && realpathSync(isolatedVerifyWork) === isolatedVerifyWork),
      'Invalid isolated verification workdir',
    )
  }
  const mountWork = isolatedVerifyWork ?? frozenReaderWork ?? w.path
  const meta = frozenGit ? undefined : lstatSync(join(mountWork, '.git'), { throwIfNoEntry: false })
  const git = frozenGit ? 'VALID' : gitState(mountWork)
  if (w.writer && !frozenGit)
    check(
      git === (w.kind === 'copy' ? 'NONE' : 'VALID'),
      'UNVERIFIABLE_ALLOCATION: WRITER_GIT_STATE_CHANGED: Writer Git state changed',
    )

  // P0-01, P0-02, P1-01, P1-02 & P1-05: Plan dependency mounts BEFORE mounting `/work` so Readers
  // never hit `EROFS` trying to create mount-points inside `--ro-bind /work`, Copy Readers never
  // fall back to host deps, and ordinary Writer verification NEVER leaves 0-byte stubs in `w.path`!
  const { plannedDepMounts, depCacheOverlays, useOverlayForMergedDeps, directVenvRoots } =
    planDepMounts(job, test, mountWork, effectiveDeps, git, Boolean(frozenGit))
  for (const v of directVenvRoots) {
    args.push('--setenv', 'VIRTUAL_ENV', '/work/' + v.dep)
    if (!inside('/usr', v.src)) args.push('--ro-bind', v.src, v.src)
  }

  // Group planned dependency mounts into whole-dep-dir binds vs merged-sibling overlays!
  const cleanDepsSet = new Set(
    effectiveDeps.map((d) => d.replace(/\/+$/, '')).filter((d) => d && !['.', '..', '.git'].includes(d)),
  )
  const mergedMountsByDep = new Map<string, { src: string; target: string; venvRoot?: string }[]>()
  const directDepMounts: { src: string; target: string; venvRoot?: string }[] = []
  for (const m of plannedDepMounts) {
    if (!m.target.startsWith('/work/')) {
      directDepMounts.push(m)
      continue
    }
    const rel = m.target.slice(6)
    const matchedRoot = [...cleanDepsSet].find((d) => rel.startsWith(d + '/'))
    if (useOverlayForMergedDeps && matchedRoot) {
      const list = mergedMountsByDep.get(matchedRoot) ?? []
      list.push(m)
      mergedMountsByDep.set(matchedRoot, list)
    } else {
      directDepMounts.push(m)
    }
  }

  const danglingGit = Boolean(!w.writer && meta && !meta.isDirectory() && !meta.isFile())
  const readerNeedsWorkTmpfs =
    !w.writer &&
    (danglingGit ||
      mergedMountsByDep.size > 0 ||
      directDepMounts.some((m) => m.target.startsWith('/work/') && !existsSync(join(mountWork, m.target.slice(6)))))

  if (readerNeedsWorkTmpfs) {
    // Compose read-only `/work` on an in-memory `--tmpfs /work` so bwrap NEVER attempts to create
    // missing mount-point directories/files inside a `--ro-bind`ed host directory (zero EROFS!).
    args.push('--tmpfs', '/work')
    const skipExact = new Set<string>(['.git'])
    const recurseAncestors = new Set<string>()
    const registerTarget = (rel: string) => {
      skipExact.add(rel)
      let idx = rel.indexOf('/')
      while (idx !== -1) {
        recurseAncestors.add(rel.slice(0, idx))
        idx = rel.indexOf('/', idx + 1)
      }
    }
    for (const d of mergedMountsByDep.keys()) registerTarget(d)
    for (const m of directDepMounts) {
      if (m.target.startsWith('/work/')) registerTarget(m.target.slice(6))
    }
    const walkReaderRoot = (dirFull: string, relPrefix: string, depth: number) => {
      if (depth > MAX_SAFE_DEP_MERGE_DEPTH) {
        throw Error('VERIFY_DEPENDENCY_COLLISION: reader workspace overlay exceeded safe depth')
      }
      let names: string[]
      try {
        names = readDirStrictUtf8Sync(dirFull)
      } catch (e) {
        throw Error(
          'MOUNT_PREPARE_FAILED: failed to enumerate reader workspace directory "' +
            (relPrefix || '.') +
            '": ' +
            err(e),
        )
      }
      for (const name of names) {
        const rel = relPrefix ? relPrefix + '/' + name : name
        if (skipExact.has(rel)) continue
        const src = join(dirFull, name)
        const target = '/work/' + rel
        const st = lstatSync(src)
        if (st.isSymbolicLink()) {
          let linkTarget: string
          try {
            linkTarget = decodeStrictUtf8Path(readlinkSync(src, { encoding: 'buffer' }))
          } catch (e) {
            throw Error(
              'MOUNT_PREPARE_FAILED: non-UTF-8 symlink target in reader workspace "' +
                rel +
                '": ' +
                err(e),
            )
          }
          args.push('--symlink', linkTarget, target)
        } else if (st.isDirectory()) {
          if (recurseAncestors.has(rel)) walkReaderRoot(src, rel, depth + 1)
          else args.push('--ro-bind', src, target)
        } else if (st.isFile()) {
          args.push('--ro-bind', src, target)
        }
      }
    }
    walkReaderRoot(mountWork, '', 0)
  } else {
    args.push(w.writer ? '--bind' : '--ro-bind', mountWork, '/work')
  }

  const pendingRemountRo: string[] = []
  for (const m of directDepMounts) {
    args.push('--ro-bind', m.src, m.target)
    if (m.venvRoot) {
      args.push('--setenv', 'VIRTUAL_ENV', m.target)
      if (!inside('/usr', m.venvRoot)) args.push('--ro-bind', m.venvRoot, m.venvRoot)
    }
  }
  for (const [depRoot, depList] of mergedMountsByDep) {
    const ov = buildMergedDepOverlayArgs(mountWork, depRoot, depList, !w.writer)
    args.push(...ov.args)
    if (ov.remountRoTarget) pendingRemountRo.push(ov.remountRoTarget)
  }
  args.push(
    '--setenv',
    'PATH',
    [
      '/work/.venv/bin',
      '/work/venv/bin',
      '/work/node_modules/.bin',
      ...paths,
      '/opt/omen-bin',
      '/usr/local/bin',
      '/usr/bin',
      '/bin',
    ].join(':'),
  )
  args.push(
    '--setenv',
    'PYTHONDONTWRITEBYTECODE',
    '1',
    '--setenv',
    'CARGO_TARGET_DIR',
    '/tmp/target',
    '--setenv',
    'PIP_CACHE_DIR',
    '/tmp/pip-cache',
  )
  for (const k of [
    'npm',
    'pnpm',
    'vite',
    'jest',
    'eslint',
    'python',
    'cargo',
    'go',
    'uv',
    'gomod',
    'tmp',
  ])
    args.push('--dir', '/tmp/omen-cache/' + k)
  args.push('--dir', '/tmp/target', '--dir', '/tmp/pip-cache')
  for (const [k, v] of Object.entries({
    XDG_CACHE_HOME: '/tmp/omen-cache',
    npm_config_cache: '/tmp/omen-cache/npm',
    npm_config_store_dir: '/tmp/omen-cache/pnpm',
    UV_CACHE_DIR: '/tmp/omen-cache/uv',
    GOCACHE: '/tmp/omen-cache/go',
    GOMODCACHE: '/tmp/omen-cache/gomod',
    TMPDIR: '/tmp/omen-cache/tmp',
    PYTHONPYCACHEPREFIX: '/tmp/omen-cache/python',
    GIT_CONFIG_NOSYSTEM: '1',
    GIT_CONFIG_GLOBAL: '/dev/null',
    GIT_OPTIONAL_LOCKS: '0',
  }))
    args.push('--setenv', k, v)
  if (depCacheOverlays) {
    for (const name of DEP_CACHE_SUBDIRS) {
      if (depCacheOverlays[name]) args.push('--tmpfs', '/work/node_modules/' + name)
    }
  } else {
    const modRoot = join(
      effectiveDeps.includes('node_modules') ? job.repo.path : mountWork,
      'node_modules',
    )
    for (const name of DEP_CACHE_SUBDIRS) {
      let hasTracked = false
      if (git === 'VALID') {
        try {
          hasTracked =
            decodeStrictUtf8Records(
              gitRaw(w.path, 'ls-files', '-z', '--', 'node_modules/' + name),
            ).length > 0
        } catch (e) {
          // R57 P1-03: Preserve transient FS/Git subprocess errors instead of wrapping in `MOUNT_PREPARE_FAILED`!
          if (isTransientGitSubprocessError(e)) {
            if (isTransientFsError(e)) throw e
            throw new OperationalFsError(
              'Transient Git error inspecting tracked files under node_modules/' + name + ': ' + err(e),
              'EIO',
            )
          }
          throw Error(
            'MOUNT_PREPARE_FAILED: failed to inspect tracked files under node_modules/' +
              name +
              ': ' +
              err(e),
          )
        }
      }
      if (
        !hasTracked &&
        lstatSync(modRoot, { throwIfNoEntry: false })?.isDirectory() &&
        lstatSync(join(modRoot, name), { throwIfNoEntry: false })?.isDirectory()
      )
        args.push('--tmpfs', '/work/node_modules/' + name)
    }
  }
  let projection
  if (frozenGit) {
    // P0-02: Build read-only Git projection DIRECTLY from frozen (commitOid, treeOid) — NEVER mutable HEAD!
    projection = gitViewFromCommit({
      ...frozenGit,
      projectionRoot: dir(job.attempt),
    })
  } else if (git === 'VALID') {
    try {
      projection = gitView(w, dir(job.attempt))
    } catch (e) {
      // R58 P1-04: ALWAYS propagate transient Git/FS projection errors for BOTH writers AND readers
      // before applying the permanent broken-repository fallback so a shared reader host never
      // launches without its mounted Git projection!
      if (isTransientGitSubprocessError(e)) {
        if (isTransientFsError(e)) throw e
        throw new OperationalFsError('Transient Git projection error: ' + err(e), 'EIO')
      }
      if (w.writer) throw e
    } // A broken object graph must not expose host metadata.
  }
  // P2-03: Verify actual mounted Git projection & tool/dep identities match the frozen
  // environment fingerprint so a warm Host can NEVER launch with stale/mismatched mounts!
  if (!test && !w.writer && w.path === job.repo.path && job.facts?.envFingerprint) {
    const mountedGit: GitProjectionIdentity = projection
      ? {
          state: 'VALID',
          commonIdentity: projection.commonIdentity,
          headOid: projection.oid,
          symbolicHead: projection.symbolicHead,
        }
      : gitProjectionIdentity(w.path)
    const actualFp = computeEnvFingerprint(
      job.repo.path,
      effectiveDeps,
      effectiveToolDirs,
      w.path,
      mountedGit,
    )
    check(
      actualFp === job.facts.envFingerprint,
      'ENV_FINGERPRINT_CHANGED: repository environment or Git projection changed before sandbox launch',
    )
  }
  if (projection) {
    const usePointer = isolatedVerifyWork || frozenGit ? true : Boolean(meta?.isFile())
    const location = usePointer ? '/run/omen/git' : '/work/.git'
    args.push(
      '--ro-bind',
      projection.view,
      location,
      '--ro-bind',
      projection.objects,
      location + '/objects',
    )
    if (usePointer) args.push('--ro-bind', join(projection.view, 'pointer'), '/work/.git')
  } else if (meta?.isDirectory()) args.push('--tmpfs', '/work/.git', '--remount-ro', '/work/.git')
  else if (meta?.isFile()) args.push('--ro-bind', '/dev/null', '/work/.git')
  for (const roTarget of pendingRemountRo) args.push('--remount-ro', roTarget)
  if (readerNeedsWorkTmpfs) args.push('--remount-ro', '/work')
  args.push('--chdir', '/work')
  if (test) {
    const facts = job.facts ?? resolveFacts(job.repo, true)
    const verifyCmd = facts.scopedVerify ?? facts.verify
    check(verifyCmd.length > 0, 'Missing verification command')
    return [...args, '--', ...verifyCmd]
  }
  // Never expose an authenticated profile or egress proxy to offline tasks or verification commands.
  if (job.repo.network) {
    args.push(...injectFiles(seed))
    if (egress) {
      args.push(
        '--dir',
        '/run/omen',
        '--bind',
        egress.egressSocket,
        '/run/omen/egress.sock',
        '--setenv',
        'OMEN_EGRESS_SOCK',
        '/run/omen/egress.sock',
      )
      if (egress.localPorts.length)
        args.push('--setenv', 'OMEN_LOCAL_PORTS', egress.localPorts.join(','))
    }
  }
  // Codex can start shell snapshot validation before its background mkdir finishes.
  if (e.engine === 'codex') args.push('--dir', '/home/omen/.codex/shell_snapshots')
  if (!test && e.engine === 'gemini') {
    const geminiInputs = privateDir(join(dir(job.hostId || job.attempt), 'gemini-inputs'))
    args.push(
      '--dir',
      '/run/omen',
      '--ro-bind',
      geminiInputs,
      '/run/omen/gemini-inputs',
      '--setenv',
      'OMEN_GEMINI_INPUTS_DIR',
      '/run/omen/gemini-inputs',
    )
  }
  if (job.session) {
    check(job.resumeFrom && /^[0-9a-f-]{36}$/.test(job.resumeFrom), 'Missing session checkpoint')
    const archive = join(dir(job.resumeFrom), 'native-session')
    check(
      lstatSync(archive).isFile() && realpathSync(archive) === archive,
      'Invalid session checkpoint',
    )
    args.push('--ro-bind', archive, archivePath)
  }
  args.push(
    ...engineMounts(e.engine),
    '--ro-bind',
    dist,
    '/opt/omen',
    '--',
    '/opt/omen-bin/node',
    '/opt/omen/engine.js',
  )
  // Revalidate persisted reader dep stamps immediately before returning launch args so
  // dependency changes occurring during Git projection or arg assembly enter environment_changed.
  if (!test && !w.writer && job.expectedWriter && job.readerView?.depStamps?.length) {
    check(
      job.readerView.depStamps.every((s) => statStamp(s.path) === s.stamp),
      'ENV_FINGERPRINT_CHANGED: host dependency directory changed before sandbox launch',
    )
  }
  return args
}

// R49 P1-10: Nonblocking append-mode log opener (`O_NONBLOCK | O_NOFOLLOW` + `fstatSync().isFile()`)
// so an existing FIFO or special file at `events`/`verify`/`stderr`/`host-stderr` never blocks open!
export function openAppendLogStreamNonBlocking(p: string): {
  stream?: WriteStream
  failed: boolean
} {
  let fd = -1
  try {
    fd = openSync(
      p,
      constants.O_WRONLY |
        constants.O_CREAT |
        constants.O_APPEND |
        constants.O_NOFOLLOW |
        (constants.O_NONBLOCK ?? 0),
      0o600,
    )
    if (!fstatSync(fd).isFile()) {
      closeSync(fd)
      return { failed: true }
    }
    return { stream: createWriteStream('', { fd, autoClose: true }), failed: false }
  } catch {
    if (fd !== -1) {
      try {
        closeSync(fd)
      } catch {}
    }
    return { failed: true }
  }
}

export async function execute(
  job: Job,
  test: boolean,
  signal: AbortSignal,
  ready?: () => void,
  onOutcome?: (outcome: Outcome) => void,
  onArchived?: (resumable: boolean, warning?: string) => void,
): Promise<Outcome> {
  const out = dir(job.attempt)
  const cooperative = !test && ['gemini', 'codex'].includes(job.endpoint.engine)
  const boxCtrl = cooperative ? new AbortController() : undefined
  let childRef: import('node:child_process').ChildProcessWithoutNullStreams | undefined
  let dispatched = false
  let result: Outcome | undefined
  let cancelEscalation: NodeJS.Timeout | undefined
  let stdinEnded = false
  const endChildStdin = () => {
    if (stdinEnded || !childRef) return
    stdinEnded = true
    try {
      childRef.stdin.end()
    } catch {}
  }
  const onAbort = () => {
    if (!boxCtrl) return
    if (!dispatched || !childRef) {
      boxCtrl.abort()
      return
    }
    if (result) {
      endChildStdin()
      if (!cancelEscalation) {
        cancelEscalation = setTimeout(() => {
          boxCtrl.abort()
        }, 5000)
        cancelEscalation.unref?.()
      }
      return
    }
    if (!stdinEnded) {
      stdinEnded = true
      try {
        childRef.stdin.write(JSON.stringify({ cancel: job.attempt }) + '\n')
        childRef.stdin.end()
      } catch {}
    }
    if (!cancelEscalation) {
      cancelEscalation = setTimeout(() => {
        boxCtrl.abort()
      }, 5000)
      cancelEscalation.unref?.()
    }
  }
  if (cooperative) {
    if (signal.aborted) boxCtrl!.abort()
    else signal.addEventListener('abort', onAbort, { once: true })
  }
  let box: StartedBox
  try {
    box = await startBox(job, test, boxCtrl ? boxCtrl.signal : signal)
  } catch (e) {
    if (cooperative) signal.removeEventListener('abort', onAbort)
    if (test) throw e
    const msg = err(e)
    // R31 P1-01 & R55 P1-03: Pre-launch dependency/environment drift OR transient FS error
    // (`EIO`/`EMFILE`) during `startBox()` (including post-async writer `verifyWorkspace()`) is
    // proven-unstarted and MUST enter the recoverable `environment_changed` retry path instead of
    // permanent `prepareFailure`!
    if (msg.includes('ENV_FINGERPRINT_CHANGED')) {
      return { answer: '', fault: 'environment_changed', uncertain: false, reason: msg }
    }
    if (isTransientGitSubprocessError(e)) {
      return {
        answer: '',
        fault: 'environment_changed',
        uncertain: false,
        reason: 'TRANSIENT_PREPARE_FS_ERROR: ' + msg,
      }
    }
    return prepareFailure(e)
  }
  const child = box.process
  childRef = child
  if (test && child.pid) registerVerifierPid(job.attempt, child.pid)
  const logOpen = openAppendLogStreamNonBlocking(join(out, test ? 'verify' : 'events'))
  const log = logOpen.stream
  const observe = journal(job, logOpen)
  const stderrOpen = openAppendLogStreamNonBlocking(join(out, 'stderr'))
  const stderr = stderrOpen.stream
  child.stderr.on('error', () => {})
  if (stderr) {
    stderr.on('error', () => {
      try {
        child.stderr.unpipe(stderr)
      } catch {}
      child.stderr.resume()
    })
    child.stderr.pipe(stderr)
  } else {
    child.stderr.resume()
  }
  child.stdin.on('error', () => {})
  if (test) endChildStdin()
  const exit = new Promise<number | null>((resolve, reject) => {
    child.once('error', reject)
    child.once('close', resolve)
  })
  const tempArchive = join(out, 'archive.partial')
  let archiveStream: WriteStream | undefined,
    archiveSize = 0,
    archiveFailed = false,
    archiveFinalized = false
  let seq = 0,
    startedAt: number | undefined,
    firstEventAt: number | undefined,
    firstTextAt: number | undefined
  const tDispatch = Date.now()
  const notifyArchived = (resumable: boolean, warning?: string) => {
    try {
      onArchived?.(resumable, warning)
    } catch {}
  }
  const finalizeArchive = async (resumable: boolean, warning?: string) => {
    if (archiveFinalized) return
    archiveFinalized = true
    if (archiveStream) {
      archiveStream.end()
      try {
        await finished(archiveStream)
        if (!archiveFailed && resumable && archiveSize > 0) {
          await rename(tempArchive, join(out, 'native-session'))
          notifyArchived(true)
          return
        }
        await unlink(tempArchive).catch(() => {})
      } catch {
        await unlink(tempArchive).catch(() => {})
      }
    }
    notifyArchived(false, warning ?? 'Session archive unavailable')
  }
  const collect = (async () => {
    for await (const line of createInterface({ input: child.stdout, crlfDelay: Infinity })) {
      if (line.length > 32e6) {
        child.kill('SIGKILL')
        throw Error('Output limit')
      }
      if (test) {
        if (!observe.logFailed && log) log.write(line + '\n')
        continue
      }
      const x = JSON.parse(line)
      if (!dispatched) {
        check(x.ready === true, 'Missing engine handshake')
        if (cooperative && signal.aborted) {
          boxCtrl!.abort()
          continue
        }
        dispatched = true
        if (cooperative) {
          child.stdin.write(JSON.stringify(job) + '\n')
        } else {
          stdinEnded = true
          child.stdin.end(JSON.stringify(job) + '\n')
        }
        continue
      }
      if (x.drain || x.archiving) continue
      if (x.started) {
        startedAt = Date.now()
        try {
          ready?.()
        } catch {}
        continue
      }
      if (typeof x.archive === 'string') {
        if (!archiveFailed && !job.workspace.writer) {
          const chunk = Buffer.from(x.archive, 'base64')
          archiveSize += chunk.length
          if (archiveSize > 96 * 1024 * 1024) archiveFailed = true
          else {
            if (!archiveStream) {
              archiveStream = createWriteStream(tempArchive, { flags: 'wx', mode: 0o600 })
              archiveStream.on('error', () => {
                archiveFailed = true
              })
            }
            archiveStream.write(chunk)
          }
        }
        continue
      }
      if (x.archiveDone) {
        await finalizeArchive(Boolean(x.resumable), x.sessionWarning)
        if (cooperative && result) endChildStdin()
        continue
      }
      if (x.event) {
        const now = Date.now()
        if (firstEventAt === undefined) firstEventAt = now
        if (firstTextAt === undefined && isModelTextEvent(x.event)) firstTextAt = now
        observe(x.event)
      } else if (!x.outcome) observe.fail('Missing engine event')
      if (
        log && !log.destroyed &&
        !log.write(JSON.stringify({ seq: ++seq, at: Date.now(), event: x.event ?? 'end' }) + '\n')
      ) {
        // R48 P2-16: Explicitly remove all losing listeners when any event settles so repeated
        // backpressure never accumulates listeners on `log`!
        await new Promise<void>((resolve) => {
          const done = () => {
            log.off('drain', done)
            log.off('error', done)
            log.off('close', done)
            resolve()
          }
          log.once('drain', done)
          log.once('error', done)
          log.once('close', done)
        })
      }
      if (x.outcome) {
        const now = Date.now()
        await observe.close()
        const enriched: Outcome = {
          ...observe.outcome(applyHostAbort(job, x.outcome, signal)),
          generation: box.generation,
          timings: {
            ...(x.outcome.timings ?? {}),
            engineStartMs: startedAt ? Math.max(0, startedAt - tDispatch) : undefined,
            firstEventMs: firstEventAt ? Math.max(0, firstEventAt - (startedAt ?? tDispatch)) : undefined,
            ttftMs: firstTextAt ? Math.max(0, firstTextAt - (startedAt ?? tDispatch)) : undefined,
            runMs: Math.max(0, now - (startedAt ?? tDispatch)),
          },
        }
        result = enriched
        onOutcome?.(enriched)
        if (cooperative) {
          const expectsArchive = Boolean(enriched.session && !job.workspace.writer && !enriched.fault)
          if (!expectsArchive || archiveFinalized) endChildStdin()
        }
      }
    }
  })()
  try {
    const [code] = await Promise.all([exit, collect])
    if (test)
      return {
        answer: '',
        verified: code === 0,
        ...(code === 0 ? {} : { fault: 'task', reason: 'Verification failed' }),
      }
    if (!dispatched) return prepareFailure('Sandbox closed before handshake. See stderr')
    if (code !== 0 || !result || typeof result.answer !== 'string') {
      // R42 P1-04: Preserve already-captured provider accounting (measuredMicroUsd, usage,
      // session, fault/delay) when the child process exits abnormally during shutdown!
      return result
        ? {
            ...result,
            answer: typeof result.answer === 'string' ? result.answer : '',
            fault: result.fault ?? 'crash',
            verified: false,
            verifiedDigest: undefined,
            uncertain: true,
            reason:
              (result.reason ? result.reason + '; ' : '') +
              'Engine process exited abnormally (' +
              String(code) +
              ')',
          }
        : observe.outcome({ answer: '', fault: 'host_lost', reason: 'Engine process failed' })
    }
    if (!archiveFinalized && archiveStream) await finalizeArchive(Boolean(result.resumable))
    return result
  } catch (e) {
    child.kill('SIGKILL')
    if (!dispatched && !test) {
      if (isTransientGitSubprocessError(e)) {
        return {
          answer: '',
          fault: 'environment_changed',
          uncertain: false,
          reason: 'TRANSIENT_PREPARE_FS_ERROR: ' + err(e),
        }
      }
      return prepareFailure(e)
    }
    if (result) {
      return {
        ...result,
        answer: typeof result.answer === 'string' ? result.answer : '',
        fault: result.fault ?? 'crash',
        verified: false,
        verifiedDigest: undefined,
        uncertain: true,
        reason: (result.reason ? result.reason + '; ' : '') + 'Engine shutdown error: ' + err(e),
      }
    }
    return observe.outcome({ answer: '', fault: 'host_lost', reason: err(e) })
  } finally {
    if (cooperative) {
      signal.removeEventListener('abort', onAbort)
      if (cancelEscalation) {
        clearTimeout(cancelEscalation)
        cancelEscalation = undefined
      }
    }
    if (test) unregisterVerifierPid(job.attempt)
    await observe.close()
    if (stderr) {
      stderr.end()
      await finished(stderr).catch(() => {})
    }
    await box.egress?.close()
    box.cleanup?.()
  }
}

export function isModelTextEvent(event: any): boolean {
  if (!event || typeof event !== 'object') return false
  if (typeof event.step_update?.text_delta === 'string' && event.step_update.text_delta.length > 0)
    return true
  if (
    event.method === 'item/agentMessage/delta' ||
    (event.method === 'item/completed' && event.params?.item?.type === 'agentMessage')
  )
    return true
  const t = String(event.type ?? '')
  const d = event.data ?? event.properties ?? {}
  if (
    (t === 'message.part.updated' || t === 'session.message.part.updated' || t.includes('text.delta')) &&
    (d.part?.type === 'text' || typeof d.delta === 'string' || typeof d.text === 'string')
  )
    return true
  return false
}

export function journal(j: Job, log?: ReturnType<typeof openAppendLogStreamNonBlocking>) {
  let seq = 0, completed = false
  type Evidence = { seq: number; operation: string; kind: string; id?: string | number }
  function mark(evidence: Evidence) {
    record.firstExternalEvidence ??= evidence
    record.possiblyExternal = true
  }
  function record(event: any) {
    const d = event?.data ?? event?.properties ?? event?.params ?? event
    const a = event?.params?.item ?? event?.step_update?.tool_info ?? d?.part ??
      (typeof d?.tool === 'object' ? d.tool : d)
    const operation = event?.method ?? event?.type ?? event?.step_update?.state ?? event?.event
    const type = a?.type
    if (operation === 'omen/unattributedEvent') return record.fail('Unattributed Codex event')
    if ((!event?.step_update && (typeof operation !== 'string' || !operation)) ||
        (/^item\/(started|completed)$/.test(operation) && (!type || typeof type !== 'string')))
      return record.fail('Missing or corrupt event')
    // Discovery lists can contain external tool names without calling any tool.
    if (/^(?:mcpServer|mcp)\/(?:startupStatus\/updated$|status\/updated$|list)/i.test(operation) &&
        type !== 'mcpToolCall' && !d.toolCallID) return
    if (operation === 'turn/completed') {
      const turn = d.turn
      completed = !!(d.threadId ?? d.thread?.id) && !!turn?.id &&
        ['interrupted', 'completed', 'failed'].includes(turn.status)
      if (!completed) record.fail('Malformed turn completion')
      return
    }
    if (operation === 'item/agentMessage/delta' || operation === 'thread/tokenUsage/updated') return
    // Local commands cannot reach external hosts under kernel isolation. Inspect
    // tool identities, never command arguments, message text or discovery payloads.
    const fields = [type, a?.name, a?.toolName, a?.toolID, a?.tool, a?.tool?.name,
      a?.function?.name, a?.action?.type, a?.action?.name]
    const kind = fields.filter((v) => typeof v === 'string').join(' ')
    const external = /mcp|browser|external|plugin|web[_.-]?(?:fetch|search)|read_url|search_web/i
    const remote = type === 'mcpToolCall' || external.test(kind) || external.test(operation)
    const action = /fileChange|tool|command|edit|shell|write|patch|search|read|glob|grep/i
    if (!remote && !action.test(kind) && !action.test(operation)) return
    const id = a?.id ?? a?.callID ?? d.callID ?? d.toolCallID ?? event.step_update?.step_index
    const evidence = {
      seq: ++seq, operation: String(operation ?? '').slice(0, 120), kind: kind.slice(0, 160),
      id: typeof id === 'string' ? id.slice(0, 120) : typeof id === 'number' ? id : undefined,
    }
    if (remote && j.repo.network) mark(evidence)
    const data = JSON.stringify({
      possiblyExternal: record.possiblyExternal,
      ...evidence,
      attempt: j.attempt,
      terminal: /completed|failed|done|finished/i.test(operation),
      at: Date.now(),
    })
    try {
      appendFileSync(join(dir(j.attempt), 'operations'), data + '\n', { mode: 0o600 })
    } catch {
      record.fail('Operations log write failed', seq)
    }
  }
  record.firstExternalEvidence = undefined as Evidence | undefined
  record.possiblyExternal = false
  record.logFailed = false
  record.fail = (reason: string, at = seq + 1) => {
    record.logFailed = true
    mark({ seq: at, operation: reason, kind: 'logFailed' })
  }
  const failed = () => record.fail('Event log write failed')
  if (log?.failed) failed()
  log?.stream?.on('error', failed)
  record.close = async () => {
    if (log?.stream && !log.stream.writableEnded) {
      log.stream.end()
      await finished(log.stream).catch(failed)
    }
  }
  record.outcome = (out: Outcome): Outcome => {
    if (out.prepareFailed) return out
    const lost = out.fault === 'host_lost' || out.stopReason === 'host_lost'
    const missing = j.endpoint.engine === 'codex' && (!completed || out.turnCompleted === false)
    if (lost || missing)
      mark({ seq: seq + 1, operation: lost ? 'host_lost' : 'Missing turn completion', kind: 'channel' })
    const possiblyExternal = record.possiblyExternal || !!out.possiblyExternal
    return {
      ...out,
      possiblyExternal,
      externalEvidence: JSON.stringify(record.firstExternalEvidence) ?? out.externalEvidence,
      logFailed: record.logFailed || !!out.logFailed,
      ...(lost ? { stopReason: out.stopReason ?? 'host_lost' } : {}),
      ...(j.endpoint.engine === 'codex' ? { turnCompleted: !missing } : {}),
      ...(lost || missing || record.logFailed || (out.fault && possiblyExternal) ? { uncertain: true } : {}),
    }
  }
  return record
}
