import {
  chmodSync,
  constants,
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  realpathSync,
  rmdirSync,
  rmSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs'
import { createServer as createTcpServer } from 'node:net'
import { spawn, spawnSync, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { homedir } from 'node:os'
import { basename, dirname, isAbsolute, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { parse as parseJsonc } from 'jsonc-parser'
import { check, dir, privateDir, state } from './paths.js'
import { childEnv, terminal, withDarwinSystemProxies } from './network.js'
import {
  isTransientFsError,
  isTransientGitSubprocessError,
  OperationalFsError,
  profileHome,
  projectProfile,
  type Identity,
  type Projection,
  type Scope,
} from './profiles.js'
import {
  inspectProviderEgress,
  startEgressProxy,
  type EgressProxy,
} from './egress-proxy.js'
import {
  gitState,
  gitView,
  gitViewFromCommit,
  statStamp,
  verifyFrozenReaderViewBinding,
  verifyWorkspace,
} from './work.js'
import {
  decodeStrictUtf8Records,
  gitEnv,
  gitProjectionIdentity,
  type GitProjectionIdentity,
} from './git-capability.js'
import { computeEnvFingerprint, resolveFacts } from './facts.js'
import { toolRoot, inside } from './project.js'
import { resolveProjectTools } from './toolchain.js'
import {
  binary,
  planDepMounts,
  resolveEngineLaunch,
  type PlannedDepMount,
  type StartedBox,
} from './sandbox.js'
import type { Endpoint, Job } from './types.js'

const dist = realpathSync(dirname(fileURLToPath(import.meta.url)))
export const SANDBOX_EXEC = '/usr/bin/sandbox-exec'

export function sbQuote(value: string): string {
  check(!/[\0\r\n]/.test(value), 'Invalid Seatbelt path')
  return '"' + value.replaceAll('\\', '\\\\').replaceAll('"', '\\"') + '"'
}

function canonicalOrSelf(p: string): string {
  try {
    return realpathSync(p)
  } catch {
    return resolve(p)
  }
}

function ancestorsUnder(root: string, target: string): string[] {
  const out: string[] = []
  let cur = dirname(target)
  while (cur.length > root.length && cur.startsWith(root + '/')) {
    out.push(cur)
    const next = dirname(cur)
    if (next === cur) break
    cur = next
  }
  return out
}

export interface SeatbeltSpec {
  userHome: string
  readRoots: string[]
  /** Single files allowed for read access without exposing their parent directory (e.g. ~/.local/bin/uv). */
  readLiterals?: string[]
  writeRoots: string[]
  interactive?: boolean
  /** When true, full outbound network is allowed (only for admin account login/status/quota). */
  allowFullNetwork?: boolean
  /** Specific localhost TCP ports allowed for outbound connections (EgressProxy & localPortMap). */
  outboundLoopbackPorts?: number[]
  /** Specific localhost TCP ports allowed for bind + inbound + outbound (e.g. OpenCode private server). */
  serverLoopbackPorts?: number[]
}

// Pure Apple Seatbelt (SBPL) generator — enforces kernel-level filesystem read/write
// confinement and per-port network isolation equivalent to Linux bubblewrap --unshare-all.
export function buildSeatbeltProfile(spec: SeatbeltSpec): string {
  const home = canonicalOrSelf(spec.userHome)
  const readRoots = [...new Set(spec.readRoots.map(canonicalOrSelf).filter(Boolean))]
  const readLiterals = [...new Set((spec.readLiterals ?? []).map(canonicalOrSelf).filter(Boolean))]
  const writeRoots = [...new Set(spec.writeRoots.map(canonicalOrSelf).filter(Boolean))]
  const metaDirs = new Set<string>([home])
  for (const r of [...readRoots, ...readLiterals, ...writeRoots]) {
    if (r === home || r.startsWith(home + '/')) {
      for (const anc of ancestorsUnder(home, r)) metaDirs.add(anc)
    }
  }

  const lines: string[] = [
    '(version 1)',
    '(allow default)',
    // Deny all filesystem writes except explicitly granted roots and standard null/tty devices.
    '(deny file-write*)',
    '(allow file-write* (literal "/dev/null") (literal "/dev/dtracehelper") (literal "/dev/random") (literal "/dev/urandom")' +
      (spec.interactive ? ' (literal "/dev/tty") (regex #"^/dev/ttys[0-9]+$")' : '') +
      (writeRoots.length ? ' ' + writeRoots.map((p) => `(subpath ${sbQuote(p)})`).join(' ') : '') +
      ')',
    // Confine reads under real user HOME: deny entire HOME first, then open ONLY allowed roots/literals
    // plus traversal metadata for their ancestor directories.
    `(deny file-read* (subpath ${sbQuote(home)}))`,
    '(allow file-read-metadata ' +
      [...metaDirs].map((p) => `(literal ${sbQuote(p)})`).join(' ') +
      ')',
  ]
  const readFilters = [
    ...readRoots.map((p) => `(subpath ${sbQuote(p)})`),
    ...readLiterals.map((p) => `(literal ${sbQuote(p)})`),
  ]
  if (readFilters.length) {
    lines.push('(allow file-read* ' + readFilters.join(' ') + ')')
  }

  // Network confinement: deny all network unless explicitly permitted.
  // Also deny SystemConfiguration configd lookup so macOS HTTP clients (e.g. Rust reqwest)
  // do not read host system proxies (scutil --proxy) and instead route cleanly through
  // Omen's Seatbelt-permitted EgressProxy TCP listener (HTTP_PROXY/HTTPS_PROXY).
  if (!spec.allowFullNetwork) {
    lines.push('(deny network*)')
    lines.push('(deny mach-lookup (global-name "com.apple.SystemConfiguration.configd"))')
    for (const port of spec.outboundLoopbackPorts ?? []) {
      check(Number.isInteger(port) && port >= 1024 && port <= 65535, 'Invalid outbound port')
      lines.push(`(allow network-outbound (remote ip "localhost:${port}"))`)
    }
    for (const port of spec.serverLoopbackPorts ?? []) {
      check(Number.isInteger(port) && port >= 1024 && port <= 65535, 'Invalid server port')
      lines.push(`(allow network-bind (local ip "localhost:${port}"))`)
      lines.push(`(allow network-inbound (local ip "localhost:${port}"))`)
      lines.push(`(allow network-outbound (remote ip "localhost:${port}"))`)
    }
  }
  return lines.join('\n')
}

async function allocateLoopbackPort(): Promise<number> {
  const srv = createTcpServer()
  await new Promise<void>((resolvePromise, reject) => {
    srv.once('error', reject)
    srv.listen(0, '127.0.0.1', () => {
      srv.off('error', reject)
      resolvePromise()
    })
  })
  const addr = srv.address()
  const port = typeof addr === 'object' && addr ? addr.port : 0
  await new Promise<void>((resolvePromise) => srv.close(() => resolvePromise()))
  check(port >= 1024 && port <= 65535, 'Failed to allocate loopback port')
  return port
}

export function rewriteLocalBaseUrls(
  raw: Buffer,
  localPortMap?: Map<number, number>,
  localTargetMap?: Map<string, number>,
): Buffer {
  let text = raw.toString('utf8')
  const v4Ports = new Map<number, number>()
  const v6Ports = new Map<number, number>()
  if (localTargetMap?.size) {
    for (const [k, mappedPort] of localTargetMap.entries()) {
      const [fam, portStr] = k.split(':')
      const realPort = Number(portStr)
      if (!Number.isInteger(realPort)) continue
      if (fam === 'v6') v6Ports.set(realPort, mappedPort)
      else v4Ports.set(realPort, mappedPort)
    }
  } else if (localPortMap?.size) {
    for (const [realPort, mappedPort] of localPortMap.entries()) {
      v4Ports.set(realPort, mappedPort)
      v6Ports.set(realPort, mappedPort)
    }
  }
  for (const [realPort, mappedPort] of v6Ports.entries()) {
    // Preserve [::1] host identity so HTTPS IPv6-only certificates pass TLS checkServerIdentity!
    const v6Re = new RegExp(`(https?):\\/\\/\\[::1\\]:${realPort}(?=[/"'\\s,}\\]]|$)`, 'gi')
    text = text.replace(v6Re, `$1://[::1]:${mappedPort}`)
  }
  for (const [realPort, mappedPort] of v4Ports.entries()) {
    const v4Re = new RegExp(
      `(https?:\\/\\/(?:127\\.0\\.0\\.1|localhost)):${realPort}(?=[/"'\\s,}\\]]|$)`,
      'gi',
    )
    text = text.replace(v4Re, `$1:${mappedPort}`)
  }
  return Buffer.from(text, 'utf8')
}

const EMBEDDED_WORK_RE = /(^|[\s"'=:,(;<>&|!{`])\/work(?=$|\/|[\s"'&|;),<>}`])/g
const SHELL_NAMES = new Set(['sh', 'bash', 'zsh', 'dash', 'ksh'])

function isShellBoundaryBefore(ch: string | undefined): boolean {
  return ch === undefined || /[\s"'=:,(;<>&|!{`]/.test(ch)
}

function isShellBoundaryAfter(ch: string | undefined): boolean {
  return ch === undefined || ch === '/' || /[\s"'&|;),<>}`]/.test(ch)
}

function formatShellMountWork(mountWork: string, quoteCtx: 'none' | "'" | '"'): string {
  if (quoteCtx === '"') return mountWork.replace(/([\\"$`])/g, '\\$1')
  if (quoteCtx === "'") return mountWork.replace(/'/g, "'\\''")
  if (/^[A-Za-z0-9_./:@+-]+$/.test(mountWork)) return mountWork
  return "'" + mountWork.replace(/'/g, "'\\''") + "'"
}

function translateShellScriptWorkPaths(script: string, mountWork: string): string {
  let out = ''
  const frames: { quote: 'none' | "'" | '"'; parens: number; isCmdSub: boolean }[] = [
    { quote: 'none', parens: 0, isCmdSub: false },
  ]
  let escaped = false
  let i = 0
  while (i < script.length) {
    const top = frames[frames.length - 1]
    const ch = script[i]
    if (top.quote === 'none') {
      if (escaped) {
        out += ch
        escaped = false
        i++
        continue
      }
      if (ch === '\\') {
        out += ch
        escaped = true
        i++
        continue
      }
      if (ch === '#' && (i === 0 || /[\s;&|()<>]/.test(script[i - 1]))) {
        while (i < script.length && script[i] !== '\n') out += script[i++]
        continue
      }
      if (ch === '$' && script[i + 1] === '(') {
        frames.push({ quote: 'none', parens: 0, isCmdSub: true })
        out += '$('
        i += 2
        continue
      }
      if (ch === '(') {
        top.parens++
        out += ch
        i++
        continue
      }
      if (ch === ')') {
        if (top.parens > 0) top.parens--
        else if (top.isCmdSub && frames.length > 1) frames.pop()
        out += ch
        i++
        continue
      }
      if (ch === "'" || ch === '"') {
        top.quote = ch
        out += ch
        i++
        continue
      }
    } else if (top.quote === "'") {
      if (ch === "'") {
        top.quote = 'none'
        out += ch
        i++
        continue
      }
    } else if (top.quote === '"') {
      if (escaped) {
        out += ch
        escaped = false
        i++
        continue
      }
      if (ch === '\\') {
        out += ch
        escaped = true
        i++
        continue
      }
      if (ch === '$' && script[i + 1] === '(') {
        frames.push({ quote: 'none', parens: 0, isCmdSub: true })
        out += '$('
        i += 2
        continue
      }
      if (ch === '"') {
        top.quote = 'none'
        out += ch
        i++
        continue
      }
    }

    if (
      script.startsWith('/work', i) &&
      isShellBoundaryBefore(i === 0 ? undefined : script[i - 1]) &&
      isShellBoundaryAfter(script[i + 5])
    ) {
      out += formatShellMountWork(mountWork, top.quote)
      i += 5
      continue
    }
    out += ch
    i++
  }
  return out
}

export function translateDarwinVerifyCmd(verify: string[], mountWork: string): string[] {
  const isShellCmd = verify.length >= 3 && SHELL_NAMES.has(basename(verify[0]))
  return verify.map((arg, idx) => {
    const isShellScript = isShellCmd && idx >= 2 && /^-[A-Za-z]*c[A-Za-z]*$/.test(verify[idx - 1])
    if (isShellScript) {
      return arg.includes('/work') ? translateShellScriptWorkPaths(arg, mountWork) : arg
    }
    if (arg === '/work') return mountWork
    if (arg.startsWith('/work/')) return join(mountWork, arg.slice(6))
    if (idx === 0 && arg.includes('/') && !isAbsolute(arg)) {
      return resolve(mountWork, arg)
    }
    if (arg.includes('/work')) {
      return arg.replace(EMBEDDED_WORK_RE, (_m, prefix: string) => prefix + mountWork)
    }
    return arg
  })
}

function createSandboxDirs(prefix: string) {
  const base = realpathSync(privateDir(join(state, 'darwin-boxes')))
  const boxDir = realpathSync(mkdtempSync(join(base, prefix + '-')))
  chmodSync(boxDir, 0o700)
  const homeDir = join(boxDir, 'home')
  const tmpDir = join(boxDir, 'tmp')
  mkdirSync(homeDir, { mode: 0o700 })
  mkdirSync(tmpDir, { mode: 0o700 })
  for (const sub of [
    'omen-bin',
    'omen-cache/npm',
    'omen-cache/pnpm',
    'omen-cache/vite',
    'omen-cache/jest',
    'omen-cache/eslint',
    'omen-cache/python',
    'omen-cache/cargo',
    'omen-cache/go',
    'omen-cache/uv',
    'omen-cache/gomod',
    'omen-cache/tmp',
    'target',
    'pip-cache',
  ]) {
    mkdirSync(join(tmpDir, sub), { recursive: true, mode: 0o700 })
  }
  return {
    boxDir,
    homeDir,
    tmpDir,
    cleanup: () => {
      try {
        rmSync(boxDir, { recursive: true, force: true })
      } catch {}
    },
  }
}

export function resolveOllamaHostEnv(egress?: Pick<EgressProxy, 'spec' | 'localPortMap' | 'localTargetMap'>): string | undefined {
  if (!egress) return undefined
  const t = egress.spec.localTargets?.find((x) => x.port === 11434)
  if (t) {
    const mapped = egress.localTargetMap?.get(`${t.family}:${t.port}`)
    if (!mapped) return undefined
    const host = t.family === 'v6' ? '[::1]' : '127.0.0.1'
    return `${t.protocol}//${host}:${mapped}`
  }
  const mapped = egress.localTargetMap?.get('v4:11434') ?? egress.localPortMap?.get(11434)
  return mapped ? `http://127.0.0.1:${mapped}` : undefined
}

export function ensureOllamaMappedBaseUrl(homeDir: string, mappedPort: number) {
  const mappedUrl = `http://127.0.0.1:${mappedPort}/v1`
  const jsonPath = join(homeDir, '.config/opencode/opencode.json')
  const jsoncPath = join(homeDir, '.config/opencode/opencode.jsonc')
  const existingPath = existsSync(jsonPath)
    ? jsonPath
    : existsSync(jsoncPath)
      ? jsoncPath
      : undefined
  let cfg: Record<string, any> = {}
  if (existingPath) {
    const errors: any[] = []
    const parsed = parseJsonc(readFileSync(existingPath, 'utf8'), errors, {
      allowTrailingComma: true,
    })
    if (!errors.length && parsed && typeof parsed === 'object') cfg = parsed
  }
  const hasExplicit =
    typeof cfg?.provider?.ollama?.options?.baseURL === 'string' ||
    typeof cfg?.providers?.ollama?.settings?.baseURL === 'string'
  if (hasExplicit) return
  if (cfg.providers && typeof cfg.providers === 'object' && !cfg.provider) {
    cfg.providers.ollama = {
      ...(cfg.providers.ollama ?? {}),
      settings: { ...(cfg.providers.ollama?.settings ?? {}), baseURL: mappedUrl },
    }
  } else {
    cfg.provider = { ...(cfg.provider ?? {}) }
    cfg.provider.ollama = {
      ...(cfg.provider.ollama ?? {}),
      options: { ...(cfg.provider.ollama?.options ?? {}), baseURL: mappedUrl },
    }
  }
  const target = existingPath ?? jsonPath
  mkdirSync(dirname(target), { recursive: true, mode: 0o700 })
  writeFileSync(target, JSON.stringify(cfg, null, 2) + '\n', { mode: 0o600 })
}

function materializeSeed(
  seed: Projection,
  homeDir: string,
  localPortMap?: Map<number, number>,
  endpoint?: Pick<Endpoint, 'engine' | 'provider'>,
  localTargetMap?: Map<string, number>,
) {
  try {
    for (const f of seed.files) {
      const dest = join(homeDir, f.relative)
      mkdirSync(dirname(dest), { recursive: true, mode: 0o700 })
      let data: Buffer = readFileSync(f.fd)
      if (
        (localPortMap?.size || localTargetMap?.size) &&
        (f.relative === '.config/opencode/opencode.json' ||
          f.relative === '.config/opencode/opencode.jsonc' ||
          f.relative === '.codex/config.toml')
      ) {
        data = rewriteLocalBaseUrls(data, localPortMap, localTargetMap)
      }
      writeFileSync(dest, data, { mode: 0o600, flag: 'wx' })
    }
    const ollamaPort = localTargetMap?.get('v4:11434') ?? localPortMap?.get(11434)
    if (endpoint?.engine === 'opencode' && endpoint.provider === 'ollama' && ollamaPort) {
      ensureOllamaMappedBaseUrl(homeDir, ollamaPort)
    }
  } finally {
    seed.close()
  }
}

export type MaterializedDarwinDeps = {
  readRoots: string[]
  cleanup: () => void
}

// Materializes safe host dependency symlinks into an isolated workspace (`mountWork !== repoReal`),
// keeping host dependency targets strictly read-only in Seatbelt and cleanly removing ONLY our
// verified symlinks + empty created parent directories BEFORE post-verify integrity checks run.
export function materializeDarwinDepLinks(
  mountWork: string,
  repoReal: string,
  plannedDepMounts: PlannedDepMount[],
): MaterializedDarwinDeps {
  const readRoots: string[] = []
  const createdLinks: { path: string; target: string }[] = []
  const createdDirs = new Set<string>()
  const cleanup = () => {
    for (let i = createdLinks.length - 1; i >= 0; i--) {
      const link = createdLinks[i]
      try {
        const st = lstatSync(link.path, { throwIfNoEntry: false })
        if (st?.isSymbolicLink() && readlinkSync(link.path) === link.target) {
          unlinkSync(link.path)
        }
      } catch {}
    }
    const sortedDirs = [...createdDirs].sort(
      (a, b) => b.split('/').length - a.split('/').length || b.localeCompare(a),
    )
    for (const d of sortedDirs) {
      try {
        const st = lstatSync(d, { throwIfNoEntry: false })
        if (st?.isDirectory() && !st.isSymbolicLink()) {
          rmdirSync(d)
        }
      } catch {}
    }
  }

  try {
    for (const m of plannedDepMounts) {
      const realSrc = canonicalOrSelf(m.src)
      readRoots.push(realSrc)
      if (!m.target.startsWith('/work/') || mountWork === repoReal) continue
      const rel = m.target.slice(6)
      if (!rel || rel.includes('..')) continue
      const dest = join(mountWork, rel)
      if (lstatSync(dest, { throwIfNoEntry: false })) continue
      const parts = rel.split('/')
      for (let i = 1; i < parts.length; i++) {
        const subDir = join(mountWork, parts.slice(0, i).join('/'))
        if (!existsSync(subDir)) createdDirs.add(subDir)
      }
      mkdirSync(dirname(dest), { recursive: true })
      symlinkSync(realSrc, dest)
      createdLinks.push({ path: dest, target: realSrc })
    }
  } catch (e) {
    cleanup()
    throw e
  }

  return { readRoots, cleanup }
}

// Builds a private per-Reader workspace view (`viewWork`) over a shared isolated workspace
// (`mountWork`) merged with `plannedDepMounts` using real directories + APFS CoW file clones
// (`COPYFILE_FICLONE`, zero-copy on APFS, fallback copy elsewhere) so:
// - concurrent Readers NEVER mutate `mountWork` or collide over dependency symlinks,
// - `rg --files` sees real directories & files (not skipped symlinks), and
// - `node <file>` resolves packages inside `viewWork/node_modules` (not back into `mountWork`).
export function buildDarwinReaderView(
  mountWork: string,
  viewWork: string,
  plannedDepMounts: PlannedDepMount[],
): { viewWork: string; readRoots: string[] } {
  mkdirSync(viewWork, { recursive: true, mode: 0o700 })
  const depTargetRels = new Set<string>()
  for (const m of plannedDepMounts) {
    if (!m.target.startsWith('/work/')) continue
    const rel = m.target.slice(6)
    if (!rel || rel.includes('..')) continue
    depTargetRels.add(rel)
  }

  const walk = (srcDir: string, relPrefix: string) => {
    for (const name of readdirSync(srcDir)) {
      const rel = relPrefix ? relPrefix + '/' + name : name
      if (rel === '.git' || depTargetRels.has(rel)) continue
      const srcPath = join(srcDir, name)
      const dstPath = join(viewWork, rel)
      const st = lstatSync(srcPath, { throwIfNoEntry: false })
      if (!st) continue
      if (st.isSymbolicLink()) {
        symlinkSync(readlinkSync(srcPath, { encoding: 'buffer' }), dstPath)
      } else if (st.isDirectory()) {
        mkdirSync(dstPath, { recursive: true })
        walk(srcPath, rel)
      } else if (st.isFile()) {
        copyFileSync(srcPath, dstPath, constants.COPYFILE_FICLONE)
        chmodSync(dstPath, st.mode & 0o777)
      }
    }
  }
  walk(mountWork, '')

  const readRoots: string[] = [viewWork]
  for (const m of plannedDepMounts) {
    const realSrc = canonicalOrSelf(m.src)
    readRoots.push(realSrc)
    if (!m.target.startsWith('/work/')) continue
    const rel = m.target.slice(6)
    if (!rel || rel.includes('..')) continue
    const dstPath = join(viewWork, rel)
    if (lstatSync(dstPath, { throwIfNoEntry: false })) continue
    mkdirSync(dirname(dstPath), { recursive: true })
    symlinkSync(realSrc, dstPath)
  }
  return { viewWork, readRoots }
}

function escapeGitIgnoreLine(rel: string): string {
  return '/' + rel.replace(/[\\*?[\]]/g, '\\$&')
}

// Git's `.gitignore` directory rules (e.g. `node_modules/`) do not match symlinks, so a
// symlinked host dependency directory in Darwin Seatbelt would appear as `?? node_modules`
// in `git status`. Check which symlinked directory mounts are ignored as directories in the
// workspace's Git view and emit a private `core.excludesFile` so Git parity matches Linux bwrap.
export function buildDarwinDepGitExcludeFile(
  gitDir: string,
  workTree: string,
  plannedDepMounts: PlannedDepMount[],
  excludeFile: string,
): string | undefined {
  const dirRels: string[] = []
  for (const m of plannedDepMounts) {
    if (!m.target.startsWith('/work/')) continue
    const rel = m.target.slice(6).replace(/\/+$/, '')
    if (!rel || rel.includes('..')) continue
    if (lstatSync(m.src, { throwIfNoEntry: false })?.isDirectory()) {
      dirRels.push(rel)
    }
  }
  if (!dirRels.length) return undefined
  const probes = dirRels.map((rel) => rel + '/')
  const res = spawnSync(
    'git',
    [
      '--git-dir=' + gitDir,
      '--work-tree=' + workTree,
      '-c',
      'core.hooksPath=/dev/null',
      '-c',
      'core.fsmonitor=false',
      'check-ignore',
      '-v',
      '--no-index',
      '--stdin',
      '-z',
    ],
    {
      cwd: workTree,
      input: Buffer.from(probes.join('\0') + '\0', 'utf8'),
      env: gitEnv(),
      timeout: 10000,
    },
  )
  if (res.signal || (res.status !== 0 && res.status !== 1)) return undefined
  // Only directory-only ignore rules (ending with `/` and non-negated, e.g. `node_modules/`)
  // fail to match symlinks in Git while forbidding child re-inclusion (gitignore(5)).
  // Children-only rules like `vendor/*` (which allow `!vendor/keep.js`) MUST NOT exclude `/vendor`!
  const ignoredDirProbes = new Set<string>()
  if (res.status === 0 && res.stdout) {
    const fields = decodeStrictUtf8Records(res.stdout)
    for (let i = 0; i + 3 < fields.length; i += 4) {
      const pattern = fields[i + 2]
      const pathname = fields[i + 3]
      if (pattern.endsWith('/') && !pattern.startsWith('!')) {
        ignoredDirProbes.add(pathname)
      }
    }
  }
  const lines: string[] = []
  for (let i = 0; i < dirRels.length; i++) {
    if (ignoredDirProbes.has(probes[i])) lines.push(escapeGitIgnoreLine(dirRels[i]))
  }
  if (!lines.length) return undefined
  writeFileSync(excludeFile, lines.join('\n') + '\n', { mode: 0o600 })
  return excludeFile
}

function engineReadRoots(engineBin: string): string[] {
  const realBin = canonicalOrSelf(engineBin)
  const binDir = dirname(realBin)
  const roots = [binDir]
  // Include sibling package root for Codex/OpenCode/Agy layouts (e.g. Caskroom/<ver>/, .local/share/agy).
  const parent = dirname(binDir)
  if (parent !== '/' && parent !== canonicalOrSelf(homedir()) && !parent.endsWith('/.local')) {
    roots.push(parent)
  }
  return roots
}

function darwinAccountEnv(
  targetHome: string,
  tmpDir: string,
  online: boolean,
  engine: Identity['engine'],
  interactive: boolean,
): NodeJS.ProcessEnv {
  const baseEnv = online ? withDarwinSystemProxies(childEnv(true)) : childEnv(false)
  return {
    ...baseEnv,
    HOME: targetHome,
    TMPDIR: join(tmpDir, 'omen-cache/tmp'),
    PATH: '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin',
    LANG: 'C.UTF-8',
    TERM: interactive ? terminal() : 'dumb',
    // Force file-based token storage for Agy inside Seatbelt so isolated/multi-account
    // logins and status checks NEVER read or overwrite the host macOS Keychain.
    ...(engine === 'agy'
      ? {
          SSH_CONNECTION: '127.0.0.1 0 127.0.0.1 0',
          ...(interactive ? {} : { BROWSER: '' }),
        }
      : {}),
  }
}

export function darwinAccountSync(
  scope: Scope,
  e: Identity,
  argv: string[],
  options: {
    interactive?: boolean
    seed?: Projection
    online?: boolean
    timeout?: number
    inheritStdio?: boolean
  } = {},
) {
  const online = options.online ?? true
  const interactive = !!options.interactive
  const engineBin = binary(e.engine)
  const dirs = createSandboxDirs('acct')
  const targetHome = options.seed ? dirs.homeDir : canonicalOrSelf(profileHome(scope, e))
  try {
    if (options.seed) materializeSeed(options.seed, dirs.homeDir)
    const profile = buildSeatbeltProfile({
      userHome: homedir(),
      readRoots: [targetHome, dirs.tmpDir, ...engineReadRoots(engineBin)],
      writeRoots: [targetHome, dirs.tmpDir],
      interactive,
      allowFullNetwork: online,
    })
    const env = darwinAccountEnv(targetHome, dirs.tmpDir, online, e.engine, interactive)
    return spawnSync(SANDBOX_EXEC, ['-p', profile, engineBin, ...argv], {
      cwd: dirs.tmpDir,
      env,
      encoding: options.inheritStdio ? undefined : 'utf8',
      timeout: options.timeout,
      killSignal: 'SIGKILL',
      maxBuffer: 1e6,
      stdio: options.inheritStdio ? 'inherit' : ['ignore', 'pipe', 'pipe'],
    })
  } finally {
    dirs.cleanup()
  }
}

export function darwinAccountSpawn(
  scope: Scope,
  e: Identity,
  argv: string[],
  options: { seed?: Projection; online?: boolean; timeout?: number; signal?: AbortSignal } = {},
): ChildProcessWithoutNullStreams {
  const online = options.online ?? true
  const engineBin = binary(e.engine)
  const dirs = createSandboxDirs('acct')
  const targetHome = options.seed ? dirs.homeDir : canonicalOrSelf(profileHome(scope, e))
  try {
    if (options.seed) materializeSeed(options.seed, dirs.homeDir)
    const profile = buildSeatbeltProfile({
      userHome: homedir(),
      readRoots: [targetHome, dirs.tmpDir, ...engineReadRoots(engineBin)],
      writeRoots: [targetHome, dirs.tmpDir],
      allowFullNetwork: online,
    })
    const env = darwinAccountEnv(targetHome, dirs.tmpDir, online, e.engine, false)
    const child = spawn(SANDBOX_EXEC, ['-p', profile, engineBin, ...argv], {
      cwd: dirs.tmpDir,
      env,
      signal: options.signal,
      timeout: options.timeout,
      killSignal: 'SIGKILL',
      stdio: ['pipe', 'pipe', 'pipe'],
    }) as ChildProcessWithoutNullStreams
    child.once('close', dirs.cleanup)
    child.once('error', dirs.cleanup)
    return child
  } catch (err) {
    dirs.cleanup()
    throw err
  }
}

export async function startDarwinBox(
  job: Job,
  test: boolean,
  signal: AbortSignal,
): Promise<StartedBox> {
  const online = job.repo.network && !test
  const w = job.workspace
  const e = job.endpoint
  if (!test && e.engine === 'gemini') {
    check(
      !w.writer && job.repo.network,
      'Gemini engine is read-only and requires network authorization',
    )
  }
  const facts = job.facts ?? resolveFacts(job.repo, w.writer)
  const effectiveDeps = facts.deps
  const effectiveToolDirs = facts.toolDirs
  const verifyReaderDepStamps = () => {
    if (!test && !w.writer && job.expectedWriter && job.readerView?.depStamps?.length) {
      check(
        job.readerView.depStamps.every((s) => statStamp(s.path) === s.stamp),
        'ENV_FINGERPRINT_CHANGED: host dependency directory changed before sandbox launch',
      )
    }
  }
  if (!test && !w.writer && job.expectedWriter) {
    verifyFrozenReaderViewBinding(job, false)
    verifyReaderDepStamps()
  }
  const frozenReaderWork = !test && !w.writer && job.readerView ? job.readerView.path : undefined
  const mountWork = canonicalOrSelf(job.verifyWorkDir ?? frozenReaderWork ?? w.path)
  const repoReal = canonicalOrSelf(job.repo.path)
  const dirs = createSandboxDirs(test ? 'verify' : 'task')

  let egress: EgressProxy | undefined
  let seed: Projection | undefined
  let depMaterialized: MaterializedDarwinDeps | undefined
  let cleaned = false
  const cleanupAll = () => {
    if (cleaned) return
    cleaned = true
    depMaterialized?.cleanup()
    dirs.cleanup()
  }

  try {
    if (online) {
      const spec = inspectProviderEgress(job.repo, e)
      const proxyId = job.hostId ?? job.attempt
      egress = await startEgressProxy(proxyId, spec, join(dir(proxyId), 'egress-denied'), {
        listenTcp: true,
      })
      signal.throwIfAborted()
      seed = await projectProfile(job.repo, e, signal, {
        scrubProviders: spec.scrubProviders,
        activeProvider: spec.activeProvider,
      })
    }
    signal.throwIfAborted()
    const gen = seed?.generation ?? 'offline'
    if (seed) {
      materializeSeed(seed, dirs.homeDir, egress?.localPortMap, e, egress?.localTargetMap)
      seed = undefined
    } else if (
      online &&
      e.engine === 'opencode' &&
      e.provider === 'ollama' &&
      (egress?.localTargetMap?.has('v4:11434') || egress?.localPortMap?.has(11434))
    ) {
      ensureOllamaMappedBaseUrl(
        dirs.homeDir,
        egress.localTargetMap?.get('v4:11434') ?? egress.localPortMap!.get(11434)!,
      )
    }

    let openCodePort: number | undefined
    if (!test && e.engine === 'opencode') {
      openCodePort = await allocateLoopbackPort()
    }

    const nodeReal = canonicalOrSelf(process.execPath)
    const omenBinDir = join(dirs.tmpDir, 'omen-bin')
    symlinkSync(nodeReal, join(omenBinDir, 'node'))

    // Build read and write root allowlists.
    const readRoots: string[] = [
      mountWork,
      dirs.homeDir,
      dirs.tmpDir,
      dist,
      dirname(nodeReal),
    ]
    const readLiterals: string[] = []
    const writeRoots: string[] = [dirs.homeDir, dirs.tmpDir]
    if (w.writer || test) {
      writeRoots.push(mountWork)
    }

    // Approved tool directories (aligned with `facts.ts:preflightVerify` & Linux `sandbox.ts`).
    const toolPaths: string[] = []
    const extraToolEnv: Record<string, string> = {}
    const addToolDir = (rawDir: string) => {
      const real = toolRoot(rawDir)
      check(
        !inside(repoReal, real) && !inside(real, repoReal),
        'Toolchain cannot contain repository or alias its files',
      )
      if (!inside('/usr', real)) readRoots.push(real)
      const binSub = join(real, 'bin')
      if (existsSync(binSub)) toolPaths.push(binSub)
      toolPaths.push(real)
      if (existsSync(join(real, 'conda-meta'))) extraToolEnv.CONDA_PREFIX = real
      if (existsSync(join(real, 'pyvenv.cfg'))) extraToolEnv.VIRTUAL_ENV = real
      if (real.endsWith('/.cargo/bin')) {
        const rust = join(homedir(), '.rustup', 'toolchains')
        if (existsSync(rust)) {
          const toolchain =
            process.env.RUSTUP_TOOLCHAIN ||
            'stable-' + (process.arch === 'arm64' ? 'aarch64' : 'x86_64') + '-apple-darwin'
          if (existsSync(join(rust, toolchain))) {
            const tcReal = realpathSync(join(rust, toolchain))
            readRoots.push(tcReal)
            const tcBin = join(tcReal, 'bin')
            toolPaths.unshift(existsSync(tcBin) ? tcBin : tcReal)
          }
        }
      }
    }
    for (const rawDir of effectiveToolDirs) addToolDir(rawDir)

    // Project toolchain executables (uv, bun, pnpm, cargo, rustc, go, npm) matching Linux `/opt/omen-bin`.
    const projTools = resolveProjectTools(mountWork)
    readRoots.push(...projTools.readRoots)
    readLiterals.push(...projTools.readLiterals)
    for (const link of projTools.binLinks) {
      const dst = join(omenBinDir, link.name)
      if (!existsSync(dst)) symlinkSync(link.target, dst)
    }

    // Git state & dependency mount planning (shared with Linux `sandbox.ts:planDepMounts`).
    const frozenGit =
      job.verifyFrozenGit ?? (!test && !w.writer ? job.readerView?.frozenGit : undefined)
    const git = frozenGit ? 'VALID' : gitState(mountWork)
    if (w.writer && !frozenGit) {
      check(
        git === (w.kind === 'copy' ? 'NONE' : 'VALID'),
        'UNVERIFIABLE_ALLOCATION: WRITER_GIT_STATE_CHANGED: Writer Git state changed',
      )
    }
    // R31 P1-02, R49 P1-05 & R50 P1-01: Revalidate persisted dependency stamps AND writer
    // baseline/checkpoint AFTER asynchronous preparation (egress startup, profile projection,
    // port allocation) and BEFORE `materializeDarwinDepLinks()` injects dependency symlinks into
    // `mountWork`!
    verifyReaderDepStamps()
    if (!test && w.writer && w.kind !== 'preparing') {
      verifyWorkspace(job)
    }
    const { plannedDepMounts, directVenvRoots } = planDepMounts(
      job,
      test,
      mountWork,
      effectiveDeps,
      git,
      Boolean(frozenGit),
    )
    // Git metadata handling: always use Omen's read-only Git projection (`gitView` / `gitViewFromCommit`)
    // so neither Readers nor Writers can touch host `.git/config`, hooks, or refs.
    let gitEnvExtra: Record<string, string> = {}
    let projection
    if (frozenGit) {
      projection = gitViewFromCommit({
        ...frozenGit,
        projectionRoot: dir(job.attempt),
      })
    } else if (git === 'VALID') {
      try {
        projection = gitView(w, dir(job.attempt))
      } catch (e) {
        // R58 P1-04: ALWAYS propagate transient Git/FS projection errors for BOTH writers AND
        // readers before applying the permanent broken-repository fallback!
        if (isTransientGitSubprocessError(e)) {
          if (isTransientFsError(e)) throw e
          throw new OperationalFsError(
            'Transient Git projection error: ' + (e instanceof Error ? e.message : String(e)),
            'EIO',
          )
        }
        if (w.writer) throw e
      }
    }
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

    // Compute gitignore exclude rules against clean `mountWork` BEFORE symlinking dep directories
    // so `git check-ignore` never trips on `beyond a symbolic link`!
    const viewReal = projection ? canonicalOrSelf(projection.view) : undefined
    const objReal = projection ? canonicalOrSelf(projection.objects) : undefined
    const excludeFile =
      viewReal && mountWork !== repoReal && plannedDepMounts.length > 0
        ? buildDarwinDepGitExcludeFile(
            viewReal,
            mountWork,
            plannedDepMounts,
            join(dirs.tmpDir, 'omen-git-exclude'),
          )
        : undefined

    let effectiveWork = mountWork
    if (!w.writer && plannedDepMounts.length > 0 && mountWork !== repoReal) {
      // Isolated Reader sharing a completed Writer workspace: compose a private per-sandbox
      // view so concurrent Readers never mutate `mountWork` or collide over dep symlinks.
      const readerView = buildDarwinReaderView(mountWork, join(dirs.boxDir, 'work'), plannedDepMounts)
      effectiveWork = readerView.viewWork
      readRoots.push(...readerView.readRoots)
    } else {
      depMaterialized = materializeDarwinDepLinks(mountWork, repoReal, plannedDepMounts)
      readRoots.push(...depMaterialized.readRoots)
    }
    for (const v of directVenvRoots) {
      readRoots.push(canonicalOrSelf(v.src))
    }

    if (viewReal && objReal) {
      readRoots.push(viewReal, objReal)
      gitEnvExtra = {
        GIT_DIR: viewReal,
        GIT_WORK_TREE: effectiveWork,
        GIT_OBJECT_DIRECTORY: objReal,
        ...(excludeFile
          ? {
              GIT_CONFIG_COUNT: '1',
              GIT_CONFIG_KEY_0: 'core.excludesFile',
              GIT_CONFIG_VALUE_0: excludeFile,
            }
          : {}),
      }
    } else if (git === 'UNBORN' || git === 'BROKEN') {
      // Mask unborn/broken .git metadata cleanly just like Linux sandbox.
      gitEnvExtra = {
        GIT_CEILING_DIRECTORIES: dirname(effectiveWork),
      }
    }

    // Staged cold-resume archive (read-only inside sandboxTmpDir).
    let stagedArchivePath = ''
    if (!test && job.session) {
      check(job.resumeFrom && /^[0-9a-f-]{36}$/.test(job.resumeFrom), 'Missing session checkpoint')
      const archiveSrc = join(dir(job.resumeFrom), 'native-session')
      check(
        lstatSync(archiveSrc).isFile() && realpathSync(archiveSrc) === archiveSrc,
        'Invalid session checkpoint',
      )
      stagedArchivePath = join(dirs.tmpDir, 'resume.json')
      copyFileSync(archiveSrc, stagedArchivePath)
      chmodSync(stagedArchivePath, 0o400)
    }

    let engineBin = ''
    let geminiNode = ''
    let geminiInputs = ''
    if (!test) {
      if (e.engine === 'gemini') {
        const launch = resolveEngineLaunch('gemini')
        engineBin = launch.entryPath
        geminiNode = launch.runtimeNode
        geminiInputs = privateDir(join(dir(job.hostId || job.attempt), 'gemini-inputs'))
        readRoots.push(launch.packageDir, ...engineReadRoots(launch.runtimeNode), geminiInputs)
      } else {
        engineBin = binary(e.engine)
        readRoots.push(...engineReadRoots(engineBin))
        if (e.engine === 'codex') {
          mkdirSync(join(dirs.homeDir, '.codex/shell_snapshots'), { recursive: true, mode: 0o700 })
        }
      }
    }

    const outboundLoopbackPorts: number[] = []
    if (online && egress?.tcpPort) {
      outboundLoopbackPorts.push(egress.tcpPort)
      const mappedSet = new Set<number>([
        ...(egress.localPortMap?.values() ?? []),
        ...(egress.localTargetMap?.values() ?? []),
      ])
      for (const mappedPort of mappedSet) {
        outboundLoopbackPorts.push(mappedPort)
      }
    }

    const profile = buildSeatbeltProfile({
      userHome: homedir(),
      readRoots,
      readLiterals,
      writeRoots,
      allowFullNetwork: false,
      outboundLoopbackPorts,
      serverLoopbackPorts: openCodePort ? [openCodePort] : [],
    })

    const cacheBase = dirs.tmpDir
    const pathParts = [
      join(effectiveWork, '.venv/bin'),
      join(effectiveWork, 'venv/bin'),
      join(effectiveWork, 'node_modules/.bin'),
      ...toolPaths,
      omenBinDir,
      dirname(nodeReal),
      '/opt/homebrew/bin',
      '/usr/local/bin',
      '/usr/bin',
      '/bin',
    ]
    const plannedVenv = plannedDepMounts.find((m) => m.venvRoot)
    const venvEnv = plannedVenv
      ? {
          VIRTUAL_ENV: plannedVenv.target.startsWith('/work/')
            ? join(effectiveWork, plannedVenv.target.slice(6))
            : plannedVenv.target,
        }
      : directVenvRoots[0]
        ? { VIRTUAL_ENV: join(effectiveWork, directVenvRoots[0].dep) }
        : {}

    const env: NodeJS.ProcessEnv = {
      PATH: pathParts.join(':'),
      HOME: dirs.homeDir,
      LANG: 'C.UTF-8',
      TERM: 'dumb',
      PYTHONDONTWRITEBYTECODE: '1',
      CARGO_TARGET_DIR: join(cacheBase, 'target'),
      PIP_CACHE_DIR: join(cacheBase, 'pip-cache'),
      XDG_CACHE_HOME: join(cacheBase, 'omen-cache'),
      npm_config_cache: join(cacheBase, 'omen-cache/npm'),
      npm_config_store_dir: join(cacheBase, 'omen-cache/pnpm'),
      UV_CACHE_DIR: join(cacheBase, 'omen-cache/uv'),
      GOCACHE: join(cacheBase, 'omen-cache/go'),
      GOMODCACHE: join(cacheBase, 'omen-cache/gomod'),
      TMPDIR: join(cacheBase, 'omen-cache/tmp'),
      PYTHONPYCACHEPREFIX: join(cacheBase, 'omen-cache/python'),
      GIT_CONFIG_NOSYSTEM: '1',
      GIT_CONFIG_GLOBAL: '/dev/null',
      GIT_OPTIONAL_LOCKS: '0',
      ...extraToolEnv,
      ...venvEnv,
      ...gitEnvExtra,
      OMEN_DARWIN_SEATBELT: '1',
      OMEN_WORK_DIR: effectiveWork,
      OMEN_CACHE_BASE: cacheBase,
      ...(!test && e.engine === 'agy'
        ? { SSH_CONNECTION: '127.0.0.1 0 127.0.0.1 0', BROWSER: '' }
        : {}),
      ...(engineBin ? { OMEN_ENGINE_BIN: engineBin } : {}),
      ...(geminiNode ? { OMEN_GEMINI_NODE: geminiNode } : {}),
      ...(geminiInputs ? { OMEN_GEMINI_INPUTS_DIR: geminiInputs } : {}),
      ...(openCodePort ? { OMEN_OPENCODE_PORT: String(openCodePort) } : {}),
      ...(stagedArchivePath ? { OMEN_ARCHIVE_PATH: stagedArchivePath } : {}),
      ...(online && e.engine === 'opencode' && e.provider === 'ollama'
        ? (() => {
            const ollamaHost = resolveOllamaHostEnv(egress)
            return ollamaHost ? { OLLAMA_HOST: ollamaHost } : {}
          })()
        : {}),
      ...(online && egress?.tcpPort
        ? {
            HTTP_PROXY: 'http://127.0.0.1:' + egress.tcpPort,
            http_proxy: 'http://127.0.0.1:' + egress.tcpPort,
            HTTPS_PROXY: 'http://127.0.0.1:' + egress.tcpPort,
            https_proxy: 'http://127.0.0.1:' + egress.tcpPort,
            NO_PROXY: '127.0.0.1,localhost,::1',
            no_proxy: '127.0.0.1,localhost,::1',
          }
        : {}),
    }

    const cmd = test
      ? (() => {
          const verify = facts.scopedVerify ?? facts.verify
          check(verify.length > 0, 'Verification command unavailable')
          return translateDarwinVerifyCmd(verify, effectiveWork)
        })()
      : [nodeReal, join(dist, 'engine.js')]

    // R31 P1-02: Revalidate reader dep stamps once more immediately before spawn after dependency materialization.
    verifyReaderDepStamps()
    const proc = spawn(SANDBOX_EXEC, ['-p', profile, ...cmd], {
      cwd: effectiveWork,
      env,
      signal,
      killSignal: 'SIGKILL',
      stdio: ['pipe', 'pipe', 'pipe'],
    }) as ChildProcessWithoutNullStreams
    proc.once('close', cleanupAll)
    proc.once('error', cleanupAll)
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
      cleanup: cleanupAll,
    }
  } catch (err) {
    seed?.close()
    await egress?.close()
    cleanupAll()
    throw err
  }
}
