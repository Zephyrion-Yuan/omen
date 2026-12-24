import { accessSync, constants, existsSync, readFileSync, realpathSync, statSync } from 'node:fs'
import { dirname, isAbsolute, join, resolve } from 'node:path'
import { homedir } from 'node:os'
import { check, hash, stable } from './paths.js'
import { gitProjectionIdentity, writerKind, type GitProjectionIdentity } from './git-capability.js'
import { inside, toolRoot } from './project.js'
import { projectTools } from './toolchain.js'
import type { Repo, RepoFacts } from './types.js'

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
    if (existsSync(full) && realpathSync(full) === full) found.push(k)
  }
  return found
}

export function detectToolDirs(root: string): string[] {
  const found: string[] = []
  for (const variable of ['VIRTUAL_ENV', 'CONDA_PREFIX', 'NVM_BIN'] as const) {
    const d = process.env[variable]
    if (!d || !existsSync(d)) continue
    try {
      const candidate = realpathSync(variable === 'NVM_BIN' ? dirname(d) : d)
      if (
        inside(root, candidate) ||
        inside(candidate, root) ||
        inside(candidate, join(homedir(), '.local/bin'))
      )
        continue
      const marker = { VIRTUAL_ENV: 'pyvenv.cfg', CONDA_PREFIX: 'conda-meta', NVM_BIN: 'bin/node' }[
        variable
      ]
      if (existsSync(join(candidate, marker))) found.push(toolRoot(candidate))
    } catch {}
  }
  return found
}

export function detectVerify(
  root: string,
  kindOverride?: 'git' | 'copy',
): {
  verify: string[]
  verifyKind: 'command' | 'integrity'
} {
  if (existsSync(join(root, 'package.json'))) {
    try {
      const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
      const testScript = typeof pkg.scripts?.test === 'string' ? pkg.scripts.test : ''
      if (testScript && !NPM_DEFAULT_TEST_STUB.test(testScript)) {
        return {
          verifyKind: 'command',
          verify: [
            existsSync(join(root, 'pnpm-lock.yaml'))
              ? 'pnpm'
              : existsSync(join(root, 'yarn.lock'))
                ? 'yarn'
                : 'npm',
            'test',
          ],
        }
      }
    } catch {}
  }
  if (existsSync(join(root, 'Cargo.toml')))
    return { verifyKind: 'command', verify: ['cargo', 'test', '--offline'] }
  if (existsSync(join(root, 'go.mod')))
    return { verifyKind: 'command', verify: ['go', 'test', './...'] }
  if (
    existsSync(join(root, 'pytest.ini')) ||
    (existsSync(join(root, 'pyproject.toml')) && existsSync(join(root, 'tests')))
  )
    return { verifyKind: 'command', verify: ['python3', '-m', 'pytest', '-q'] }
  return (kindOverride ?? writerKind(root)) === 'copy'
    ? { verifyKind: 'integrity', verify: [] }
    : { verifyKind: 'command', verify: ['git', 'diff', '--check', 'HEAD'] }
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

export function resolveFacts(
  repo: Repo,
  writer: boolean,
  nodeVerify?: string,
  rootOverride?: string,
): RepoFacts {
  const inspectRoot = rootOverride ?? repo.path
  const deps = [...new Set([...(repo.deps ?? []), ...detectDeps(repo.path)])]
  const toolDirs = [...new Set([...(repo.toolDirs ?? []), ...detectToolDirs(repo.path)])]
  const envFingerprint = computeEnvFingerprint(repo.path, deps, toolDirs, inspectRoot)
  if (!writer) {
    return { deps, toolDirs, verify: [], verifyKind: 'integrity', envFingerprint }
  }
  const kind = rootOverride ? 'git' : writerKind(repo.path)
  const explicit = normalizeVerify(repo.verify)
  const base = explicit.length
    ? { verify: explicit, verifyKind: 'command' as const }
    : detectVerify(inspectRoot, kind)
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
    envFingerprint,
  }
}

function isExecutable(p: string): boolean {
  try {
    const st = statSync(p)
    if (!st.isFile()) return false
    accessSync(p, constants.X_OK)
    return true
  } catch {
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
    ...facts.toolDirs.map((d) => (existsSync(join(d, 'bin')) ? join(d, 'bin') : d)),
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
