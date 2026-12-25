import { existsSync, realpathSync, readdirSync, statSync } from 'node:fs'
import { join, basename, dirname, relative, isAbsolute } from 'node:path'
import { homedir } from 'node:os'
import { gitState, writerKind } from './git-capability.js'
import { name, type Config, type Repo } from './types.js'
import { repository, inside, requireGrant } from './project.js'
import { check, state, conf, hash } from './paths.js'

export function policyRoot(path: string) {
  const root = realpathSync(path)
  check(
    isAbsolute(path) &&
      statSync(root).isDirectory() &&
      root === path &&
      root !== '/' &&
      (root === realpathSync(homedir()) ||
        (!inside(root, homedir()) &&
          !inside(root, state) &&
          !inside(state, root) &&
          !inside(root, conf) &&
          !inside(conf, root))),
    'Choose HOME or a canonical projects directory, never / or Omen state',
  )
  return root
}
const norm = (s: string) => s.toLowerCase().replaceAll('_', '-')
const skip = new Set([
  'node_modules',
  'target',
  '__pycache__',
  'venv',
  'vendor',
  'site-packages',
  'dist',
  'build',
])
const approved = (root: string, path: string) =>
  path !== root &&
  inside(root, path) &&
  relative(root, path)
    .split('/')
    .every((p) => p && !p.startsWith('.') && !skip.has(p))
function projectMarker(p: string) {
  return ['.gitignore', 'package.json', 'pyproject.toml', 'Cargo.toml', 'go.mod'].some((marker) =>
    existsSync(join(p, marker)),
  )
}
function fromCwd(
  root: string,
  cwd: string,
  key: string,
  current: boolean,
  explicitPath: boolean,
  realTarget?: string,
) {
  if (!approved(root, cwd)) return
  for (let p = cwd; p !== root; p = dirname(p)) {
    const matchesName = !current && !explicitPath && norm(basename(p)) === norm(key)
    const matchesPath = Boolean(realTarget && p === realTarget)
    if (
      (matchesName || matchesPath) &&
      (p === cwd || existsSync(join(p, '.git')) || projectMarker(p))
    )
      return p
    if (existsSync(join(p, '.git'))) return current ? p : undefined
  }
  if (current) return cwd
}
function named(root: string, key: string) {
  const matches: string[] = []
  const queue = [root]
  const deadline = performance.now() + 1200
  let count = 0
  while (queue.length) {
    check(
      ++count <= 20000 && performance.now() < deadline,
      'REPO_LOOKUP_LIMIT: 请从目标项目目录调用或使用完整路径',
    )
    const at = queue.pop()!
    let entries
    try {
      entries = readdirSync(at, { withFileTypes: true })
    } catch {
      continue
    }
    for (const entry of entries) {
      if (!entry.isDirectory() || entry.name.startsWith('.') || skip.has(entry.name)) continue
      const candidate = join(at, entry.name)
      if (!existsSync(join(candidate, '.git'))) {
        if (norm(entry.name) === norm(key) && projectMarker(candidate)) matches.push(candidate)
        queue.push(candidate)
        continue
      }
      if (norm(entry.name) === norm(key)) matches.push(candidate)
    }
  }
  return matches
}

export function resolveProject(
  cfg: Config,
  requested: string,
  cwd: string | undefined,
  access: 'ro' | 'rw',
  home = homedir(),
): {
  key: string
  repo: Repo
  register: boolean
} {
  const exact = cfg.repos[requested]
  if (Object.hasOwn(cfg.repos, requested) && !exact.automatic)
    return { key: requested, repo: requireGrant(cfg, requested, access), register: false }
  const isPathRequest =
    !requested.startsWith('agent:') && (requested.startsWith('~/') || isAbsolute(requested))
  let realTarget: string | undefined
  if (isPathRequest) {
    // Concatenate without `path.join()` so `..` segments are resolved by the OS AFTER symlinks
    // (e.g. `~/link/../repo` follows `~/link` first instead of lexically collapsing to `~/repo`).
    const candidate = requested.startsWith('~/')
      ? `${home.replace(/\/+$/, '')}/${requested.slice(2)}`
      : requested
    try {
      const resolved = realpathSync.native(candidate)
      if (statSync(resolved).isDirectory()) realTarget = resolved
    } catch {}
  }
  // An explicit absolute (or ~/) path that canonically matches an already manually registered
  // repository always resolves to that manual grant (preserving its access ceiling & ambiguity checks).
  if (realTarget) {
    const exactManual = Object.entries(cfg.repos).filter(
      ([, r]) => !r.automatic && r.path === realTarget,
    )
    if (exactManual.length) {
      check(exactManual.length === 1, 'REPO_AMBIGUOUS: 请选择已登记的仓库 ID')
      return {
        key: exactManual[0][0],
        repo: requireGrant(cfg, exactManual[0][0], access),
        register: false,
      }
    }
  }
  const current = ['current', '.'].includes(requested)
  const key = requested.startsWith('agent:')
    ? requested.split(':')[2].replace(/-[a-f0-9]{8}$/i, '')
    : requested
  const policy = cfg.autoGrant
  const real = cwd && isAbsolute(cwd) && existsSync(cwd) ? realpathSync(cwd) : undefined
  const roots = (policy?.roots ?? []).slice().sort((a, b) => b.length - a.length)
  let path: string | undefined
  if (real) {
    for (const root of roots) {
      path = fromCwd(root, real, key, current, isPathRequest, realTarget)
      if (path) break
    }
    if (!path && current) {
      const known = Object.entries(cfg.repos)
        .filter(([, r]) => !r.automatic && inside(r.path, real))
        .sort((a, b) => b[1].path.length - a[1].path.length)
      if (known.length)
        return { key: known[0][0], repo: requireGrant(cfg, known[0][0], access), register: false }
    }
  }
  if (!path && policy?.byName && realTarget) {
    if (roots.some((root) => approved(root, realTarget))) path = realTarget
  }
  // A confirmed auto-registration has a canonical path, even without a Git checkout.
  if (
    !path &&
    policy?.byName &&
    !current &&
    exact?.automatic &&
    roots.some((root) => approved(root, exact.path)) &&
    realpathSync(exact.path) === exact.path
  )
    path = exact.path
  if (!path && policy?.byName && !current && !key.includes('/')) {
    const candidates = [...new Set(roots.flatMap((root) => named(root, key)))]
    check(candidates.length <= 1, 'REPO_AMBIGUOUS: 同名仓库，请从目标项目目录调用')
    path = candidates[0]
  }
  if (!policy || !path) {
    if (current || requested.includes('/') || requested.includes(':'))
      throw Error(
        'REPO_NOT_REGISTERED: 请从授权根目录下的具体项目调用，或通过 omen_roster(list) 选择已登记的项目 ID。',
      )
    if (exact?.automatic) throw Error('REPO_CWD_MISMATCH: 请在目标项目目录调用')
    return { key: requested, repo: requireGrant(cfg, requested, access), register: false }
  }
  check(realpathSync(path) === path, 'Project identity changed')
  check(
    !Object.values(cfg.repos).some((r) => !r.automatic && r.path !== path && inside(r.path, path)),
    'REPO_PARENT_GRANT: 子目录不能覆盖手工登记的父仓库权限，请使用父仓库 ID',
  )
  const existing = Object.entries(cfg.repos).filter(([, r]) => r.path === path)
  if (existing.length) {
    check(existing.length === 1, 'REPO_AMBIGUOUS: 请选择已登记的仓库 ID')
    const [alias, previous] = existing[0]
    if (access === 'rw' && previous.automatic && !previous.write && policy.write) {
      writerKind(path)
      return {
        key: alias,
        repo: {
          ...previous,
          write: true,
        },
        register: true,
      }
    }
    return { key: alias, repo: requireGrant(cfg, alias, access), register: false }
  }
  const parsed = name.safeParse(basename(path))
  const alias = parsed.success ? parsed.data : 'project-' + hash(path).slice(0, 12)
  check(!Object.hasOwn(cfg.repos, alias), 'REPO_AMBIGUOUS: 该仓库名已绑定其他目录')
  if (access === 'rw') {
    check(policy.write, 'REPO_READ_ONLY: 自动授权仅允许只读')
    writerKind(path)
  }
  const writable = policy.write && gitState(path) !== 'BROKEN'
  const sourceArgs = policy.sources === '*' ? ['*'] : policy.sources
  const grant = repository(cfg, path, [
    ...sourceArgs,
    ...(policy.network ? ['--network'] : []),
    ...(policy.web ? ['--web'] : []),
    ...(writable ? ['--write'] : []),
  ])
  return { key: alias, repo: { ...grant, automatic: true }, register: true }
}

export function expireGrants(cfg: Config) {
  const p = cfg.autoGrant
  for (const [key, r] of Object.entries(cfg.repos)) {
    if (!r.automatic) continue
    if (
      !p ||
      !p.roots.some((root) => approved(root, r.path)) ||
      !existsSync(r.path) ||
      realpathSync(r.path) !== r.path ||
      (r.write && !p.write) ||
      (r.network && !p.network) ||
      (r.web && !p.web)
    ) {
      delete cfg.repos[key]
      continue
    }
    // Narrow sources by intersection instead of deleting the entire grant when one source changes.
    if (p.sources !== '*') {
      if (r.sources === '*') {
        r.sources = [...p.sources]
      } else {
        const intersected = r.sources.filter((s) => p.sources.includes(s))
        if (!intersected.length) delete cfg.repos[key]
        else r.sources = intersected
      }
    }
  }
}
