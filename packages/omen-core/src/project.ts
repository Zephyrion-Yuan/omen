import { realpathSync, statSync } from 'node:fs'
import { resolve } from 'node:path'
import { homedir } from 'node:os'
import { check, state, conf } from './paths.js'
import { writerKind } from './git-capability.js'
import { egressHost, type Config, type Repo } from './types.js'

export function inside(parent: string, path: string) {
  return parent === path || path.startsWith(parent + '/')
}
export function toolRoot(dir: string) {
  const root = realpathSync(dir)
  check(
    statSync(root).isDirectory() &&
      !root.includes(':') &&
      root !== '/' &&
      !inside(root, homedir()) &&
      !inside(root, state) &&
      !inside(state, root) &&
      !inside(conf, root) &&
      !inside(root, conf) &&
      !['/etc', '/dev', '/proc', '/sys', '/run', '/tmp', '/var'].some(
        (d) => d === root || (['/dev', '/proc', '/sys', '/run'].includes(d) && inside(d, root)),
      ),
    'Unsafe toolchain path',
  )
  return root
}

export function repoAllowsSource(cfg: Config, repo: Repo, source: string): boolean {
  const ep = cfg.sources[source]
  if (!ep) return false
  if (repo.sources === '*') return ep.enabled
  return repo.sources.includes(source)
}

export function resolvedRepoSources(cfg: Config, repo: Repo): string[] {
  if (repo.sources === '*') return Object.keys(cfg.sources).filter((k) => cfg.sources[k]?.enabled)
  return repo.sources
}

export function grants(cfg: Config) {
  return Object.entries(cfg.repos).map(([repo, r]) => ({
    repo,
    access: r.write ? 'rw' : 'ro',
    network: r.network,
    web: !!r.web,
    sources: r.sources === '*' ? '*' : r.sources.length,
    enabledSources: resolvedRepoSources(cfg, r).filter((s) => cfg.sources[s]?.enabled).length,
  }))
}

export function requireGrant(cfg: Config, key: string, access: 'ro' | 'rw') {
  if (!Object.hasOwn(cfg.repos, key)) {
    const keys = Object.keys(cfg.repos)
    const hint = keys.length
      ? '已注册的 Omen repo ID：' + keys.slice(0, 12).join(', ') + (keys.length > 12 ? ' …' : '')
      : '当前未注册任何仓库。请在目标仓库根目录运行 omen repo ' +
        key +
        ' "$PWD"' +
        (access === 'rw' ? ' --write' : '') +
        '，授权联网后才加 --network。'
    throw Error(
      'REPO_NOT_REGISTERED: ' +
        key +
        ' 未在 Omen 注册。' +
        hint +
        ' WebCodex 项目与 Omen 授权分开管理。',
    )
  }
  const repo = cfg.repos[key]
  check(
    access === 'ro' || repo.write,
    'REPO_READ_ONLY: ' +
      key +
      ' 仅允许只读。只读任务请用 access=ro，写任务需经授权后运行 omen repo ' +
      key +
      ' --write。',
  )
  return repo
}

export function grantWrite(cfg: Config, key: string): Repo {
  const prior = requireGrant(cfg, key, 'ro')
  writerKind(prior.path)
  return {
    ...prior,
    write: true,
  }
}

export function repository(cfg: Config, path: string, argv: string[]): Repo {
  const flags = argv.slice(),
    sources: string[] = [],
    deps: string[] = [],
    toolDirs: string[] = [],
    egressHosts: string[] = []
  let network = false,
    write = false,
    web = false,
    isolated = false,
    cacheVerification = false,
    explicitWildcard = false,
    verify: string[] = []
  check(
    statSync(path).isDirectory() &&
      path !== '/' &&
      !inside(path, state) &&
      !inside(state, path) &&
      !inside(path, conf),
    'Choose a project directory',
  )
  while (flags.length) {
    const flag = flags.shift()!
    if (flag === '--network') network = true
    else if (flag === '--write') write = true
    else if (flag === '--web') web = true
    else if (flag === '--isolated') isolated = true
    else if (flag === '--cache-verification') cacheVerification = true
    else if (flag === '--verify') {
      verify = flags.splice(0)
      check(verify.length, 'Expected verification command')
    } else if (flag === '--tool-dir') {
      const p = flags.shift()
      check(p, 'Expected directory')
      toolDirs.push(toolRoot(resolve(p)))
    } else if (flag === '--deps') {
      const p = flags.shift()
      check(
        p && /^[\w.-]+$/.test(p) && p !== '.' && p !== '..' && p !== '.git',
        'Invalid dependency directory',
      )
      deps.push(p)
    } else if (flag === '--egress-host') {
      const h = flags.shift()
      check(h, 'Expected egress host')
      egressHosts.push(egressHost.parse(h))
    } else if (flag === '*') {
      explicitWildcard = true
    } else {
      check(Object.hasOwn(cfg.sources, flag), 'Unknown source ' + flag)
      sources.push(flag)
    }
  }
  const hasEnabled = Object.values(cfg.sources).some((s) => s.enabled)
  check(sources.length || hasEnabled, 'No enabled model sources')
  if (write) writerKind(path)
  if (!write && verify.length) throw Error('--verify needs --write')
  // Grant stores user intent only. Live Facts (deps, toolDirs, verify) are resolved per-attempt.
  return {
    path,
    write,
    network,
    web,
    cacheVerification,
    verify,
    sources: explicitWildcard || !sources.length ? '*' : [...new Set(sources)],
    toolDirs: [...new Set(toolDirs)],
    deps: [...new Set(deps)],
    egressHosts: [...new Set(egressHosts)],
    accountScope: isolated ? 'isolated' : 'shared',
    warmMs: 30000,
  }
}
