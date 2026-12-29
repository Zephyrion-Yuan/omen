import { realpathSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { hash, stable } from './paths.js'
import { gitProjectionIdentity } from './git-capability.js'
import type { Job, Repo, Endpoint, Config, Engine } from './types.js'

// Keep zero external package dependencies: also imported inside isolated engine.js sandbox
// (runtime imports from ./types.js pull in zod, which is not mounted under /opt/omen).
const ENGINE_POLICY: Record<
  Engine,
  { readonly writable: boolean; readonly requiresNetwork: boolean }
> = {
  codex: { writable: true, requiresNetwork: false },
  opencode: { writable: true, requiresNetwork: false },
  agy: { writable: true, requiresNetwork: false },
  gemini: { writable: false, requiresNetwork: true },
}
function engineSupportsAccess(eng: Engine, acc: 'ro' | 'rw'): boolean {
  const policy = ENGINE_POLICY[eng]
  if (!policy) return false
  return acc === 'ro' || policy.writable
}
function engineAllowsNetwork(eng: Engine, repo: Pick<Repo, 'network'>): boolean {
  const policy = ENGINE_POLICY[eng]
  if (!policy) return false
  return !policy.requiresNetwork || Boolean(repo.network)
}
function explicitVerify(verify?: string[]): string[] {
  if (!verify?.length) return []
  return verify.filter((v) => v !== '@integrity')
}
function allowsSource(cfg: Config, repo: Repo, source: string): boolean {
  const ep = cfg.sources[source]
  if (!ep) return false
  return repo.sources === '*' ? ep.enabled : repo.sources.includes(source)
}

// Explicit grants (including explicit repo.deps, repo.toolDirs, repo.egressHosts, and
// endpoint.egressHosts) enter the security fingerprint so narrowing any explicit grant
// immediately revokes authorization. Dynamic per-attempt auto-detected Facts stay in
// environmentFingerprint() so adding node_modules/package.json never revokes an in-flight Writer.
export function securityFingerprint(repo: Repo, e: Endpoint, writer: boolean) {
  const verify = explicitVerify(repo.verify)
  return hash(
    stable({
      path: repo.path,
      scope: repo.accountScope,
      write: writer && repo.write,
      network: repo.network,
      web: !!repo.web,
      tools: [...(repo.toolDirs ?? [])].sort(),
      explicitDeps: [...(repo.deps ?? [])].sort(),
      verify: writer && verify.length ? verify : undefined,
      cacheVerification: writer && repo.cacheVerification,
      repoEgressHosts: e.engine === 'gemini' ? [] : [...(repo.egressHosts ?? [])].sort(),
      endpointEgressHosts: [...(e.egressHosts ?? [])].sort(),
      engine: e.engine,
      provider: e.provider,
      model: e.model,
      account: e.account,
      effort: e.effort,
      sandbox: writer ? 'writer-v3' : 'reader-v3',
    }),
  )
}

// Separates warm Host reuse domains when dynamic Facts (deps/toolDirs/projected tool
// identities or Git projection state/HEAD/branch) change, without revoking running tasks.
export function environmentFingerprint(j: Job) {
  if (j.facts?.envFingerprint && j.workspace.path === j.repo.path) return j.facts.envFingerprint
  const deps = [...(j.facts?.deps ?? j.repo.deps ?? [])].sort()
  const toolDirs = [...(j.facts?.toolDirs ?? j.repo.toolDirs ?? [])].sort()
  const statId = (p: string) => {
    try {
      const real = realpathSync(p)
      const st = statSync(real, { bigint: true })
      return `${real}:${st.dev}-${st.ino}-${st.ctimeNs}-${st.mtimeNs}`
    } catch {
      return 'missing'
    }
  }
  const depIdentities = deps.map((d) => d + '=' + statId(join(j.repo.path, d)))
  const toolDirectoryIdentities = toolDirs.map((t) => t + '=' + statId(t))
  const gitProjection = gitProjectionIdentity(j.workspace.path)
  return hash(stable({ depIdentities, toolDirectoryIdentities, gitProjection }))
}

export function routingFingerprint(repo: Repo, e: Endpoint) {
  const { priority, limit, cost, quota, quotaBucket, groups, pool, tier, caps, pricing, context } =
    e
  return hash(
    stable({
      priority,
      limit,
      cost,
      quota,
      quotaBucket,
      groups,
      pool,
      tier,
      caps,
      pricing,
      context,
      warmMs: repo.warmMs,
    }),
  )
}
export function authorized(cfg: Config, j: Job) {
  const e = cfg.sources[j.source]
  if (!e?.enabled) return false
  const old = j.repo
  const repo = j.repoKey
    ? cfg.repos[j.repoKey]
    : Object.values(cfg.repos).find((r) => r.path === old.path && allowsSource(cfg, r, j.source))
  if (
    !repo ||
    repo.path !== old.path ||
    !allowsSource(cfg, repo, j.source) ||
    (j.workspace.writer && !repo.write)
  )
    return false
  if (
    !engineSupportsAccess(e.engine, j.workspace.writer ? 'rw' : 'ro') ||
    !engineAllowsNetwork(e.engine, repo)
  )
    return false
  // A grant expansion cannot expand an already running sandbox; any narrowing revokes immediately.
  if (
    (old.network && !repo.network) ||
    (old.web && !repo.web) ||
    (old.toolDirs ?? []).some((d) => !(repo.toolDirs ?? []).includes(d)) ||
    (old.deps ?? []).some((d) => !(repo.deps ?? []).includes(d)) ||
    (old.egressHosts ?? []).some((h) => !(repo.egressHosts ?? []).includes(h)) ||
    (j.endpoint.egressHosts ?? []).some((h) => !(e.egressHosts ?? []).includes(h))
  )
    return false
  return (
    securityFingerprint(
      {
        ...repo,
        network: old.network,
        web: old.web,
        toolDirs: old.toolDirs,
        deps: old.deps,
        egressHosts: old.egressHosts,
      },
      { ...e, egressHosts: j.endpoint.egressHosts },
      j.workspace.writer,
    ) === securityFingerprint(old, j.endpoint, j.workspace.writer)
  )
}
