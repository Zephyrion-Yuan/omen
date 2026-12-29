import { inside, repoAllowsSource, toolRoot } from './project.js'
import { expireGrants, policyRoot } from './auto.js'
import { VERSION } from './version.js'
import { normalizeVerify } from './facts.js'
import { watch, readFileSync, existsSync, realpathSync, statSync } from 'node:fs'
import { execFile, spawn } from 'node:child_process'
import { createInterface } from 'node:readline'
import { promisify } from 'node:util'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { parse, modify, applyEdits, type ParseError } from 'jsonc-parser'
import {
  config,
  endpoint,
  name,
  sourceId,
  engineSupportsAccess,
  engineSupportsRole,
  engineAllowsNetwork,
  ENGINE_CAPABILITIES,
  type Config,
  type Engine,
  type Roster,
  type Submit,
} from './types.js'
import { withDarwinSystemProxies } from './network.js'
import { configPath, conf, atomic, hash, privateDir, check, err, stable } from './paths.js'
const exec = promisify(execFile)
export function initial(): Config {
  const roles: Config['roles'] = {}
  const add = (key: string, tier: number, caps: string[], ...chain: string[]) => {
    roles[key] = { tier, caps, chain, context: 0 }
  }
  add('coordinator', 3, ['plan'], 'neon', 'astra')
  add('core_coder', 3, ['code'], 'sol', 'sonnet', 'astra')
  add('strict_auditor', 4, ['audit'], 'astra', 'opus')
  add('scout', 2, ['read'], 'pro', 'carbon', 'hydrogen', 'neon', 'astra')
  add('bulk_reader', 1, ['read'], 'flash', 'pro')
  add('quick_runner', 2, ['code'], 'terra', 'carbon', 'hydrogen', 'sol', 'astra')
  add('algorithm_specialist', 3, ['reason'], 'sol', 'astra')
  add('documentation_artisan', 2, ['read'], 'neon', 'astra')
  add('sanitized_auditor', 4, ['audit'], 'opus')
  return config.parse({ version: 2, sources: {}, roles, repos: {} })
}
export function classify(model: string) {
  const m = model.replace(/-free$/, '')
  if (/^gpt-[\d.]+-astra$/.test(m)) return ['astra', 4] as const
  if (/^gpt-[\d.]+-sol$/.test(m)) return ['sol', 3] as const
  if (/^gpt-[\d.]+-terra$/.test(m)) return ['terra', 2] as const
  if (/^gemini-[\d.]+-carbon(?:-(?:low|medium|high|xhigh))?$/.test(m)) return ['carbon', 2] as const
  if (/^gemini-[\d.]+-hydrogen(?:-(?:low|medium|high|xhigh))?$/.test(m))
    return ['hydrogen', 2] as const
  if (/^claude-sonnet-[\d-]+(?:-(?:low|medium|high|xhigh))?$/.test(m)) return ['sonnet', 3] as const
  if (/^gemini-[\d.]+-neon(?:-(?:low|medium|high|xhigh))?$/.test(m)) return ['neon', 3] as const
  if (/^claude-opus-[\d-]+(?:-(?:low|medium|high|xhigh))?$/.test(m)) return ['opus', 4] as const
  if (/^deepseek-v[\d.]+-flash$/.test(m)) return ['flash', 1] as const
  if (/^deepseek-v[\d.]+-pro$/.test(m)) return ['pro', 2] as const
  return ['unclassified', 0] as const
}
export function classifyForEngine(eng: Engine, model: string): readonly [string, number] {
  if (eng !== 'gemini') return classify(model)
  const raw = model.trim()
  const lower = raw.toLowerCase()
  const upper = raw.toUpperCase()
  if (
    lower === 'carbon' ||
    lower.startsWith('carbon-') ||
    lower === 'ultra' ||
    upper === 'MODE_CATEGORY_ULTRA'
  )
    return ['carbon', 4] as const
  if (
    lower === 'neon' ||
    lower.startsWith('neon-') ||
    lower === 'pro' ||
    lower === 'thinking' ||
    upper === 'MODE_CATEGORY_PRO' ||
    upper === 'MODE_CATEGORY_THINKING'
  )
    return ['neon', 3] as const
  if (
    lower === 'helium' ||
    lower.startsWith('helium-') ||
    lower === 'fast' ||
    upper === 'MODE_CATEGORY_FAST'
  )
    return ['helium', 2] as const
  if (
    lower === 'auto' ||
    lower === 'flash-lite' ||
    upper === 'MODE_CATEGORY_AUTO' ||
    upper === 'MODE_CATEGORY_FLASH_LITE'
  )
    return ['gemini-auto', 1] as const
  return ['unclassified', 0] as const
}
export async function codexCatalog() {
  const child = spawn('codex', ['app-server', '--stdio'], {
    cwd: homedir(),
    stdio: ['pipe', 'pipe', 'ignore'],
    timeout: 10000,
  })
  // R58 P1-02: Wait for `'spawn'` (with immediate `'error'` handler) BEFORE dereferencing streams!
  await new Promise<void>((resolve, reject) => {
    const onErr = (err: unknown) => {
      child.off('spawn', onSpawn)
      reject(err)
    }
    const onSpawn = () => {
      child.off('error', onErr)
      resolve()
    }
    child.once('error', onErr)
    child.once('spawn', onSpawn)
  })
  const input = createInterface({ input: child.stdout })
  const send = (request: unknown) => child.stdin.write(JSON.stringify(request) + '\n')
  const models: any[] = []
  child.on('error', () => input.close())
  child.stdin.on('error', () => {})
  try {
    send({
      id: 1,
      method: 'initialize',
      params: { clientInfo: { name: 'omen-discovery', version: VERSION } },
    })
    let next = 2
    for await (const line of input) {
      const v = JSON.parse(line)
      if (v.error) throw Error('Discovery failed')
      if (v.id === 1) {
        send({ method: 'initialized', params: {} })
        send({ method: 'model/list', id: next, params: {} })
      } else if (v.id === next) {
        models.push(...v.result.data)
        if (!v.result.nextCursor || next >= 20) return models
        send({ id: ++next, method: 'model/list', params: { cursor: v.result.nextCursor } })
      }
    }
    throw Error('Catalog unavailable')
  } finally {
    input.close()
    child.stdin.end()
    child.kill()
  }
}
export function sourceName(engine: Engine, provider: string, model: string) {
  return (engine === 'opencode' ? provider : engine) + '/' + model
}
export function namedSources(c: Config) {
  const map = new Map<string, string>()
  const sources: Config['sources'] = {}
  for (const [key, e] of Object.entries(c.sources)) {
    let target = key
    if (
      key ===
      e.engine +
        '-' +
        e.provider.slice(0, 24).replace(/[^\w.-]/g, '-') +
        '-' +
        hash(e.model).slice(0, 10)
    ) {
      target = sourceName(e.engine, e.provider, e.model)
    }
    check(!Object.hasOwn(sources, target), 'Duplicate source: ' + target)
    if (e.tier === 0 && e.pool === 'unclassified') {
      const [pool, tier] = classifyForEngine(e.engine, e.model)
      if (tier) {
        const allowedCaps = ENGINE_CAPABILITIES[e.engine].allowedCaps
        e.pool = pool
        e.tier = tier
        e.caps = [
          ...new Set([
            ...e.caps,
            ...(allowedCaps === null || allowedCaps.includes('code') ? ['code'] : []),
            'read',
            ...(tier >= 3 ? ['plan', 'reason'] : []),
            ...(tier === 4 ? ['audit'] : []),
          ]),
        ]
      }
    }
    map.set(key, target)
    sources[target] = e
  }
  for (const r of Object.values(c.repos)) {
    if (r.sources !== '*') r.sources = r.sources.map((k) => map.get(k) ?? k)
  }
  c.sources = sources
  const defaults = initial()
  for (const [key, role] of Object.entries(c.roles)) {
    const updated = defaults.roles[key]?.chain
    if (
      updated &&
      stable(updated.filter((p) => !['carbon', 'hydrogen', 'sonnet'].includes(p))) ===
        stable(role.chain)
    )
      role.chain = updated
  }
  return c
}
// Migrate ONLY untouched legacy disabled defaults (specifically legacy 2.3 `limit: 2`
// and zero-context metadata) while preserving all user customizations on disabled and
// enabled sources alike (account, priority, limit, cost, pricing, quota, egressHosts, etc.).
export function mergeDiscovered(
  existing: Config['sources'],
  discovered: Config['sources'],
): Config['sources'] {
  const merged: Config['sources'] = { ...discovered }
  for (const [key, entry] of Object.entries(existing)) {
    const fresh = Object.hasOwn(discovered, key) ? discovered[key] : undefined
    if (entry.enabled || !fresh) {
      merged[key] = entry
      continue
    }
    const next = { ...entry }
    const looksLegacyDefaultLimit =
      entry.limit === 2 &&
      entry.priority === 10 &&
      entry.cost === 1 &&
      entry.account === 'default' &&
      !entry.pricing &&
      !entry.quotaBucket &&
      !(entry.egressHosts?.length)
    if (looksLegacyDefaultLimit) next.limit = fresh.limit
    if (entry.context === 0 && fresh.context > 0) next.context = fresh.context
    merged[key] = next
  }
  return merged
}
export async function discover() {
  const sources: Config['sources'] = {},
    warnings: string[] = []
  const add = (
    eng: Engine,
    provider: string,
    model: string,
    efforts: string[] = [],
    opts?: { key?: string; pool?: string; tier?: number },
  ) => {
    const [defaultPool, defaultTier] = classifyForEngine(eng, model)
    const pool = opts?.pool ?? defaultPool
    const tier = opts?.tier ?? defaultTier
    const key = opts?.key ?? sourceName(eng, provider, model)
    const effort =
      eng === 'gemini'
        ? pool === 'carbon' || pool === 'neon'
          ? 'high'
          : pool === 'helium'
            ? 'low'
            : pool === 'gemini-auto'
              ? 'auto'
              : undefined
        : efforts.includes('xhigh') && tier === 4
          ? 'xhigh'
          : efforts.includes('high')
            ? 'high'
            : undefined
    const caps =
      eng === 'gemini'
        ? [
            'read',
            ...(tier >= 3 ? ['plan', 'reason'] : []),
            ...(tier === 4 ? ['audit'] : []),
          ]
        : [
            'read',
            ...(tier >= 2 ? ['code'] : []),
            ...(tier >= 3 ? ['plan', 'reason'] : []),
            ...(tier === 4 ? ['audit'] : []),
          ]
    const ep = endpoint.safeParse({
      engine: eng,
      provider,
      model,
      pool,
      tier,
      caps,
      effort,
      ...(eng === 'gemini' ? { quota: 'passive' as const } : {}),
      groups: [provider],
    })
    if (sourceId.safeParse(key).success && ep.success) {
      if (
        tier > 0 &&
        !Object.values(sources).some(
          (item) =>
            item.enabled && item.pool === pool && item.engine === eng && item.provider === provider,
        ) &&
        ((eng === 'codex' && ['sol', 'astra', 'terra'].includes(pool)) ||
          (eng === 'agy' && model.endsWith('-high') && pool === 'neon') ||
          (eng === 'opencode' && model.endsWith('-free') && pool === 'flash') ||
          (eng === 'gemini' && tier >= 3 && ['carbon', 'neon'].includes(pool)))
      )
        ep.data.enabled = true
      sources[key] = ep.data
      return true
    }
    return false
  }
  const GEMINI_CATEGORY_MODEL: Record<string, string> = {
    MODE_CATEGORY_ULTRA: 'ultra',
    MODE_CATEGORY_PRO: 'pro',
    MODE_CATEGORY_THINKING: 'thinking',
    MODE_CATEGORY_FAST: 'fast',
    MODE_CATEGORY_FLASH_LITE: 'flash-lite',
    MODE_CATEGORY_AUTO: 'auto',
  }
  const GEMINI_CATEGORY_SLUG: Record<string, string> = {
    MODE_CATEGORY_ULTRA: 'carbon',
    MODE_CATEGORY_PRO: 'neon',
    MODE_CATEGORY_THINKING: 'thinking',
    MODE_CATEGORY_FAST: 'helium',
    MODE_CATEGORY_FLASH_LITE: 'flash-lite',
    MODE_CATEGORY_AUTO: 'auto',
  }
  const normalizeGeminiToken = (value: string): string =>
    value
      .toLowerCase()
      .replace(/[^a-z0-9._-]+/g, '-')
      .replace(/^[^a-z0-9]+|[-._]+$/g, '')
      .slice(0, 80)
  const resolveGeminiCatalogEntry = (
    entry: any,
  ):
    | {
        model: string
        pool: string
        tier: number
        baseSlug: string
        rawId: string
      }
    | undefined => {
    const modeCategory =
      typeof entry === 'object' && entry && typeof entry.modeCategory === 'string'
        ? entry.modeCategory.trim()
        : ''
    const modeUpper = modeCategory.toUpperCase()
    const displayName =
      typeof entry === 'string'
        ? entry.trim()
        : typeof entry === 'object' && entry && typeof entry.displayName === 'string'
          ? entry.displayName.trim()
          : ''
    const rawId =
      typeof entry === 'object' && entry && typeof entry.id === 'string'
        ? entry.id.trim()
        : ''

    let upstreamModel: string | undefined
    if (/^[0-9a-f]{16}$/i.test(rawId)) {
      upstreamModel = rawId.toLowerCase()
    } else if (Object.hasOwn(GEMINI_CATEGORY_MODEL, modeUpper)) {
      upstreamModel = GEMINI_CATEGORY_MODEL[modeUpper]
    } else {
      const normalized = normalizeGeminiToken(displayName) || normalizeGeminiToken(rawId)
      if (normalized) upstreamModel = normalized
    }
    if (!upstreamModel || upstreamModel.length > 80) return undefined

    let pool = 'unclassified'
    let tier = 0
    for (const candidate of [modeCategory, displayName, rawId, upstreamModel]) {
      if (!candidate) continue
      const [p, t] = classifyForEngine('gemini', candidate)
      if (t > 0) {
        pool = p
        tier = t
        break
      }
    }

    const baseSlug =
      (Object.hasOwn(GEMINI_CATEGORY_SLUG, modeUpper) ? GEMINI_CATEGORY_SLUG[modeUpper] : '') ||
      (pool === 'carbon'
        ? 'carbon'
        : pool === 'neon'
          ? 'neon'
          : pool === 'helium'
            ? 'helium'
            : pool === 'gemini-auto'
              ? 'auto'
              : '') ||
      normalizeGeminiToken(displayName) ||
      normalizeGeminiToken(rawId) ||
      upstreamModel

    return { model: upstreamModel, pool, tier, baseSlug, rawId }
  }
  const headlessEnv: NodeJS.ProcessEnv = { ...process.env, BROWSER: '' }
  delete headlessEnv.DISPLAY
  delete headlessEnv.WAYLAND_DISPLAY
  delete headlessEnv.DBUS_SESSION_BUS_ADDRESS
  delete headlessEnv.XDG_CURRENT_DESKTOP
  const run = async (bin: string, ...args: string[]) =>
    (await exec(bin, args, { cwd: homedir(), env: headlessEnv, timeout: 15000, maxBuffer: 8e6 }))
      .stdout
  await Promise.all(
    [
      async () => {
        const live = await codexCatalog().catch(() => [])
        if (live.length) {
          for (const m of live)
            if (!m.hidden && m.id)
              add(
                'codex',
                'codex',
                m.id,
                (m.supportedReasoningEfforts || []).map((x: any) => x.reasoningEffort || x),
              )
          return
        }
        const path = join(process.env.CODEX_HOME || join(homedir(), '.codex'), 'models_cache.json')
        const catalog = JSON.parse(readFileSync(path, 'utf8'))
        for (const m of catalog.models || catalog)
          if (m.visibility !== 'hide' && m.slug)
            add(
              'codex',
              'codex',
              m.slug,
              (m.supported_reasoning_levels || []).map((x: any) => x.effort || x),
            )
      },
      async () => {
        const data = await run(
          'opencode',
          'api',
          'model.list',
          '--param',
          'location[directory]=' + homedir(),
        )
          .then((s) => JSON.parse(s).data)
          .catch(() => [])
        if (!Array.isArray(data) || !data.length) {
          const rows = (await run('opencode', 'models')).trim().split(/\r?\n/)
          for (const row of rows) {
            const match = /^([\w.-]+)\/(\S+)$/.exec(row.trim())
            if (match) add('opencode', match[1], match[2])
          }
          return
        }
        for (const m of data)
          if (m.id && m.providerID && m.status !== 'deprecated' && (!m.type || m.type === 'chat'))
            add(
              'opencode',
              m.providerID,
              m.id,
              (m.variants || []).map((x: any) => x.id || x),
            )
      },
      async () => {
        const parseAgyModels = (raw: string) => {
          let count = 0
          for (const row of raw.split('\n')) {
            const model = row.trim().split(/\s+/)[0]
            if (
              model &&
              /^[A-Za-z0-9][A-Za-z0-9._:/-]*-[A-Za-z0-9._:/-]+$/.test(model) &&
              add('agy', 'agy', model)
            ) {
              count++
            }
          }
          return count
        }
        const collectStdout = (child: import('node:child_process').ChildProcessWithoutNullStreams) =>
          new Promise<string>((resolve, reject) => {
            let out = ''
            // R58 P1-02: Register `'error'` listener immediately and touch streams only after `'spawn'`.
            child.once('error', reject)
            child.once('spawn', () => {
              child.stdout?.on('data', (d) => {
                if (out.length < 4 * 1024 * 1024) out += d.toString('utf8')
              })
              child.stderr?.resume()
              child.stdin?.on('error', () => {})
              child.stdin?.end()
            })
            child.once('close', (code) => {
              if (code === 0) resolve(out)
              else reject(Error('agy models exited ' + String(code)))
            })
          })

        let discovered = 0
        // 1. Acquire Omen's shared/default Agy profile snapshot UNDER the kernel profile read lock.
        //    This atomically checks for stranded incomplete imports and profile files (preventing
        //    TOCTOU races during concurrent credential rotation or EACCES/EIO host-Keychain leaks).
        //    Only when `seed.files.length === 0` is confirmed under lock do we fall back to host `agy`.
        const { projectProfile } = await import('./profiles.js')
        const scope = { accountScope: 'shared' as const, path: '' }
        const ident = { engine: 'agy' as const, account: 'default' }
        const seed = await projectProfile(scope, ident, AbortSignal.timeout(5000))
        let useHostFallback = false
        try {
          if (seed.files.length > 0) {
            const child =
              process.platform === 'darwin'
                ? (await import('./sandbox-darwin.js')).darwinAccountSpawn(
                    scope,
                    ident,
                    ['models'],
                    { seed, online: true, timeout: 15000 },
                  )
                : await (async () => {
                    const sb = await import('./sandbox.js')
                    return sb.spawnBox(
                      sb.accountArgs(scope, ident, ['models'], { seed, online: true }),
                      true,
                      seed,
                      15000,
                    )
                  })()
            discovered = parseAgyModels(await collectStdout(child))
          } else {
            useHostFallback = true
          }
        } finally {
          seed.close()
        }
        if (useHostFallback) {
          // 2. Fallback to host `agy models` ONLY when Omen Agy profile absence is confirmed
          //    under the profile read lock (e.g. fresh `omen init` before `omen auth import agy`).
          const agyHostEnv = withDarwinSystemProxies(headlessEnv)
          const out = (
            await exec('agy', ['models'], {
              cwd: homedir(),
              env: agyHostEnv,
              timeout: 15000,
              maxBuffer: 8e6,
            })
          ).stdout
          discovered = parseAgyModels(out)
        }
        check(discovered > 0, 'No agy models discovered')
      },
      async () => {
        const { projectProfile } = await import('./profiles.js')
        const scope = { accountScope: 'shared' as const, path: '' }
        const ident = { engine: 'gemini' as const, account: 'default' }
        const seed = await projectProfile(scope, ident, AbortSignal.timeout(5000))
        let raw: string | undefined
        let useHostFallback = false
        try {
          if (seed.files.length > 0) {
            const entry = seed.files.find(
              (f) => f.relative === '.local/state/gemini-run-mcp/auth.json',
            )
            if (!entry) throw Error('projected auth.json missing')
            try {
              raw = readFileSync(entry.fd, 'utf8')
            } catch (e) {
              throw Error('projected auth.json unreadable: ' + err(e))
            }
          } else {
            useHostFallback = true
          }
        } finally {
          seed.close()
        }
        if (useHostFallback) {
          const dataDir =
            process.env.GEMINI_MCP_DATA_DIR?.trim() ||
            (process.env.XDG_STATE_HOME?.trim()
              ? join(process.env.XDG_STATE_HOME.trim(), 'gemini-run-mcp')
              : join(homedir(), '.local', 'state', 'gemini-run-mcp'))
          const authPath = join(dataDir, 'auth.json')
          if (!existsSync(authPath)) throw Error('auth.json not found at ' + authPath)
          try {
            raw = readFileSync(authPath, 'utf8')
          } catch (e) {
            throw Error('auth.json unreadable: ' + err(e))
          }
        }
        let parsed: any
        try {
          parsed = JSON.parse(raw!)
        } catch {
          throw Error('auth.json contains invalid JSON')
        }
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          throw Error('auth.json must contain a JSON object')
        }
        if (parsed.authStatus !== 'ok') {
          const status =
            typeof parsed.authStatus === 'string' && parsed.authStatus.trim()
              ? parsed.authStatus.trim()
              : 'missing'
          throw Error(`authStatus is "${status}" (expected "ok")`)
        }
        if (!Array.isArray(parsed.models) || parsed.models.length === 0) {
          throw Error('auth.json has empty models[]')
        }
        const seen = new Set<string>()
        let discovered = 0
        for (const m of parsed.models) {
          const resolved = resolveGeminiCatalogEntry(m)
          if (!resolved || seen.has(resolved.model)) continue
          seen.add(resolved.model)
          let slug = resolved.baseSlug
          let key = sourceName('gemini', 'gemini', slug)
          if (Object.hasOwn(sources, key)) {
            const idSuffix = normalizeGeminiToken(resolved.rawId).slice(0, 6)
            if (idSuffix) {
              slug = `${resolved.baseSlug}-${idSuffix}`
              key = sourceName('gemini', 'gemini', slug)
            }
            if (Object.hasOwn(sources, key)) {
              slug = `${resolved.baseSlug}-${hash(resolved.model).slice(0, 6)}`
              key = sourceName('gemini', 'gemini', slug)
            }
          }
          if (
            add('gemini', 'gemini', resolved.model, [], {
              key,
              pool: resolved.pool,
              tier: resolved.tier,
            })
          ) {
            discovered++
          }
        }
        if (discovered === 0) {
          throw Error('no valid gemini models in auth.json')
        }
      },
    ].map(async (f, i) => {
      try {
        await f()
      } catch (e) {
        const label = ['codex cache', 'opencode', 'agy', 'gemini'][i]
        const detail = e instanceof Error && e.message ? e.message : ''
        warnings.push(
          label === 'gemini' && detail
            ? `${label} discovery unavailable: ${detail}`
            : label + ' discovery unavailable',
        )
      }
    }),
  )
  return { sources, warnings }
}
export function validate(c: Config) {
  if (c.autoGrant) {
    c.autoGrant.roots.forEach(policyRoot)
    if (c.autoGrant.sources !== '*') {
      for (const s of c.autoGrant.sources)
        check(Object.hasOwn(c.sources, s), 'Unknown automatic source ' + s)
    }
  }
  expireGrants(c)
  for (const [id, r] of Object.entries(c.repos)) {
    check(
      r.path.startsWith('/') && realpathSync(r.path) === r.path && r.path !== '/',
      'Noncanonical repo ' + id,
    )
    for (const d of r.toolDirs ?? []) check(toolRoot(d) === d, 'Tool directory must be canonical')
    for (const d of r.deps ?? [])
      check(
        !['.', '..', '.git'].includes(d) && inside(r.path, join(r.path, d)),
        'Invalid dependency directory',
      )
    if (r.sources !== '*') {
      for (const s of r.sources) check(!!c.sources[s], 'Unknown source ' + s)
    }
    // Seamlessly migrate legacy ['@integrity'] sentinel to dynamic auto-verification.
    r.verify = normalizeVerify(r.verify)
  }
  const GEMINI_ALLOWED_EFFORTS = new Set(['low', 'medium', 'high', 'auto'])
  for (const [id, e] of Object.entries(c.sources)) {
    check(!e.enabled || e.tier > 0, 'Classify source before enabling')
    check(
      !(e.engine === 'gemini' && e.caps.includes('code')),
      'Gemini engine is read-only and cannot have "code" capability',
    )
    if (e.engine === 'gemini') {
      check(
        e.model.length <= 80,
        `Gemini source "${id}" model "${e.model}" exceeds 80-character upstream limit`,
      )
      check(
        e.effort === undefined || GEMINI_ALLOWED_EFFORTS.has(e.effort),
        `Gemini source "${id}" has unsupported effort "${e.effort}" (allowed: low, medium, high, auto)`,
      )
    }
    check(
      !e.enabled || !e.pricing || c.money,
      'Configure global monetary budgets before enabling a priced endpoint',
    )
    check(
      e.quota !== 'native' || (e.engine !== 'opencode' && e.engine !== 'gemini'),
      'OpenCode and Gemini quota use passive or manual snapshots',
    )
  }
  return c
}
export function load() {
  const raw = readFileSync(configPath, 'utf8'),
    errors: ParseError[] = []
  const parsed = parse(raw, errors, { allowTrailingComma: true })
  check(!errors.length, 'Invalid JSONC')
  for (const [key, r] of Object.entries(parsed?.repos ?? {})) {
    check(
      (r as any)?.accountScope !== 'global',
      'Repository ' +
        key +
        ' uses removed accountScope "global". Review the trust boundary, then choose "shared" or "isolated" and authorize the Omen account.',
    )
  }
  return { raw, rev: hash(raw), cfg: validate(config.parse(parsed)) }
}

let cachedLoad: { stamp: string; snap: ReturnType<typeof load> } | undefined
export function loadCached() {
  try {
    const st = statSync(configPath, { bigint: true })
    const stamp = [st.dev, st.ino, st.size, st.mtimeNs, st.ctimeNs].join('.')
    if (cachedLoad && cachedLoad.stamp === stamp) return cachedLoad.snap
    const snap = load()
    cachedLoad = { stamp, snap }
    return snap
  } catch {
    cachedLoad = undefined
    return load()
  }
}
export function clearLoadCache() {
  cachedLoad = undefined
}

export function init() {
  privateDir(conf)
  if (!existsSync(configPath))
    atomic(
      configPath,
      `// Omen ${VERSION}. Review source defaults before granting repository access. Costs are reservation units.\n` +
        JSON.stringify(initial(), null, 2) +
        '\n',
    )
  return load()
}
export function save(snapshot: ReturnType<typeof load>, next: Config) {
  const parsed = validate(config.parse(next))
  let raw = snapshot.raw
  for (const key of new Set([...Object.keys(parsed), ...Object.keys(snapshot.cfg)]) as Set<
    keyof Config
  >) {
    if (stable(snapshot.cfg[key]) === stable(parsed[key])) continue
    const entries = ['sources', 'roles', 'repos', 'profiles'].includes(key)
    const paths = entries
      ? [
          ...new Set([
            ...Object.keys(snapshot.cfg[key] as object),
            ...Object.keys(parsed[key] as object),
          ]),
        ].map((k) => [key, k])
      : [[key]]
    for (const path of paths) {
      const value = path.length === 1 ? parsed[key] : (parsed[key] as any)[path[1]]
      if (path.length === 2 && stable((snapshot.cfg[key] as any)[path[1]]) === stable(value))
        continue
      raw = applyEdits(
        raw,
        modify(raw, path, value, { formattingOptions: { insertSpaces: true, tabSize: 2 } }),
      )
    }
  }
  check(load().rev === snapshot.rev, 'Revision conflict')
  atomic(configPath, raw)
  clearLoadCache()
  return load()
}
export function change(c: Config, a: Roster) {
  const s = a.source && c.sources[a.source],
    r = a.role && c.roles[a.role]
  switch (a.op) {
    case 'enable':
    case 'disable':
      check(s, 'Unknown source')
      s.enabled = a.op === 'enable'
      break
    case 'prefer':
      check(s, 'Unknown source')
      for (const e of Object.values(c.sources))
        if (e.pool === s.pool && e.priority === 0) e.priority = 1
      s.priority = 0
      break
    case 'bind':
    case 'chain':
      check(r && a.chain?.length, 'Role and chain required')
      r.chain = a.chain
      break
    case 'add':
      check(s && a.pool, 'Source and pool required')
      s.pool = name.parse(a.pool)
      break
    case 'remove':
      check(s, 'Unknown source')
      s.enabled = false
      s.pool = 'unclassified'
      break
    default:
      throw Error('Unsupported edit')
  }
  return validate(c)
}
export function subscribe(refresh: () => void) {
  let timer: NodeJS.Timeout | undefined
  const onChange = () => {
    clearTimeout(timer)
    timer = setTimeout(refresh, 100)
  }
  const w = watch(conf, onChange)
  w.on('error', (e) => console.error(err(e)))
  const poll = setInterval(refresh, 30000)
  poll.unref()
  return () => {
    w.close()
    clearInterval(poll)
    clearTimeout(timer)
  }
}
export function explainIncompatibility(
  cfg: Config,
  spec: Submit,
  role: string,
  model: string | undefined,
  nodeAccess: 'ro' | 'rw',
): string | undefined {
  if (!model || !Object.hasOwn(cfg.roles, role) || !Object.hasOwn(cfg.repos, spec.repo))
    return undefined
  const r = cfg.roles[role]
  const repo = cfg.repos[spec.repo]
  const rawTargets: [string, Config['sources'][string]][] = Object.hasOwn(cfg.sources, model)
    ? [[model, cfg.sources[model]]]
    : Object.entries(cfg.sources).filter(([, e]) => e.enabled && e.pool === model)
  const targets = rawTargets.filter(([k, e]) => e.enabled && repoAllowsSource(cfg, repo, k))
  if (!targets.length) return undefined
  if (
    targets.some(
      ([, e]) =>
        engineSupportsAccess(e.engine, nodeAccess) &&
        engineSupportsRole(e.engine, r.caps, nodeAccess) &&
        engineAllowsNetwork(e.engine, repo),
    )
  )
    return undefined
  const [, sample] = targets[0]
  if (!engineSupportsAccess(sample.engine, nodeAccess)) {
    return `Model "${model}" (${sample.engine}) is read-only and cannot run with access="${nodeAccess}". Use access="ro" or choose a writable engine (codex, opencode, agy).`
  }
  if (!engineSupportsRole(sample.engine, r.caps, nodeAccess)) {
    const allowedCaps = ENGINE_CAPABILITIES[sample.engine].allowedCaps
    const unsupported =
      allowedCaps === null ? [] : r.caps.filter((cap) => !allowedCaps.includes(cap))
    return `Model "${model}" (${sample.engine}) is read-only and incompatible with role "${role}" (requires unsupported capabilities: ${unsupported.join(', ')}). Use a read-only role or choose a writable engine.`
  }
  if (!engineAllowsNetwork(sample.engine, repo)) {
    return `Model "${model}" (${sample.engine}) requires network access, but repository "${spec.repo}" is offline. Re-authorize with \`omen repo ${spec.repo} --network\` or choose an offline-capable engine.`
  }
  return undefined
}
export type Score = { remaining: number | null; success: number; ewmaMs?: number | null }
export class Router {
  readonly index = new Map<string, string[]>()
  constructor(readonly cfg: Config) {
    for (const [key, e] of Object.entries(cfg.sources))
      if (e.enabled) {
        const arr = this.index.get(e.pool) ?? []
        arr.push(key)
        this.index.set(e.pool, arr)
      }
  }
  candidates(
    spec: Submit,
    role: string,
    floor: number,
    upgrades: number,
    score?: (key: string) => Score,
    model = spec.model,
    pinned = !!model && Object.hasOwn(this.cfg.sources, model),
    nodeAccess: 'ro' | 'rw' = spec.access,
  ) {
    const c = this.cfg,
      r = c.roles[role],
      repo = c.repos[spec.repo]
    if (!Object.hasOwn(c.roles, role))
      throw new Error(`Unknown role "${role}". Available roles: ${Object.keys(c.roles).join(', ')}`)
    check(Object.hasOwn(c.repos, spec.repo), `Unknown repository "${spec.repo}"`)
    const profile = spec.profile ? c.profiles[spec.profile] : {}
    check(profile, 'Unknown profile')
    const pools = model ? [model] : (spec.overrides[role] ?? profile[role] ?? r.chain)
    const required = model ? spec.caps : [...r.caps, ...spec.caps]
    return [...new Set(pools)].flatMap((p) => {
      if (!model) check(r.chain.includes(p), 'Pool outside allowed role chain: ' + p)
      const keys = pinned ? [p] : (this.index.get(p) ?? [])
      return keys
        .filter((k) => {
          const e = c.sources[k]
          return (
            Object.hasOwn(c.sources, k) &&
            e.enabled &&
            repoAllowsSource(c, repo, k) &&
            engineSupportsAccess(e.engine, nodeAccess) &&
            engineSupportsRole(e.engine, r.caps, nodeAccess) &&
            engineAllowsNetwork(e.engine, repo) &&
            (pinned || e.pool === p) &&
            (model ||
              (e.tier >= Math.max(r.tier, floor) &&
                (!floor || upgrades < c.maxUpgrades || e.tier === floor))) &&
            e.context >= r.context &&
            required.every((cap) => e.caps.includes(cap))
          )
        })
        .sort((a, b) => {
          const preference = c.sources[a].priority - c.sources[b].priority
          if (preference || !score) return preference || a.localeCompare(b)
          const x = score(a),
            y = score(b)
          // Strict total-order comparator (100% transitive, independent of registration order):
          // priority -> quota -> 10% success decile bucket -> EWMA latency -> exact success -> key.
          return (
            (y.remaining ?? -1) - (x.remaining ?? -1) ||
            Math.floor(y.success * 10) - Math.floor(x.success * 10) ||
            (x.ewmaMs ?? Number.MAX_SAFE_INTEGER) - (y.ewmaMs ?? Number.MAX_SAFE_INTEGER) ||
            y.success - x.success ||
            a.localeCompare(b)
          )
        })
    })
  }
}
