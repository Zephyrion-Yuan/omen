#!/usr/bin/env node
import { AGY_UPGRADE } from './adapters/agy-mux.js'
import { status, refreshCodex } from './auth.js'
import { importProfile } from './auth-import.js'
import { childEnv, environmentFileDirective, proxies, proxyFile, withDarwinSystemProxies } from './network.js'
import { execFileSync, spawnSync } from 'node:child_process'
import { mkdirSync, readFileSync, realpathSync, existsSync } from 'node:fs'
import { homedir } from 'node:os'
import { parseArgs } from 'node:util'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
import { policyRoot } from './auto.js'
import { modelsMenu, table } from './model-ui.js'
import { formatPs } from './ps-ui.js'
import {
  lockProfile,
  invalidate,
  profileHome,
  profileKey,
  type Identity,
  type Scope,
} from './profiles.js'
import { repository, grantWrite, repoAllowsSource } from './project.js'
import { setTimeout as sleep } from 'node:timers/promises'
import { Client } from './ipc.js'
import { init, discover, save, load, change, namedSources, mergeDiscovered } from './registry.js'
import { privateDir, atomic, configPath, check, err, conf, state } from './paths.js'
import { gcOptions, requests, name, endpoint, sourceId, engine } from './types.js'
import { accountArgs, inspectGeminiRuntime } from './sandbox.js'
import { darwinAccountSync } from './sandbox-darwin.js'
import { VERSION } from './version.js'
process.umask(0o077)
const client = new Client(true)
const [op, arg, ...args] = process.argv.slice(2)
const print = (value: unknown) => console.log(JSON.stringify(value, null, 2))
function resolveInstalledGeminiNode(): string | undefined {
  const explicit = process.env.OMEN_GEMINI_NODE?.trim()
  if (explicit) return explicit
  const runtime = inspectGeminiRuntime()
  if (!runtime.available || !runtime.node) return undefined
  let execReal = process.execPath
  try {
    execReal = realpathSync(process.execPath)
  } catch {}
  return runtime.node !== process.execPath && runtime.node !== execReal ? runtime.node : undefined
}
function install(preserveProxy = false) {
  const daemon = fileURLToPath(new URL('./daemon.js', import.meta.url))
  const path = join(dirname(conf), 'systemd/user')
  mkdirSync(path, { recursive: true })
  const service = join(path, 'omend.service')
  check(
    !existsSync(service) || readFileSync(service, 'utf8').startsWith('# Omen managed\n'),
    'Refusing to overwrite unmanaged unit',
  )
  function esc(s: string) {
    check(!/[\n\r]/.test(s), 'Invalid environment')
    return '"' + s.replaceAll('%', '%%').replaceAll('\\', '\\\\').replaceAll('"', '\\"') + '"'
  }
  const privateProxy = join(conf, 'proxy.env')
  const proxyDirective = environmentFileDirective(privateProxy)
  if (!preserveProxy || !existsSync(privateProxy)) atomic(privateProxy, proxyFile())
  const geminiNode = resolveInstalledGeminiNode()
  const unit = [
    '# Omen managed',
    '[Unit]',
    'Description=Omen Core',
    '[Service]',
    'Type=exec',
    'ExecStart=' + esc(process.execPath) + ' ' + esc(daemon),
    'UMask=0077',
    'Restart=on-failure',
    'RestartSec=2s',
    proxyDirective,
    ...['PATH', 'XDG_CONFIG_HOME', 'XDG_STATE_HOME'].flatMap((k) =>
      process.env[k] ? ['Environment=' + esc(k + '=' + process.env[k])] : [],
    ),
    ...(geminiNode ? ['Environment=' + esc('OMEN_GEMINI_NODE=' + geminiNode)] : []),
    '[Install]',
    'WantedBy=default.target',
    '',
  ]
  atomic(service, unit.join('\n'))
  for (const argv of [['daemon-reload'], ['enable', '--now', 'omend.service']])
    execFileSync('systemctl', ['--user', ...argv], { stdio: 'inherit' })
}
function xmlEsc(s: string) {
  check(!/[\0\r\n]/.test(s), 'Invalid plist value')
  return s
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;')
}
async function installDarwin() {
  const daemon = fileURLToPath(new URL('./daemon.js', import.meta.url))
  const agentsDir = join(homedir(), 'Library/LaunchAgents')
  mkdirSync(agentsDir, { recursive: true })
  const plist = join(agentsDir, 'io.omen.omend.plist')
  const marker = '<!-- Omen managed -->'
  check(
    !existsSync(plist) || readFileSync(plist, 'utf8').includes(marker),
    'Refusing to overwrite unmanaged LaunchAgent plist',
  )
  const resolvedProxies = proxies(withDarwinSystemProxies(process.env))
  const env: Record<string, string> = {
    ...resolvedProxies,
  }
  for (const k of ['PATH', 'XDG_CONFIG_HOME', 'XDG_STATE_HOME']) {
    if (process.env[k]) env[k] = process.env[k]!
  }
  const geminiNode = resolveInstalledGeminiNode()
  if (geminiNode) env.OMEN_GEMINI_NODE = geminiNode
  if (!env.PATH) env.PATH = '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin'
  const envEntries = Object.entries(env)
    .map(([k, v]) => `      <key>${xmlEsc(k)}</key>\n      <string>${xmlEsc(v)}</string>`)
    .join('\n')
  const logPath = join(state, 'omend.log')
  const body = `<?xml version="1.0" encoding="UTF-8"?>
${marker}
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
  <dict>
    <key>Label</key>
    <string>io.omen.omend</string>
    <key>ProgramArguments</key>
    <array>
      <string>${xmlEsc(process.execPath)}</string>
      <string>${xmlEsc(daemon)}</string>
    </array>
    <key>EnvironmentVariables</key>
    <dict>
${envEntries}
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>Umask</key>
    <integer>63</integer>
    <key>StandardOutPath</key>
    <string>${xmlEsc(logPath)}</string>
    <key>StandardErrorPath</key>
    <string>${xmlEsc(logPath)}</string>
  </dict>
</plist>
`
  atomic(plist, body)
  const uid = typeof process.getuid === 'function' ? process.getuid() : 0
  const domainTarget = 'gui/' + uid
  const serviceTarget = domainTarget + '/io.omen.omend'
  try {
    execFileSync('launchctl', ['bootout', serviceTarget], { stdio: 'ignore' })
  } catch {}
  // `launchctl bootout` tears down services asynchronously; wait for launchd to finish
  // unloading before calling `bootstrap` so upgrades/restarts do not hit EIO (exit 5).
  const deadline = Date.now() + 5000
  while (Date.now() < deadline) {
    try {
      execFileSync('launchctl', ['print', serviceTarget], { stdio: 'ignore' })
      await sleep(100)
    } catch {
      break
    }
  }
  let bootstrapErr: unknown
  try {
    execFileSync('launchctl', ['bootstrap', domainTarget, plist], { stdio: 'inherit' })
  } catch (e) {
    bootstrapErr = e
    try {
      execFileSync('launchctl', ['load', '-w', plist], { stdio: 'inherit' })
    } catch (loadErr) {
      throw Error(
        `Failed to register LaunchAgent io.omen.omend via launchctl bootstrap (${err(bootstrapErr)}) and load (${err(loadErr)})`,
      )
    }
  }
  try {
    execFileSync('launchctl', ['print', serviceTarget], { stdio: 'ignore' })
  } catch (printErr) {
    throw Error(
      `LaunchAgent io.omen.omend is not registered in ${domainTarget} after installation (${err(bootstrapErr ?? printErr)}). ` +
        'Run `omen init` from an active macOS login session or use `omen init --no-service`.',
    )
  }
}
async function main() {
  if (op === '--version' || op === '-v' || op === 'version') {
    return console.log(VERSION)
  }
  if (op === 'doctor') {
    const bin = (cmd: string) =>
      process.env.PATH?.split(':').some((path) => existsSync(join(path, cmd))) ?? false
    const transport = process.env.OMEN_SOCKET ? 'forwarded' : 'local'
    let service = 'unavailable'
    let daemonVersion: string | undefined
    try {
      const info = await client.call('roster', { op: 'list' }, AbortSignal.timeout(2500))
      service = 'connected'
      if (typeof info?.version === 'string' && info.version) daemonVersion = info.version
    } catch {}
    const acpHelp = bin('agy')
      ? spawnSync('agy', ['acp', '--help'], { encoding: 'utf8', timeout: 1500, killSignal: 'SIGKILL' })
      : undefined
    const help = acpHelp?.status === 0 ? acpHelp.stdout + acpHelp.stderr : ''
    const agyAcp = help.includes('--stdio') && help.includes('--sandbox')
    const checkedBins =
      process.platform === 'darwin'
        ? ['sandbox-exec', 'python3', 'git', 'codex', 'opencode', 'agy', 'gemini-run-mcp']
        : ['bwrap', 'flock', 'git', 'systemd-run', 'codex', 'opencode', 'agy', 'gemini-run-mcp']
    return print({
      version: VERSION,
      ...(daemonVersion ? { daemonVersion } : {}),
      platform: process.platform,
      node: process.execPath,
      transport,
      service,
      supervision:
        process.env.OMEN_SUPERVISION ||
        (process.platform === 'darwin' ? 'launchd' : 'systemd'),
      commands: Object.fromEntries(checkedBins.map((k) => [k, bin(k)])),
      agyAcp: { available: agyAcp, ...(!agyAcp && bin('agy') ? { reason: AGY_UPGRADE } : {}) },
      geminiRuntime: inspectGeminiRuntime(),
    })
  }
  if (op === 'init') {
    privateDir(state)
    const snap = init(),
      cfg = structuredClone(snap.cfg)
    const d = process.argv.includes('--offline') ? { sources: {}, warnings: [] } : await discover()
    cfg.sources = mergeDiscovered(cfg.sources, d.sources)
    save(snap, cfg)
    if (
      !process.argv.includes('--no-service') &&
      process.env.OMEN_SUPERVISION !== 'process'
    ) {
      const preserveProxy = process.argv.includes('--preserve-proxy')
      if (process.platform === 'linux') install(preserveProxy)
      else if (process.platform === 'darwin') await installDarwin()
    }
    print({ configPath, state, sources: Object.keys(cfg.sources).length, warnings: d.warnings })
  } else if (op === 'auto') {
    const snap = load(),
      cfg = structuredClone(snap.cfg)
    if (!arg) return print(cfg.autoGrant ?? { enabled: false })
    if (arg === 'off') {
      delete cfg.autoGrant
      for (const [key, r] of Object.entries(cfg.repos)) if (r.automatic) delete cfg.repos[key]
    } else {
      const flags = ['--network', '--write', '--web', '--by-name']
      const chosen = args.filter((k) => !flags.includes(k))
      const sources = !chosen.length || chosen.includes('*') ? ('*' as const) : chosen
      cfg.autoGrant = {
        roots: [policyRoot(realpathSync(arg))],
        sources,
        write: args.includes('--write'),
        network: args.includes('--network'),
        web: args.includes('--web'),
        byName: args.includes('--by-name'),
      }
    }
    save(snap, cfg)
    print(cfg.autoGrant ?? { enabled: false })
  } else if (op === 'repo') {
    const snap = load(),
      cfg = structuredClone(snap.cfg)
    if (!arg) return print((await client.call('roster', { op: 'list' })).repos)
    if (!args.length) return print(await client.call('roster', { op: 'check', repo: arg }))
    const key = name.parse(arg)
    const grant =
      args.length === 1 && args[0] === '--write'
        ? grantWrite(cfg, key)
        : repository(cfg, realpathSync(args[0]), args.slice(1))
    cfg.repos[key] = grant
    save(snap, cfg)
    print({
      repo: key,
      grant,
    })
  } else if (op === 'models') {
    const snap = load(),
      cfg = structuredClone(snap.cfg)
    if (!arg) return modelsMenu(client, snap, cfg)
    else if (arg === 'table')
      console.log(table(cfg, (await client.call('usage').catch(() => ({ sources: [] }))).sources))
    else if (arg === 'rename-sources') {
      save(snap, namedSources(cfg))
      print({ sources: Object.keys(cfg.sources) })
    } else if (arg === 'list' || arg === 'show') print({ rev: snap.rev, ...cfg })
    else if (arg === 'sync') {
      const d = await discover()
      cfg.sources = mergeDiscovered(cfg.sources, d.sources)
      save(snap, cfg)
      print({ found: Object.keys(d.sources).length, warnings: d.warnings })
    } else if (arg === 'configure') {
      const key = sourceId.parse(args[0])
      cfg.sources[key] = endpoint.parse({ ...cfg.sources[key], ...JSON.parse(args[1]) })
      print({ rev: save(snap, cfg).rev })
    } else if (arg === 'validate') print({ rev: snap.rev, valid: true })
    else {
      const changeRole = ['bind', 'chain'].includes(arg)
      const a = requests.roster.parse({
        op: arg,
        scope: 'user',
        source: changeRole ? undefined : args[0],
        pool: arg === 'add' ? args[1] : undefined,
        role: changeRole ? args[0] : undefined,
        chain: changeRole ? args.slice(1) : undefined,
      })
      print({ rev: save(snap, change(cfg, a)).rev })
    }
  } else if (op === 'auth') {
    check(
      ['status', 'login', 'refresh', 'path', 'import'].includes(arg),
      'Use auth status, login, refresh, import or path',
    )
    const params = args.slice()
    const offline = params.includes('--offline')
    if (offline) {
      check(
        arg === 'status' || arg === 'import',
        '--offline is only available with auth status or auth import',
      )
      params.splice(params.indexOf('--offline'), 1)
    }
    let fromDir: string | undefined
    const fromOpt = params.indexOf('--from')
    if (fromOpt >= 0) {
      check(arg === 'import', '--from is only available with auth import')
      check(params[fromOpt + 1], 'Expected directory path after --from')
      fromDir = params[fromOpt + 1]
      params.splice(fromOpt, 2)
    }
    let account = 'default'
    const option = params.indexOf('--account')
    if (option >= 0) {
      account = name.parse(params[option + 1])
      params.splice(option, 2)
    }
    const finalizeImport = async (scope: Scope, identity: Identity, provider?: string) => {
      const imp = await importProfile(scope, identity, { from: fromDir, provider })
      const checked = await status(scope, identity, provider, { offline })
      const confirmed = ['signed_in', 'configured'].includes(checked.state)
      const notified =
        confirmed &&
        (await client
          .call('reauthorized', { profile: profileKey(scope, identity), provider })
          .then(
            () => true,
            () => false,
          ))
      return {
        import: 'completed' as const,
        ...imp,
        projectedStatus: checked.state,
        notified,
      }
    }
    if (arg === 'import' && (params.length === 0 || (params.length === 1 && params[0] === 'all'))) {
      const results = []
      for (const key of engine.options) {
        const scope: Scope = { accountScope: 'shared', path: '' }
        const identity: Identity = { engine: key, account }
        try {
          results.push(await finalizeImport(scope, identity))
        } catch (e) {
          const msg = err(e)
          if (
            msg.startsWith('No credential files found for ') ||
            msg.startsWith('macOS Keychain for agy is locked')
          ) {
            results.push({
              import: 'skipped',
              engine: key,
              account,
              scope: 'shared',
              reason: msg,
            })
          } else {
            throw e
          }
        }
      }
      return print(results)
    }
    let scope: Scope, identity: Identity, provider: string | undefined
    if (arg === 'status' && !params.length) {
      const items = []
      for (const key of engine.options)
        items.push(
          await status({ accountScope: 'shared', path: '' }, { engine: key, account }, undefined, {
            offline,
          }),
        )
      return print(items)
    }
    const parsed = engine.safeParse(params[0])
    if (parsed.success && !(params.length === 2 && params[1].includes('/'))) {
      check(
        params.length === 1 || (parsed.data === 'opencode' && params.length === 2),
        'Invalid auth target',
      )
      scope = { accountScope: 'shared', path: '' }
      identity = { engine: parsed.data, account }
      if (params[1]) provider = name.parse(params[1])
    } else {
      const cfg = load().cfg
      const repo = cfg.repos[name.parse(params[0])],
        ep = cfg.sources[sourceId.parse(params[1])]
      check(
        option === -1 &&
          params.length === 2 &&
          repo &&
          repoAllowsSource(cfg, repo, params[1]) &&
          ep &&
          repo.network,
        'Expected a network-enabled repository and approved source',
      )
      scope = repo
      identity = ep
      provider = ep.engine === 'opencode' ? ep.provider : undefined
    }
    if (arg === 'status') return print(await status(scope, identity, provider, { offline }))
    const folder = profileHome(scope, identity)
    if (arg === 'path') return print({ scope: scope.accountScope, home: folder })
    if (arg === 'import') return print(await finalizeImport(scope, identity, provider))
    check(
      identity.engine !== 'gemini',
      'Gemini Web uses local browser cookies. Run `gemini-run-mcp auth login` (or `gemini-run-mcp auth refresh`) on the host, then run `omen auth import gemini`.',
    )
    const argv =
      identity.engine === 'opencode'
        ? ['auth', 'login', ...(provider ? [provider] : []), '--standalone']
        : identity.engine === 'agy'
          ? ['login', '--no-browser']
          : ['login', '--device-auth']
    const release = lockProfile(scope, identity, 4)
    try {
      invalidate(scope, identity)
      if (arg === 'refresh') await refreshCodex(scope, identity)
      else if (process.platform === 'darwin') {
        const res = darwinAccountSync(scope, identity, argv, {
          interactive: !!process.stdin.isTTY && !!process.stdout.isTTY,
          online: true,
          inheritStdio: true,
        })
        check(res.status === 0, 'Login command exited with status ' + String(res.status))
      } else
        execFileSync(
          'bwrap',
          accountArgs(scope, identity, argv, {
            interactive: !!process.stdin.isTTY && !!process.stdout.isTTY,
          }),
          {
            stdio: 'inherit',
            cwd: '/',
            env: childEnv(true),
          },
        )
    } finally {
      try {
        invalidate(scope, identity)
      } finally {
        release()
      }
    }
    const checked = await status(scope, identity, provider)
    const confirmed = ['signed_in', 'configured'].includes(checked.state)
    const notified =
      confirmed &&
      (await client.call('reauthorized', { profile: profileKey(scope, identity), provider }).then(
        () => true,
        () => false,
      ))
    print({
      [arg]: 'completed',
      projectedStatus: checked.state,
      engine: identity.engine,
      account: identity.account,
      scope: scope.accountScope,
      notified,
    })
  } else if (op === 'reverify') {
    print(await client.call('reverify', { task: name.parse(arg) }))
  } else if (op === 'apply') {
    print(await client.call('apply', { task: name.parse(arg) }))
  } else if (op === 'integrate') {
    check(arg, 'Expected run ID')
    print(
      await client.call('integrate', {
        run: name.parse(arg),
        merge: args.includes('--merge'),
      }),
    )
  } else if (op === 'gc') {
    const all = [arg, ...args].filter((x): x is string => x !== undefined)
    let ttlHours: number | undefined
    const ttlIdx = all.indexOf('--ttl-hours')
    if (ttlIdx >= 0) {
      const raw = all[ttlIdx + 1]
      check(raw !== undefined && /^\d+$/.test(raw), 'Expected positive integer for --ttl-hours')
      ttlHours = Number(raw)
    }
    const opts = gcOptions.parse({
      ...(ttlHours !== undefined ? { ttlHours } : {}),
      dryRun: all.includes('--dry-run'),
      pruneObjects: all.includes('--prune-objects'),
    })
    print(await client.call('gc', opts))
  } else if (op === 'receipt') {
    check(arg && args[0], 'Expected attempt ref and amount in microUSD')
    print(await client.call('receipt', { ref: arg, amount: Number(args[0]) }))
  } else if (op === 'ps') {
    const tokens = [arg, ...args].filter((x): x is string => x !== undefined)
    let all = false,
      wide = false,
      asJson = false,
      watchMode = false,
      showHosts = false
    let limit = 20
    let repoFilter: string | undefined
    let callerFilter: string | undefined
    const parseLimit = (raw: string | undefined) => {
      check(raw !== undefined && /^\d+$/.test(raw), 'Expected integer for --limit (1..200)')
      limit = Number(raw)
      check(limit >= 1 && limit <= 200, 'Expected integer for --limit (1..200)')
    }
    for (let i = 0; i < tokens.length; i++) {
      const t = tokens[i]
      if (t === '-a' || t === '--all') all = true
      else if (t === '-w' || t === '--wide') wide = true
      else if (t === '--json') asJson = true
      else if (t === '--hosts') showHosts = true
      else if (t === '-W' || t === '--watch') watchMode = true
      else if (t === '-n' || t === '--limit') {
        parseLimit(tokens[++i])
      } else if (t.startsWith('--limit=')) {
        parseLimit(t.slice('--limit='.length))
      } else if (t === '--repo') {
        const raw = tokens[++i]
        check(
          raw !== undefined && raw.trim().length > 0 && !raw.trim().startsWith('-'),
          'Expected non-empty value for --repo (use --repo=<value> for values starting with -)',
        )
        repoFilter = raw.trim()
      } else if (t.startsWith('--repo=')) {
        const raw = t.slice('--repo='.length).trim()
        check(raw.length > 0, 'Expected non-empty value for --repo')
        repoFilter = raw
      } else if (t === '--caller') {
        const raw = tokens[++i]
        check(
          raw !== undefined && raw.trim().length > 0 && !raw.trim().startsWith('-'),
          'Expected non-empty value for --caller (use --caller=<value> for values starting with -)',
        )
        callerFilter = raw.trim()
      } else if (t.startsWith('--caller=')) {
        const raw = t.slice('--caller='.length).trim()
        check(raw.length > 0, 'Expected non-empty value for --caller')
        callerFilter = raw
      } else {
        throw Error(
          'Unknown option for omen ps: ' +
            t +
            '\nUsage: omen ps [-a|--all] [-n|--limit N] [--repo FILTER] [--caller FILTER] [--hosts] [-w|--wide] [--json] [-W|--watch]',
        )
      }
    }
    const query = requests.ps.parse({
      all,
      limit,
      ...(repoFilter ? { repo: repoFilter } : {}),
      ...(callerFilter ? { caller: callerFilter } : {}),
    })
    const renderOnce = async (signal?: AbortSignal) => {
      const snap = await client.call('ps', query, signal)
      if (asJson) print(snap)
      else console.log(formatPs(snap, { wide, showHosts }))
    }
    if (!watchMode) {
      await renderOnce()
    } else {
      const ctrl = new AbortController()
      const stop = () => ctrl.abort()
      process.once('SIGINT', stop)
      process.once('SIGTERM', stop)
      try {
        while (!ctrl.signal.aborted) {
          try {
            const snap = await client.call('ps', query, ctrl.signal)
            if (process.stdout.isTTY && !asJson) process.stdout.write('\x1b[2J\x1b[H')
            if (asJson) print(snap)
            else console.log(formatPs(snap, { wide, showHosts }))
          } catch (e) {
            if (ctrl.signal.aborted) break
            throw e
          }
          try {
            await sleep(2000, undefined, { signal: ctrl.signal })
          } catch {
            break
          }
        }
      } finally {
        process.off('SIGINT', stop)
        process.off('SIGTERM', stop)
      }
    }
  } else if (op === 'usage') {
    print(
      await client.call(
        'usage',
        arg === 'set'
          ? { repo: args[0], source: args[1], percent: args[2] }
          : { refresh: arg === 'refresh' },
      ),
    )
  } else if (op === 'reconcile') {
    if (arg === '--integration') {
      check(args[0] && args[1], 'Expected --integration INTEGRATION_ID RUN_ID [--accept-published | --abort]')
      const resolution = args.includes('--accept-published') ? 'published' : 'failed'
      print(
        await client.call('reconcile', {
          integration: name.parse(args[0]),
          run: name.parse(args[1]),
          resolution,
        }),
      )
    } else {
      check(arg && args[0], 'Expected attempt and task (or --integration INTEGRATION_ID RUN_ID)')
      print(await client.call('reconcile', { attempt: arg, confirm: args[0] }))
    }
  } else if (op === 'read' && arg === '--help') {
    console.log('omen read JSON|- or omen read REF --part partial [--task NODE] [--cursor N] [--tokens N]')
  } else if (op === 'read' && arg && (arg.startsWith('--') || args.length)) {
    const { values, positionals } = parseArgs({
      args: [arg, ...args],
      allowPositionals: true,
      options: {
        ref: { type: 'string' }, task: { type: 'string' }, part: { type: 'string' },
        cursor: { type: 'string' }, tokens: { type: 'string' },
      },
    })
    check(positionals.length === (values.ref ? 0 : 1), 'Expected one attempt or run ref')
    print(await client.call('read', requests.read.parse({
      ...values, ref: values.ref ?? positionals[0],
      cursor: values.cursor === undefined ? undefined : Number(values.cursor),
      tokens: values.tokens === undefined ? undefined : Number(values.tokens),
    })))
  } else if (
    op === 'run' ||
    op === 'control' ||
    op === 'wait' ||
    op === 'read' ||
    op === 'roster'
  ) {
    const body = arg === '-' ? readFileSync(0, 'utf8') : arg || '{}'
    print(await client.call(op, JSON.parse(body)))
  } else if (op === 'watch' || op === 'attach') {
    if (arg && args.length) {
      for await (const batch of client.watchRuns([arg, ...args])) print(batch)
      return
    }
    let after = 0
    while (true) {
      const res = await client.call('wait', { run: arg, after, ms: after ? 30000 : 0 })
      for (const evt of await client.call('events', { run: arg, after })) print(evt)
      print(res)
      if (res.complete || !arg) return
      after = res.seq
    }
  } else if (op === 'logs') {
    let cursor = 0
    for (;;) {
      const res = await client.call('read', { ref: arg, part: 'events', cursor, tokens: 2048 })
      process.stdout.write(res.content)
      cursor += res.content.length
      if (res.next === null) {
        if (!args.includes('--follow')) return
        await sleep(500)
      }
    }
  } else
    console.log(
      'omen --version\nomen doctor\nomen init [--offline] [--no-service] [--preserve-proxy]\nomen ps [-a|--all] [-n|--limit N] [--repo FILTER] [--caller FILTER] [--hosts] [-w|--wide] [--json] [-W|--watch]\nomen models [list|table|sync|configure|validate|enable|disable|prefer|add|remove|bind|chain]\nomen auto [off|ROOT [SOURCE...|*] [--write] [--network] [--web] [--by-name]]\nomen repo [NAME [--write]]\nomen repo NAME PATH [SOURCE...|*] [--network] [--web] [--egress-host HOST] [--isolated] [--tool-dir DIR] [--deps DIR] [--write] [--verify COMMAND ...]\nomen run|wait|read|control|roster JSON|-\nomen auth status [ENGINE | REPO SOURCE] [--account NAME] [--offline]\nomen auth import [all | ENGINE [PROVIDER] | REPO SOURCE] [--account NAME] [--from DIR] [--offline]\nomen auth login|path ENGINE [PROVIDER] [--account NAME]\nomen auth login|path REPO SOURCE\nomen auth refresh codex [--account NAME]\nomen apply TASK\nomen integrate RUN [--merge]\nomen gc [--ttl-hours HOURS] [--dry-run] [--prune-objects]\nomen receipt ATTEMPT MICRO_USD\nomen usage [refresh|set REPO SOURCE PERCENT]\nomen reconcile ATTEMPT TASK | --integration INTEGRATION_ID RUN_ID [--accept-published|--abort]\nomen watch|attach RUN [RUN ...]\nomen logs ATTEMPT [--follow]',
    )
}
try {
  await main()
} catch (e) {
  console.error(err(e))
  process.exitCode = 1
} finally {
  client.close()
}
