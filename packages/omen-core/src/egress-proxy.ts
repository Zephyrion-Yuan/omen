import { createServer as createHttpServer, request as httpRequest, type Server } from 'node:http'
import { request as httpsRequest } from 'node:https'
import { connect as netConnect, createServer as createTcpServer, isIP, type Server as TcpServer, type Socket } from 'node:net'
import { connect as tlsConnect } from 'node:tls'
import { lookup } from 'node:dns/promises'
import {
  appendFileSync,
  chmodSync,
  existsSync,
  readFileSync,
  unlinkSync,
} from 'node:fs'
import { join } from 'node:path'
import { createRequire } from 'node:module'
import type { DatabaseSync as DatabaseSyncType } from 'node:sqlite'
import { parse as parseJsonc } from 'jsonc-parser'
import { check, privateDir, socketDir } from './paths.js'
import { profileHome } from './profiles.js'
import { isLoopbackHost, isPrivateIp, upstreamProxyFor } from './network.js'
import type { Endpoint, Repo } from './types.js'

export const PROXY_KEY_SENTINEL = 'omen-proxy-injected'

export const GEMINI_EGRESS_HOSTS = [
  'gemini.google.com',
  'push.clients6.google.com',
  'contribution-qw.usercontent.google.com',
  'contribution-rt.usercontent.google.com',
] as const

export type HostPattern = {
  host: string
  wildcard: boolean
  port: number
  loopback: boolean
}
export type CredentialInjection = {
  header: string
  value: string
}
export type LocalLoopbackTarget = {
  family: 'v4' | 'v6'
  protocol: 'http:' | 'https:'
  port: number
}
export type EgressSpec = {
  patterns: HostPattern[]
  localPorts: number[]
  localTlsPorts?: number[]
  localPortHosts?: Record<number, '127.0.0.1' | '::1'>
  localTargets?: LocalLoopbackTarget[]
  injections: Map<string, CredentialInjection>
  scrubProviders: string[]
  activeProvider?: string
}

export function egressSocketPath(id: string) {
  return join(socketDir, 'e-' + id + '.sock')
}

function addPattern(patterns: HostPattern[], raw: string, defaultPort = 443) {
  const trimmed = raw.trim().toLowerCase()
  if (!trimmed) return
  let host = trimmed,
    port = defaultPort
  const colon = trimmed.lastIndexOf(':')
  if (colon > 0 && !trimmed.includes(']')) {
    const parsedPort = Number(trimmed.slice(colon + 1))
    if (Number.isInteger(parsedPort) && parsedPort >= 1 && parsedPort <= 65535) {
      host = trimmed.slice(0, colon)
      port = parsedPort
    }
  }
  const wildcard = host.startsWith('*.')
  const normalized = (wildcard ? host.slice(2) : host).replace(/\.$/, '')
  if (!normalized) return
  const loopback = !wildcard && isLoopbackHost(normalized)
  patterns.push({ host: normalized, wildcard, port, loopback })
}

function addUrlTarget(
  patterns: HostPattern[],
  localPorts: Set<number>,
  rawUrl: string,
  localTlsPorts?: Set<number>,
  localPortHosts?: Map<number, '127.0.0.1' | '::1'>,
  localTargets?: Map<string, LocalLoopbackTarget>,
): { host: string; port: number; protocol: 'http:' | 'https:'; loopback: boolean } | undefined {
  try {
    const u = new URL(rawUrl)
    if (u.protocol !== 'http:' && u.protocol !== 'https:') return undefined
    const host = u.hostname.toLowerCase().replace(/^\[|\]$/g, '').replace(/\.$/, '')
    const port = Number(u.port || (u.protocol === 'https:' ? 443 : 80))
    if (!host || !Number.isInteger(port) || port < 1 || port > 65535) return undefined
    const loopback = isLoopbackHost(host)
    if (loopback) {
      const family: 'v4' | 'v6' = host === '::1' ? 'v6' : 'v4'
      if (family === 'v6') {
        patterns.push({ host: '::1', wildcard: false, port, loopback: true })
      } else {
        patterns.push({ host: '127.0.0.1', wildcard: false, port, loopback: true })
        patterns.push({ host: 'localhost', wildcard: false, port, loopback: true })
      }
      if (port >= 1024 && port <= 65535) {
        if (localTargets) {
          const key = `${family}:${u.protocol}:${port}`
          localTargets.set(key, { family, protocol: u.protocol, port })
        }
        if (localPortHosts) {
          const h: '127.0.0.1' | '::1' = family === 'v6' ? '::1' : '127.0.0.1'
          if (!localPortHosts.has(port)) localPortHosts.set(port, h)
        }
        if (u.protocol === 'https:') {
          if (localTlsPorts) localTlsPorts.add(port)
        } else {
          localPorts.add(port)
        }
      }
    } else {
      patterns.push({ host, wildcard: false, port, loopback: false })
    }
    return {
      host: loopback ? '127.0.0.1' : host,
      port,
      protocol: u.protocol,
      loopback,
    }
  } catch {
    return undefined
  }
}

// Stateful whole-file TOML scanner for Codex `base_url` / `experimental_base_url` values.
// Accurately handles comments, multiline strings ("""...""" / '''...'''), dotted keys
// (e.g. `model_providers.local.base_url`), and inline tables without regex fragility.
export function extractCodexBaseUrls(raw: string): string[] {
  const urls: string[] = []
  const n = raw.length
  let i = 0

  const skipWs = () => {
    while (i < n && (raw[i] === ' ' || raw[i] === '\t')) i++
  }
  const skipComment = () => {
    while (i < n && raw[i] !== '\n') i++
  }
  const readBasicString = (multiline: boolean): string => {
    let out = ''
    if (multiline) {
      i += 3
      if (raw[i] === '\r' && raw[i + 1] === '\n') i += 2
      else if (raw[i] === '\n') i++
    } else {
      i += 1
    }
    while (i < n) {
      if (multiline && raw.startsWith('"""', i)) {
        let q = 0
        while (raw[i + q] === '"') q++
        out += '"'.repeat(Math.max(0, q - 3))
        i += q
        return out
      }
      if (!multiline && raw[i] === '"') {
        i++
        return out
      }
      if (!multiline && (raw[i] === '\n' || raw[i] === '\r')) return out
      if (raw[i] === '\\' && i + 1 < n) {
        const next = raw[i + 1]
        if (multiline && (next === '\n' || next === '\r' || next === ' ' || next === '\t')) {
          i++
          while (i < n && /[\s\r\n]/.test(raw[i])) i++
          continue
        }
        const esc: Record<string, string> = { n: '\n', r: '\r', t: '\t', '"': '"', '\\': '\\' }
        out += esc[next] ?? next
        i += 2
        continue
      }
      out += raw[i++]
    }
    return out
  }
  const readLiteralString = (multiline: boolean): string => {
    let out = ''
    if (multiline) {
      i += 3
      if (raw[i] === '\r' && raw[i + 1] === '\n') i += 2
      else if (raw[i] === '\n') i++
    } else {
      i += 1
    }
    while (i < n) {
      if (multiline && raw.startsWith("'''", i)) {
        let q = 0
        while (raw[i + q] === "'") q++
        out += "'".repeat(Math.max(0, q - 3))
        i += q
        return out
      }
      if (!multiline && raw[i] === "'") {
        i++
        return out
      }
      if (!multiline && (raw[i] === '\n' || raw[i] === '\r')) return out
      out += raw[i++]
    }
    return out
  }
  const readString = (): string | undefined => {
    if (raw.startsWith('"""', i)) return readBasicString(true)
    if (raw.startsWith("'''", i)) return readLiteralString(true)
    if (raw[i] === '"') return readBasicString(false)
    if (raw[i] === "'") return readLiteralString(false)
    return undefined
  }
  const readKeySegment = (): string | undefined => {
    skipWs()
    if (i >= n) return undefined
    if (raw[i] === '"') return readBasicString(false)
    if (raw[i] === "'") return readLiteralString(false)
    const start = i
    while (i < n && /[A-Za-z0-9_-]/.test(raw[i])) i++
    return i > start ? raw.slice(start, i) : undefined
  }
  const readKeyPath = (): string[] | undefined => {
    const first = readKeySegment()
    if (first === undefined) return undefined
    const parts = [first]
    while (i < n) {
      skipWs()
      if (raw[i] !== '.') break
      i++
      const seg = readKeySegment()
      if (seg === undefined) break
      parts.push(seg)
    }
    return parts
  }
  const skipValue = (captureKey?: string) => {
    skipWs()
    if (i >= n) return
    const str = readString()
    if (str !== undefined) {
      if (captureKey === 'base_url' || captureKey === 'experimental_base_url') urls.push(str)
      return
    }
    if (raw[i] === '{') {
      i++
      while (i < n) {
        while (i < n && /[\s\r\n,]/.test(raw[i])) i++
        if (raw[i] === '#') {
          skipComment()
          continue
        }
        if (raw[i] === '}') {
          i++
          return
        }
        const kp = readKeyPath()
        skipWs()
        if (kp && raw[i] === '=') {
          i++
          skipValue(kp[kp.length - 1])
        } else {
          i++
        }
      }
      return
    }
    if (raw[i] === '[') {
      let depth = 1
      i++
      while (i < n && depth > 0) {
        if (raw[i] === '#') {
          skipComment()
          continue
        }
        if (readString() !== undefined) continue
        if (raw[i] === '[') depth++
        else if (raw[i] === ']') depth--
        i++
      }
      return
    }
    while (i < n && raw[i] !== '\n' && raw[i] !== '\r' && raw[i] !== '#' && raw[i] !== ',' && raw[i] !== '}') {
      i++
    }
  }

  while (i < n) {
    while (i < n && (raw[i] === ' ' || raw[i] === '\t' || raw[i] === '\r' || raw[i] === '\n')) i++
    if (i >= n) break
    if (raw[i] === '#') {
      skipComment()
      continue
    }
    if (raw[i] === '[') {
      // Table header: skip to closing bracket or EOL, honoring quoted keys inside header
      i++
      while (i < n && raw[i] !== '\n' && raw[i] !== '\r') {
        if (raw[i] === '#') {
          skipComment()
          break
        }
        if (readString() !== undefined) continue
        if (raw[i] === ']') {
          i++
          if (raw[i] === ']') i++
          break
        }
        i++
      }
      continue
    }
    const kp = readKeyPath()
    skipWs()
    if (kp && raw[i] === '=') {
      i++
      skipValue(kp[kp.length - 1])
    } else {
      while (i < n && raw[i] !== '\n') i++
    }
  }
  return urls
}

const OPENCODE_PROVIDER_HOSTS: Record<string, string[]> = {
  opencode: ['opencode.ai', '*.opencode.ai'],
  'google-ai-plan': ['*.googleapis.com', 'accounts.google.com'],
  google: ['*.googleapis.com', 'accounts.google.com'],
  gemini: ['*.googleapis.com', 'accounts.google.com'],
  vertex: ['*.googleapis.com', 'accounts.google.com'],
  'google-vertex': ['*.googleapis.com', 'accounts.google.com'],
  openai: ['api.openai.com', 'auth.openai.com', 'chatgpt.com', '*.chatgpt.com', '*.openai.com'],
  anthropic: ['api.anthropic.com'],
  deepseek: ['api.deepseek.com'],
  openrouter: ['openrouter.ai', '*.openrouter.ai'],
  groq: ['api.groq.com'],
  xai: ['api.x.ai'],
  mistral: ['api.mistral.ai'],
  together: ['api.together.xyz'],
  fireworks: ['api.fireworks.ai'],
  'github-copilot': ['api.githubcopilot.com', 'api.github.com', 'github.com'],
  bedrock: ['*.amazonaws.com'],
  'amazon-bedrock': ['*.amazonaws.com'],
  azure: ['*.openai.azure.com', '*.cognitiveservices.azure.com'],
}

function readOpenCodeConfig(home: string): any {
  for (const rel of ['.config/opencode/opencode.json', '.config/opencode/opencode.jsonc']) {
    const p = join(home, rel)
    if (!existsSync(p)) continue
    const errors: any[] = []
    const parsed = parseJsonc(readFileSync(p, 'utf8'), errors, { allowTrailingComma: true })
    check(!errors.length && parsed && typeof parsed === 'object', 'Invalid OpenCode config: ' + rel)
    return parsed
  }
  return undefined
}

function readOpenCodeApiKey(home: string, provider: string, provCfg?: any): string | undefined {
  const inline = provCfg?.settings?.apiKey ?? provCfg?.options?.apiKey
  if (typeof inline === 'string' && inline && inline !== PROXY_KEY_SENTINEL) return inline
  const authPath = join(home, '.local/share/opencode/auth.json')
  if (existsSync(authPath)) {
    const auth = JSON.parse(readFileSync(authPath, 'utf8'))
    const entry = auth?.[provider]
    if (entry?.type === 'api' && typeof entry.key === 'string' && entry.key && entry.key !== PROXY_KEY_SENTINEL)
      return entry.key
  }
  const dbPath = join(home, '.local/share/opencode/opencode.db')
  if (existsSync(dbPath)) {
    let db: DatabaseSyncType | undefined
    try {
      const { DatabaseSync } = createRequire(import.meta.url)(
        'node:sqlite',
      ) as typeof import('node:sqlite')
      db = new DatabaseSync(dbPath, { readOnly: true })
      const hasTable = db
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='credential'")
        .get()
      if (hasTable) {
        const row = db
          .prepare('SELECT value FROM credential WHERE integration_id=? AND active=1 ORDER BY time_updated DESC LIMIT 1')
          .get(provider) as { value?: string } | undefined
        if (row?.value) {
          const parsed = JSON.parse(row.value)
          if (
            parsed?.type === 'api' &&
            typeof parsed.key === 'string' &&
            parsed.key &&
            parsed.key !== PROXY_KEY_SENTINEL
          )
            return parsed.key
        }
      }
    } finally {
      db?.close()
    }
  }
  return undefined
}

export function inspectProviderEgress(repo: Repo, endpoint: Endpoint): EgressSpec {
  const patterns: HostPattern[] = []
  const localPorts = new Set<number>()
  const localTlsPorts = new Set<number>()
  const localPortHosts = new Map<number, '127.0.0.1' | '::1'>()
  const localTargets = new Map<string, LocalLoopbackTarget>()
  const injections = new Map<string, CredentialInjection>()
  const scrubProviders: string[] = []
  const home = profileHome(repo, endpoint)

  if (endpoint.engine === 'codex') {
    for (const h of ['api.openai.com', 'auth.openai.com', 'chatgpt.com', '*.chatgpt.com', '*.openai.com'])
      addPattern(patterns, h, 443)
    const tomlPath = join(home, '.codex/config.toml')
    if (existsSync(tomlPath)) {
      try {
        const raw = readFileSync(tomlPath, 'utf8')
        for (const baseUrl of extractCodexBaseUrls(raw)) {
          addUrlTarget(patterns, localPorts, baseUrl, localTlsPorts, localPortHosts, localTargets)
        }
      } catch {}
    }
  } else if (endpoint.engine === 'agy') {
    for (const h of ['*.googleapis.com', 'accounts.google.com', 'antigravity.google', '*.antigravity.google'])
      addPattern(patterns, h, 443)
  } else if (endpoint.engine === 'gemini') {
    for (const h of GEMINI_EGRESS_HOSTS) addPattern(patterns, h, 443)
  } else if (endpoint.engine === 'opencode') {
    for (const h of OPENCODE_PROVIDER_HOSTS[endpoint.provider] ?? []) addPattern(patterns, h, 443)
    const cfg = readOpenCodeConfig(home)
    const provCfg = cfg?.providers?.[endpoint.provider] ?? cfg?.provider?.[endpoint.provider]
    const baseURL = provCfg?.settings?.baseURL ?? provCfg?.options?.baseURL
    if (typeof baseURL === 'string' && baseURL) {
      const target = addUrlTarget(
        patterns,
        localPorts,
        baseURL,
        localTlsPorts,
        localPortHosts,
        localTargets,
      )
      // P2-3: For plaintext HTTP / local loopback OpenCode API-key providers,
      // inject the real API key on the host egress proxy and scrub it fail-closed from the sandbox.
      if (target && target.protocol === 'http:') {
        const realKey = readOpenCodeApiKey(home, endpoint.provider, provCfg)
        if (realKey) {
          const inj: CredentialInjection = { header: 'authorization', value: 'Bearer ' + realKey }
          injections.set(target.host + ':' + target.port, inj)
          if (target.loopback) injections.set('localhost:' + target.port, inj)
          scrubProviders.push(endpoint.provider)
        }
      }
    } else if (endpoint.provider === 'ollama') {
      addUrlTarget(
        patterns,
        localPorts,
        'http://127.0.0.1:11434/v1',
        localTlsPorts,
        localPortHosts,
        localTargets,
      )
    }
  }

  const extraHosts =
    endpoint.engine === 'gemini'
      ? (endpoint.egressHosts ?? [])
      : [...(repo.egressHosts ?? []), ...(endpoint.egressHosts ?? [])]
  for (const extra of extraHosts) addPattern(patterns, extra, 443)

  const hostOverrides = Object.fromEntries(
    [...localPortHosts.entries()].filter(([, h]) => h === '::1'),
  )
  const targetList = [...localTargets.values()].sort(
    (a, b) => a.port - b.port || a.family.localeCompare(b.family) || a.protocol.localeCompare(b.protocol),
  )
  return {
    patterns,
    localPorts: [...localPorts].sort((a, b) => a - b),
    ...(localTlsPorts.size ? { localTlsPorts: [...localTlsPorts].sort((a, b) => a - b) } : {}),
    ...(Object.keys(hostOverrides).length ? { localPortHosts: hostOverrides } : {}),
    ...(targetList.length ? { localTargets: targetList } : {}),
    injections,
    scrubProviders,
    ...(endpoint.engine === 'opencode' ? { activeProvider: endpoint.provider } : {}),
  }
}

export function allowHost(spec: EgressSpec, rawHost: string, port: number): boolean {
  if (!Number.isInteger(port) || port < 1 || port > 65535) return false
  const host = rawHost.toLowerCase().replace(/^\[|\]$/g, '').replace(/\.$/, '')
  if (!host || /[\s/@\\]/.test(host)) return false
  const literal = isIP(host) !== 0
  for (const p of spec.patterns) {
    if (p.port !== port) continue
    if (literal && !p.loopback && p.host !== host) continue
    if (p.wildcard) {
      if (!literal && host.endsWith('.' + p.host) && host.length > p.host.length + 1) return true
    } else if (host === p.host) {
      return true
    }
  }
  return false
}

export interface EgressProxy {
  socketPath: string
  tcpPort?: number
  localPortMap?: Map<number, number>
  /** Maps `"v4:<realPort>"` or `"v6:<realPort>"` -> ephemeral mapped loopback port on matching address family. */
  localTargetMap?: Map<string, number>
  spec: EgressSpec
  deniedCount: () => number
  close: () => Promise<void>
}

function parseAuthority(raw: string): { host: string; port: number } | undefined {
  if (!raw || /[\s/@\\]/.test(raw)) return undefined
  const m = /^(\[[^\]]+\]|[^:]+):(\d{1,5})$/.exec(raw)
  if (!m) return undefined
  const host = m[1].replace(/^\[|\]$/g, '').toLowerCase()
  const port = Number(m[2])
  if (!host || !Number.isInteger(port) || port < 1 || port > 65535) return undefined
  return { host, port }
}

// Honors both http: and https: upstream proxies (TLS + SNI + cert verification for https:).
function connectViaUpstream(
  upstream: NonNullable<ReturnType<typeof upstreamProxyFor>>,
  targetHost: string,
  targetPort: number,
  onConnected: (sock: Socket, extra: Buffer) => void,
  onError: (err: Error) => void,
) {
  const sock: Socket =
    upstream.protocol === 'https:'
      ? tlsConnect({
          host: upstream.host,
          port: upstream.port,
          servername: isIP(upstream.host) ? undefined : upstream.host,
          rejectUnauthorized: true,
        })
      : netConnect(upstream.port, upstream.host)
  let settled = false
  let buf = Buffer.alloc(0)
  const fail = (e: Error) => {
    if (settled) return
    settled = true
    sock.destroy()
    onError(e)
  }
  sock.setTimeout(15000, () => fail(Error('Upstream CONNECT timeout')))
  sock.once('error', fail)
  sock.once('close', () => fail(Error('Upstream proxy closed before CONNECT response')))
  const connectEvent = upstream.protocol === 'https:' ? 'secureConnect' : 'connect'
  sock.once(connectEvent, () => {
    const lines = [
      `CONNECT ${targetHost}:${targetPort} HTTP/1.1`,
      `Host: ${targetHost}:${targetPort}`,
      ...(upstream.auth ? [`Proxy-Authorization: ${upstream.auth}`] : []),
      '',
      '',
    ]
    sock.write(lines.join('\r\n'))
  })
  const onData = (chunk: Buffer) => {
    buf = Buffer.concat([buf, chunk])
    if (buf.length > 16384) return fail(Error('Upstream CONNECT header too large'))
    const idx = buf.indexOf('\r\n\r\n')
    if (idx === -1) return
    sock.off('data', onData)
    sock.setTimeout(0)
    const statusLine = buf.subarray(0, buf.indexOf('\r\n')).toString('latin1')
    if (!/^HTTP\/1\.[01]\s+200\b/.test(statusLine))
      return fail(Error('Upstream CONNECT rejected: ' + statusLine.slice(0, 80)))
    settled = true
    onConnected(sock, buf.subarray(idx + 4))
  }
  sock.on('data', onData)
}

async function resolvePublicHost(host: string): Promise<string> {
  if (isIP(host)) {
    check(!isPrivateIp(host), 'Private IP destination denied')
    return host
  }
  const addrs = await lookup(host, { all: true })
  check(addrs.length > 0, 'DNS resolution returned no addresses')
  for (const a of addrs) check(!isPrivateIp(a.address), 'Destination resolved to private IP')
  return addrs[0].address
}

export async function startEgressProxy(
  id: string,
  spec: EgressSpec,
  deniedLogPath?: string,
  options: { listenTcp?: boolean } = {},
): Promise<EgressProxy> {
  const sockPath = egressSocketPath(id)
  try {
    unlinkSync(sockPath)
  } catch {}
  let denied = 0
  const sockets = new Set<Socket>()
  const logDenied = (kind: string, target: string) => {
    denied++
    if (!deniedLogPath) return
    try {
      appendFileSync(
        deniedLogPath,
        JSON.stringify({ at: Date.now(), kind, target }) + '\n',
        { mode: 0o600 },
      )
    } catch {}
  }

  const server: Server = createHttpServer((req, res) => {
    let url: URL
    try {
      url = new URL(req.url ?? '')
    } catch {
      res.writeHead(400, { 'Content-Type': 'text/plain' })
      res.end('Bad proxy request')
      return
    }
    if ((url.protocol !== 'http:' && url.protocol !== 'https:') || url.username || url.password) {
      res.writeHead(403, { 'Content-Type': 'text/plain' })
      res.end('Omen Egress Policy: unsupported protocol or userinfo')
      return
    }
    const host = url.hostname.toLowerCase().replace(/^\[|\]$/g, '')
    const port = Number(url.port || (url.protocol === 'https:' ? 443 : 80))
    if (!allowHost(spec, host, port)) {
      logDenied('http', `${host}:${port}`)
      res.writeHead(403, { 'Content-Type': 'text/plain' })
      res.end('Omen Egress Policy: destination denied')
      return
    }
    const headers: Record<string, string | string[] | undefined> = { ...req.headers }
    delete headers['proxy-connection']
    delete headers['proxy-authorization']
    headers.host = url.host
    const injKey = (isLoopbackHost(host) ? '127.0.0.1' : host) + ':' + port
    const inj = spec.injections.get(injKey)
    if (inj) headers[inj.header] = inj.value

    const dispatch = async () => {
      const loopback = isLoopbackHost(host)
      let upstream: ReturnType<typeof upstreamProxyFor>
      if (!loopback) {
        try {
          upstream = upstreamProxyFor(host, url.protocol as 'http:' | 'https:')
        } catch {
          logDenied('http_proxy', `${host}:${port}`)
          if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'text/plain' })
          res.end('Unsupported upstream proxy configuration')
          return
        }
      }
      if (upstream && url.protocol === 'http:') {
        const upHeaders = {
          ...headers,
          ...(upstream.auth ? { 'proxy-authorization': upstream.auth } : {}),
        }
        const proxyFn = upstream.protocol === 'https:' ? httpsRequest : httpRequest
        const upReq = proxyFn(
          {
            host: upstream.host,
            port: upstream.port,
            method: req.method,
            path: url.toString(),
            headers: upHeaders,
            ...(upstream.protocol === 'https:'
              ? {
                  servername: isIP(upstream.host) ? undefined : upstream.host,
                  rejectUnauthorized: true,
                }
              : {}),
          },
          (upRes) => {
            res.writeHead(upRes.statusCode ?? 502, upRes.headers)
            res.flushHeaders()
            upRes.pipe(res)
          },
        )
        upReq.on('error', () => {
          if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'text/plain' })
          res.end('Bad Gateway')
        })
        res.on('close', () => {
          if (!res.writableFinished) upReq.destroy()
        })
        req.pipe(upReq)
        return
      }
      if (upstream && url.protocol === 'https:') {
        let tunnel: { sock: Socket; extra: Buffer }
        try {
          tunnel = await new Promise<{ sock: Socket; extra: Buffer }>((resolve, reject) => {
            connectViaUpstream(
              upstream!,
              host,
              port,
              (sock, extra) => resolve({ sock, extra }),
              reject,
            )
          })
        } catch {
          if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'text/plain' })
          res.end('Bad Gateway')
          return
        }
        if (tunnel.extra.length) tunnel.sock.unshift(tunnel.extra)
        sockets.add(tunnel.sock)
        tunnel.sock.once('close', () => sockets.delete(tunnel.sock))
        const tlsSock = tlsConnect({
          socket: tunnel.sock,
          servername: isIP(host) ? undefined : host,
          rejectUnauthorized: true,
        })
        sockets.add(tlsSock)
        tlsSock.once('close', () => sockets.delete(tlsSock))
        const upReq = httpsRequest(
          {
            host,
            port,
            method: req.method,
            path: url.pathname + url.search,
            headers,
            // Omit `agent: false`: in Node 22+, `agent: false` instantiates a fresh default Agent
            // that ignores options.createConnection and triggers a second DNS+TCP connection (P1-05).
            createConnection: () => tlsSock,
          },
          (upRes) => {
            res.writeHead(upRes.statusCode ?? 502, upRes.headers)
            res.flushHeaders()
            upRes.pipe(res)
          },
        )
        upReq.on('error', () => {
          tlsSock.destroy()
          if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'text/plain' })
          res.end('Bad Gateway')
        })
        res.on('close', () => {
          if (!res.writableFinished) upReq.destroy()
        })
        req.pipe(upReq)
        return
      }
      const connectHost = loopback
        ? host === 'localhost'
          ? '127.0.0.1'
          : host
        : await resolvePublicHost(host)
      const fn = url.protocol === 'https:' ? httpsRequest : httpRequest
      const upReq = fn(
        {
          host: connectHost,
          port,
          method: req.method,
          path: url.pathname + url.search,
          headers,
          ...(url.protocol === 'https:' ? { servername: host } : {}),
        },
        (upRes) => {
          res.writeHead(upRes.statusCode ?? 502, upRes.headers)
          res.flushHeaders()
          upRes.pipe(res)
        },
      )
      upReq.on('error', () => {
        if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'text/plain' })
        res.end('Bad Gateway')
      })
      res.on('close', () => {
        if (!res.writableFinished) upReq.destroy()
      })
      req.pipe(upReq)
    }
    void dispatch().catch(() => {
      logDenied('http_dns', `${host}:${port}`)
      if (!res.headersSent) res.writeHead(403, { 'Content-Type': 'text/plain' })
      res.end('Omen Egress Policy: destination denied')
    })
  })

  server.on('connection', (s) => {
    sockets.add(s)
    s.once('close', () => sockets.delete(s))
  })

  server.on('connect', (req, clientSocket: Socket, head) => {
    sockets.add(clientSocket)
    clientSocket.once('close', () => sockets.delete(clientSocket))
    clientSocket.on('error', () => {})
    const target = parseAuthority(req.url ?? '')
    if (!target || !allowHost(spec, target.host, target.port)) {
      logDenied('connect', String(req.url ?? ''))
      clientSocket.end(
        'HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nOmen Egress Policy: destination denied\n',
      )
      return
    }
    const bridge = (up: Socket, extra?: Buffer) => {
      sockets.add(up)
      up.once('close', () => sockets.delete(up))
      up.on('error', () => clientSocket.destroy())
      clientSocket.on('error', () => up.destroy())
      if (clientSocket.destroyed) {
        up.destroy()
        return
      }
      clientSocket.write('HTTP/1.1 200 Connection Established\r\n\r\n')
      if (head.length) up.write(head)
      if (extra?.length) clientSocket.write(extra)
      up.pipe(clientSocket)
      clientSocket.pipe(up)
    }
    const fail = (status = '502 Bad Gateway') => {
      if (!clientSocket.destroyed)
        clientSocket.end(`HTTP/1.1 ${status}\r\nConnection: close\r\n\r\n`)
    }
    const loopback = isLoopbackHost(target.host)
    if (loopback) {
      const up = netConnect(target.port, target.host === 'localhost' ? '127.0.0.1' : target.host)
      up.once('connect', () => bridge(up))
      up.once('error', () => fail())
      return
    }
    let upstream: ReturnType<typeof upstreamProxyFor>
    try {
      upstream = upstreamProxyFor(target.host, 'https:')
    } catch {
      logDenied('connect_proxy', `${target.host}:${target.port}`)
      fail('502 Bad Gateway')
      return
    }
    if (upstream) {
      connectViaUpstream(upstream, target.host, target.port, bridge, () => fail())
      return
    }
    void resolvePublicHost(target.host)
      .then((addr) => {
        const up = netConnect(target.port, addr)
        up.once('connect', () => bridge(up))
        up.once('error', () => fail())
      })
      .catch(() => {
        logDenied('connect_dns', `${target.host}:${target.port}`)
        fail('403 Forbidden')
      })
  })

  privateDir(socketDir)
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(sockPath, () => {
      try {
        chmodSync(sockPath, 0o600)
      } catch {}
      server.off('error', reject)
      resolve()
    })
  })

  const extraServers: (TcpServer | Server)[] = []
  let tcpPort: number | undefined
  let localPortMap: Map<number, number> | undefined
  let localTargetMap: Map<string, number> | undefined

  const closeAll = async () => {
    for (const s of sockets) s.destroy()
    sockets.clear()
    await Promise.all(
      extraServers.map((srv) => new Promise<void>((resolve) => srv.close(() => resolve()))),
    )
    await new Promise<void>((resolve) => server.close(() => resolve()))
    try {
      unlinkSync(sockPath)
    } catch {}
  }

  if (options.listenTcp) {
    try {
      // Loopback TCP listener forwarding straight into the Unix-socket EgressProxy so macOS
      // Seatbelt can allow ONLY this exact single port (blocking all other localhost ports).
      const tcpBridge = createTcpServer((clientSock) => {
        sockets.add(clientSock)
        clientSock.once('close', () => sockets.delete(clientSock))
        const up = netConnect(sockPath)
        sockets.add(up)
        up.once('close', () => sockets.delete(up))
        clientSock.on('error', () => up.destroy())
        up.on('error', () => clientSock.destroy())
        clientSock.pipe(up)
        up.pipe(clientSock)
      })
      await new Promise<void>((resolve, reject) => {
        tcpBridge.once('error', reject)
        tcpBridge.listen(0, '127.0.0.1', () => {
          tcpBridge.off('error', reject)
          resolve()
        })
      })
      extraServers.push(tcpBridge)
      const tcpAddr = tcpBridge.address()
      tcpPort = typeof tcpAddr === 'object' && tcpAddr ? tcpAddr.port : undefined

      const privLoopback = spec.patterns.find((p) => p.loopback && p.port < 1024)
      check(
        !privLoopback,
        'Privileged loopback provider port (<1024) is not supported in TCP proxy mode: ' +
          String(privLoopback?.port ?? ''),
      )
      // Build family-specific target list so IPv4 (127.0.0.1/localhost) and IPv6 ([::1]) providers
      // sharing a port number never collapse onto one listener and TLS preserves its exact IP SAN.
      const targets: LocalLoopbackTarget[] = spec.localTargets
        ? [...spec.localTargets]
        : [
            ...spec.localPorts.map((port) => ({
              family: (spec.localPortHosts?.[port] === '::1' ? 'v6' : 'v4') as 'v4' | 'v6',
              protocol: 'http:' as const,
              port,
            })),
            ...(spec.localTlsPorts ?? []).map((port) => ({
              family: (spec.localPortHosts?.[port] === '::1' ? 'v6' : 'v4') as 'v4' | 'v6',
              protocol: 'https:' as const,
              port,
            })),
          ]
      const seenByFamilyPort = new Map<string, 'http:' | 'https:'>()
      for (const t of targets) {
        const k = `${t.family}:${t.port}`
        const prev = seenByFamilyPort.get(k)
        check(
          !prev || prev === t.protocol,
          `Conflicting HTTP and HTTPS loopback provider on ${t.family === 'v6' ? '[::1]' : '127.0.0.1'}:${t.port}`,
        )
        seenByFamilyPort.set(k, t.protocol)
      }

      if (targets.length) {
        localPortMap = new Map<number, number>()
        localTargetMap = new Map<string, number>()
        for (const t of targets) {
          const bindHost = t.family === 'v6' ? '::1' : '127.0.0.1'
          const targetAuthority =
            t.family === 'v6' ? `[::1]:${t.port}` : `127.0.0.1:${t.port}`
          if (t.protocol === 'http:') {
            const fwd = createHttpServer((req, res) => {
              const headers = { ...req.headers, host: targetAuthority }
              const upReq = httpRequest(
                {
                  socketPath: sockPath,
                  method: req.method,
                  path: 'http://' + targetAuthority + (req.url ?? '/'),
                  headers,
                },
                (upRes) => {
                  res.writeHead(upRes.statusCode ?? 502, upRes.headers)
                  res.flushHeaders()
                  upRes.pipe(res)
                },
              )
              upReq.on('error', () => {
                if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'text/plain' })
                res.end('Local provider bridge unavailable')
              })
              res.on('close', () => {
                if (!res.writableFinished) upReq.destroy()
              })
              req.pipe(upReq)
            })
            fwd.on('connection', (s) => {
              sockets.add(s)
              s.once('close', () => sockets.delete(s))
            })
            await new Promise<void>((resolve, reject) => {
              fwd.once('error', reject)
              fwd.listen(0, bindHost, () => {
                fwd.off('error', reject)
                resolve()
              })
            })
            extraServers.push(fwd)
            const fwdAddr = fwd.address()
            if (typeof fwdAddr === 'object' && fwdAddr) {
              localTargetMap.set(`${t.family}:${t.port}`, fwdAddr.port)
              if (t.family === 'v4' || !localPortMap.has(t.port)) {
                localPortMap.set(t.port, fwdAddr.port)
              }
            }
          } else {
            // Raw TCP passthrough on matching address family preserves end-to-end TLS cert identity.
            const tlsFwd = createTcpServer((clientSock) => {
              sockets.add(clientSock)
              clientSock.once('close', () => sockets.delete(clientSock))
              if (!allowHost(spec, bindHost, t.port)) {
                logDenied('tls_local', `${bindHost}:${t.port}`)
                clientSock.destroy()
                return
              }
              const up = netConnect(t.port, bindHost)
              sockets.add(up)
              up.once('close', () => sockets.delete(up))
              clientSock.on('error', () => up.destroy())
              up.on('error', () => clientSock.destroy())
              clientSock.pipe(up)
              up.pipe(clientSock)
            })
            await new Promise<void>((resolve, reject) => {
              tlsFwd.once('error', reject)
              tlsFwd.listen(0, bindHost, () => {
                tlsFwd.off('error', reject)
                resolve()
              })
            })
            extraServers.push(tlsFwd)
            const fwdAddr = tlsFwd.address()
            if (typeof fwdAddr === 'object' && fwdAddr) {
              localTargetMap.set(`${t.family}:${t.port}`, fwdAddr.port)
              if (t.family === 'v4' || !localPortMap.has(t.port)) {
                localPortMap.set(t.port, fwdAddr.port)
              }
            }
          }
        }
      }
    } catch (e) {
      await closeAll()
      throw e
    }
  }

  let closed = false
  return {
    socketPath: sockPath,
    tcpPort,
    localPortMap,
    localTargetMap,
    spec,
    deniedCount: () => denied,
    close: async () => {
      if (closed) return
      closed = true
      await closeAll()
    },
  }
}
