// No proxy values in process arguments, job records, logs or the systemd unit.
import { execFileSync } from 'node:child_process'
import { isIP } from 'node:net'
import { isAbsolute } from 'node:path'
import { check } from './paths.js'
export const proxyKeys = [
  'http_proxy',
  'https_proxy',
  'all_proxy',
  'no_proxy',
  'HTTP_PROXY',
  'HTTPS_PROXY',
  'ALL_PROXY',
  'NO_PROXY',
] as const
export function proxies(env: NodeJS.ProcessEnv = process.env) {
  const result: Record<string, string> = {}
  for (const key of proxyKeys) {
    const raw = env[key]
    if (!raw) continue
    check(
      !/[\p{Cc}\u2028\u2029]/u.test(raw) && raw.length <= 16384,
      'Unsafe proxy value for ' + key,
    )
    const value = raw.trim()
    if (!value) continue
    result[key] = value
  }
  if (Object.keys(result).length) {
    const bypass = new Set(
      [result.no_proxy, result.NO_PROXY, '127.0.0.1,localhost,::1']
        .filter(Boolean)
        .flatMap((t) => t.split(','))
        .map((s) => s.trim())
        .filter(Boolean),
    )
    result.no_proxy = result.NO_PROXY = [...bypass].join(',')
  }
  return result
}
const UPSTREAM_PROXY_KEYS = [
  'http_proxy',
  'https_proxy',
  'all_proxy',
  'HTTP_PROXY',
  'HTTPS_PROXY',
  'ALL_PROXY',
] as const

export function hasUpstreamProxy(env: NodeJS.ProcessEnv = process.env): boolean {
  return UPSTREAM_PROXY_KEYS.some((k) => Boolean(env[k]?.trim()))
}

export function withDarwinSystemProxies(
  env: NodeJS.ProcessEnv,
  fallback?: Record<string, string>,
): NodeJS.ProcessEnv {
  if (hasUpstreamProxy(env)) return env
  const sys = fallback ?? darwinSystemProxies()
  if (!Object.keys(sys).length) return env
  const out: NodeJS.ProcessEnv = { ...env }
  // Remove empty upstream proxy strings (e.g. HTTPS_PROXY="") so they do not shadow fallback values.
  for (const k of UPSTREAM_PROXY_KEYS) {
    if (k in out && !out[k]?.trim()) delete out[k]
  }
  const existingNoProxy = [out.NO_PROXY, out.no_proxy].filter(Boolean)
  Object.assign(out, sys)
  if (existingNoProxy.length) {
    const merged = new Set(
      [...existingNoProxy, sys.NO_PROXY, sys.no_proxy]
        .filter(Boolean)
        .flatMap((t) => t!.split(','))
        .map((s) => s.trim())
        .filter(Boolean),
    )
    out.NO_PROXY = out.no_proxy = [...merged].join(',')
  }
  return out
}

export function childEnv(online: boolean, env = process.env) {
  return { PATH: env.PATH, ...(online ? proxies(env) : {}) }
}
export function parseDarwinScutilProxy(raw: string): Record<string, string> {
  const field = (name: string) => {
    const m = new RegExp(`^\\s*${name}\\s*:\\s*(.+?)\\s*$`, 'm').exec(raw)
    return m ? m[1].trim() : ''
  }
  const cand: Record<string, string> = {}
  const buildUrl = (host: string, portStr: string) => {
    const port = Number(portStr)
    if (!host || !Number.isInteger(port) || port < 1 || port > 65535) return ''
    if (/[\s/@\\]/.test(host)) return ''
    const authority = host.includes(':') && !host.startsWith('[') ? `[${host}]:${port}` : `${host}:${port}`
    return `http://${authority}`
  }
  if (field('HTTPEnable') === '1') {
    const url = buildUrl(field('HTTPProxy'), field('HTTPPort'))
    if (url) cand.HTTP_PROXY = url
  }
  if (field('HTTPSEnable') === '1') {
    const url = buildUrl(field('HTTPSProxy'), field('HTTPSPort'))
    if (url) cand.HTTPS_PROXY = url
  }
  if (!Object.keys(cand).length) return {}
  return proxies(cand)
}
export function darwinSystemProxies(): Record<string, string> {
  if (process.platform !== 'darwin') return {}
  try {
    const raw = execFileSync('/usr/sbin/scutil', ['--proxy'], { encoding: 'utf8', timeout: 2000 })
    return parseDarwinScutilProxy(raw)
  } catch {
    return {}
  }
}
export function supervisorEnv(online: boolean) {
  const env = { ...process.env }
  for (const key of proxyKeys) delete env[key]
  return Object.assign(env, childEnv(online))
}
export function proxyFile(env = process.env) {
  return (
    Object.entries(proxies(env))
      .map(([k, v]) => k + '="' + v.replaceAll('\\', '\\\\').replaceAll('"', '\\"') + '"')
      .join('\n') + '\n'
  )
}
// EnvironmentFile takes a path (with systemd specifiers and globbing), not an ExecStart word.
export function environmentFileDirective(path: string) {
  check(
    isAbsolute(path) && !/[\s\p{Cc}"'\\*?\[\]]/u.test(path),
    'EnvironmentFile needs an absolute path without whitespace, control characters, quotes, backslashes or wildcards',
  )
  return 'EnvironmentFile=' + path.replaceAll('%', '%%')
}
export function terminal(value = process.env.TERM) {
  return value && /^[A-Za-z0-9._+-]{1,64}$/.test(value) && value !== 'dumb'
    ? value
    : 'xterm-256color'
}
export function isLoopbackHost(host: string): boolean {
  const h = host.toLowerCase().replace(/^\[|\]$/g, '')
  return h === '127.0.0.1' || h === 'localhost' || h === '::1'
}
export function isPrivateIp(raw: string): boolean {
  const ip = raw.toLowerCase().replace(/^\[|\]$/g, '')
  const v = isIP(ip)
  if (v === 4) {
    const [a, b] = ip.split('.').map(Number)
    return (
      a === 0 ||
      a === 10 ||
      a === 127 ||
      (a === 100 && b >= 64 && b <= 127) ||
      (a === 169 && b === 254) ||
      (a === 172 && b >= 16 && b <= 31) ||
      (a === 192 && b === 168) ||
      a >= 224
    )
  }
  if (v === 6) {
    if (ip === '::' || ip === '::1') return true
    if (ip.startsWith('::ffff:')) return isPrivateIp(ip.slice(7))
    if (/^(?:fc|fd|fe[89ab]|ff)/i.test(ip)) return true
    return false
  }
  return true
}
function noProxyMatches(host: string, env: NodeJS.ProcessEnv): boolean {
  const raw = env.NO_PROXY || env.no_proxy || ''
  if (!raw) return false
  const h = host.toLowerCase()
  for (const item of raw.split(',')) {
    const pat = item.trim().toLowerCase().replace(/:\d+$/, '')
    if (!pat) continue
    if (pat === '*') return true
    if (pat.startsWith('.')) {
      if (h === pat.slice(1) || h.endsWith(pat)) return true
    } else if (h === pat || h.endsWith('.' + pat)) {
      return true
    }
  }
  return false
}
export type UpstreamProxy = {
  host: string
  port: number
  auth?: string
  protocol: 'http:' | 'https:'
}
export function upstreamProxyFor(
  targetHost: string,
  protocol: 'http:' | 'https:',
  env: NodeJS.ProcessEnv = process.env,
): UpstreamProxy | undefined {
  if (isLoopbackHost(targetHost) || noProxyMatches(targetHost, env)) return undefined
  const raw =
    (protocol === 'https:'
      ? env.HTTPS_PROXY || env.https_proxy || env.HTTP_PROXY || env.http_proxy
      : env.HTTP_PROXY || env.http_proxy || env.HTTPS_PROXY || env.https_proxy) ||
    env.ALL_PROXY ||
    env.all_proxy
  if (!raw) return undefined
  const u = new URL(raw.includes('://') ? raw : 'http://' + raw)
  check(
    u.protocol === 'http:' || u.protocol === 'https:',
    'Unsupported upstream proxy protocol: ' + u.protocol,
  )
  const port = Number(u.port || (u.protocol === 'https:' ? 443 : 80))
  check(Number.isInteger(port) && port >= 1 && port <= 65535, 'Invalid upstream proxy port')
  const auth =
    u.username || u.password
      ? 'Basic ' +
        Buffer.from(
          decodeURIComponent(u.username) + ':' + decodeURIComponent(u.password),
        ).toString('base64')
      : undefined
  return { host: u.hostname, port, auth, protocol: u.protocol }
}
