// No proxy values in process arguments, job records, logs or the systemd unit.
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
    const value = env[key]
    if (!value) continue
    check(
      !/[\p{Cc}\u2028\u2029]/u.test(value) && value.length <= 16384,
      'Unsafe proxy value for ' + key,
    )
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
export function childEnv(online: boolean, env = process.env) {
  return { PATH: env.PATH, ...(online ? proxies(env) : {}) }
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
