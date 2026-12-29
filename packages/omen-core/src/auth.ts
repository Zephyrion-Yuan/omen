import { existsSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { spawnSync } from 'node:child_process'
import { accountArgs, spawnBox } from './sandbox.js'
import { darwinAccountSpawn, darwinAccountSync } from './sandbox-darwin.js'
import { projectProfile, ProfileBusy, type Scope, type Identity } from './profiles.js'
import { childEnv } from './network.js'
import { check } from './paths.js'
import { VERSION } from './version.js'

type AuthState =
  | 'signed_in'
  | 'signed_out'
  | 'unverified'
  | 'configured'
  | 'unknown'
  | 'busy'
  | 'missing'
export function parseStatus(
  engine: Identity['engine'],
  code: number | null,
  stdout: string,
  stderr: string,
  provider?: string,
): AuthState {
  const s = (stdout + '\n' + stderr).toLowerCase()
  if (engine === 'opencode') {
    if (code !== 0) return 'unknown'
    let list: unknown
    try {
      list = JSON.parse(stdout)
    } catch {
      return 'unknown'
    }
    if (!Array.isArray(list)) return 'unknown'
    if (!list.length) return 'signed_out'
    if (!provider) return 'configured'
    const keys = list.map(
      (v) => v?.integrationID ?? v?.integration?.id ?? v?.providerID ?? v?.id ?? v?.provider,
    )
    if (keys.includes(provider)) return 'configured'
    return keys.every((k) => typeof k === 'string') ? 'signed_out' : 'unknown'
  }
  if (engine === 'gemini') {
    if (code === 0) return 'signed_in'
    if (code === 1 && /not authenticated|expired|unauthenticated/.test(s)) return 'signed_out'
    return 'unknown'
  }
  // This diagnostic can include a nested sign-in error. Do not clear or replace a saved login.
  if (engine === 'agy' && s.includes('could not verify saved credentials')) return 'unverified'
  if (code === 0) return 'signed_in'
  if (code === 1 && /not (?:logged|signed) in|unauthenticated|please (?:log|sign) in/.test(s))
    return 'signed_out'
  return 'unknown'
}
// Status checks use a disposable read snapshot. Never echo native output containing user data.
export async function status(
  scope: Scope,
  e: Identity,
  provider?: string,
  { offline = false }: { offline?: boolean } = {},
) {
  // Only Agy performs remote validation of saved credentials during a status check.
  const online = e.engine === 'agy' && !offline
  const result = { engine: e.engine, account: e.account, scope: scope.accountScope, provider }
  try {
    if (e.engine === 'gemini') {
      const hasGeminiBin =
        process.env.PATH?.split(':').some(
          (p) => p.length > 0 && existsSync(join(p, 'gemini-run-mcp')),
        ) ?? false
      if (!hasGeminiBin) return { ...result, state: 'missing' as AuthState }
      const seed = await projectProfile(scope, e)
      try {
        const f = seed.files.find((x) => x.relative === '.local/state/gemini-run-mcp/auth.json')
        if (!f) return { ...result, state: 'signed_out' as AuthState }
        let parsed: unknown
        try {
          parsed = JSON.parse(readFileSync(f.fd, 'utf8'))
        } catch {
          return { ...result, state: 'unknown' as AuthState }
        }
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          return { ...result, state: 'unknown' as AuthState }
        }
        const rec = parsed as Record<string, unknown>
        const nonEmptyStr = (v: unknown) => typeof v === 'string' && v.trim().length > 0
        if (
          rec.authStatus === 'ok' &&
          nonEmptyStr(rec.cookie) &&
          (nonEmptyStr(rec.email) || nonEmptyStr(rec.gaiaId) || nonEmptyStr(rec.snlm0e))
        ) {
          return { ...result, state: 'signed_in' as AuthState }
        }
        if (rec.authStatus === 'expired') {
          return { ...result, state: 'signed_out' as AuthState }
        }
        return { ...result, state: 'unknown' as AuthState }
      } finally {
        seed.close()
      }
    }
    const seed = await projectProfile(scope, e)
    try {
      const argv =
        e.engine === 'codex'
          ? ['login', 'status']
          : e.engine === 'agy'
            ? ['login', '--status']
            : ['auth', 'list', '--standalone', '--format', 'json']
      const p =
        process.platform === 'darwin'
          ? darwinAccountSync(scope, e, argv, { seed, online, timeout: 12000 })
          : spawnSync('bwrap', accountArgs(scope, e, argv, { seed, online }), {
              env: childEnv(online),
              encoding: 'utf8',
              timeout: 12000,
              killSignal: 'SIGKILL',
              maxBuffer: 1e6,
              stdio: ['ignore', 'pipe', 'pipe', ...seed.files.map((f) => f.fd)],
            })
      if (p.error) {
        const timedOut = 'code' in p.error && p.error.code === 'ETIMEDOUT'
        return { ...result, state: online && timedOut ? 'unverified' : 'unknown' }
      }
      return {
        ...result,
        state: parseStatus(e.engine, p.status, String(p.stdout ?? ''), String(p.stderr ?? ''), provider),
      }
    } finally {
      seed.close()
    }
  } catch (error) {
    return {
      ...result,
      state:
        error instanceof ProfileBusy
          ? 'busy'
          : error instanceof Error && error.message.startsWith('Engine missing')
            ? 'missing'
            : 'unknown',
    }
  }
}

// Called only by the explicit administrative command under the exclusive login lock.
// No task material or credentials from any Worker may enter the authoritative HOME.
export async function refreshCodex(scope: Scope, e: Identity) {
  check(e.engine === 'codex', 'Native forced refresh is only supported for Codex')
  const child =
    process.platform === 'darwin'
      ? darwinAccountSpawn(scope, e, ['app-server', '--stdio'], { online: true, timeout: 30000 })
      : spawnBox(accountArgs(scope, e, ['app-server', '--stdio']), true, undefined, 30000)
  const closed = new Promise<void>((resolve) => child.once('close', () => resolve()))
  child.stdin.on('error', () => {})
  child.stderr.resume()
  const input = createInterface({ input: child.stdout })
  child.on('error', () => input.close())
  const send = (m: unknown) => child.stdin.write(JSON.stringify(m) + '\n')
  try {
    send({
      id: 1,
      method: 'initialize',
      params: { clientInfo: { name: 'omen-refresh', version: VERSION } },
    })
    for await (const line of input) {
      const v = JSON.parse(line)
      check(!v.error, 'Codex refresh unavailable')
      if (v.id === 1) {
        send({ method: 'initialized', params: {} })
        send({ id: 2, method: 'account/read', params: { refreshToken: true } })
      }
      if (v.id === 2) {
        check(v.result?.account?.type === 'chatgpt', 'Managed ChatGPT login required')
        return
      }
    }
    throw Error('No refresh result')
  } finally {
    input.close()
    child.stdin.end()
    const timer = setTimeout(() => child.kill('SIGKILL'), 1500)
    await closed
    clearTimeout(timer)
  }
}
