import { createInterface } from 'node:readline'
import { quotaFor } from './accounting.js'
import type { Endpoint, Quota, Repo } from './types.js'
import { accountArgs, spawnBox } from './sandbox.js'
import { darwinAccountSpawn } from './sandbox-darwin.js'
import { VERSION } from './version.js'
import { generation, profileKey, projectProfile, type Projection } from './profiles.js'
import { check, hash, stable } from './paths.js'
export function accountKey(repo: Repo, e: Endpoint) {
  return 'a:' + hash(stable([profileKey(repo, e), e.engine, e.provider, e.account]))
}
export function quotaKey(repo: Repo, e: Endpoint) {
  return hash(
    stable([
      profileKey(repo, e),
      e.engine,
      e.provider,
      e.account,
      e.model,
      e.quotaBucket ?? null,
      e.groups,
    ]),
  )
}
export async function probeProfile(repo: Repo, endpoints: Endpoint[]): Promise<Quota[]> {
  const e = endpoints[0]
  check(e, 'Mismatched quota profile')
  check(
    e.engine !== 'gemini' && e.engine !== 'opencode',
    'Native quota probe is not supported for ' + e.engine,
  )
  check(
    endpoints.every(
      (item) =>
        item.enabled && item.quota === 'native' && profileKey(repo, item) === profileKey(repo, e),
    ),
    'Mismatched quota profile',
  )
  check(e.quota === 'native' && repo.network && e.enabled, 'Native quota query not authorized')
  const args = e.engine === 'agy' ? ['usage', '--json'] : ['app-server', '--stdio']
  const seed = await projectProfile(repo, e)
  try {
    const raw = await readProbe(repo, e, args, seed)
    check(generation(repo, e) === seed.generation, 'Profile changed during quota probe')
    return endpoints.map((endpoint) => quotaFor(endpoint, raw))
  } finally {
    seed.close()
  }
}
async function readProbe(repo: Repo, e: Endpoint, args: string[], seed: Projection) {
  const child =
    process.platform === 'darwin'
      ? darwinAccountSpawn(repo, e, args, { seed, online: true, timeout: 25000 })
      : spawnBox(accountArgs(repo, e, args, { seed }), true, seed, 25000)
  // R58 P1-02: Establish `'spawn'` (with immediate `'error'` listener) BEFORE accessing streams
  // so `EMFILE`/`ENFILE` spawn failures never throw TypeError or leave an unhandled `'error'`!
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
  child.stderr.resume()
  const closed = new Promise<void>((resolve) => child.once('close', () => resolve()))
  const lines = createInterface({ input: child.stdout })
  child.once('error', () => lines.close())
  child.stdin.on('error', () => {})
  const send = (v: unknown) => child.stdin.write(JSON.stringify(v) + '\n')
  try {
    if (e.engine === 'codex')
      send({
        id: 1,
        method: 'initialize',
        params: { clientInfo: { name: 'omen-quota', version: VERSION } },
      })
    else child.stdin.end()
    let text = ''
    for await (const line of lines) {
      if (e.engine === 'agy') {
        text += line
        check(text.length <= 1e6, 'Oversized quota snapshot')
        continue
      }
      const v = JSON.parse(line)
      if (v.error) throw Error('Quota unavailable')
      if (v.id === 1) {
        send({ method: 'initialized', params: {} })
        send({ method: 'account/rateLimits/read', id: 2 })
      }
      if (v.id === 2) return v
    }
    if (text) return JSON.parse(text)
    throw Error('Empty quota snapshot')
  } finally {
    lines.close()
    child.kill('SIGKILL')
    await closed
  }
}
