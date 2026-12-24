import { createConnection, type Socket } from 'node:net'
import { createInterface } from 'node:readline'
import { join } from 'node:path'
import { existsSync, readFileSync, unlinkSync, watch, type FSWatcher } from 'node:fs'
import { execFile, spawn } from 'node:child_process'
import { promisify } from 'node:util'
import { fileURLToPath } from 'node:url'
import type { Store } from './storage/store.js'
import type { Job, Limits } from './types.js'
import { socketPath, unit, eligible } from './pool.js'
import { egressSocketPath } from './egress-proxy.js'
import { charge, type Charge } from './resources.js'
import { dir, check, portable, groupAlive, err, privateDir, socketDir, state } from './paths.js'
import { proxies, supervisorEnv, proxyKeys } from './network.js'
const supervisor = fileURLToPath(new URL('./host-supervisor.js', import.meta.url))
const exec = promisify(execFile)
function compileCacheDir() {
  return privateDir(join(state, 'compile-cache'))
}
async function launch(j: Job) {
  const cacheDir = compileCacheDir()
  if (portable) {
    const child = spawn(process.execPath, [supervisor, j.attempt], {
      detached: true,
      env: { ...supervisorEnv(j.repo.network), NODE_COMPILE_CACHE: cacheDir },
      stdio: 'ignore',
    })
    await new Promise<void>((resolve, reject) => {
      child.once('spawn', resolve)
      child.once('error', reject)
    })
    child.unref()

    return
  }
  const env = ['XDG_STATE_HOME', 'XDG_CONFIG_HOME', 'PATH', 'HOME'].flatMap((k) =>
    process.env[k] ? ['--setenv=' + k + '=' + process.env[k]] : [],
  )
  env.push('--setenv=NODE_COMPILE_CACHE=' + cacheDir)
  const online = j.repo.network
  const extra = online ? Object.keys(proxies()) : []
  const unset = proxyKeys.filter((k) => !extra.includes(k))
  await exec(
    'systemd-run',
    [
      '--user',
      '--collect',
      '--quiet',
      '--unit=' + unit(j.attempt),
      '--property=Type=exec',
      '--property=KillMode=control-group',
      ...(j.hostLimitMiB
        ? ['--property=MemoryMax=' + j.hostLimitMiB + 'M', '--property=MemorySwapMax=0']
        : []),
      '--property=RuntimeMaxSec=' +
        Math.ceil(eligible(j) ? Math.max(3630, j.timeout / 1000 + 150) : j.timeout / 1000 + 30),
      ...env,
      ...extra.map((k) => '--setenv=' + k),
      ...(unset.length ? ['--property=UnsetEnvironment=' + unset.join(' ')] : []),
      process.execPath,
      supervisor,
      j.attempt,
    ],
    { timeout: 15000, env: supervisorEnv(online) },
  )
}

export function emptyGroup(id: string, c: string) {
  if (c.startsWith('process:')) {
    const [, pid, identity] = c.split(':')
    check(identity === id, 'Process identity mismatch')
    return !groupAlive(Number(pid))
  }
  check(c.endsWith('/' + unit(id)) && !c.includes('..'), 'Wrong cgroup')
  try {
    return /^populated 0$/m.test(readFileSync(join('/sys/fs/cgroup', c, 'cgroup.events'), 'utf8'))
  } catch (e: any) {
    if (e.code === 'ENOENT') return true
    // A cgroup can disappear after open() and before read(). If it still
    // exists, keep the fence and let the next reconciliation recheck it.
    if (e.code === 'ENODEV') return !existsSync(join('/sys/fs/cgroup', c, 'cgroup.events'))
    throw e
  }
}

type Link = { socket: Socket; synced: boolean; sent: Set<string>; stopped: Set<string> }
type Notice = {
  seq: number
  attempt?: string
  kind: string
  session?: string
  turn?: string
  resumable?: boolean
}
export class HostManager {
  private links = new Map<string, Link>()
  private spawning = new Set<string>()
  private launched = new Map<string, number>()
  private events = new Map<string, Notice[]>()
  private retry?: NodeJS.Timeout
  private backoffMs = 5
  private failed = new Map<string, string>()
  private stateWatcher?: FSWatcher
  constructor(
    private db: Store,
    private wake: () => void,
  ) {
    try {
      privateDir(socketDir)
      this.stateWatcher = watch(socketDir, (_ev, filename) => {
        if (typeof filename === 'string' && filename.startsWith('h-') && filename.endsWith('.sock')) {
          this.backoffMs = 5
          this.immediate()
        }
      })
      this.stateWatcher.on('error', () => {})
      this.stateWatcher.unref()
    } catch {}
  }
  private immediate() {
    if (this.retry) {
      clearTimeout(this.retry)
      this.retry = undefined
    }
    setImmediate(this.wake)
  }
  private soon() {
    if (!this.retry) {
      const delay = this.backoffMs
      this.backoffMs = Math.min(40, delay * 2)
      this.retry = setTimeout(() => {
        this.retry = undefined
        this.wake()
      }, delay)
    }
  }
  notifyPolicyChanged() {
    for (const link of this.links.values()) {
      if (link.synced && link.socket.writable)
        link.socket.write('{"op":"policy_changed"}\n')
    }
  }
  private connect(id: string, after: number) {
    const socket = createConnection(socketPath(id))
    const link: Link = { socket, synced: false, sent: new Set(), stopped: new Set() }
    this.links.set(id, link)
    socket.once('connect', () => {
      this.backoffMs = 5
      socket.write(JSON.stringify({ op: 'attach', after }) + '\n')
    })
    socket.on('error', () => {})
    socket.on('close', () => {
      if (this.links.get(id) === link) this.links.delete(id)
      this.soon()
    })
    const input = createInterface({ input: socket })
    input.on('error', () => socket.destroy())
    input.on('line', (line) => {
      if (this.links.get(id) !== link) return
      try {
        const notice = JSON.parse(line)
        if (notice.sync !== undefined) {
          link.synced = true
          this.backoffMs = 5
        } else {
          const q = this.events.get(id) ?? []
          q.push(notice)
          this.events.set(id, q)
        }
        this.immediate()
      } catch {
        socket.destroy()
      }
    })
  }
  private flush() {
    if (!this.events.size) return
    this.db.tx(() => {
      for (const [id, notices] of this.events) {
        const row = this.db.row('SELECT state,cursor FROM hosts WHERE id=?', id)
        if (!row || row.state === 'dead') continue
        let state = row.state,
          seq = row.cursor
        for (const n of notices) {
          if (n.seq <= seq) continue
          if (n.seq !== seq + 1) {
            this.links.get(id)?.socket.destroy()
            break
          }
          seq = n.seq
          if (n.kind === 'ready' && state === 'starting') state = 'running'
          if (n.kind === 'closed' || n.kind === 'draining') state = 'draining'
          if (n.attempt) {
            this.db.exec(
              'UPDATE host_attempts SET seq=? WHERE host=? AND attempt=?',
              seq,
              id,
              n.attempt,
            )
            if (n.kind === 'binding' && n.session)
              this.db.exec(
                'UPDATE host_attempts SET session=?,turn=? WHERE host=? AND attempt=?',
                n.session,
                n.turn ?? '',
                id,
                n.attempt,
              )
            if (n.kind === 'claimed') {
              this.db.exec(
                "UPDATE dispatch_outbox SET state='sent' WHERE attempt_id=? AND state='pending'",
                n.attempt,
              )
              this.db.exec(
                "UPDATE actions SET state='dispatched',at=? WHERE attempt=? AND state='intent'",
                Date.now(),
                n.attempt,
              )
            }
            if (n.kind === 'archived' && typeof n.resumable === 'boolean') {
              this.db.setAttemptResumable(n.attempt, n.resumable)
            }
          }
        }
        this.db.exec('UPDATE hosts SET state=?,cursor=? WHERE id=?', state, seq, id)
      }
    })
    this.events.clear()
  }
  private retire(id: string) {
    this.links.get(id)?.socket.destroy()
    for (const sock of [socketPath(id), egressSocketPath(id)]) {
      try {
        unlinkSync(sock)
      } catch {}
    }
    this.launched.delete(id)
    this.db.failPendingArchives(id)
    this.db.exec("UPDATE hosts SET state='dead' WHERE id=?", id)
  }
  drain(id: string) {
    this.db.exec("UPDATE hosts SET state='draining' WHERE id=? AND state!='dead'", id)
    this.links.get(id)?.socket.write('{"op":"drain"}\n')
  }
  reconcile(limits: Limits) {
    this.flush()
    const charges: Charge[] = [],
      idle: string[] = []
    for (const h of this.db.hosts()) {
      const id = h.id,
        file = join(dir(id), 'owner')
      let group = h.group_id
      if (!group && existsSync(file)) {
        group = readFileSync(file, 'utf8')
        if (group) this.db.exec('UPDATE hosts SET group_id=? WHERE id=?', group, id)
      }
      if (group && emptyGroup(id, group)) {
        // A host may have completed while no daemon was connected.
        const log = join(dir(id), 'host-events')
        if (existsSync(log)) {
          const records = readFileSync(log, 'utf8').split('\n').slice(h.cursor, -1)
          if (records.length) {
            const events: Notice[] = []
            for (const line of records) {
              try {
                events.push(JSON.parse(line))
              } catch {
                break
              }
            }
            this.events.set(id, events)
            this.flush()
          }
        }
        this.retire(id)
        continue
      }
      if (!group && !h.used && !this.spawning.has(id)) {
        this.retire(id)
        continue
      }
      if (
        !group &&
        h.used &&
        !this.db.row('SELECT 1 FROM host_attempts WHERE attempt=? AND closed=0', id)
      ) {
        this.retire(id)
        continue
      }
      if (!group && this.launched.has(id) && Date.now() - this.launched.get(id)! > 30000)
        this.failed.set(id, 'Supervisor failed to claim host')
      if (!group && this.failed.has(id) && Date.now() - h.created > 3000) {
        this.retire(id)
        continue
      }
      if (group && !this.links.has(id)) {
        if (existsSync(socketPath(id))) this.connect(id, h.cursor)
        else this.soon()
      }
      if (h.state === 'draining') {
        if (this.links.get(id)?.synced) this.links.get(id)?.socket.write('{"op":"drain"}\n')
        if (!h.used) this.soon()
      } else if (!h.used) idle.push(id)
      charges.push(
        charge(
          h.base + Math.max(0, h.used - 1) * h.extra,
          group ?? '',
          !!h.writer,
          h.state === 'starting',
        ),
      )
    }
    for (const id of idle.slice(limits.maxIdleHosts)) this.drain(id)
    return { charges, idle }
  }
  dispatch(j: Job, cancel: boolean) {
    const id = j.hostId!
    const h = this.db.row('SELECT state,group_id FROM hosts WHERE id=?', id)
    if (h?.state === 'dead' || !h) return false
    if (!h.group_id) {
      if (
        id === j.attempt &&
        !this.launched.has(id) &&
        !this.failed.has(id) &&
        !existsSync(join(dir(id), 'owner'))
      ) {
        this.spawning.add(id)
        this.launched.set(id, Date.now())
        this.backoffMs = 5
        void launch(j)
          .catch((e) => this.failed.set(id, err(e)))
          .finally(() => {
            this.spawning.delete(id)
            this.immediate()
          })
      }
      this.soon()
      return true
    }
    const link = this.links.get(id)
    if (!link?.synced) {
      this.soon()
      return true
    }
    const a = j.attempt
    if (!link.sent.has(a)) {
      if (!existsSync(join(dir(a), 'claimed')) && h.state !== 'draining')
        link.socket.write(JSON.stringify({ op: 'submit', attempt: a }) + '\n')
      link.sent.add(a)
    }
    if (cancel && !link.stopped.has(a)) {
      link.stopped.add(a)
      link.socket.write(JSON.stringify({ op: 'cancel', attempt: a }) + '\n')
    }
    return true
  }
  // Round 21 P1-01: Cancellation-only control path that NEVER launches a new host and NEVER submits work.
  cancelOnly(j: Job): boolean {
    const id = j.hostId
    if (!id) return false
    const h = this.db.row('SELECT state,group_id FROM hosts WHERE id=?', id)
    if (!h || h.state === 'dead') return false
    if (!h.group_id) return false
    const link = this.links.get(id)
    if (!link?.synced) {
      this.soon()
      return true
    }
    const a = j.attempt
    if (!link.stopped.has(a)) {
      link.stopped.add(a)
      link.socket.write(JSON.stringify({ op: 'cancel', attempt: a }) + '\n')
    }
    return true
  }
  isHostSpawning(id: string): boolean {
    return this.spawning.has(id) || this.launched.has(id)
  }
  failure(id: string) {
    return this.failed.get(id)
  }
}
