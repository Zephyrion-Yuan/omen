import { spawn, spawnSync } from 'node:child_process'

export type FlockOptions = {
  shared?: boolean
  waitSeconds?: number
}

export type FlockResult = {
  status: number | null
  error?: Error
}

// macOS does not ship util-linux `flock(1)`. Use /usr/bin/python3 `fcntl.flock(3, ...)`
// which operates on the exact inherited BSD open file description (so the lock stays held
// by the parent Node process's fd after the helper exits, matching Linux `flock(1)`).
export const DARWIN_FLOCK_SCRIPT = `
import fcntl, sys, time
mode = fcntl.LOCK_SH if sys.argv[1] == "s" else fcntl.LOCK_EX
wait = float(sys.argv[2])
deadline = time.monotonic() + wait if wait > 0 else 0.0
first = True
while True:
    if not first and (wait <= 0 or time.monotonic() >= deadline):
        sys.exit(75)
    first = False
    try:
        fcntl.flock(3, mode | fcntl.LOCK_NB)
        sys.exit(0)
    except BlockingIOError:
        if wait <= 0:
            sys.exit(75)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            sys.exit(75)
        time.sleep(min(0.02, remaining))
`

function normalizeWaitSeconds(raw: number | undefined): number {
  const wait = raw ?? 0
  if (!Number.isFinite(wait) || wait < 0) {
    throw Error('Invalid flock waitSeconds: ' + String(raw))
  }
  return wait
}

function flockCommand(opts: FlockOptions): { cmd: string; args: string[]; timeoutMs: number } {
  const wait = normalizeWaitSeconds(opts.waitSeconds)
  const timeoutMs = wait > 0 ? Math.ceil(wait * 1000) + 5000 : 5000
  if (process.platform === 'darwin') {
    return {
      cmd: '/usr/bin/python3',
      args: ['-c', DARWIN_FLOCK_SCRIPT, opts.shared ? 's' : 'x', String(wait)],
      timeoutMs,
    }
  }
  const args: string[] = []
  if (opts.shared) args.push('-s')
  if (wait > 0) args.push('-w', String(wait))
  else args.push('-n')
  args.push('-E', '75', '3')
  return { cmd: 'flock', args, timeoutMs }
}

export function flockSync(fd: number, opts: FlockOptions = {}): FlockResult {
  const { cmd, args, timeoutMs } = flockCommand(opts)
  const r = spawnSync(cmd, args, {
    stdio: ['ignore', 'ignore', 'ignore', fd],
    timeout: timeoutMs,
    killSignal: 'SIGKILL',
  })
  if (r.error) return { status: null, error: r.error }
  if (r.signal) return { status: null, error: Error('flock helper terminated by ' + r.signal) }
  return { status: r.status }
}

export function flockAsync(fd: number, opts: FlockOptions = {}): Promise<FlockResult> {
  const { cmd, args, timeoutMs } = flockCommand(opts)
  return new Promise((resolve) => {
    const child = spawn(cmd, args, {
      stdio: ['ignore', 'ignore', 'ignore', fd],
    })
    let settled = false
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL')
      } catch {}
      done({ status: null, error: Error('flock helper timed out') })
    }, timeoutMs)
    timer.unref?.()
    const done = (res: FlockResult) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      resolve(res)
    }
    child.once('error', (error) => done({ status: null, error }))
    child.once('close', (code, signal) => {
      if (signal !== null) {
        done({ status: null, error: Error('flock helper terminated by ' + signal) })
      } else {
        done({ status: code })
      }
    })
  })
}
