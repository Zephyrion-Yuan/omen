// Compare delivery time for the same four queued runs, without sending a prompt.
// A control request makes the second run terminal at ~100ms. Each wait is 500ms.
// Run from the repository root after npm run build.
import { realpathSync, mkdtempSync, mkdirSync, rmSync } from 'node:fs'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import assert from 'node:assert/strict'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { setTimeout as sleep } from 'node:timers/promises'
const root = realpathSync(mkdtempSync('/tmp/omen-wait-probe-'))
process.env.XDG_STATE_HOME = root + '/state'
process.env.XDG_CONFIG_HOME = root + '/cfg'
process.env.OMEN_SUPERVISION = 'process'
delete process.env.OMEN_SOCKET
const { init, save } = await import('../dist/registry.js')
const { endpoint } = await import('../dist/types.js')
const path = root + '/repo'
mkdirSync(path)
const snap = init(),
  cfg = structuredClone(snap.cfg)
cfg.admission.hostReserveMiB = 1048576
cfg.repos.test = { path, write: false, network: false, sources: ['offline'] }
cfg.sources.offline = endpoint.parse({
  engine: 'codex',
  provider: 'test',
  model: 'mock',
  pool: 'sol',
  tier: 3,
  caps: ['code'],
  enabled: true,
  groups: ['test'],
})
save(snap, cfg)
const daemon = spawn(process.execPath, ['dist/daemon.js'], { stdio: ['ignore', 'pipe', 'inherit'] })
const clients = []
try {
  await Promise.race([
    once(daemon.stdout, 'data'),
    once(daemon, 'exit').then(() => {
      throw Error('Omen daemon startup failed')
    }),
  ])
  async function connect(name) {
    const cli = new Client({ name, version: 'test' })
    clients.push(cli)
    await cli.connect(
      new StdioClientTransport({
        command: process.execPath,
        args: ['dist/mcp.js'],
        env: process.env,
      }),
    )
    return async (op, args) => {
      const rep = await cli.callTool({ name: 'omen_' + op, arguments: args })
      assert(!rep.isError, rep.content[0].text)
      return JSON.parse(rep.content[0].text)
    }
  }
  const std = await connect('ordinary-client'),
    agy = await connect('antigravity-client')
  for (const mode of ['serial', 'agy', 'batch']) {
    const call = mode === 'agy' ? agy : std,
      samples = [],
      ages = []
    for (let i = 0; i < 5; i++) {
      const runs = []
      for (let k = 0; k < 4; k++)
        runs.push(
          (
            await call('run', {
              key: mode + '-' + i + '-' + k,
              repo: 'test',
              model: 'offline',
              goal: 'noop',
            })
          ).run,
        )
      const cancel = (r) => std('control', { op: 'cancel', key: 'c-' + r, target: r, epoch: 1 })
      const began = performance.now()
      let event
      const fast = sleep(100).then(() => {
        event = performance.now()
        return cancel(runs[1])
      })
      let results = []
      if (mode === 'batch') {
        const page = await call('wait', { runs, ms: 500 })
        results = page.ready.map((x) => x.run)
      } else
        for (const run of runs) {
          const out = await call('wait', { run, ms: 500 })
          if (out.complete) results.push(run)
        }
      const stop = performance.now()
      await fast
      assert.deepEqual(results, [runs[1]])
      samples.push(Math.round(stop - began))
      ages.push(Math.round(stop - event))
      for (const r of runs) if (r !== runs[1]) await cancel(r)
      await call('wait', { runs, ms: 0 })
    }
    const median = (xs) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)]
    console.log({
      mode,
      elapsedMs: samples,
      medianElapsedMs: median(samples),
      medianFromSignalMs: median(ages),
    })
  }
} finally {
  for (const cli of clients) await cli.close()
  if (daemon.exitCode === null && daemon.signalCode === null) {
    daemon.kill()
    await once(daemon, 'exit')
  }
  rmSync(root, { recursive: true, force: true })
}
