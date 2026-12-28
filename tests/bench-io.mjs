// Linux microbenchmark. Run each width in a fresh Node process after npm run build.
import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, rmSync, mkdirSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { execFileSync } from 'node:child_process'

if (!process.argv[2]) {
  for (const n of [1, 10, 50, 100])
    execFileSync(process.execPath, [process.argv[1], String(n)], { stdio: 'inherit' })
} else {
  const n = Number(process.argv[2])
  const root = mkdtempSync(join(tmpdir(), 'omen-io-'))
  process.env.XDG_STATE_HOME = join(root, 'state')
  process.env.XDG_CONFIG_HOME = join(root, 'config')
  try {
    const { initial, Router } = await import('../dist/registry.js')
    const { Store } = await import('../dist/storage/store.js')
    const { endpoint, requests } = await import('../dist/types.js')
    const { computeFastRoEnvSig, resolveFacts } = await import('../dist/facts.js')
    const { RoFactsCache, resolveRoFactsForTick } = await import('../dist/scheduler-caches.js')
    const { createFairState, createClassScanState, interleaveRunnableClasses } =
      await import('../dist/admission.js')
    const cfg = initial()
    const path = join(root, 'repo')
    mkdirSync(path)
    writeFileSync(join(path, 'package.json'), '{}')
    const repo = (cfg.repos.demo = { path, network: false, write: false, sources: ['demo/fast'] })
    cfg.sources['demo/fast'] = endpoint.parse({
      engine: 'opencode',
      provider: 'demo',
      model: 'fast',
      pool: 'flash',
      tier: 1,
      caps: ['read'],
      groups: ['demo'],
      enabled: true,
      limit: 128,
    })
    const db = new Store(join(root, 'bench.db'))
    const router = new Router(cfg)
    const nodes = Array.from({ length: n }, (_, i) => ({
      id: 'read' + i,
      goal: 'read',
      role: 'bulk_reader',
      model: 'demo/fast',
    }))
    const spec = requests.run.parse({ key: 'bench', repo: 'demo', goal: 'read', nodes })
    let scans = 0,
      warms = 0
    const cache = new RoFactsCache({
      computeSig: (r) => {
        scans++
        return computeFastRoEnvSig(r)
      },
      resolveOffThread: async (r) => {
        warms++
        return resolveFacts(r, false)
      },
      onSettled: () => {},
    })
    const status = new Map(),
      facts = new Map()
    const io = () =>
      Object.fromEntries(
        readFileSync('/proc/self/io', 'utf8')
          .trim()
          .split('\n')
          .map((row) => row.split(': ')),
      )
    const start = io()
    db.submit(spec, router)
    const result = interleaveRunnableClasses(
      db.pendingGroupedByAccess('ro', createFairState()),
      [],
      'ro',
      256,
      32,
      () => {
        return resolveRoFactsForTick('demo', repo, cache, status, facts).status === 'ready'
          ? 'ok'
          : 'skip'
      },
      createClassScanState(),
      { roSnapshotKey: 'bench' },
    )
    await new Promise((resolve) => setImmediate(resolve))
    const end = io()
    assert.equal(result.inspected, n)
    assert.equal(scans, 1)
    assert.equal(warms, 1)
    console.log({
      readers: n,
      scans,
      warms,
      readKiB: (end.read_bytes - start.read_bytes) / 1024,
      writeKiB: (end.write_bytes - start.write_bytes) / 1024,
      rssMiB: Math.round(process.memoryUsage.rss() / 1048576),
    })
    db.db.close()
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
}
