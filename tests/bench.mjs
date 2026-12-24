import { Store } from '../dist/storage/store.js'
import { Router, initial } from '../dist/registry.js'
import { requests, endpoint } from '../dist/types.js'
import { encode } from '../dist/tokens.js'
import { tools } from '../dist/tools.js'
import { mkdtempSync, rmSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { randomUUID } from 'node:crypto'
import assert from 'node:assert/strict'
const tmp = mkdtempSync(join(tmpdir(), 'omen-bench-'))
const cfg = initial()
cfg.capacity = 32
cfg.daily = 100000
cfg.sources.fake = endpoint.parse({
  engine: 'codex',
  provider: 'demo',
  pool: 'sol',
  model: 'demo',
  groups: ['g'],
  caps: ['code'],
  tier: 3,
  enabled: true,
  limit: 32,
})
cfg.repos.demo = { path: tmp, write: false, sources: ['fake'], network: false, verify: [] }
const router = new Router(cfg)
function report(n, ms, serial) {
  ms.sort((a, b) => a - b)
  const pct = (p) => +ms[Math.ceil(p * ms.length) - 1].toFixed(3)
  console.log({
    stage: 'prepared batch -> committed leases and outbox',
    size: n,
    serial,
    samples: ms.length,
    p50_ms: pct(0.5),
    p95_ms: pct(0.95),
    p99_ms: pct(0.99),
  })
}
try {
  for (const [n, serial] of [
    [1, false],
    [4, false],
    [32, false],
    [32, true],
    [128, false],
  ]) {
    cfg.capacity = Math.max(n, 32)
    cfg.sources.fake.limit = cfg.capacity
    const db = new Store(join(tmp, 'bench' + n + serial + '.db'))
    const samples = []
    for (let i = 0; i < 110; i++) {
      const batch = db.tx(() =>
        Array.from({ length: n }, () => {
          const run = randomUUID()
          db.exec("INSERT INTO runs(id,epoch,created,access) VALUES(?,1,?,'ro')", run, Date.now())
          const { id: task } = db.create(
            run,
            requests.run.parse({ key: run, repo: 'demo', role: 'core_coder', goal: 'test' }),
            { id: 'main', role: 'core_coder', access: 'ro', goal: 'test', deps: [] },
          )
          return {
            task,
            work: { path: tmp, identity: 'demo', writer: false, branch: '', common: '', base: '' },
          }
        }),
      )
      const start = performance.now()
      const jobs = serial
        ? batch.flatMap((item) => db.admit([item], router))
        : db.admit(batch, router)
      const elapsed = performance.now() - start
      assert.equal(jobs.length, n)
      if (i >= 10) samples.push(elapsed)
      db.tx(() => {
        for (const j of jobs) db.exec('DELETE FROM leases WHERE holder=?', j.attempt)
      })
    }
    db.db.close()
    report(n, samples, serial)
  }
  const T = (v) => encode(JSON.stringify(v)).length
  const request = {
    name: 'omen_run',
    arguments: {
      key: 'k1',
      repo: 'demo',
      goal: 'Review four modules and report evidence.',
      workflow: 'review4',
      waitMs: 20000,
    },
  }
  const result = {
    run: randomUUID(),
    epoch: 1,
    seq: 25,
    state: 'succeeded',
    results: { correctness: '', tests: '', concurrency: '', maintainability: '' },
  }
  console.log({
    schemaAll: T(tools),
    schemaOne: T([tools[0]]),
    request: T(request),
    metadata: T(result),
    budget: 160,
    all: T(tools) + T(request) + T(result) + 160,
    runOnly: T([tools[0]]) + T(request) + T(result) + 160,
  })
} finally {
  rmSync(tmp, { recursive: true, force: true })
}
