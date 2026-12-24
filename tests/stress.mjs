import { Store } from '../dist/storage/store.js'
import { Router, initial } from '../dist/registry.js'
import { requests, endpoint } from '../dist/types.js'
import assert from 'node:assert/strict'
const cfg = initial()
const roles = ['scout', 'strict_auditor', 'core_coder']
cfg.repos.demo = {
  path: '/repo',
  write: false,
  network: false,
  sources: ['primary', 'fallback'],
  verify: [],
}
cfg.capacity = 32
cfg.daily = 100000
for (const [priority, key] of cfg.repos.demo.sources.entries())
  cfg.sources[key] = endpoint.parse({
    engine: priority ? 'agy' : 'codex',
    model: key,
    provider: key,
    pool: 'astra',
    tier: 4,
    caps: ['code', 'read', 'audit'],
    priority,
    limit: 32,
    enabled: true,
    groups: [key],
  })
const db = new Store(':memory:'),
  router = new Router(cfg)
const size = 32,
  batches = 200
let cases = 0,
  resumed = 0
for (let batch = 0; batch < batches; batch++) {
  // A new quota window for each independent batch.
  db.exec('DELETE FROM health')
  const work = { writer: false, path: '/repo', identity: '1', common: '', branch: '', base: '' }
  const tasks = Array.from({ length: size }, (_, i) => {
    const key = 'job' + cases++
    const args = requests.run.parse({ repo: 'demo', key, role: roles[i % 3], goal: key })
    const task = db.submit(args, router)
    assert.equal(task.run, db.submit(args, router).run)
    return { task: task.task, work }
  })
  const jobs = db.admit(tasks, router)
  assert.equal(jobs.length, size)
  const pending = []
  for (const [i, j] of jobs.entries()) {
    if ((i + batch) % 5 === 0) {
      assert.ok(db.finish(j, { answer: '', fault: 'quota' }, cfg))
      pending.push(tasks[i])
      continue
    }
    assert.ok(db.finish(j, { answer: 'ok', verified: true }, cfg))
  }
  const replacements = db.admit(pending, router)
  assert.equal(replacements.length, pending.length)
  for (const job of replacements) {
    assert.equal(job.endpoint.engine, 'agy')
    assert.equal(job.epoch, 2)
    assert.ok(
      !db.finish(
        jobs.find((j) => j.task === job.task),
        { answer: 'late', verified: true },
        cfg,
      ),
    )
    assert.ok(db.finish(job, { answer: 'ok', verified: true }, cfg))
    resumed++
  }
  assert.equal(db.row('select count(*) n from leases').n, 0)
  assert.equal(db.row('select count(*) n from funds where held!=0').n, 0)
}
assert.equal(db.row("select count(*) n from tasks where phase='succeeded'").n, cases)
console.log(
  JSON.stringify({
    scope: 'simulated registry and SQLite state transitions',
    cases,
    resumed,
    ...db.metrics(),
    zeroFailureUpperBound95: 1 - 0.05 ** (1 / cases),
  }),
)
db.db.close()
