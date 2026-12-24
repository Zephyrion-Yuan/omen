// Real systemd, bubblewrap, native CLI and Omen. Only the model is a loopback server.
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { spawn, execFileSync } from 'node:child_process'
import { once } from 'node:events'
import {
  mkdtempSync,
  writeFileSync,
  mkdirSync,
  readFileSync,
  existsSync,
  rmSync,
  readdirSync,
} from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as sleep } from 'node:timers/promises'
import { DatabaseSync } from 'node:sqlite'
const engine = process.argv[2] ?? 'codex',
  n = Number(process.argv[3] ?? 100),
  killTest = process.argv[4] === 'crash'
assert.ok(['codex', 'opencode'].includes(engine) && [16, 100].includes(n))
const root = mkdtempSync(join(tmpdir(), 'om28-'))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'conf')
delete process.env.OMEN_SOCKET
delete process.env.OMEN_SUPERVISION
const { Client } = await import('../dist/ipc.js')
const { dir, conf, state, configPath, privateDir } = await import('../dist/paths.js')
const { initial } = await import('../dist/registry.js')
const { profileHome } = await import('../dist/profiles.js')
const { config, endpoint } = await import('../dist/types.js')
const { memoryAvailable } = await import('../dist/resources.js')
const { binary } = await import('../dist/sandbox.js')
const { proxyKeys } = await import('../dist/network.js')
const nonce = crypto.randomUUID().replaceAll('-', '')
const calls = [],
  jobs = [],
  pids = new Set()
let daemon,
  client,
  db,
  monitor,
  peak = 0,
  minAvailable = Infinity,
  oom = 0
const available = memoryAvailable()
assert.ok(available > 7680, 'Insufficient test headroom')
const sse = (r, type, v) =>
  r.write('event: ' + type + '\ndata: ' + JSON.stringify({ type, ...v }) + '\n\n')
function complete({ res, i, model }) {
  const text = 'answer_' + i
  if (engine === 'codex') {
    const item = {
      type: 'message',
      id: 'msg_' + i,
      status: 'completed',
      role: 'assistant',
      content: [{ type: 'output_text', text, annotations: [] }],
    }
    sse(res, 'response.output_item.done', { item, output_index: 0 })
    sse(res, 'response.completed', {
      response: {
        id: 'resp_' + i,
        status: 'completed',
        output: [item],
        usage: { input_tokens: i + 100, output_tokens: 3, total_tokens: i + 103 },
      },
    })
  } else {
    for (const [delta, finish_reason] of [
      [{ role: 'assistant', content: text }, null],
      [{}, 'stop'],
    ])
      res.write(
        'data: ' +
          JSON.stringify({
            id: 'chatcmpl-' + i,
            model,
            created: 1,
            object: 'chat.completion.chunk',
            choices: [{ index: 0, delta, finish_reason }],
          }) +
          '\n\n',
      )
    res.write('data: [DONE]\n\n')
  }
  res.end()
}
const provider = createServer(async (req, res) => {
  let raw = ''
  for await (const chunk of req) raw += chunk
  const m = raw.match(new RegExp(nonce + '-(\\d+)'))
  if (!m) {
    res.writeHead(404)
    res.end()
    return
  }
  const i = Number(m[1]),
    request = JSON.parse(raw)
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' })
  res.flushHeaders()
  if (engine === 'codex')
    sse(res, 'response.created', { response: { id: 'resp_' + i, status: 'in_progress' } })
  const call = { res, i, model: request.model }
  if (engine === 'opencode' && !request.tools?.length) {
    complete(call)
    return
  }
  calls.push(call)
})
provider.listen(0, '127.0.0.1')
await once(provider, 'listening')
const base = 'http://127.0.0.1:' + provider.address().port + '/v1'
const path = join(root, 'repo')
mkdirSync(path)
privateDir(conf)
const cfg = initial()
cfg.admission.initialWindow = 128
cfg.admission.maxMux = { codex: 16, opencode: 16, agy: 1 }
cfg.admission.maxIdleHosts = 0
cfg.timeoutMs = 90000
const ep = (cfg.sources['fixture/test'] = endpoint.parse({
  engine,
  provider: 'fixture',
  model: engine === 'codex' ? 'gpt-5.2' : 'model',
  enabled: true,
  caps: ['read'],
  groups: ['fixture'],
  pool: 'bench',
  tier: 2,
}))
const repo = (cfg.repos.test = {
  path,
  sources: ['fixture/test'],
  network: true,
  write: false,
  verify: [],
  warmMs: 0,
})
const home = profileHome(repo, ep)
function seed(file, data) {
  const target = join(home, file)
  mkdirSync(join(target, '..'), { recursive: true })
  writeFileSync(target, data, { mode: 0o600 })
}
if (engine === 'codex')
  seed(
    '.codex/config.toml',
    'model_provider="mock"\nmodel_providers.mock={name="mock",base_url="' +
      base +
      '",wire_api="responses",requires_openai_auth=false,request_max_retries=0,stream_max_retries=0}\n',
  )
else {
  seed(
    '.local/share/opencode/auth.json',
    JSON.stringify({ fixture: { type: 'api', key: 'local' } }),
  )
  seed(
    '.config/opencode/opencode.json',
    JSON.stringify({
      model: 'fixture/model',
      providers: {
        fixture: {
          name: 'Fixture',
          env: [],
          package: '@opencode/ai/providers/openai-compatible',
          settings: { baseURL: base, apiKey: 'local' },
          models: { model: { name: 'model', tool_call: true } },
        },
      },
    }),
  )
}
writeFileSync(configPath, JSON.stringify(config.parse(cfg)), { mode: 0o600 })
const env = { ...process.env }
for (const k of proxyKeys) delete env[k]
Object.assign(env, {
  HTTPS_PROXY: 'http://127.0.0.1:1',
  HTTP_PROXY: 'http://127.0.0.1:1',
  NO_PROXY: '127.0.0.1,localhost',
})
async function start() {
  daemon = spawn(process.execPath, ['dist/daemon.js'], {
    env,
    stdio: ['ignore', 'pipe', 'inherit'],
  })
  await Promise.race([
    once(daemon.stdout, 'data'),
    once(daemon, 'exit').then(() => {
      throw Error('daemon exited')
    }),
  ])
  client = new Client()
}
async function stop() {
  client?.close()
  if (daemon?.exitCode === null && daemon.signalCode === null) {
    const gone = once(daemon, 'exit')
    daemon.kill('SIGKILL')
    await gone
  }
}
async function until(f, label, timeout = 45000) {
  const end = Date.now() + timeout
  while (!f()) {
    if (Date.now() > end)
      throw Error(label + ' timed out, received ' + calls.length + ' live ' + live().length)
    await sleep(60)
  }
}
const rows = (q) => db.prepare(q).all()
const live = () => calls.filter((c) => !c.res.destroyed && !c.res.writableEnded)
function sample() {
  let sum = 0
  minAvailable = Math.min(minAvailable, memoryAvailable())
  for (const { group_id: g } of rows("SELECT group_id FROM hosts WHERE state!='dead'")) {
    if (!g) continue
    const group = join('/sys/fs/cgroup', g)
    try {
      sum += Number(readFileSync(join(group, 'memory.current'), 'utf8'))
      oom = Math.max(
        oom,
        Number(readFileSync(join(group, 'memory.events'), 'utf8').match(/^oom_kill (\d+)/m)[1]),
      )
    } catch {}
  }
  peak = Math.max(peak, sum)
  return +(sum / 1048576).toFixed(1)
}
let succeeded = false
try {
  await start()
  db = new DatabaseSync(join(state, 'omen.db'), { readOnly: true })
  monitor = setInterval(sample, 100)
  const startTime = Date.now()
  jobs.push(
    ...(await Promise.all(
      Array.from({ length: n }, (_, i) =>
        client.call('run', {
          repo: 'test',
          key: 'req-' + i,
          goal: nonce + '-' + i,
          model: 'fixture/test',
        }),
      ),
    )),
  )
  await until(() => live().length === n, 'provider barrier')
  const barrierMs = Date.now() - startTime
  // The provider can receive a request before the native thread/turn
  // notification crosses both pipes. Keep *all* requests blocked until the
  // same set of native identities is durably available for interruption.
  await until(
    () =>
      rows('SELECT session,turn FROM host_attempts WHERE closed=0 AND session IS NOT NULL').filter(
        (x) => engine !== 'codex' || x.turn,
      ).length === n,
    'durable session bindings',
    12000,
  )
  assert.equal(live().length, n)
  assert.equal(calls.length, n)
  assert.equal(new Set(live().map((c) => c.i)).size, n)
  const hosts = rows("SELECT * FROM hosts WHERE state!='dead'")
  assert.equal(hosts.length, Math.ceil(n / 16))
  const sizes = rows('SELECT host,count(*) n FROM host_attempts WHERE closed=0 GROUP BY host')
  assert.ok(sizes.every((s) => s.n <= 16))
  const native = binary(engine)
  let nativeCount = 0
  for (const h of hosts) {
    const members = readFileSync(join('/sys/fs/cgroup', h.group_id, 'cgroup.procs'), 'utf8')
      .trim()
      .split('\n')
    for (const member of members) {
      try {
        const cmd = readFileSync('/proc/' + member + '/cmdline', 'utf8').split('\0')
        if (cmd[0] === '/opt/engine' && ['app-server', 'serve'].includes(cmd[1])) nativeCount++
        if (cmd[1]?.endsWith('/host-supervisor.js') && cmd[2] === h.id) pids.add(+member)
      } catch {}
    }
  }
  console.log({
    engine,
    binary: native.split('/').at(-1),
    inFlight: live().length,
    hosts: hosts.length,
    nativeCount,
    sizes: sizes.map((x) => x.n),
    barrierMiB: sample(),
    barrierMs,
  })
  assert.equal(pids.size, hosts.length)
  assert.equal(nativeCount, hosts.length)
  const watches = (pid) =>
    readdirSync('/proc/' + pid + '/fdinfo').reduce((count, fd) => {
      try {
        return (
          count +
          (readFileSync('/proc/' + pid + '/fdinfo/' + fd, 'utf8').match(/^inotify wd:/gm)?.length ??
            0)
        )
      } catch {
        return count
      }
    }, 0)
  const watchers = [...pids].reduce((sum, pid) => sum + watches(pid), 0)
  const schedulerWatches = watches(daemon.pid)
  console.log('Omen watches', { supervisors: watchers, scheduler: schedulerWatches })
  assert.equal(watchers, 0)
  assert.ok(schedulerWatches <= 2)
  const cancelled = new Set(),
    offlineDone = new Set()
  if (killTest) {
    const h = hosts.find((x) => x.id === sizes.find((s) => s.n === 16).host)
    const pid = [...pids].find(
      (p) => readFileSync('/proc/' + p + '/cmdline', 'utf8').split('\0')[2] === h.id,
    )
    const affected = new Set(
      db
        .prepare(
          'SELECT t.id FROM tasks t JOIN attempts a ON a.task=t.id JOIN host_attempts h ON h.attempt=a.id WHERE h.host=?',
        )
        .all(h.id)
        .map((x) => jobs.findIndex((j) => j.task === x.id)),
    )
    process.kill(pid, 'SIGKILL')
    await until(
      () => live().length === n && calls.length === n + affected.size,
      'host isolation and recovery',
      65000,
    )
    for (let i = 0; i < n; i++)
      assert.equal(calls.filter((c) => c.i === i).length, affected.has(i) ? 2 : 1)
    console.log('host crash retries', affected.size)
  } else {
    if (n === 100) {
      await stop()
      // Force durable completions while the daemon has no listener. Keep every
      // host busy, so attach must catch up instead of relying on a new launch.
      for (const h of hosts) {
        const lanes = db
          .prepare(
            'SELECT a.task,a.id FROM attempts a JOIN host_attempts ha ON ha.attempt=a.id WHERE ha.host=?',
          )
          .all(h.id)
        const lane = lanes
          .map((x) => ({ ...x, i: jobs.findIndex((j) => j.task === x.task) }))
          .find((x) => x.i % 10 !== 0)
        offlineDone.add(lane.i)
        complete(live().find((c) => c.i === lane.i))
      }
      await until(
        () =>
          rows('SELECT id FROM attempts').filter((a) => existsSync(join(dir(a.id), 'result')))
            .length === hosts.length,
        'offline receipts',
      )
      await start()
      await until(
        () =>
          hosts.every(
            (h) =>
              readFileSync(join(dir(h.id), 'host-events'), 'utf8')
                .split('\n')
                .filter((l) => l.includes('"attached"')).length >= 2,
          ) && rows('SELECT closed FROM attempts WHERE closed=1').length === hosts.length,
        'adoption',
      )
      console.log('replayed offline completions', offlineDone.size)
    }
    for (let i = 0; i < n; i += 10) cancelled.add(i)
    if (n === 16) cancelled.delete(10)
    await Promise.all(
      [...cancelled].map((i) =>
        client.call('control', { op: 'cancel', key: 'cancel' + i, target: jobs[i].run, epoch: 1 }),
      ),
    )
    await until(
      () => live().length === n - cancelled.size - offlineDone.size,
      'targeted interrupt',
      10000,
    )
    assert.ok(live().every((c) => !cancelled.has(c.i)))
    assert.equal(calls.length, n)
  }
  for (const c of live().reverse()) complete(c)
  const results = await Promise.all(
    jobs.map((j) => client.call('wait', { run: j.run, mode: 'all', ms: 45000 })),
  )
  for (const [i, r] of results.entries()) {
    assert.equal(r.state, cancelled.has(i) ? 'cancelled' : 'succeeded', JSON.stringify([i, r]))
    if (!cancelled.has(i)) assert.equal(r.ready[0].summary, 'answer_' + i, 'crossed response ' + i)
  }
  await until(
    () => !rows("SELECT id FROM hosts WHERE state!='dead'").length,
    'unit reclamation',
    12000,
  )
  const leases = rows('SELECT count(*) n FROM leases')[0].n
  const held = rows('SELECT coalesce(sum(held),0) n FROM funds')[0].n
  assert.equal(leases, 0)
  assert.equal(held, 0)
  assert.equal(oom, 0)
  assert.equal(rows('SELECT count(*) n FROM host_attempts WHERE closed=0')[0].n, 0)
  if (!killTest) assert.equal(calls.length, n)
  const archives = results.filter(
    (r) => r.ready?.[0]?.ref && existsSync(join(dir(r.ready[0].ref), 'native-session')),
  ).length
  console.log('native archives', archives)
  assert.equal(archives, n - cancelled.size)
  const bindings = rows('SELECT host,session,turn FROM host_attempts WHERE session IS NOT NULL')
  assert.ok(bindings.length >= n - cancelled.size, 'native identities missing')
  assert.equal(
    new Set(bindings.map((b) => JSON.stringify([b.host, b.session]))).size,
    bindings.length,
  )
  if (engine === 'codex')
    assert.ok(
      bindings.every((b) => b.turn),
      'missing turn binding',
    )
  if (!killTest) assert.ok(rows('SELECT cursor FROM hosts').every((x) => x.cursor > 0))
  const errors = hosts
    .map((h) => join(dir(h.id), 'host-stderr'))
    .filter(existsSync)
    .map((f) => readFileSync(f, 'utf8'))
    .join('')
  assert.doesNotMatch(errors, /Shell snapshot validation failed/)
  console.log({
    cancelled: cancelled.size,
    completed: n - cancelled.size,
    calls: calls.length,
    leases,
    held,
    oom,
    peakMiB: +(peak / 1048576).toFixed(1),
    initialAvailableMiB: available,
    minAvailableMiB: minAvailable,
    finalAvailableMiB: memoryAvailable(),
    totalMs: Date.now() - startTime,
  })
  if (n === 100) assert.ok(peak > 0 && peak < 3072 * 1048576, 'worker memory bound exceeded')
  succeeded = true
} finally {
  clearInterval(monitor)
  provider.closeAllConnections()
  provider.close()
  if (!succeeded) {
    console.log(
      'test root',
      root,
      db && rows('select state,cursor from hosts limit 10'),
      db &&
        rows(
          'select phase,json_extract(data,"$.reason") reason from tasks limit 2'.replaceAll(
            '"',
            "'",
          ),
        ),
    )
    if (db)
      for (const { id } of rows("SELECT id FROM hosts WHERE state!='dead'")) {
        if (!/^[a-f0-9-]{36}$/.test(id) || !existsSync(join(dir(id), 'owner'))) continue
        try {
          execFileSync('systemctl', ['--user', 'stop', 'omen-' + id + '.service'], {
            stdio: 'ignore',
          })
        } catch {}
      }
  }
  await stop()
  db?.close()
  if (succeeded) rmSync(root, { recursive: true, force: true })
}
