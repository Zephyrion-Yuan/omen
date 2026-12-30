import { after, test } from 'node:test'
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { Worker } from 'node:worker_threads'
import { existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'

const root = mkdtempSync(join(tmpdir(), 'omen-partial-'))
process.env.XDG_STATE_HOME = process.env.XDG_CONFIG_HOME = root
process.env.OMEN_SUPERVISION = 'process'
delete process.env.OMEN_SOCKET
after(() => rmSync(root, { recursive: true, force: true }))
const { dir, privateDir, state } = await import('../dist/paths.js')
const { init, initial, Router, save } = await import('../dist/registry.js')
const { Admission } = await import('../dist/admission.js')
const { Store } = await import('../dist/storage/store.js')
const { requests, endpoint } = await import('../dist/types.js')
const { encode } = await import('../dist/tokens.js')
const { readPartial } = await import('../dist/partial.js')

const event = (method, params) => ({ method, params: { threadId: 's', turnId: 't', ...params } })
const start = (id, phase = 'final_answer', type = 'agentMessage', extra) =>
  event('item/started', { item: { type, id, phase }, ...extra })
const delta = (itemId, delta, extra) => event('item/agentMessage/delta', { itemId, delta, ...extra })
const line = (event, seq) => JSON.stringify({ seq, at: 1, event }) + '\n'
function unrecoverable(r, reason) {
  assert.equal(r.incomplete, true)
  assert.equal(r.verified, false)
  assert.equal(r.recoverable, false)
  assert.equal(r.recoverableChars, 0)
  assert.equal(r.content, '')
  assert.equal(r.next, null)
  assert.match(r.reason, reason)
}
function fixture(body, opts) {
  const folder = mkdtempSync(join(root, 'attempt-'))
  if (body !== undefined) writeFileSync(join(folder, 'events'), body)
  return readPartial({ folder, cursor: 0, tokens: 1200, ...opts })
}

test('only monotonic, attributed final deltas survive gaps, duplicates and a hard kill', async () => {
  const r = await fixture(
    line(start('f'), 1) + line(delta('f', 'ok'), 2).repeat(2) + line(delta('f', 'ok'), 3) +
    line(delta('f', '!'), 9) + line(delta('f', 'late'), 8) +
    'not json\n' + line(delta('f', '?'), 10) + '{"seq":11,"event":',
  )
  assert.equal(r.content, 'okok!?')
  for (const flag of ['gapsDetected', 'outOfOrderDetected', 'truncated'])
    assert.equal(r[flag], true, flag)
})

test('competing turns or threads cannot export a draft chosen by event order', async () => {
  for (const other of [{ turnId: 'other' }, { threadId: 'other' }]) {
    const body = line(event('turn/started', other)) +
      line(start('f', 'final_answer', 'agentMessage', other)) + line(delta('f', 'OTHER SESSION', other)) +
      line(event('turn/started')) + line(start('f')) + line(delta('f', 'current'))
    const r = await fixture(body)
    unrecoverable(r, /identity/i)
    assert.equal(r.identityAmbiguous, true)
    assert.equal((await fixture(body, { threadId: 's', turnId: 't' })).content, 'current')
  }
})

test('late and duplicate rows still expose competing or malformed identities', async () => {
  const draft = line(start('f'), 1) + line(delta('f', 'draft'), 3)
  const other = event('turn/started', { turnId: 'other' })
  for (const seq of [2, 3]) {
    for (const e of [other, start('g', 'final_answer', 'agentMessage', { threadId: 'other' }),
      delta('f', 'bad', { turnId: 42 }), { method: 'omen/unattributedEvent' }]) {
      const r = await fixture(draft + line(e, seq))
      unrecoverable(r, /identity/i)
      assert.equal(r.identityAmbiguous, true)
    }
    const bound = await fixture(draft + line(other, seq), { threadId: 's', turnId: 't' })
    assert.equal(bound.content, 'draft')
    assert.equal(bound.identityAmbiguous, undefined)
  }
})

test('bound drafts reject contradictory item metadata even on duplicate or late rows', async () => {
  const binding = { threadId: 's', turnId: 't' }
  const other = { id: 'f', type: 'agentMessage', phase: 'commentary' }
  for (const seq of [1, 0]) {
    for (const e of [start('f', 'commentary'), start('f', null, 'reasoning'), start(''),
      delta('f', 'late', { item: { id: 'g' } }), delta('f', 'late', { phase: 'commentary' }),
      event('item/completed', { item: other }), event('item/completed', { item: { id: 'f', type: 'reasoning' } }),
      event('turn/completed', { turn: { id: 't', items: [other] } })]) {
      const r = await fixture(line(start('f'), 1) + line(e, seq) + line(delta('f', 'internal commentary'), 2), binding)
      unrecoverable(r, /identity/i)
      assert.equal(r.identityAmbiguous, true)
    }
    const done = event('item/completed', { item: { id: 'f', type: 'agentMessage' } })
    const r = await fixture(line(start('f'), 1) + line(done, seq) + line(delta('f', 'draft'), 2), binding)
    assert.equal(r.content, 'draft')
  }
})

test('non-final turn completion phases disqualify a draft even on duplicate or late rows', async () => {
  const draft = line(start('f'), 1) + line(delta('f', 'work in progress'), 2)
  for (const phase of ['commentary', 'partial_answer', '']) {
    for (const seq of [3, 2, 1]) {
      const r = await fixture(draft + line(event('turn/completed', { phase }), seq))
      unrecoverable(r, /identity/i)
      assert.equal(r.identityAmbiguous, true)
    }
  }
})

test('drafts reject conflicting flat and nested scopes on deltas and terminal items', async () => {
  const draft = line(start('f')) + line(delta('f', 'draft'))
  for (const item of [{ turn: { id: 'older' } }, { threadId: 's', thread: { id: 'other' } },
    { turnId: 'older', turn: { id: 't' } }, { threadId: 'other', thread: { id: 's' } }]) {
    for (const e of [delta('f', 'foreign', { item }), event('turn/completed', { turn: { id: 't', items: [item] } })]) {
      const r = await fixture(draft + line(e), { threadId: 's', turnId: 't' })
      unrecoverable(r, /identity/i)
      assert.equal(r.identityAmbiguous, true)
    }
  }
})

test('suppressed item claims still constrain later starts and terminal items', async () => {
  const other = { id: 'f', type: 'agentMessage', phase: 'commentary' }
  const terminal = item => event('turn/completed', { turn: { id: 't', items: [item] } })
  const first = line(event('turn/started'), 1)
  const draft = line(start('f'), 2) + line(delta('f', 'draft'), 3)
  for (const early of [start('f', 'commentary'), start('f', null, 'reasoning'),
    event('item/completed', { item: { id: 'f', type: 'reasoning' } }), terminal(other)]) {
    for (const seq of [0, 1]) {
      const r = await fixture(first + line(early, seq) + draft)
      unrecoverable(r, /identity/i)
      assert.equal(r.identityAmbiguous, true)
    }
  }
  const r = await fixture(first + line(start('g'), 1) + draft + line(terminal({ ...other, id: 'g' }), 4))
  unrecoverable(r, /identity/i)
  assert.equal((await fixture(first + line(start('f'), 1) + draft)).content, 'draft')
})

test('legacy messages stay ineligible without obscuring an independent final draft', async () => {
  for (const phase of [null, undefined]) {
    const legacy = line(event('item/started', { item: { type: 'agentMessage', id: 'A', phase } })) +
      line(delta('A', 'legacy'))
    unrecoverable(await fixture(legacy), /final_answer/)
    const r = await fixture(legacy + line(start('B')) + line(delta('B', 'unfinished')))
    assert.equal(r.content, 'unfinished')
    assert.equal(r.identityAmbiguous, undefined)
  }
})

test('latest unfinished item wins, even with interleaved deltas and no sequence numbers', async () => {
  const events = [
    start('old'), delta('old', 'discard'), start('f'), start('done'), delta('done', 'discard'),
    event('item/completed', { item: { id: 'done', type: 'agentMessage', text: 'discard' } }),
    delta('f', 'ok', { deltaId: 'a' }), delta('f', 'ok', { deltaId: 'a' }),
    delta('old', 'discard'), ...['  ', '\n\n', '|---|'].flatMap(s => [delta('f', s), delta('f', s)]),
  ]
  const r = await fixture(events.map(e => line(e)).join(''))
  assert.equal(r.itemId, 'f')
  assert.equal(r.content, 'ok    \n\n\n\n|---||---|')
})

test('a replayed start cannot revive an item first seen at completion', async () => {
  const events = [
    event('item/completed', { item: { type: 'agentMessage', id: 'A', phase: 'final_answer', text: 'old' } }),
    start('B'), delta('B', 'draft in progress'), start('A'), delta('A', 'old'),
    event('turn/completed', { turn: { id: 't', status: 'interrupted' } }),
  ]
  const r = await fixture(events.map(line).join(''))
  assert.equal(r.itemId, 'B')
  assert.equal(r.content, 'draft in progress')
})

test('draft replay prefers event IDs and skips invalid aliases when finding a stable ID', async () => {
  const r = await fixture(
    line(start('f')) +
    line({ ...delta('f', 'a', { deltaId: 'other' }), eventId: 0 }) +
    line(delta('f', 'a', { id: 0 })) +
    line(delta('f', 'b', { eventId: '', deltaId: 'other' })) +
    line({ ...delta('f', 'b'), deltaId: 'other' }) +
    line(delta('f', 'c', { id: '1' })) + line(delta('f', 'c', { id: 1 })),
  )
  assert.equal(r.content, 'abcc')
})

test('host binding fences foreign starts and late text; only stable IDs suppress repeats', async () => {
  const foreign = { threadId: 'x' }
  const r = await fixture(
    line(event('turn/started', { turn: { id: 't' } }), 0) +
    line(start('f', 'final_answer', 'agentMessage', foreign), 1) +
    line(delta('f', 'foreign', foreign), 2) + line(start('f'), 3) +
    line({ ...delta('f', 'ok'), eventId: 42 }, 4) +
    line({ ...delta('f', 'ok'), eventId: 42 }, 5) +
    line(delta('f', 'ok'), 6) + line(event('turn/completed', { turn: { id: 't' } }), 7) +
    line(delta('f', 'late'), 8),
    { threadId: 's', turnId: 't' },
  )
  assert.equal(r.content, 'okok')
  assert.equal(r.identityAmbiguous, undefined)
  assert.equal(r.outOfOrderDetected, true)
  assert.equal(r.gapsDetected, undefined)
})

test('missing, unsafe, ambiguous and non-final logs explain why no draft is available', async () => {
  unrecoverable(await fixture(), /missing/i)
  unrecoverable(await fixture('{broken'), /corrupt|truncated/i)
  unrecoverable(await fixture(line(start('r', null, 'reasoning')) +
    line(start('c', null, 'commandExecution'))), /final_answer/)
  for (const body of [
    line(delta('f', 'unknown')),
    ...[delta('f', 'foreign', { threadId: 'other' }), delta('f', 'foreign', { turnId: 'other' }),
      delta('missing', 'unknown', { phase: 'final_answer' }), delta('f', 'comment', { phase: 'commentary' })]
      .map(e => line(start('f')) + line(delta('f', 'draft')) + line(e)),
    line(start('f', null)) + line(delta('f', 'conflict', { phase: 'final_answer' })),
    line(start('f')) + line(delta('f', 'conflict', { phase: null })),
    line(start('f')) + line(delta('f', 'unknown', { turnId: undefined })),
    line(start('f')) + line(start('f', 'commentary')) + line(delta('f', 'conflict')),
    line(start('f')) + line(delta('f', 'one')) +
      line(start('g', 'final_answer', 'agentMessage', { threadId: 'other' })) +
      line(delta('g', 'two', { threadId: 'other' })),
  ]) {
    const r = await fixture(body)
    unrecoverable(r, /identity/i)
    assert.equal(r.identityAmbiguous, true)
  }
  const folder = mkdtempSync(join(root, 'link-'))
  symlinkSync('answer', join(folder, 'events'))
  writeFileSync(join(folder, 'answer'), line(start('f')) + line(delta('f', 'secret')))
  unrecoverable(await readPartial({ folder, cursor: 0, tokens: 10 }), /unreadable/i)
})

test('byte cap and cancellation apply before and during replay', { timeout: 5000 }, async () => {
  const body = line(start('f')) + line(delta('f', '中文🙂'))
  const capped = await fixture(body, { maxBytes: Buffer.byteLength(body) - 1 })
  unrecoverable(capped, /limit/i)
  assert.equal(capped.truncated, true)
  assert.equal((await fixture(body, { maxBytes: Buffer.byteLength(body) })).content, '中文🙂')
  await assert.rejects(fixture(body, { signal: AbortSignal.abort() }), { name: 'AbortError' })
  const ctrl = new AbortController()
  const pending = fixture(body.repeat(20000), { signal: ctrl.signal })
  setTimeout(() => ctrl.abort(), 10)
  await assert.rejects(pending, { name: 'AbortError' })
})

async function connect(t) {
  const daemon = spawn(process.execPath, ['dist/daemon.js'])
  let errors = ''
  daemon.stderr.on('data', chunk => { errors += chunk })
  t.after(async () => {
    if (daemon.kill()) await once(daemon, 'exit')
  })
  const ready = await Promise.race([
    once(daemon.stdout, 'data').then(() => true), once(daemon, 'close').then(() => false),
  ])
  if (!ready) {
    // Socket-restricted runners can still exercise the daemon's actual dispatcher and workers.
    assert.match(errors, /listen EPERM/)
    t.diagnostic('Unix sockets unavailable, using the scheduler message port')
    const worker = new Worker(resolve('dist/scheduler.js'), { workerData: { version: 2 } })
    t.after(() => worker.terminate())
    assert.ok((await once(worker, 'message'))[0].ready)
    return async args => {
      worker.postMessage({ op: 'read', args, id: 'r' })
      const [reply] = await once(worker, 'message')
      assert.ifError(reply.error)
      return reply.value
    }
  }
  const cli = new Client({ name: 'partial-test', version: '1' })
  t.after(() => cli.close())
  await cli.connect(new StdioClientTransport({ command: process.execPath, args: [resolve('dist/mcp.js')], env: process.env }))
  const { tools } = await cli.listTools()
  assert.equal(tools.length, 5)
  assert.ok(tools.find(x => x.name === 'omen_read').inputSchema.properties.part.enum.includes('partial'))
  return async args => {
    if (args.task) return JSON.parse(execFileSync(process.execPath, ['dist/cli.js', 'read', args.ref,
      '--task', args.task, '--part', args.part]))
    const response = await cli.callTool({ name: 'omen_read', arguments: args })
    assert.ok(!response.isError, response.content[0].text)
    return JSON.parse(response.content[0].text)
  }
}

test('MCP pages all 40,013 characters and leaves historical and reconcile attempts intact',
  { timeout: 60000 }, async (t) => {
    const cfg = initial()
    cfg.money = { daily: 5000, perRun: 1000, perTask: 1000, maxUpgradeRatio: 2 }
    cfg.repos.r = { path: root, network: false, write: false, sources: ['x'] }
    cfg.sources.x = endpoint.parse({
      engine: 'codex', provider: 'demo', model: 'mock', pool: 'sol', tier: 3,
      caps: ['read', 'code'], enabled: true, groups: ['test'],
      pricing: { reserve: 500, input: 1000000, output: 1000000, version: 'v1' },
    })
    save(init(), cfg)
    const db = new Store(join(privateDir(state), 'omen.db'))
    t.after(() => db.db.close())
    const router = new Router(cfg)
    const { task, run } = db.submit(requests.run.parse({ key: 'k', repo: 'r', goal: 'read', model: 'x' }), router)
    const admit = () => db.admit(
      [{ task, work: { writer: false, path: root, identity: 'a', kind: 'reader' } }],
      router, new Admission(cfg.admission, [], 32768),
    )[0]
    const old = admit()
    const folder = privateDir(dir(old.attempt))
    const frames = [start('c', 'commentary'), start('r', null, 'reasoning'), start('f')]
    const pieces = Array.from({ length: 13349 }, (_, i) =>
      i < 21 ? ['\n', 'ok', '|'][i % 3] : i === 21 ? '🙂中x' : 'abc')
    for (const piece of pieces) {
      if (frames.length % 100 === 3) frames.push(
        event('mcpServer/startupStatus/updated', { status: 'ready' }),
        event('item/reasoning/textDelta', { itemId: 'r', delta: 'private' }),
        delta('c', 'private'), event('item/commandExecution/outputDelta', { delta: 'private' }),
      )
      frames.push(delta('f', piece))
    }
    frames.push(event('turn/completed', { turn: { id: 't', status: 'interrupted' } }))
    const body = frames.map((e, i) => line(e, i + 1)).join('')
    writeFileSync(join(folder, 'events'), body)
    writeFileSync(join(folder, 'answer'), 'original')
    const out = {
      answer: '', fault: 'task', stopReason: 'deadline_exceeded', turnCompleted: true, measuredMicroUsd: 12,
    }
    writeFileSync(join(folder, 'result'), JSON.stringify(out))
    assert.ok(db.finish(old, out, cfg))
    assert.equal(db.task(task).phase, 'failed')
    db.control({ op: 'retry', target: run, epoch: 1, key: 'retry' })
    const current = admit()
    const latest = privateDir(dir(current.attempt))
    const foreign = { turnId: 'foreign' }
    writeFileSync(join(latest, 'events'),
      line(start('f', 'final_answer', 'agentMessage', foreign)) + line(delta('f', 'secret', foreign)) +
      line(start('f')) + line(delta('f', 'current')))
    const binding = db.exec('UPDATE host_attempts SET session=?,turn=? WHERE attempt=?', 's', 't', current.attempt)
    assert.equal(binding.changes, 1)
    assert.ok(db.finish(current, { ...out, stopReason: 'engine_interrupted', uncertain: true }, cfg))
    assert.equal(db.task(task).phase, 'reconcile')

    const read = await connect(t)
    const snapshot = () => ['tasks', 'funds', 'attempts', 'charges', 'events'].map(table => db.rows('SELECT * FROM ' + table))
    assert.equal(db.row('SELECT spent FROM funds WHERE k=?', 'usd:task:' + task).spent, 24)
    const before = snapshot()
    let cursor = 0, text = ''
    do {
      const r = await read({ ref: old.attempt, part: 'partial', cursor, tokens: 1200 })
      assert.equal(r.incomplete, true)
      assert.equal(r.verified, false)
      assert.equal(r.recoverable, true)
      assert.equal(r.source, 'events')
      for (const flag of ['identityAmbiguous', 'truncated', 'gapsDetected', 'outOfOrderDetected'])
        assert.equal(r[flag], undefined, flag)
      assert.equal(r.stopReason, 'deadline_exceeded')
      assert.equal(r.recoverableChars, 40013)
      assert.ok(r.content.length && encode(r.content).length <= 1200)
      text += r.content
      cursor = r.next
      assert.equal(cursor, text.length === 40013 ? null : text.length)
    } while (cursor !== null)
    assert.equal(text, pieces.join(''))
    const r = await read({ ref: run, task: db.task(task).node.id, part: 'partial' })
    assert.equal(r.content, 'current')
    assert.equal(r.stopReason, 'engine_interrupted')
    assert.equal(r.identityAmbiguous, undefined)
    assert.equal((await read({ ref: old.attempt, part: 'answer' })).content, 'original')
    assert.deepEqual(snapshot(), before)
    assert.equal(readFileSync(join(folder, 'answer'), 'utf8'), 'original')
    assert.equal(readFileSync(join(folder, 'events'), 'utf8'), body)
    assert.ok(!existsSync(join(latest, 'answer')))
    for (const path of [folder, latest]) assert.ok(!existsSync(join(path, 'native-session')))
  })
