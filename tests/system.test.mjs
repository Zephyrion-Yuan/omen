import { test } from 'node:test'
import { execFileSync, spawn } from 'node:child_process'
import { createConnection } from 'node:net'
import { once } from 'node:events'
import {
  mkdtempSync,
  mkdirSync,
  renameSync,
  writeFileSync,
  rmSync,
  readFileSync,
  existsSync,
  copyFileSync,
  chmodSync,
} from 'node:fs'
import { join, resolve } from 'node:path'
import { tmpdir } from 'node:os'
import { setTimeout as sleep } from 'node:timers/promises'
import assert from 'node:assert/strict'
import { Client as Mcp } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
const root = mkdtempSync(join(tmpdir(), 'omn-'))
const env = {
  ...process.env,
  http_proxy: 'http://127.0.0.1:1',
  HTTPS_PROXY: 'http://127.0.0.1:2',
  all_proxy: 'socks5://127.0.0.1:3',
  no_proxy: 'local.test',
  NO_PROXY: 'example.test',
  OMEN_HOST_SENTINEL: 'hidden',
  XDG_CONFIG_HOME: join(root, 'cfg'),
  XDG_STATE_HOME: join(root, 'state'),
  PATH: root + ':' + process.env.PATH,
}
const repo = join(root, 'repo')
const state = join(root, 'state/omen')
const cli = (...args) =>
  execFileSync(process.execPath, ['dist/cli.js', ...args], { env, encoding: 'utf8' })
async function until(pred) {
  for (let i = 0; i < 200; i++) {
    if (await pred()) return
    await sleep(50)
  }
  throw Error('Timed out waiting for test signal')
}
test(
  'MCP over stdio, DB worker, daemon restart and native Linux fences',
  { timeout: 60000 },
  async (t) => {
    let worker, client
    t.after(async () => {
      await client?.close()
      if (worker?.exitCode === null && worker?.signalCode === null) worker.kill()
      if (!process.env.OMEN_KEEP_TEST) rmSync(root, { recursive: true, force: true })
      else console.log(root)
    })
    mkdirSync(repo)
    writeFileSync(join(repo, 'source'), 'source')
    const git = (...a) => execFileSync('git', ['-C', repo, ...a], { env, stdio: 'ignore' })
    git('init')
    git('add', 'source')
    git('-c', 'user.name=Tester', '-c', 'user.email=demo@example.org', 'commit', '-m', 'fixture')
    copyFileSync('tests/fixtures/agy', join(root, 'agy'))
    chmodSync(join(root, 'agy'), 0o700)
    copyFileSync('tests/fixtures/codex', join(root, 'codex'))
    chmodSync(join(root, 'codex'), 0o700)
    copyFileSync('tests/fixtures/gemini-run-mcp', join(root, 'gemini-run-mcp'))
    chmodSync(join(root, 'gemini-run-mcp'), 0o700)
    writeFileSync(
      join(root, 'opencode'),
      `#!/usr/bin/env node
      if(process.argv.slice(2).join(' ')!=='auth list --standalone --format json')process.exit(2)
      if(Object.keys(process.env).some(k=>/^(http|https|all|no)_proxy$/i.test(k)))process.exit(2)
      console.log(JSON.stringify([{id:'fixture-provider'}]))
    `,
      { mode: 0o700 },
    )
    cli('init', '--offline', '--no-service')
    const c = JSON.parse(cli('models', 'list'))
    delete c.rev
    const src = (model, priority) => ({
      engine: 'agy',
      provider: model,
      model,
      groups: [model],
      pool: 'sol',
      caps: ['code', 'read'],
      enabled: true,
      priority,
      tier: 3,
    })
    c.sources = { first: src('one', 1), second: { ...src('two', 2), engine: 'codex' } }
    c.repos.demo = {
      path: repo,
      sources: ['first', 'second'],
      network: false,
      warmMs: 5000,
      write: true,
      verify: ['/usr/bin/grep', '-q', 'continued', 'untracked'],
    }
    c.repos.shared = {
      ...c.repos.demo,
      network: true,
      accountScope: 'shared',
      sources: ['second'],
      verify: [
        'sh',
        '-c',
        '! env | grep -iE "^(all|http|https|no)_proxy=" && grep -q verified OmenTest',
      ],
    }
    const additional = join(root, 'other')
    mkdirSync(additional)
    c.repos.additional = { ...c.repos.shared, path: additional }
    const plain = join(root, 'plain')
    mkdirSync(plain)
    writeFileSync(join(plain, 'source'), 'original\n')
    writeFileSync(join(plain, 'obsolete'), 'obsolete\n')
    c.repos.plain = {
      ...c.repos.demo,
      path: plain,
      sources: ['second'],
      verify: ['@integrity'],
      warmMs: 0,
    }
    c.repos.unavailable = { ...c.repos.plain, toolDirs: [plain] }
    c.repos.private = { ...c.repos.shared, accountScope: 'isolated' }
    c.repos.online = { ...c.repos.demo, network: true, write: false, verify: [], warmMs: 0 }
    for (const pool of ['sol', 'astra', 'terra']) {
      c.sources[pool] = {
        ...src(pool, 1),
        engine: 'codex',
        tier: pool === 'astra' ? 4 : 3,
        pool,
        caps: ['audit', 'read', 'code'],
        limit: 2,
      }
    }
    c.repos.alpha = {
      ...c.repos.shared,
      write: false,
      verify: [],
      sources: ['sol', 'astra', 'terra'],
      warmMs: 0,
    }
    c.repos.beta = { ...c.repos.alpha, path: additional }
    writeFileSync(join(root, 'cfg/omen/models.jsonc'), JSON.stringify(c))
    async function start() {
      worker = spawn(process.execPath, ['dist/daemon.js'], {
        env,
        stdio: ['ignore', 'pipe', 'inherit'],
      })
      await Promise.race([
        once(worker.stdout, 'data'),
        once(worker, 'exit').then(() => {
          throw Error('Early daemon exit')
        }),
      ])
    }
    await start()
    const ordinary = createConnection(join(state, 'omend.sock'))
    const data = once(ordinary, 'data')
    ordinary.write(
      JSON.stringify({
        op: 'receipt',
        id: 'one',
        admin: true,
        args: { ref: 'nonexistent', amount: 0 },
      }) + '\n',
    )
    const [frame] = await data
    assert.match(JSON.parse(frame.toString()).error, /Local operator required/)
    ordinary.end()
    client = new Mcp({ name: 'test', version: '1' })
    await client.connect(
      new StdioClientTransport({ command: process.execPath, args: [resolve('dist/mcp.js')], env }),
    )
    const advertised = (await client.listTools()).tools
    assert.equal(advertised.length, 5)
    assert.deepEqual(
      advertised
        .filter((x) => x.annotations?.readOnlyHint)
        .map((x) => x.name)
        .sort(),
      ['omen_read', 'omen_wait'],
    )
    const call = async (op, args) => {
      const result = await client.callTool({ name: 'omen_' + op, arguments: args })
      assert.ok(!result.isError, result.content[0].text)
      return JSON.parse(result.content[0].text)
    }
    const roster = await call('roster', { op: 'list' })
    assert.equal(roster.sources, 5)
    assert.equal(roster.repos.find((x) => x.repo === 'online').access, 'ro')
    assert.ok(!JSON.stringify(roster.repos).includes(repo))
    for (const [name, code] of [
      ['other', 'REPO_NOT_REGISTERED'],
      ['online', 'REPO_READ_ONLY'],
    ]) {
      const request = await client.callTool({
        name: 'omen_run',
        arguments: { key: 'grant-check', repo: name, access: 'rw', goal: 'test' },
      })
      assert.ok(request.isError)
      assert.match(request.content[0].text, new RegExp(code))
    }
    assert.equal((await call('wait', {})).runs.length, 0)
    const priorGrant = JSON.parse(
      cli('repo', 'sample', repo, 'first', '--network', '--isolated'),
    ).grant
    assert.equal((await call('roster', { op: 'check', repo: 'sample' })).access, 'ro')
    const upgraded = JSON.parse(cli('repo', 'sample', '--write')).grant
    assert.deepEqual(upgraded, {
      ...priorGrant,
      write: true,
      verify: [],
    })
    const check = await call('roster', { op: 'check', repo: 'sample', access: 'rw' })
    assert.equal(check.access, 'rw')
    assert.deepEqual(check.sources, ['first'])
    assert.deepEqual(check.facts.verify, ['git', 'diff', '--check', 'HEAD'])
    assert.equal((await call('wait', {})).runs.length, 0)
    if (!process.env.OMEN_SYSTEM_TEST) {
      const changed = await call('roster', { op: 'chain', role: 'core_coder', chain: ['sol'] })
      assert.deepEqual(changed.chain, ['sol'])
      assert.deepEqual((await call('roster', { op: 'resolve', role: 'core_coder' })).chain, ['sol'])
      const rejected = await client.callTool({
        name: 'omen_run',
        arguments: { key: 'bad', repo: 'other', goal: 'test' },
      })
      assert.ok(rejected.isError)
      await client.close()
      return
    }
    const sharedPath = JSON.parse(cli('auth', 'path', 'codex')).home
    assert.equal(sharedPath, JSON.parse(cli('auth', 'path', 'shared', 'second')).home)
    assert.equal(sharedPath, JSON.parse(cli('auth', 'path', 'additional', 'second')).home)
    assert.notEqual(sharedPath, JSON.parse(cli('auth', 'path', 'private', 'second')).home)
    assert.equal(JSON.parse(cli('auth', 'login', 'codex')).login, 'completed')
    assert.equal(readFileSync(join(sharedPath, '.codex/config.toml'), 'utf8'), 'authorized')
    assert.equal(JSON.parse(cli('auth', 'status', 'codex')).state, 'signed_in')
    assert.equal(JSON.parse(cli('auth', 'status', 'private', 'second')).state, 'signed_out')
    assert.deepEqual(JSON.parse(readFileSync(join(sharedPath, 'env-test'), 'utf8')), {
      online: true,
      bypass: true,
      any: true,
      term: 'dumb',
      tty: false,
    })
    const authCooling = () => JSON.parse(cli('usage')).cooldowns.some((h) => h.fault === 'auth')
    const expired = await call('run', {
      key: 'expired',
      repo: 'online',
      role: 'core_coder',
      goal: 'simulate expired login',
      waitMs: 10000,
    })
    assert.equal(expired.state, 'succeeded', JSON.stringify(expired))
    assert.ok(authCooling(), 'failed Agy login must enter cooldown before reauthorization')

    const unverified = JSON.parse(
      execFileSync(process.execPath, ['dist/cli.js', 'auth', 'login', 'agy'], {
        env: { ...env, no_proxy: 'fail.test' },
        encoding: 'utf8',
      }),
    )
    assert.equal(unverified.projectedStatus, 'unverified')
    assert.equal(unverified.notified, false)
    assert.ok(authCooling(), 'network failures must not clear an auth cooldown')

    const agyLogin = JSON.parse(cli('auth', 'login', 'agy'))
    assert.equal(agyLogin.projectedStatus, 'signed_in')
    assert.equal(agyLogin.notified, true)
    assert.ok(!authCooling(), 'daemon did not clear the Agy cooldown')
    const agyHome = JSON.parse(cli('auth', 'path', 'agy')).home
    const primary = join(agyHome, '.gemini/config/config.json')
    const before = readFileSync(primary, 'utf8')
    assert.equal(JSON.parse(cli('auth', 'status', 'agy')).state, 'signed_in')
    assert.equal(JSON.parse(cli('auth', 'status', 'online', 'first')).state, 'signed_in')
    assert.equal(JSON.parse(cli('auth', 'status', 'agy', '--offline')).state, 'unverified')
    assert.equal(
      JSON.parse(cli('auth', 'status', '--offline', 'online', 'first')).state,
      'unverified',
    )
    for (const offline of [false, true]) {
      const text = cli('auth', 'status', ...(offline ? ['--offline'] : []))
      assert.doesNotMatch(text, /fixture output must not leak/)
      const states = Object.fromEntries(JSON.parse(text).map((x) => [x.engine, x.state]))
      assert.deepEqual(states, {
        codex: 'signed_in',
        opencode: 'configured',
        agy: offline ? 'unverified' : 'signed_in',
        gemini: 'signed_out',
      })
    }
    assert.equal(readFileSync(primary, 'utf8'), before, 'status must not modify the login template')
    const agySeed = JSON.parse(
      cli(
        'run',
        JSON.stringify({
          repo: 'demo',
          role: 'core_coder',
          key: 'agy1',
          goal: 'agy checkpoint initial',
        }),
      ),
    )
    const agyWait = (run) =>
      JSON.parse(cli('wait', JSON.stringify({ run, mode: 'all', ms: 10000 })))
    assert.equal(agyWait(agySeed.run).state, 'succeeded')
    const agyNext = JSON.parse(
      cli(
        'run',
        JSON.stringify({
          repo: 'demo',
          role: 'core_coder',
          key: 'agy2',
          goal: 'agy checkpoint resume',
          resume: agySeed.task,
        }),
      ),
    )
    assert.equal(agyWait(agyNext.run).state, 'succeeded')
    const acp = await call('run', {
      key: 'acp-pair',
      repo: 'demo',
      model: 'first',
      goal: 'acp-parallel',
      nodes: ['left', 'right'].map((id) => ({ id, goal: 'read', role: 'core_coder' })),
      waitMs: 10000,
    })
    assert.equal(acp.state, 'succeeded', JSON.stringify(acp))
    const [leftPid, leftId] = acp.results.left.split(' ')
    const [rightPid, rightId] = acp.results.right.split(' ')
    assert.equal(leftPid, rightPid, 'both readers reached the barrier in one ACP process')
    assert.notEqual(leftId, rightId)
    // Submit the slow run first. A separate connection and a second model
    // round must not be necessary to discover the later, fast result.
    const slowRun = await call('run', {
      key: 'wait-slow', repo: 'demo', model: 'first', goal: 'slow',
    })
    const fastRun = await call('run', {
      key: 'wait-fast', repo: 'demo', model: 'first', goal: 'fast',
    })
    const fastPage = await call('wait', { runs: [slowRun.run, fastRun.run], ms: 10000 })
    assert.deepEqual(fastPage.ready.map((r) => r.run), [fastRun.run])
    assert.equal(fastPage.ready[0].summary, 'done one')
    assert.deepEqual(fastPage.next.runs, [slowRun.run])
    const slowPage = await call('wait', fastPage.next)
    assert.deepEqual(slowPage.ready.map((r) => r.run), [slowRun.run])
    assert.equal(slowPage.complete, true)
    const req = { key: 'once', repo: 'demo', role: 'core_coder', goal: 'slow' }
    const countBefore = (await call('wait', {})).runs.length
    assert.equal((await call('wait', { key: req.key })).state, 'not_found')
    const session = await call('run', req)
    assert.equal((await call('wait', { key: req.key })).run, session.run)
    assert.equal((await call('wait', {})).runs.length, countBefore + 1)
    assert.equal((await call('run', req)).run, session.run)
    const wait = (run) => JSON.parse(cli('wait', JSON.stringify({ run, mode: 'all', ms: 12000 })))
    let first
    await until(async () => {
      // An immediate snapshot can still be queued with no attempt reference.
      first = (await call('wait', { run: session.run })).pending[0]?.ref
      return first && existsSync(join(state, 'runs', first, 'events'))
    })
    const update = (fn) => {
      const cfg = JSON.parse(cli('models', 'list'))
      delete cfg.rev
      fn(cfg)
      const config = join(root, 'cfg/omen/models.jsonc')
      writeFileSync(config + '.next', JSON.stringify(cfg), { mode: 0o600 })
      renameSync(config + '.next', config)
    }
    update((cfg) => {
      cfg.sources.first.limit = 6
      cfg.sources.first.priority = 0
      cfg.repos.demo.warmMs = 9000
    })
    await sleep(230)
    assert.ok(
      !existsSync(join(state, 'runs', first, 'stop')),
      'route change stopped a running task',
    )
    const done = once(worker, 'exit')
    worker.kill('SIGKILL')
    await done
    await client.close()
    await start()
    const obs = wait(session.run)
    assert.equal(obs.state, 'succeeded', JSON.stringify(obs))
    assert.equal(obs.ready[0].summary, 'done one')
    assert.equal(existsSync(join(repo, 'should-not-exist')), false)
    const write = JSON.parse(
      cli('run', JSON.stringify({ ...req, key: 'writer', access: 'rw', goal: 'write fixture' })),
    )
    const outcome = wait(write.run)
    assert.equal(outcome.state, 'succeeded', JSON.stringify(outcome))
    assert.equal(outcome.ready[0].summary, 'done two')
    assert.equal(
      readFileSync(join(state, 'worktrees', write.task, 'untracked'), 'utf8'),
      'continued',
    )
    assert.equal(existsSync(join(repo, 'untracked')), false)
    const v = JSON.parse(
      cli(
        'control',
        JSON.stringify({ key: 'accept', op: 'accept', target: write.run, epoch: write.epoch }),
      ),
    )
    assert.equal(v.op, 'accept')
    const inline = JSON.parse(
      cli('run', JSON.stringify({ ...req, key: 'inline', goal: 'check offline', waitMs: 10000 })),
    )
    assert.match(inline.results.main, /^channel /)
    const warmBefore = JSON.parse(cli('usage')).metrics.warm
    const again = JSON.parse(
      cli('run', JSON.stringify({ ...req, key: 'hot', goal: 'second read', waitMs: 10000 })),
    )
    const [_, firstChannel, firstThread] = inline.results.main.split(' ')
    const [, secondChannel, secondThread] = again.results.main.split(' ')
    assert.equal(firstChannel, secondChannel, 'must reuse a native process')
    assert.notEqual(firstThread, secondThread, 'fresh tasks must start fresh threads')
    const read = JSON.parse(cli('read', JSON.stringify({ ref: inline.run, task: 'main' })))
    assert.equal(read.content, inline.results.main)
    const usage = JSON.parse(cli('usage'))
    assert.equal(usage.metrics.warm, warmBefore + 1)
    const nativeRun = JSON.parse(
      cli(
        'run',
        JSON.stringify({
          ...req,
          repo: 'shared',
          key: 'native-test',
          goal: 'native fixture',
          access: 'rw',
          waitMs: 12000,
        }),
      ),
    )
    assert.equal(nativeRun.state, 'succeeded', JSON.stringify(nativeRun))
    assert.equal(nativeRun.results.main, 'native done')
    assert.equal(existsSync(join(repo, 'OmenTest')), false)
    const ck = JSON.parse(
      cli('read', JSON.stringify({ ref: write.run, task: 'main', part: 'result' })),
    )
    assert.deepEqual(JSON.parse(ck.content).changes, ['untracked'])
    const launch = (key, repo, goal, role = 'core_coder', extra = {}) =>
      JSON.parse(cli('run', JSON.stringify({ key, repo, role, goal, ...extra })))
    const jobs = [
      launch('a1', 'alpha', 'shared barrier'),
      launch('a2', 'alpha', 'shared barrier', 'strict_auditor'),
      launch('a3', 'alpha', 'shared barrier', 'quick_runner'),
      launch('b1', 'beta', 'shared barrier'),
    ]
    const paths = jobs.map((j) => {
      const snap = JSON.parse(cli('wait', JSON.stringify({ run: j.run })))
      const ref = snap.pending[0]?.ref || snap.ready[0]?.ref
      assert.ok(ref, JSON.stringify(snap))
      return join(state, 'runs', ref)
    })
    await until(() =>
      paths.every(
        (p) =>
          existsSync(join(p, 'events')) &&
          readFileSync(join(p, 'events'), 'utf8').includes('fixture_barrier'),
      ),
    )
    assert.ok(paths.every((p) => !existsSync(join(p, 'result'))))
    const probe = execFileSync(
      process.execPath,
      [
        '--input-type=module',
        '-e',
        `import {probeProfile} from './dist/quota.js';import {load} from './dist/registry.js'; const {cfg}=load();const [q]=await probeProfile(cfg.repos.alpha,[{...cfg.sources.sol,quota:'native',quotaBucket:'proxy'}]); console.log(q.remaining)`,
      ],
      { encoding: 'utf8', env },
    )
    assert.equal(probe.trim(), '90')
    assert.equal(JSON.parse(cli('auth', 'refresh', 'codex')).refresh, 'completed')
    assert.ok(
      paths.every((p) => !existsSync(join(p, 'result'))),
      'probe and refresh must finish before the workers',
    )
    for (const j of jobs) assert.equal(wait(j.run).state, 'succeeded')
    const reports = paths.map((p) => JSON.parse(readFileSync(join(p, 'answer'), 'utf8')))
    assert.deepEqual(
      reports.map((r) => r.model),
      ['sol', 'astra', 'terra', 'sol'],
    )
    assert.equal(new Set(reports.map((r) => r.instance)).size, 4)
    assert.ok(reports.every((r) => r.owned))
    const overlap =
      Math.min(...reports.map((r) => r.ended)) - Math.max(...reports.map((r) => r.started))
    assert.ok(overlap > 0)
    console.log('Four overlapping native fixture processes, overlap ms', overlap)
    assert.equal(
      readFileSync(join(sharedPath, '.codex/config.toml'), 'utf8'),
      'new login generation',
    )
    assert.ok(!existsSync(join(state, 'projection')))
    const seed = launch('persist', 'alpha', 'session seed')
    const record = wait(seed.run)
    assert.equal(record.state, 'succeeded')
    // Async session archiving runs off the critical path; immediate resume waits cleanly for it.
    const next = launch('resume', 'alpha', 'session continue', 'core_coder', { resume: seed.task })
    const restored = wait(next.run)
    assert.equal(restored.state, 'succeeded', JSON.stringify(restored))
    assert.ok(existsSync(join(state, 'runs', record.ready[0].ref, 'native-session')))
    assert.notEqual(restored.ready[0].summary.split(' ')[1], record.ready[0].summary.split(' ')[1])
    assert.equal(restored.ready[0].summary.split(' ')[2], record.ready[0].summary.split(' ')[2])
    const unavailable = JSON.parse(
      cli(
        'run',
        JSON.stringify({
          ...req,
          key: 'prepare',
          repo: 'unavailable',
          goal: 'unstarted',
          access: 'rw',
        }),
      ),
    )
    const failed = wait(unavailable.run)
    assert.equal(failed.state, 'failed', JSON.stringify(failed))
    assert.match(JSON.stringify(failed), /PREPARE_FAILED/)
    const noise = JSON.parse(
      cli(
        'run',
        JSON.stringify({
          ...req,
          repo: 'plain',
          key: 'stderr',
          goal: 'stderr noise',
          waitMs: 12000,
        }),
      ),
    )
    assert.equal(noise.state, 'succeeded')
    const copy = JSON.parse(
      cli(
        'run',
        JSON.stringify({ ...req, repo: 'plain', key: 'copy', goal: 'copy:rewrite', access: 'rw' }),
      ),
    )
    const view = wait(copy.run)
    assert.equal(view.state, 'succeeded', JSON.stringify(view))
    const changeList = JSON.parse(
      JSON.parse(cli('read', JSON.stringify({ ref: view.ready[0].ref, part: 'changes' }))).content,
    )
    assert.deepEqual(
      changeList.map((x) => x.path),
      ['obsolete', 'source', 'sub/new.txt'],
    )
    const patch = JSON.parse(
      cli('read', JSON.stringify({ ref: view.ready[0].ref, part: 'diff' })),
    ).content
    assert.match(patch, /\+revised/)
    assert.match(patch, /-obsolete/)
    assert.match(patch, /\+added/)
    assert.equal(readFileSync(join(plain, 'source'), 'utf8'), 'original\n')
    writeFileSync(join(plain, 'source'), 'conflict')
    assert.throws(() => cli('apply', copy.task), /Source changed/)
    assert.equal(readFileSync(join(plain, 'source'), 'utf8'), 'conflict')
    assert.ok(existsSync(join(plain, 'obsolete')))
    writeFileSync(join(plain, 'source'), 'original\n')
    assert.deepEqual(JSON.parse(cli('apply', copy.task)).applied, [
      'obsolete',
      'source',
      'sub/new.txt',
    ])
    assert.equal(readFileSync(join(plain, 'source'), 'utf8'), 'revised\n')
    assert.equal(readFileSync(join(plain, 'sub/new.txt'), 'utf8'), 'added\n')
    assert.equal(existsSync(join(plain, 'obsolete')), false)
    assert.throws(() => cli('apply', copy.task), /Already applied/)
    const multi = JSON.parse(
      cli(
        'run',
        JSON.stringify({
          ...req,
          key: 'two-copies',
          repo: 'plain',
          goal: 'isolated workers',
          access: 'rw',
          nodes: ['left', 'right'].map((id) => ({
            id,
            goal: 'isolated workers',
            role: 'core_coder',
            access: 'rw',
          })),
        }),
      ),
    )
    const both = wait(multi.run)
    assert.equal(both.state, 'succeeded', JSON.stringify(both))
    assert.equal(both.ready.length, 2)
    // Exercise the real scheduler, supervisor, bwrap, and synthetic native provider.
    update((cfg) => {
      cfg.admission.hostReserveMiB = 1048576
      for (const [i, key] of ['fast/m', 'fallback/m'].entries())
        cfg.sources[key] = {
          ...cfg.sources.second,
          provider: key.split('/')[0],
          model: key.split('/')[0],
          pool: 'flash',
          tier: 1,
          caps: ['read'],
          groups: ['common'],
          priority: i * 10,
        }
      cfg.repos.scale = {
        ...cfg.repos.shared,
        sources: ['fast/m', 'fallback/m'],
        warmMs: 0,
        verify: ['true'],
      }
    })
    const many = launch('many', 'scale', 'batch', 'core_coder', {
      model: 'flash',
      nodes: Array.from({ length: 128 }, (_, i) => ({
        id: 'step' + i,
        goal: 'inspect',
        role: 'core_coder',
        model: i % 2 ? 'flash' : 'fast/m',
      })),
    })
    const waiting = JSON.parse(cli('wait', JSON.stringify({ run: many.run })))
    assert.equal(waiting.pending.length, 128)
    assert.ok(waiting.pending.every((t) => t.state === 'queued' && !t.ref))
    cli(
      'control',
      JSON.stringify({ key: 'abort-many', op: 'cancel', target: many.run, epoch: many.epoch }),
    )
    const gated = launch('gate', 'scale', 'check capacity', 'core_coder', {
      access: 'rw',
      model: 'fast/m',
    })
    await sleep(350)
    const status = JSON.parse(cli('wait', JSON.stringify({ run: gated.run })))
    assert.equal(status.pending[0].state, 'queued', JSON.stringify(status))
    assert.ok(!existsSync(join(state, 'worktrees', gated.task)))
    update((cfg) => {
      cfg.admission.hostReserveMiB = 4096
      cfg.admission.maxColdStarts = 1
    })
    // Restoring the memory budget traverses two 5s pressure holds before the Writer starts.
    const resumedGate = JSON.parse(
      cli('wait', JSON.stringify({ run: gated.run, mode: 'all', ms: 20000 })),
    )
    assert.equal(resumedGate.state, 'succeeded', JSON.stringify(resumedGate))
    const getJob = (ref) => JSON.parse(readFileSync(join(state, 'runs', ref, 'job'), 'utf8'))
    assert.equal(getJob(resumedGate.ready[0].ref).source, 'fast/m')
    const overflow = launch('spill', 'scale', 'simulate 429', 'core_coder', { model: 'flash' })
    const spill = wait(overflow.run)
    assert.equal(spill.state, 'succeeded', JSON.stringify(spill))
    assert.equal(getJob(spill.ready[0].ref).source, 'fallback/m')
    const stats = JSON.parse(cli('usage'))
    assert.ok(
      stats.providerWindows.some(
        (x) => x.probing === 1 && x.width === 2 && x.until_ms > Date.now(),
      ),
    )
    const nextRun = launch('spill-again', 'scale', 'new attempt', 'core_coder', { model: 'flash' })
    const secondResult = wait(nextRun.run)
    assert.equal(getJob(secondResult.ready[0].ref).source, 'fallback/m')
    const uncertain=launch('lost-with-operation','scale','external event then exit','core_coder',{model:'fallback/m'})
    const review=wait(uncertain.run)
    assert.equal(review.state,'reconcile',JSON.stringify(review))
    const ops=readFileSync(join(state,'runs',review.ready[0].ref,'operations'),'utf8')
    assert.match(ops,/"possiblyExternal":true/)
    const tty = execFileSync(
      'script',
      ['-qec', process.execPath + ' dist/cli.js auth login codex', '/dev/null'],
      { env: { ...env, TERM: 'screen-256color' }, encoding: 'utf8', timeout: 5000 },
    )
    assert.match(tty, /TTY_OK/)
    const term = JSON.parse(readFileSync(join(sharedPath, 'env-test'), 'utf8'))
    assert.equal(term.tty, true)
    assert.equal(term.term, 'screen-256color')
  },
)
