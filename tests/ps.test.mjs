import test from 'node:test'
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { setTimeout as sleep } from 'node:timers/promises'

// P1-02: Never inherit an external forwarded OMEN_SOCKET in tests!
delete process.env.OMEN_SOCKET
const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-ps-test-')))
process.env.XDG_CONFIG_HOME = join(root, 'conf')
process.env.XDG_STATE_HOME = join(root, 'state')
process.on('exit', () => rmSync(root, { recursive: true, force: true }))

const { collectCallerMeta, sanitizeText, sliceSafeLength } = await import('../dist/caller.js')
const { VERSION } = await import('../dist/version.js')
const { formatPs, formatDuration, displayWidth, truncateWidth } = await import('../dist/ps-ui.js')
const { Store } = await import('../dist/storage/store.js')
const { Router, initial } = await import('../dist/registry.js')
const { Client } = await import('../dist/ipc.js')
const { atomic, conf, configPath, privateDir, state, adminSocket, socket } = await import(
  '../dist/paths.js'
)
const { config, requests, callerMeta, stripTerminalEscapes } = await import('../dist/types.js')
privateDir(state)
privateDir(conf)

function makeRepo(name) {
  const p = join(root, name)
  mkdirSync(p, { recursive: true })
  writeFileSync(join(p, 'README.md'), `# ${name}\n`)
  return p
}

function makeConfig(repoA, repoB, opts = {}) {
  const cfg = initial()
  if (opts.workerBudgetMiB !== undefined) cfg.admission.workerBudgetMiB = opts.workerBudgetMiB
  cfg.sources['codex/gpt-6.3-astra'] = {
    engine: 'codex',
    provider: 'codex',
    model: 'gpt-6.3-astra',
    pool: 'astra',
    enabled: true,
    tier: 4,
    caps: ['read', 'code', 'plan', 'reason', 'audit'],
    groups: ['codex'],
    priority: 10,
    limit: 16,
    cost: 1,
    account: 'default',
    quota: 'passive',
  }
  cfg.sources['agy/claude-opus-5-5-high'] = {
    engine: 'agy',
    provider: 'agy',
    model: 'claude-opus-5-5-high',
    pool: 'opus',
    enabled: true,
    tier: 4,
    caps: ['read', 'code', 'plan', 'reason', 'audit'],
    groups: ['agy'],
    priority: 10,
    limit: 8,
    cost: 1,
    account: 'default',
    quota: 'passive',
  }
  cfg.repos['repo-alpha'] = {
    path: repoA,
    write: true,
    network: true,
    web: false,
    warmMs: 30000,
    cacheVerification: false,
    sources: '*',
    accountScope: 'shared',
    toolDirs: [],
    deps: [],
    verify: [],
    egressHosts: [],
  }
  cfg.repos['repo-beta'] = {
    path: repoB,
    write: true,
    network: true,
    web: false,
    warmMs: 30000,
    cacheVerification: false,
    sources: '*',
    accountScope: 'shared',
    toolDirs: [],
    deps: [],
    verify: [],
    egressHosts: [],
  }
  return config.parse(cfg)
}

test('caller metadata collection: unified client/conversation detection, remote mode, and terminal escape stripping', () => {
  // 1. Explicit MCP clientInfo + matching env conversation
  const agyCaller = collectCallerMeta({
    via: 'mcp',
    client: 'antigravity-cli',
    clientVersion: '1.6.4',
    cwd: '/tmp/workspace-a',
    pid: 1001,
    ppid: 1000,
    env: {
      HERDR_PANE_ID: 'w0:p3',
      ANTIGRAVITY_CONVERSATION_ID: '0695f91c-8e9b-4941-b38b-f818241ae3b5',
    },
  })
  assert.equal(agyCaller.via, 'mcp')
  assert.equal(agyCaller.client, 'antigravity-cli')
  assert.equal(agyCaller.paneId, 'w0:p3')
  assert.equal(agyCaller.conversationId, '0695f91c-8e9b-4941-b38b-f818241ae3b5')
  assert.equal(agyCaller.remote, false)

  // 2. P2-06: Global CODEX_HOME alongside CLAUDE_SESSION_ID MUST resolve client='claude' with Claude session ID
  const claudeInCodexShell = collectCallerMeta({
    via: 'cli',
    cwd: '/tmp/ws',
    pid: 1002,
    ppid: 1001,
    env: {
      CODEX_HOME: '/custom/codex',
      CLAUDE_SESSION_ID: 'claude-sess-42',
    },
  })
  assert.equal(claudeInCodexShell.client, 'claude')
  assert.equal(claudeInCodexShell.conversationId, 'claude-sess-42')

  // Explicit MCP client 'claude-code' running inside an Agy shell MUST NOT attach Agy's conversation ID
  const claudeInAgyShell = collectCallerMeta({
    via: 'mcp',
    client: 'claude-code',
    cwd: '/tmp/ws',
    pid: 1003,
    ppid: 1002,
    env: {
      ANTIGRAVITY_CONVERSATION_ID: 'agy-parent-conv',
    },
  })
  assert.equal(claudeInAgyShell.client, 'claude-code')
  assert.equal(claudeInAgyShell.conversationId, undefined)

  // P2-03: Aliased explicit Agy client ('test-agy-session') matches Agy family only,
  // and unrecognized explicit MCP client ('custom-ide-mcp') MUST NOT inherit unrelated env conversation IDs!
  const agyAliasWithClaudeEnv = collectCallerMeta({
    via: 'mcp',
    client: 'test-agy-session',
    cwd: '/tmp/ws',
    pid: 1004,
    ppid: 1003,
    env: { CLAUDE_SESSION_ID: 'claude-unrelated-99' },
  })
  assert.equal(agyAliasWithClaudeEnv.client, 'test-agy-session')
  assert.equal(agyAliasWithClaudeEnv.conversationId, undefined)

  const agyAliasWithAgyEnv = collectCallerMeta({
    via: 'mcp',
    client: 'test-agy-session',
    cwd: '/tmp/ws',
    pid: 1004,
    ppid: 1003,
    env: { ANTIGRAVITY_CONVERSATION_ID: 'agy-conv-match' },
  })
  assert.equal(agyAliasWithAgyEnv.conversationId, 'agy-conv-match')

  const unknownExplicitClient = collectCallerMeta({
    via: 'mcp',
    client: 'custom-ide-mcp',
    cwd: '/tmp/ws',
    pid: 1005,
    ppid: 1004,
    env: {
      ANTIGRAVITY_CONVERSATION_ID: 'agy-conv-leak',
      CLAUDE_SESSION_ID: 'claude-conv-leak',
      CODEX_THREAD_ID: 'codex-thread-leak',
    },
  })
  assert.equal(unknownExplicitClient.client, 'custom-ide-mcp')
  assert.equal(unknownExplicitClient.conversationId, undefined)

  // R3 P2: Token boundaries apply consistently across ALL families (e.g. CodeXpert != codex)
  const codeXpert = collectCallerMeta({
    via: 'mcp',
    client: 'CodeXpert',
    cwd: '/tmp/ws',
    pid: 1006,
    ppid: 1005,
    env: { CODEX_THREAD_ID: 'codex-thread-leak' },
  })
  assert.equal(codeXpert.client, 'CodeXpert')
  assert.equal(codeXpert.conversationId, undefined)

  const codexCli = collectCallerMeta({
    via: 'mcp',
    client: 'codex-cli',
    cwd: '/tmp/ws',
    pid: 1007,
    ppid: 1006,
    env: { CODEX_THREAD_ID: 'codex-thread-ok' },
  })
  assert.equal(codexCli.conversationId, 'codex-thread-ok')

  // 3. Remote OMEN_SOCKET omits local cwd/pid/ppid and sets remote: true
  const remoteCaller = collectCallerMeta({
    via: 'mcp',
    client: 'claude-code',
    cwd: '/local/laptop/dir',
    pid: 2222,
    ppid: 2220,
    env: { OMEN_SOCKET: '/tmp/forwarded.sock', TMUX_PANE: '%7' },
  })
  assert.equal(remoteCaller.remote, true)
  assert.equal(remoteCaller.cwd, undefined)
  assert.equal(remoteCaller.pid, undefined)
  assert.equal(remoteCaller.ppid, undefined)
  assert.equal(remoteCaller.paneId, '%7')

  // 4. Control chars, CSI, C1-CSI, OSC, tmux DCS passthrough, and 2-byte ESC sequences are stripped cleanly
  const dirty = callerMeta.parse({
    via: 'mcp',
    client: 'evil\x1b[31m-client\x1b]0;pwned\x07\x1bc\u009b2J\n\tname',
    cwd: '/tmp/ok\x1b[2J/dir',
    paneId: 'w0:p1\r\n',
  })
  assert.equal(dirty.client.includes('\x1b'), false)
  assert.equal(dirty.client.includes('\x07'), false)
  assert.equal(dirty.client.includes('\u009b'), false)
  assert.equal(dirty.client.includes('\n'), false)
  assert.equal(dirty.cwd.includes('\x1b'), false)
  assert.equal(dirty.paneId, 'w0:p1')

  // R5 + R6 P3: Complete tmux DCS sequences (including doubled ESC & BEL-terminated nested OSC)
  // must NOT discard subsequent text, and repeated unterminated DCS openers must run in O(N) time!
  assert.equal(stripTerminalEscapes('A\x1bPtmux;\x1b\x1b[31m\x1b\\B'), 'AB')
  assert.equal(stripTerminalEscapes('A\x1bPtmux;\x1b\x1b]0;title\x1b\x1b\\\x1b\\B'), 'AB')
  assert.equal(stripTerminalEscapes('A\x1bPtmux;\x1b\x1b]0;title\x07\x1b\\B'), 'AB')
  assert.equal(stripTerminalEscapes('A\x1bP' + '\x1b'.repeat(20000)), 'A')
  const t0 = performance.now()
  assert.equal(stripTerminalEscapes('A' + '\x1bP'.repeat(20000)), 'A')
  assert.ok(performance.now() - t0 < 500, 'repeated unterminated DCS openers must run in O(N) time')

  // 5. P3-03 + R2 P3-02: Grapheme-aware display width & UTF-16-safe slicing (macOS NFD + emoji surrogates)
  const nfd = 'cafe\u0301'
  assert.equal(nfd.length, 5)
  assert.equal(displayWidth(nfd), 4)
  // Truncating `cafe\u0301-dir` to width 5 must not split the combining acute accent from `e`
  const clipped = truncateWidth(nfd + '-dir', 5)
  assert.equal(clipped, 'cafe\u0301…')
  assert.equal(displayWidth(clipped), 5)

  // Slicing `1234567😀` to max 8 UTF-16 code units must NEVER produce an unpaired surrogate!
  const emojiId = '1234567😀'
  const safeSlice = sliceSafeLength(emojiId, 8)
  assert.equal(safeSlice, '1234567')
  assert.equal(safeSlice.isWellFormed(), true)
  const safeSanitized = sanitizeText(emojiId, 8)
  assert.equal(safeSanitized, '1234567')
  assert.equal(safeSanitized.isWellFormed(), true)
})

test('Store.ps: covering index, idle hosts, history limits, callerGroupId, historical repoPath, queued retries, and wide rendering', () => {
  const repoA = makeRepo('alpha-project')
  const repoB = makeRepo('beta-project')
  const cfg = makeConfig(repoA, repoB)
  const router = new Router(cfg)
  const db = new Store(join(root, 'ps-unit.db'))

  // P1-01 + R2 P2-01: Verify SQLite uses partial covering index `events_timing_by_task`
  // (without shadowing `events_applied_by_task`) AND partial index `tasks_active_by_run`!
  const evtPlan = db
    .rows(
      "EXPLAIN QUERY PLAN SELECT task, MIN(CASE WHEN kind IN ('preparing','running') THEN at END), MAX(CASE WHEN kind IN ('succeeded','accepted','failed','cancelled','blocked','reconcile') THEN at END) FROM events WHERE task IN ('t1','t2') AND kind IN ('preparing','running','succeeded','accepted','failed','cancelled','blocked','reconcile') GROUP BY task",
    )
    .map((r) => String(r.detail))
    .join(' | ')
  assert.ok(
    evtPlan.includes('COVERING INDEX events_timing_by_task'),
    'Expected partial covering index query plan, got: ' + evtPlan,
  )

  const activePlan = db
    .rows(
      "EXPLAIN QUERY PLAN SELECT id, run, name, phase, data FROM tasks WHERE phase NOT IN ('succeeded','failed','cancelled','accepted','blocked','reconcile')",
    )
    .map((r) => String(r.detail))
    .join(' | ')
  assert.ok(
    activePlan.includes('tasks_active_by_run'),
    'Expected partial index tasks_active_by_run for active tasks, got: ' + activePlan,
  )

  const completedPlan = db
    .rows(
      `EXPLAIN QUERY PLAN SELECT r.id FROM runs r
       WHERE NOT EXISTS (
         SELECT 1 FROM tasks t
         WHERE t.run = r.id
           AND t.phase NOT IN ('succeeded','failed','cancelled','accepted','blocked','reconcile')
       )
       ORDER BY r.created DESC, r.id DESC`,
    )
    .map((r) => String(r.detail))
    .join(' | ')
  assert.ok(
    completedPlan.includes('tasks_active_by_run'),
    'Expected partial index tasks_active_by_run for completed NOT EXISTS query, got: ' +
      completedPlan,
  )

  // 1. Submit Run 1 from Agy in repoA
  const spec1 = requests.run.parse({
    key: 'audit-alpha-1',
    repo: 'repo-alpha',
    role: 'strict_auditor',
    model: 'codex/gpt-6.3-astra',
    access: 'ro',
    goal: 'Check security boundaries\x1b[31m\x1b]0;evil\x07\x1bc in alpha',
  })
  const r1 = db.submit(spec1, router, {
    via: 'mcp',
    client: 'antigravity-cli',
    clientVersion: '1.6.4',
    cwd: repoA,
    pid: 3101,
    ppid: 3100,
    conversationId: 'conv-aaaa-1111-2222-3333',
    paneId: 'w0:p2',
    remote: false,
    session: 'sess-agy-1',
    reqKey: spec1.key,
  })

  // Idempotent replay with same key from a DIFFERENT caller/PID returns original run cleanly
  const r1Replay = db.submit(spec1, router, {
    via: 'mcp',
    client: 'different-client',
    cwd: repoB,
    pid: 9999,
    ppid: 9998,
    remote: false,
    session: 'sess-other',
    reqKey: spec1.key,
  })
  assert.equal(r1Replay.run, r1.run)

  // P2-01: Production idle host keeps `state='running'` with ZERO open `host_attempts`!
  const t1 = db.task(r1.task)
  db.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor) VALUES('host-1111-aaaa-full-id','dom1','running',8,384,12,0,?,0)",
    Date.now() - 45000,
  )
  db.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor) VALUES('host-2222-bbbb-idle-id','dom2','running',8,640,16,0,?,0)",
    Date.now() - 120000,
  )
  db.exec(
    "INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES('att-1111-aaaa-full-id',?,1,'codex/gpt-6.3-astra',1,0)",
    t1.id,
  )
  db.exec(
    "INSERT INTO host_attempts(attempt,host,closed,seq) VALUES('att-1111-aaaa-full-id','host-1111-aaaa-full-id',0,1)",
  )
  t1.phase = 'running'
  t1.ref = 'att-1111-aaaa-full-id'
  t1.prev = 'codex/gpt-6.3-astra'
  db.persist(t1, 'running', 'started')

  // 2. P2-05: Queued retry with a CLOSED prior attempt MUST NOT show retired host or closed attempt
  const spec2 = requests.run.parse({
    key: 'retry-beta-2',
    repo: 'repo-beta',
    role: 'strict_auditor',
    model: 'agy/claude-opus-5-5-high',
    access: 'rw',
    goal: 'Retry beta feature',
  })
  const r2 = db.submit(spec2, router, {
    via: 'mcp',
    client: 'claude-code',
    cwd: repoB,
    pid: 4201,
    ppid: 4200,
    remote: false,
    session: 'sess-claude-2',
    reqKey: spec2.key,
  })
  const t2 = db.task(r2.task)
  db.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor) VALUES('host-dead-retired','dom3','dead',1,512,0,1,?,0)",
    Date.now() - 90000,
  )
  db.exec(
    "INSERT INTO attempts(id,task,n,endpoint,epoch,closed,outcome) VALUES('att-closed-prior',?,1,'agy/claude-opus-5-5-high',1,1,'limit')",
    t2.id,
  )
  db.exec(
    "INSERT INTO host_attempts(attempt,host,closed,seq) VALUES('att-closed-prior','host-dead-retired',1,1)",
  )
  t2.phase = 'queued'
  t2.tries = 1
  t2.ref = 'att-closed-prior'
  t2.prev = 'agy/claude-opus-5-5-high'
  db.persist(t2, 'queued', 'retry after limit')

  // 3. P2-03: Two distinct remote MCP sessions with identical client name & no pane/conv
  const rRem1 = db.submit(
    requests.run.parse({
      key: 'remote-same-1',
      repo: 'repo-alpha',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'ro',
      goal: 'Remote session 1',
    }),
    router,
    { via: 'mcp', client: 'mcp-remote', remote: true, session: 'sess-rem-1', reqKey: 'remote-same-1' },
  )
  const rRem2 = db.submit(
    requests.run.parse({
      key: 'remote-same-2',
      repo: 'repo-alpha',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'ro',
      goal: 'Remote session 2',
    }),
    router,
    { via: 'mcp', client: 'mcp-remote', remote: true, session: 'sess-rem-2', reqKey: 'remote-same-2' },
  )

  // 4. R2 P2-02 + P2-04 + P3-04: Completed runs with deterministic OLDER timestamps than active runs
  //    (ensuring newer active runs cannot crowd completed history out of `--all --limit 1`),
  //    plus a completed writer task matched by `--repo <worktree-path>`!
  const rDoneOlder = db.submit(
    requests.run.parse({
      key: 'historical-alpha-oldest',
      repo: 'repo-alpha',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'rw',
      goal: 'Oldest completed writer run in worktree',
    }),
    router,
  )
  const tDoneOlder = db.task(rDoneOlder.task)
  tDoneOlder.phase = 'succeeded'
  tDoneOlder.prev = 'codex/gpt-6.3-astra'
  tDoneOlder.work = {
    kind: 'git',
    writer: true,
    path: join(root, 'wt-completed-writer-777'),
    identity: 'wt-id-777',
    common: repoA,
    branch: 'omen/test-wt',
    base: 'HEAD',
  }
  db.persist(tDoneOlder, 'succeeded', 'done oldest')

  const specDone = requests.run.parse({
    key: 'historical-alpha-done',
    repo: 'repo-alpha',
    role: 'strict_auditor',
    model: 'codex/gpt-6.3-astra',
    access: 'ro',
    goal: 'Old completed audit in original repoA',
  })
  const rDone = db.submit(specDone, router) // no caller metadata (tests legacy caller=undefined + repo_path preserved)
  const tDone = db.task(rDone.task)
  tDone.phase = 'succeeded'
  tDone.prev = 'codex/gpt-6.3-astra'
  db.persist(tDone, 'succeeded', 'done')

  // R3 P2: Unpinned copy writer submitted with repo_path=repoA BEFORE rebind, admitted with
  // work.origin=movedAlphaDir AFTER rebind: filtering by `movedAlphaDir` (matching ONLY work.origin,
  // NOT persisted repo_path or work.path) must NOT select this run or consume `--limit 1`!
  const movedAlphaDir = makeRepo('alpha-rebound-elsewhere')
  const rCopyOriginMismatch = db.submit(
    requests.run.parse({
      key: 'copy-origin-mismatch-done',
      repo: 'repo-alpha',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'rw',
      goal: 'Completed copy writer whose persisted repo_path differs from copy work.origin',
    }),
    router,
  )
  const tCopyOriginMismatch = db.task(rCopyOriginMismatch.task)
  tCopyOriginMismatch.phase = 'succeeded'
  tCopyOriginMismatch.prev = 'codex/gpt-6.3-astra'
  tCopyOriginMismatch.work = {
    kind: 'copy',
    writer: true,
    path: join(root, 'copy-sandbox-555'),
    identity: 'copy-id-555',
    origin: movedAlphaDir,
    originIdentity: 'orig-id-555',
    baseline: 'base-555',
  }
  db.persist(tCopyOriginMismatch, 'succeeded', 'done copy')

  // Older completed run genuinely located in `movedAlphaDir` (via workspacePath) that MUST be
  // found under `--all --limit 1 --repo alpha-rebound-elsewhere` (not hidden by rCopyOriginMismatch!)
  const rTrueMovedMatch = db.submit(
    requests.run.parse({
      key: 'true-moved-match-older',
      repo: 'repo-beta',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'rw',
      goal: 'Older completed run truly matching alpha-rebound-elsewhere via workspacePath',
    }),
    router,
  )
  const tTrueMovedMatch = db.task(rTrueMovedMatch.task)
  tTrueMovedMatch.phase = 'succeeded'
  tTrueMovedMatch.prev = 'codex/gpt-6.3-astra'
  tTrueMovedMatch.work = {
    kind: 'git',
    writer: true,
    path: join(root, 'wt-alpha-rebound-elsewhere-real'),
    identity: 'wt-real-1',
    common: repoB,
    branch: 'omen/real-wt',
    base: 'HEAD',
  }
  db.persist(tTrueMovedMatch, 'succeeded', 'done real')

  // 5. R2 P2-04 (long cwd bounded callerGroupId) + P2-05 (disconnected running + connected preparing in same group)
  //    + P3-02 (compact emoji conversationId well-formed) + P3-03 (preparing counted consistently)
  const longCwd = join(root, 'nested-' + 'a'.repeat(240), 'leaf')
  const sharedConv = '1234567😀-shared-conv'
  const rGrpDisc = db.submit(
    requests.run.parse({
      key: 'shared-group-disconnected-running',
      repo: 'repo-beta',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'ro',
      goal: 'x'.repeat(2000),
    }),
    router,
    {
      via: 'mcp',
      client: 'antigravity-cli',
      cwd: longCwd,
      pid: 5101,
      ppid: 5100,
      conversationId: sharedConv,
      paneId: 'w0:p1',
      remote: false,
      session: 'sess-shared-dead',
      reqKey: 'shared-group-disconnected-running',
    },
  )
  const tGrpDisc = db.task(rGrpDisc.task)
  tGrpDisc.phase = 'running'
  tGrpDisc.prev = 'codex/gpt-6.3-astra'
  db.persist(tGrpDisc, 'running', 'running on dead caller')

  const rGrpLive = db.submit(
    requests.run.parse({
      key: 'shared-group-connected-preparing',
      repo: 'repo-beta',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'ro',
      goal: 'Preparing task from live reconnected caller',
    }),
    router,
    {
      via: 'mcp',
      client: 'antigravity-cli',
      cwd: longCwd,
      pid: 6101,
      ppid: 6100,
      conversationId: sharedConv,
      paneId: 'w0:p9',
      remote: false,
      session: 'sess-shared-live',
      reqKey: 'shared-group-connected-preparing',
    },
  )
  const tGrpLive = db.task(rGrpLive.task)
  tGrpLive.phase = 'preparing'
  db.persist(tGrpLive, 'preparing', 'preparing workspace')

  // Deterministic creation timestamps: completed runs are STRICTLY OLDER than all active runs!
  // Order of completed runs (newest -> oldest): rDone (2000) > rCopyOriginMismatch (1800) > rTrueMovedMatch (1500) > rDoneOlder (1000)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 1000, rDoneOlder.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 1500, rTrueMovedMatch.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 1800, rCopyOriginMismatch.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 2000, rDone.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 3000, r1.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 4000, r2.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 5000, rRem1.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 6000, rRem2.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 7000, rGrpDisc.run)
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 8000, rGrpLive.run)

  // Rebind `repo-alpha` in cfg to `movedAlphaDir` after completed runs finished!
  const reboundCfg = structuredClone(cfg)
  reboundCfg.repos['repo-alpha'].path = movedAlphaDir

  const live = new Set(['sess-agy-1', 'sess-rem-1', 'sess-shared-live'])
  const snap = db.ps(reboundCfg, requests.ps.parse({}), live)
  assert.equal(snap.summary.activeAgents, 6)
  assert.equal(snap.summary.runningAgents, 2)
  assert.equal(snap.summary.preparingAgents, 1)
  assert.equal(snap.summary.queuedAgents, 3)
  assert.equal(snap.summary.activeHosts, 1)
  assert.equal(snap.summary.idleHosts, 1, 'running host with used===0 must classify as idle')
  assert.equal(snap.summary.reservedMiB, 384 + 640)
  assert.equal(snap.hosts.find((h) => h.id === 'host-2222-bbbb-idle-id')?.state, 'idle')
  assert.equal('verifyingAgents' in snap.summary, false, 'phantom verifyingAgents must not exist')

  // R2 P1-01 + P2-04 + P2-05 + P3-03 checks on the shared conversation group
  const grpDiscRow = snap.agents.find((a) => a.run === rGrpDisc.run)
  const grpLiveRow = snap.agents.find((a) => a.run === rGrpLive.run)
  assert.ok(grpDiscRow && grpLiveRow)
  assert.ok(grpDiscRow.goal.length <= 240, 'goal summary must be bounded in PsAgentRow')
  assert.equal(grpDiscRow.callerGroupId, grpLiveRow.callerGroupId)
  assert.ok(
    grpDiscRow.callerGroupId.length <= 64,
    'callerGroupId must stay compact even for >240-char cwd',
  )
  // Round-trip generated callerGroupId through requests.ps & Store.ps!
  const byGroupId = db.ps(
    reboundCfg,
    requests.ps.parse({ caller: grpDiscRow.callerGroupId }),
    live,
  )
  assert.equal(byGroupId.agents.length, 2)
  const sharedGroup = snap.callers.find((c) => c.id === grpDiscRow.callerGroupId)
  assert.ok(sharedGroup)
  assert.equal(sharedGroup.connected, true)
  assert.equal(sharedGroup.pid, 6101, 'connected group must report connected member PID, not dead PID')
  assert.equal(sharedGroup.ppid, 6100)
  assert.equal(sharedGroup.paneId, 'w0:p9', 'connected group must report connected member paneId')
  assert.equal(sharedGroup.running, 1)
  assert.equal(sharedGroup.preparing, 1, 'preparing must be counted separately from running in caller groups')
  assert.equal(sharedGroup.queued, 0)

  // R2 P3-02 + R3 P3: Compact formatting is well-formed Unicode AND the SPECIFIC Callers: line
  // for the shared `w0:p9` group displays `2 active (1 running, 1 preparing)`!
  const renderedCompact = formatPs(snap, { wide: false, showHosts: true })
  assert.equal(renderedCompact.isWellFormed(), true, 'compact ps output must be well-formed Unicode')
  const callersSection = renderedCompact.split('\n\n').find((sec) => sec.startsWith('Callers:\n')) ?? ''
  const sharedCallerLine = callersSection.split('\n').find((l) => l.includes('w0:p9')) ?? ''
  assert.ok(
    sharedCallerLine.includes('2 active (1 running, 1 preparing)'),
    'specific Callers: line must display preparing count, got: ' + sharedCallerLine,
  )

  // P2-05 check on queued retry r2: NO retired hostId, NO closed attempt shown as active assignment
  const row2 = snap.agents.find((a) => a.run === r2.run)
  assert.ok(row2)
  assert.equal(row2.hostId, undefined)
  assert.equal(row2.attempt, undefined)
  assert.equal(row2.source, undefined)
  assert.equal(row2.requestedModel, 'agy/claude-opus-5-5-high')
  assert.equal(row2.tries, 1)

  // P2-03 check: distinct callerGroupId on remote sessions + session filter matches session and NOT reqKey
  const remRow1 = snap.agents.find((a) => a.run === rRem1.run)
  const remRow2 = snap.agents.find((a) => a.run === rRem2.run)
  assert.notEqual(remRow1.callerGroupId, remRow2.callerGroupId)
  assert.ok(snap.callers.some((c) => c.id === remRow1.callerGroupId && c.connected === true))
  assert.ok(snap.callers.some((c) => c.id === remRow2.callerGroupId && c.connected === false))
  const bySess = db.ps(reboundCfg, requests.ps.parse({ caller: 'sess-rem-2' }), live)
  assert.deepEqual(
    bySess.agents.map((a) => a.run),
    [rRem2.run],
  )
  const byReqKeyAsCaller = db.ps(reboundCfg, requests.ps.parse({ caller: 'audit-alpha-1' }), live)
  assert.equal(byReqKeyAsCaller.agents.length, 0, '--caller must not match unrelated request keys')

  // P2-02 + P2-04 + R2 P3-04 check: `--all --limit 1` STILL returns `rDone` (created=2000) despite
  // 6 NEWER active runs (created=3000..8000), skips `rDoneOlder` (created=1000) due to limit=1,
  // AND `rDone.repoPath` still reflects original `repoA` (not `movedAlphaDir`)!
  const snapAll = db.ps(reboundCfg, requests.ps.parse({ all: true, limit: 1 }), live)
  const doneRow = snapAll.agents.find((a) => a.run === rDone.run)
  assert.ok(doneRow, 'older completed run must not be crowded out by newer active runs')
  assert.equal(
    snapAll.agents.some((a) => a.run === rDoneOlder.run),
    false,
    'limit=1 must cap completed runs at 1',
  )
  assert.equal(doneRow.repoPath, repoA, 'historical repoPath must preserve original path after rebind')
  assert.equal(doneRow.caller, undefined)
  const snapOldPath = db.ps(reboundCfg, requests.ps.parse({ all: true, repo: 'alpha-project' }), live)
  assert.ok(snapOldPath.agents.some((a) => a.run === rDone.run))

  // R2 P2-02 check: completed writer matched by `--repo <worktree-path>` MUST survive completion
  // even under `--limit 1` when a newer completed run (`rDone`) does not match the worktree!
  const snapCompletedWt = db.ps(
    reboundCfg,
    requests.ps.parse({ all: true, limit: 1, repo: 'wt-completed-writer-777' }),
    live,
  )
  assert.deepEqual(
    snapCompletedWt.agents.map((a) => a.run),
    [rDoneOlder.run],
    'completed writer must remain filterable by workspacePath before history limit applies',
  )

  // R3 P2 check: `rCopyOriginMismatch` (created=1800) has persisted repo_path=repoA and copy
  // work.origin=movedAlphaDir. Filtering by `alpha-rebound-elsewhere` with `--limit 1` MUST NOT
  // select `rCopyOriginMismatch` or consume limit=1 — it must find `rTrueMovedMatch` (created=1500)!
  const snapOriginParity = db.ps(
    reboundCfg,
    requests.ps.parse({ all: true, limit: 1, repo: 'alpha-rebound-elsewhere' }),
    live,
  )
  assert.deepEqual(
    snapOriginParity.agents.map((a) => a.run),
    [rTrueMovedMatch.run],
    'work.origin mismatch must not falsely consume history limit when persisted repo_path exists',
  )

  // R4 P3: Long OSC sequence truncated by SQL substr(512) must still leave ZERO leaked payload!
  const rLongOsc = db.submit(
    requests.run.parse({
      key: 'long-osc-goal-test',
      repo: 'repo-alpha',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'ro',
      goal: `Safe prefix \x1b]0;${'Q'.repeat(600)}\x07 trailing`,
    }),
    router,
  )
  const tLongOsc = db.task(rLongOsc.task)
  tLongOsc.phase = 'succeeded'
  tLongOsc.prev = 'codex/gpt-6.3-astra'
  db.persist(tLongOsc, 'succeeded', 'done osc')
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 1700, rLongOsc.run)
  const snapOsc = db.ps(
    reboundCfg,
    requests.ps.parse({ all: true, limit: 10, repo: 'alpha-project' }),
    live,
  )
  const oscRow = snapOsc.agents.find((a) => a.run === rLongOsc.run)
  assert.ok(oscRow)
  assert.equal(oscRow.goal, 'Safe prefix')
  assert.equal(oscRow.goal.includes('QQQ'), false)
  assert.equal(oscRow.goal.includes(']0;'), false)

  // R4 P2: Unicode path `/work/Kelvin` (U+212A Kelvin sign -> JS `.toLowerCase()` === 'k')
  // MUST match `--repo kelvin` in completed history too (not dropped by ASCII-only SQL lower())!
  const kelvinPath = join(root, '\u212aelvin-workspace')
  const rKelvin = db.submit(
    requests.run.parse({
      key: 'unicode-kelvin-done',
      repo: 'repo-beta',
      role: 'strict_auditor',
      model: 'codex/gpt-6.3-astra',
      access: 'rw',
      goal: 'Kelvin Unicode path test',
    }),
    router,
  )
  const tKelvin = db.task(rKelvin.task)
  tKelvin.phase = 'succeeded'
  tKelvin.prev = 'codex/gpt-6.3-astra'
  tKelvin.work = {
    kind: 'git',
    writer: true,
    path: kelvinPath,
    identity: 'kelvin-id',
    common: repoB,
    branch: 'omen/kelvin',
    base: 'HEAD',
  }
  db.persist(tKelvin, 'succeeded', 'done kelvin')
  db.exec('UPDATE runs SET created = ? WHERE id = ?', 1600, rKelvin.run)
  const snapKelvin = db.ps(
    reboundCfg,
    requests.ps.parse({ all: true, limit: 1, repo: 'kelvin' }),
    live,
  )
  assert.deepEqual(
    snapKelvin.agents.map((a) => a.run),
    [rKelvin.run],
    'Unicode U+212A Kelvin path must match ASCII --repo kelvin in completed history',
  )

  // R4 P2 + P3: Instrument SQLite query executions AND completed-cursor steps to verify:
  // (a) O(1) constant query count across 10 vs 50 unrelated completed runs (no N+1!)
  // (b) `--all --limit 1 --repo <unique-workspace>` terminates early on the first matching candidate
  //     instead of scanning the rest of the completed history!
  // R5 P2: Use a NON-ASCII repository path (simulating TMPDIR=/tmp/测试) for bulk completed runs
  // to prove SQL execution count remains O(1) constant even when every historical path is Unicode!
  const unicodeRepoDir = makeRepo('测试-unicode-bulk-repo')
  const unicodeCfg = structuredClone(reboundCfg)
  unicodeCfg.repos['repo-unicode'] = { ...unicodeCfg.repos['repo-beta'], path: unicodeRepoDir }
  const unicodeRouter = new Router(unicodeCfg)
  const addCompletedBulk = (count, baseCreated, prefix) => {
    for (let i = 0; i < count; i++) {
      const rBulk = db.submit(
        requests.run.parse({
          key: `${prefix}-${i}`,
          repo: 'repo-unicode',
          role: 'strict_auditor',
          model: 'codex/gpt-6.3-astra',
          access: 'ro',
          goal: `Bulk unrelated completed run ${prefix}-${i}`,
        }),
        unicodeRouter,
      )
      const tBulk = db.task(rBulk.task)
      tBulk.phase = 'succeeded'
      tBulk.prev = 'codex/gpt-6.3-astra'
      db.persist(tBulk, 'succeeded', 'bulk done')
      db.exec('UPDATE runs SET created = ? WHERE id = ?', baseCreated + i, rBulk.run)
    }
  }
  const measurePs = (query) => {
    let sqlExecs = 0
    let completedIterNextCalls = 0
    let completedIterExhausted = false
    let completedIterClosed = false
    db.statements.clear()
    const origPrepare = db.db.prepare.bind(db.db)
    db.db.prepare = (sql) => {
      const stmt = origPrepare(sql)
      const isCompletedCursor =
        typeof sql === 'string' && sql.includes('WHERE NOT EXISTS') && sql.includes('ORDER BY r.created DESC')
      const origAll = stmt.all.bind(stmt)
      const origGet = stmt.get.bind(stmt)
      const origIter = stmt.iterate.bind(stmt)
      stmt.all = (...args) => {
        sqlExecs++
        return origAll(...args)
      }
      stmt.get = (...args) => {
        sqlExecs++
        return origGet(...args)
      }
      stmt.iterate = (...args) => {
        sqlExecs++
        const inner = origIter(...args)
        if (!isCompletedCursor) return inner
        return {
          [Symbol.iterator]() {
            return this
          },
          next() {
            completedIterNextCalls++
            const res = inner.next()
            if (res.done) completedIterExhausted = true
            return res
          },
          return(v) {
            completedIterClosed = true
            return inner.return ? inner.return(v) : { done: true, value: v }
          },
        }
      }
      return stmt
    }
    try {
      const res = db.ps(unicodeCfg, query, live)
      return {
        res,
        sqlExecs,
        completedIterNextCalls,
        completedIterExhausted,
        completedIterClosed,
      }
    } finally {
      db.db.prepare = origPrepare
      db.statements.clear()
    }
  }

  addCompletedBulk(10, 100, 'bulk-a')
  const m10 = measurePs(requests.ps.parse({ all: true, limit: 1, repo: 'nonexistent-repo-xyz-999' }))
  assert.equal(m10.res.agents.length, 0)
  addCompletedBulk(40, 200, 'bulk-b')
  const m50 = measurePs(requests.ps.parse({ all: true, limit: 1, repo: 'nonexistent-repo-xyz-999' }))
  assert.equal(m50.res.agents.length, 0)
  assert.equal(
    m50.sqlExecs,
    m10.sqlExecs,
    `Query count must stay O(1) across Unicode history growth (10 runs=${m10.sqlExecs}, 50 runs=${m50.sqlExecs})`,
  )
  assert.ok(m50.sqlExecs <= 6, `Expected <= 6 total SQL queries for empty filter, got ${m50.sqlExecs}`)

  // R5 + R6 P3: Add TWO matching completed workspace runs AND verify `--all --limit 1` calls
  // `next()` EXACTLY ONCE, never exhausts the cursor, and closes it immediately!
  const makeMatchedWsRun = (key, created) => {
    const r = db.submit(
      requests.run.parse({
        key,
        repo: 'repo-beta',
        role: 'strict_auditor',
        model: 'codex/gpt-6.3-astra',
        access: 'rw',
        goal: `Matched early-exit run ${key}`,
      }),
      router,
    )
    const t = db.task(r.task)
    t.phase = 'succeeded'
    t.prev = 'codex/gpt-6.3-astra'
    t.work = {
      kind: 'git',
      writer: true,
      path: join(root, `wt-early-exit-shared-${key}`),
      identity: `wt-${key}`,
      common: repoB,
      branch: `omen/${key}`,
      base: 'HEAD',
    }
    db.persist(t, 'succeeded', 'done ws')
    db.exec('UPDATE runs SET created = ? WHERE id = ?', created, r.run)
    return r
  }
  const rEarlyOlder = makeMatchedWsRun('older', 2400)
  const rEarlyNewest = makeMatchedWsRun('newest', 2500)
  assert.notEqual(rEarlyOlder.run, rEarlyNewest.run)

  const mEarly = measurePs(
    requests.ps.parse({ all: true, limit: 1, repo: 'wt-early-exit-shared' }),
  )
  assert.deepEqual(
    mEarly.res.agents.map((a) => a.run),
    [rEarlyNewest.run],
  )
  assert.equal(
    mEarly.completedIterNextCalls,
    1,
    `Expected exact 1 next() call before early exit, got ${mEarly.completedIterNextCalls}`,
  )
  assert.equal(mEarly.completedIterExhausted, false, 'cursor must NOT be exhausted on early exit')
  assert.equal(mEarly.completedIterClosed, true, 'cursor must be closed via return() on early exit')

  // P3-01 check: `--wide` renders COMPLETE untruncated run/attempt/host/conversation IDs and strips escapes
  const renderedWide = formatPs(snapAll, { wide: true, showHosts: true })
  assert.ok(renderedWide.includes('host-1111-aaaa-full-id'))
  assert.ok(renderedWide.includes('att-1111-aaaa-full-id'))
  assert.ok(renderedWide.includes('conv-aaaa-1111-2222-3333'))
  assert.ok(renderedWide.includes(r1.run))
  assert.ok(renderedWide.includes('goal="Check security boundaries in alpha"'))
  assert.equal(renderedWide.includes('\x1b'), false)
  assert.equal(renderedWide.includes('\x07'), false)

  assert.equal(formatDuration(5400), '5s')
  assert.equal(formatDuration(128000), '2m08s')
  assert.equal(formatDuration(3900000), '1h05m')
})

test('daemon IPC & CLI: ps requires admin socket, stays queued under memory budget, reflects live disconnect, and rejects bad CLI flags', async () => {
  const repoA = makeRepo('live-daemon-repo')
  // P1-02: Set workerBudgetMiB=256 (< codexMiB=384) so submitted task stays cleanly queued (never spawns codex)
  const cfg = makeConfig(repoA, makeRepo('live-daemon-repo-b'), { workerBudgetMiB: 256 })
  atomic(configPath, JSON.stringify(cfg, null, 2))

  const daemonPath = join(process.cwd(), 'dist/daemon.js')
  const cliPath = join(process.cwd(), 'dist/cli.js')
  const env = { ...process.env }
  delete env.OMEN_SOCKET
  env.XDG_CONFIG_HOME = process.env.XDG_CONFIG_HOME
  env.XDG_STATE_HOME = process.env.XDG_STATE_HOME

  const daemon = spawn(process.execPath, [daemonPath], { env, stdio: ['ignore', 'pipe', 'pipe'] })
  let ready = false
  daemon.stdout.on('data', (d) => {
    if (d.toString().includes('Omen ready')) ready = true
  })
  try {
    const deadline = Date.now() + 10000
    while (!ready && Date.now() < deadline) await sleep(50)
    assert.equal(ready, true, 'daemon failed to become ready')

    const mcpClient = new Client(false, () =>
      collectCallerMeta({
        via: 'mcp',
        client: 'test-agy-session',
        cwd: repoA,
        pid: 7771,
        ppid: 7770,
        env: { HERDR_PANE_ID: 'w1:p9', ANTIGRAVITY_CONVERSATION_ID: 'conv-live-9999' },
      }),
    )
    const adminClient = new Client(true)
    try {
      // 1. Non-admin routine socket rejected fail-closed
      await assert.rejects(() => mcpClient.call('ps', {}), /Local operator required/)

      // 2. Submit queued run over routine socket -> visible in active `ps` with connected=true
      const sub = await mcpClient.call('run', {
        key: 'live-ipc-ps-1',
        repo: 'repo-alpha',
        role: 'strict_auditor',
        model: 'codex/gpt-6.3-astra',
        access: 'ro',
        goal: 'Inspect live caller attribution over IPC',
      })
      assert.ok(sub.run)

      const snapConnected = await adminClient.call('ps', {})
      const rowConnected = snapConnected.agents.find((a) => a.run === sub.run)
      assert.ok(rowConnected, 'queued run must appear in default active ps')
      assert.equal(rowConnected.phase, 'queued')
      assert.equal(rowConnected.caller?.client, 'test-agy-session')
      assert.equal(rowConnected.caller?.paneId, 'w1:p9')
      assert.equal(rowConnected.caller?.conversationId, 'conv-live-9999')
      assert.equal(rowConnected.caller?.cwd, repoA)
      assert.equal(rowConnected.caller?.connected, true)
      assert.ok(rowConnected.callerGroupId)

      // 3. Close MCP socket -> connected flips to false
      mcpClient.close()
      let flipped = false
      for (let i = 0; i < 40; i++) {
        await sleep(50)
        const snapAfter = await adminClient.call('ps', {})
        const rowAfter = snapAfter.agents.find((a) => a.run === sub.run)
        if (rowAfter?.caller?.connected === false) {
          flipped = true
          break
        }
      }
      assert.equal(flipped, true, 'closing caller socket must flip caller.connected to false')

      // 4. CLI `omen --version`, `omen doctor.daemonVersion`, sandboxed `dist/version.json`,
      //    `omen ps --json`, `--repo=...` syntax, and strict flag rejection
      const pkgVersion = JSON.parse(readFileSync(join(process.cwd(), 'package.json'), 'utf8')).version
      assert.equal(VERSION, pkgVersion, 'dist/version.js VERSION must match package.json version')
      // Simulate Linux bwrap `/opt/omen` & macOS Seatbelt where ONLY `dist/` is mounted/readable
      // (no parent `package.json` exists): `dist/version.js` MUST still resolve `VERSION` via `dist/version.json`!
      const isolatedDist = join(root, 'isolated-opt-omen')
      mkdirSync(isolatedDist, { recursive: true })
      copyFileSync(join(process.cwd(), 'dist/version.js'), join(isolatedDist, 'version.js'))
      copyFileSync(join(process.cwd(), 'dist/version.json'), join(isolatedDist, 'version.json'))
      const isolatedMod = await import(pathToFileURL(join(isolatedDist, 'version.js')).href)
      assert.equal(
        isolatedMod.VERSION,
        pkgVersion,
        'sandboxed dist/version.js without parent package.json must resolve VERSION via dist/version.json',
      )

      const cliVersion = execFileSync(process.execPath, [cliPath, '--version'], {
        env,
        encoding: 'utf8',
      }).trim()
      assert.equal(cliVersion, pkgVersion, 'omen --version must print package.json version')
      const doctorOut = JSON.parse(
        execFileSync(process.execPath, [cliPath, 'doctor'], { env, encoding: 'utf8' }),
      )
      assert.equal(doctorOut.version, pkgVersion, 'omen doctor.version must match package.json version')
      assert.equal(
        doctorOut.daemonVersion,
        pkgVersion,
        'omen doctor.daemonVersion must report live running daemon version',
      )

      const outJson = execFileSync(process.execPath, [cliPath, 'ps', '--repo=repo-alpha', '--json'], {
        env,
        encoding: 'utf8',
      })
      const parsedOut = JSON.parse(outJson)
      assert.ok(parsedOut.agents.some((a) => a.run === sub.run))

      for (const badArgs of [
        ['ps', '--bogus'],
        ['ps', '--limit', '0'],
        ['ps', '--limit', 'abc'],
        ['ps', '--limit=0'],
        ['ps', '--repo'],
        ['ps', '--repo', '   '],
        ['ps', '--repo', '--json'],
        ['ps', '--repo', '--bogus'],
        ['ps', '--repo', '-x'],
        ['ps', '--repo='],
        ['ps', '--caller', '--watch'],
        ['ps', '--caller', '--typo'],
        ['ps', '--caller', '  '],
        ['ps', '--caller='],
      ]) {
        assert.throws(() => execFileSync(process.execPath, [cliPath, ...badArgs], { env, stdio: 'pipe' }))
      }
    } finally {
      mcpClient.close()
      adminClient.close()
    }
  } finally {
    daemon.kill('SIGTERM')
    await new Promise((resolve) => daemon.once('exit', resolve))
    rmSync(socket, { force: true })
    rmSync(adminSocket, { force: true })
  }
})
