import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { execFileSync, spawn } from 'node:child_process'
import {
  chmodSync,
  copyFileSync,
  linkSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import {
  isCodeReviewRole,
  prepareGeminiContext,
  readBoundedGeminiOutput,
} from '../dist/gemini-context.js'

function sha256(content) {
  return createHash('sha256').update(content).digest('hex')
}

function makeTempDir(t, prefix = 'omen-gemini-ctx-') {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  return dir
}

function initGitRepo(dir) {
  execFileSync('git', ['init', '-q'], { cwd: dir })
  execFileSync('git', ['config', 'user.email', 'test@example.com'], { cwd: dir })
  execFileSync('git', ['config', 'user.name', 'Test User'], { cwd: dir })
}

test('isCodeReviewRole identifies strict_auditor and sanitized_auditor only', () => {
  assert.equal(isCodeReviewRole('strict_auditor'), true)
  assert.equal(isCodeReviewRole('sanitized_auditor'), true)
  assert.equal(isCodeReviewRole('scout'), false)
  assert.equal(isCodeReviewRole('coordinator'), false)
  assert.equal(isCodeReviewRole('core_coder'), false)
  assert.equal(isCodeReviewRole(undefined), false)
  assert.equal(isCodeReviewRole(''), false)
})

test('prepareGeminiContext validates files, deduplicates, and computes sha256 evidence', (t) => {
  const root = makeTempDir(t)
  mkdirSync(join(root, 'src'), { recursive: true })
  const alpha = 'export const a = 1\n'
  const beta = '测试中文🚀\n'
  writeFileSync(join(root, 'src', 'a.ts'), alpha, 'utf8')
  writeFileSync(join(root, 'b.txt'), beta, 'utf8')

  const prepared = prepareGeminiContext({
    cwd: root,
    role: 'strict_auditor',
    context: {
      files: ['src/a.ts', './src/a.ts', 'b.txt'],
    },
  })

  assert.deepEqual(prepared.files, ['src/a.ts', 'b.txt'])
  assert.equal(prepared.evidence.files.length, 2)
  assert.deepEqual(prepared.evidence.files[0], {
    path: 'src/a.ts',
    bytes: Buffer.byteLength(alpha, 'utf8'),
    sha256: sha256(alpha),
  })
  assert.deepEqual(prepared.evidence.files[1], {
    path: 'b.txt',
    bytes: Buffer.byteLength(beta, 'utf8'),
    sha256: sha256(beta),
  })
  assert.equal(
    prepared.evidence.totalBytes,
    Buffer.byteLength(alpha, 'utf8') + Buffer.byteLength(beta, 'utf8'),
  )
  assert.equal(prepared.evidence.gitDiffBytes, 0)
  assert.equal(prepared.evidence.truncated, false)
})

test('prepareGeminiContext rejects path traversal, absolute paths, symlink escapes, and non-regular files', (t) => {
  const outer = makeTempDir(t)
  const repo = join(outer, 'repo')
  mkdirSync(join(repo, 'subdir'), { recursive: true })
  writeFileSync(join(outer, 'secret.txt'), 'top-secret\n', 'utf8')
  writeFileSync(join(repo, 'inside.txt'), 'ok\n', 'utf8')
  symlinkSync(join(outer, 'secret.txt'), join(repo, 'escape-link.txt'))
  symlinkSync(outer, join(repo, 'escape-dir'))

  assert.throws(
    () => prepareGeminiContext({ cwd: repo, context: { files: ['../secret.txt'] } }),
    /PATH_TRAVERSAL/,
  )
  assert.throws(
    () => prepareGeminiContext({ cwd: repo, context: { files: ['subdir/../../secret.txt'] } }),
    /PATH_TRAVERSAL/,
  )
  assert.throws(
    () => prepareGeminiContext({ cwd: repo, context: { files: [join(repo, 'inside.txt')] } }),
    /ABSOLUTE_PATH/,
  )
  assert.throws(
    () => prepareGeminiContext({ cwd: repo, context: { files: ['/etc/passwd'] } }),
    /ABSOLUTE_PATH/,
  )
  assert.throws(
    () => prepareGeminiContext({ cwd: repo, context: { files: ['escape-link.txt'] } }),
    /SYMLINK_ESCAPE/,
  )
  assert.throws(
    () => prepareGeminiContext({ cwd: repo, context: { files: ['escape-dir/secret.txt'] } }),
    /SYMLINK_ESCAPE/,
  )
  assert.throws(
    () => prepareGeminiContext({ cwd: repo, context: { files: ['subdir'] } }),
    /NOT_REGULAR_FILE/,
  )
  if (process.platform !== 'win32') {
    const fifoPath = join(repo, 'pipe.fifo')
    execFileSync('mkfifo', [fifoPath])
    assert.throws(
      () => prepareGeminiContext({ cwd: repo, context: { files: ['pipe.fifo'] } }),
      /NOT_REGULAR_FILE/,
    )
  }
})

test('prepareGeminiContext enforces max 64 unique files limit', (t) => {
  const root = makeTempDir(t)
  const files = []
  for (let i = 0; i < 65; i++) {
    const name = `f${i}.txt`
    writeFileSync(join(root, name), `file-${i}\n`, 'utf8')
    files.push(name)
  }
  assert.throws(
    () => prepareGeminiContext({ cwd: root, context: { files } }),
    /TOO_MANY_FILES/,
  )
})

test('prepareGeminiContext rejects gitDiff refs starting with "-" and requires git when hasGit is false', (t) => {
  const repo = makeTempDir(t)
  initGitRepo(repo)
  writeFileSync(join(repo, 'a.txt'), 'v1\n', 'utf8')
  execFileSync('git', ['add', 'a.txt'], { cwd: repo })
  execFileSync('git', ['commit', '-q', '-m', 'init'], { cwd: repo })
  writeFileSync(join(repo, 'a.txt'), 'v2\n', 'utf8')

  assert.throws(
    () =>
      prepareGeminiContext({
        cwd: repo,
        context: { gitDiff: { mode: 'ref', ref: '--output=/tmp/pwn' } },
      }),
    /INVALID_REF/,
  )
  assert.throws(
    () =>
      prepareGeminiContext({
        cwd: repo,
        context: { gitDiff: { mode: 'ref', ref: '-n' } },
      }),
    /INVALID_REF/,
  )
  assert.throws(
    () =>
      prepareGeminiContext({
        cwd: repo,
        hasGit: false,
        context: { gitDiff: 'working' },
      }),
    /NO_GIT/,
  )

  const ok = prepareGeminiContext({
    cwd: repo,
    role: 'strict_auditor',
    context: { gitDiff: 'working' },
  })
  assert.equal(ok.gitDiff, 'working')
  assert.ok(ok.evidence.gitDiffBytes > 0)
  assert.equal(ok.evidence.gitDiffSource, 'working')
})

test('prepareGeminiContext handles frozen writer diff in git and copy workspaces', (t) => {
  const repo = makeTempDir(t)
  initGitRepo(repo)
  writeFileSync(join(repo, 'app.ts'), 'export const x = 1\n', 'utf8')
  execFileSync('git', ['add', 'app.ts'], { cwd: repo })
  execFileSync('git', ['commit', '-q', '-m', 'base'], { cwd: repo })
  const baseRev = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: repo, encoding: 'utf8' }).trim()

  writeFileSync(join(repo, 'app.ts'), 'export const x = 2\n', 'utf8')
  execFileSync('git', ['add', 'app.ts'], { cwd: repo })
  execFileSync('git', ['commit', '-q', '-m', 'writer change'], { cwd: repo })

  assert.throws(
    () => prepareGeminiContext({ cwd: repo, context: { includeWriterDiff: true } }),
    /WRITER_REQUIRED/,
  )
  assert.throws(
    () =>
      prepareGeminiContext({
        cwd: repo,
        expectedWriter: { digest: 'sha256:abc', base: '--exec=evil' },
        context: { includeWriterDiff: true },
      }),
    /INVALID_REF/,
  )

  const gitPrepared = prepareGeminiContext({
    cwd: repo,
    role: 'strict_auditor',
    expectedWriter: { digest: 'sha256:writer123', base: baseRev },
    context: { includeWriterDiff: true },
  })
  assert.deepEqual(gitPrepared.gitDiff, { mode: 'ref', ref: baseRev })
  assert.ok(gitPrepared.evidence.gitDiffBytes > 0)
  assert.equal(gitPrepared.evidence.frozenWriterDigest, 'sha256:writer123')

  const copyDir = makeTempDir(t)
  writeFileSync(join(copyDir, 'changed.ts'), 'export const y = 42\n', 'utf8')
  assert.throws(
    () =>
      prepareGeminiContext({
        cwd: copyDir,
        hasGit: false,
        expectedWriter: { digest: 'sha256:copy999' },
        context: { includeWriterDiff: true },
      }),
    /GEMINI_CONTEXT_REQUIRED/,
  )

  const copyPrepared = prepareGeminiContext({
    cwd: copyDir,
    hasGit: false,
    role: 'sanitized_auditor',
    expectedWriter: { digest: 'sha256:copy999' },
    context: { includeWriterDiff: true, files: ['changed.ts'] },
  })
  assert.deepEqual(copyPrepared.files, ['changed.ts'])
  assert.equal(copyPrepared.evidence.frozenWriterDigest, 'sha256:copy999')
  assert.equal(copyPrepared.evidence.gitDiffBytes, 0)
})

test('prepareGeminiContext anti-fake-review guard enforces evidence for review roles & expectedWriter, allows pure reasoning for scout/coordinator', (t) => {
  const dir = makeTempDir(t)

  for (const role of ['strict_auditor', 'sanitized_auditor']) {
    assert.throws(
      () => prepareGeminiContext({ cwd: dir, role }),
      /GEMINI_CONTEXT_REQUIRED/,
    )
  }
  assert.throws(
    () =>
      prepareGeminiContext({
        cwd: dir,
        role: 'scout',
        expectedWriter: { digest: 'sha256:writer' },
      }),
    /GEMINI_CONTEXT_REQUIRED/,
  )
  for (const role of ['scout', 'coordinator']) {
    const res = prepareGeminiContext({ cwd: dir, role })
    assert.deepEqual(res.files, [])
    assert.equal(res.evidence.totalBytes, 0)
    assert.equal(res.evidence.gitDiffBytes, 0)
  }
})

test('readBoundedGeminiOutput enforces boundary, symlink, hardlink, size, and missing file checks', (t) => {
  const root = makeTempDir(t)
  const allowedDir = join(root, 'outputs')
  const outsideDir = join(root, 'outside')
  mkdirSync(allowedDir, { recursive: true })
  mkdirSync(outsideDir, { recursive: true })

  const validFile = join(allowedDir, 'run1.md')
  const payload = 'Hello Gemini 输出 🚀\n'
  writeFileSync(validFile, payload, 'utf8')
  assert.equal(readBoundedGeminiOutput(validFile, allowedDir), payload)

  const symInside = join(allowedDir, 'sym-inside.md')
  symlinkSync(validFile, symInside)
  assert.throws(() => readBoundedGeminiOutput(symInside, allowedDir), /SYMLINK/)

  const outsideFile = join(outsideDir, 'secret.md')
  writeFileSync(outsideFile, 'secret', 'utf8')
  const symOutside = join(allowedDir, 'sym-outside.md')
  symlinkSync(outsideFile, symOutside)
  assert.throws(() => readBoundedGeminiOutput(symOutside, allowedDir), /SYMLINK/)

  assert.throws(() => readBoundedGeminiOutput(outsideFile, allowedDir), /ESCAPE/)
  assert.throws(
    () => readBoundedGeminiOutput(join(allowedDir, '..', 'outside', 'secret.md'), allowedDir),
    /ESCAPE/,
  )

  const hardlinkFile = join(allowedDir, 'hardlink.md')
  linkSync(outsideFile, hardlinkFile)
  assert.throws(() => readBoundedGeminiOutput(hardlinkFile, allowedDir), /HARDLINK/)

  const bigFile = join(allowedDir, 'big.md')
  writeFileSync(bigFile, 'x'.repeat(1024), 'utf8')
  assert.throws(() => readBoundedGeminiOutput(bigFile, allowedDir, 512), /TOO_LARGE/)

  assert.throws(
    () => readBoundedGeminiOutput(join(allowedDir, 'nonexistent.md'), allowedDir),
    /MISSING/,
  )
})

test('gemini-run-mcp fixture matches real v1.1.0 MCP wire protocol (targets/sessionIds/items)', async (t) => {
  const fixturePath = resolve('tests/fixtures/gemini-run-mcp')
  const dataDir = makeTempDir(t, 'omen-gemini-fixture-')

  assert.throws(() => {
    execFileSync(fixturePath, ['auth', 'status'], {
      env: { ...process.env, GEMINI_MCP_DATA_DIR: dataDir },
      stdio: 'pipe',
    })
  })

  writeFileSync(
    join(dataDir, 'auth.json'),
    JSON.stringify({ authStatus: 'ok', cookie: 'sid=abc', email: 'dev@example.com', models: [] }),
  )
  const statusOut = execFileSync(fixturePath, ['auth', 'status'], {
    env: { ...process.env, GEMINI_MCP_DATA_DIR: dataDir },
    encoding: 'utf8',
  })
  assert.match(statusOut, /dev@example\.com/)
  assert.match(statusOut, /Status: ok/)

  const child = spawn(fixturePath, [], {
    env: {
      ...process.env,
      GEMINI_MCP_DATA_DIR: dataDir,
      GEMINI_MCP_CONFIG: JSON.stringify({
        maxConcurrent: 2,
        dataDir,
        maxInlineOutputChars: 120,
      }),
    },
    stdio: ['pipe', 'pipe', 'pipe'],
  })
  t.after(() => {
    if (!child.killed) child.kill()
  })

  let nextId = 1
  const pending = new Map()
  const rl = createInterface({ input: child.stdout })
  rl.on('line', (line) => {
    const msg = JSON.parse(line)
    const resolver = pending.get(msg.id)
    if (resolver) {
      pending.delete(msg.id)
      resolver(msg)
    }
  })

  const rpc = (method, params) => {
    const id = nextId++
    return new Promise((resolveRpc) => {
      pending.set(id, resolveRpc)
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n')
    })
  }
  const callTool = async (name, args) => {
    const res = await rpc('tools/call', { name, arguments: args })
    return JSON.parse(res.result.content[0].text)
  }

  const init = await rpc('initialize', { protocolVersion: '2025-11-25' })
  assert.equal(init.result.serverInfo.name, 'gemini-run-mcp')
  child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized', params: {} }) + '\n')
  const listed = await rpc('tools/list', {})
  assert.deepEqual(
    listed.result.tools.map((tool) => tool.name),
    ['gemini_run', 'gemini_wait', 'gemini_cancel'],
  )

  const slow = await callTool('gemini_run', { prompt: '[SLOW_MS:5000] slow task', model: 'neon' })
  assert.equal(slow.ok, true)
  assert.match(slow.sessionId, /^g_[0-9a-f]{16}$/)
  assert.match(slow.runId, /^run_[0-9a-f]{16}$/)

  const fast = await callTool('gemini_run', { prompt: '[TRUNCATED:1500]', model: 'neon', reasoningEffort: 'high' })
  assert.equal(fast.ok, true)

  const overCap = await callTool('gemini_run', { prompt: 'third lane' })
  assert.equal(overCap.ok, false)
  assert.equal(overCap.code, 'capacity-full')

  const fastWait = await callTool('gemini_wait', {
    targets: [{ sessionId: fast.sessionId, runId: fast.runId }],
    mode: 'all',
    waitMs: 5000,
    includeOutput: true,
  })
  assert.equal(fastWait.waitExpired, false)
  assert.equal(fastWait.items[0].status, 'completed')
  assert.equal(fastWait.items[0].truncated, true)
  const fullContent = readBoundedGeminiOutput(fastWait.items[0].outputPath, join(dataDir, 'outputs'))
  assert.equal(fullContent.length, 1500)

  const cancelled = await callTool('gemini_cancel', { sessionIds: [slow.sessionId] })
  assert.equal(cancelled.items[0].status, 'cancelled')
  assert.equal(cancelled.items[0].cloudStopped, true)

  const seedRun = await callTool('gemini_run', { prompt: '[SESSION_SEED] hello' })
  const seedDone = await callTool('gemini_wait', {
    targets: [{ sessionId: seedRun.sessionId, runId: seedRun.runId }],
    waitMs: 5000,
  })
  assert.match(seedDone.items[0].conversationId, /^c_fixture_/)

  const contRun = await callTool('gemini_run', {
    prompt: '[SESSION_CONTINUE] follow-up',
    sessionId: seedDone.items[0].conversationId,
  })
  const contDone = await callTool('gemini_wait', {
    targets: [{ sessionId: contRun.sessionId, runId: contRun.runId }],
    waitMs: 5000,
  })
  assert.equal(contDone.items[0].status, 'completed')
  assert.equal(contDone.items[0].conversationId, seedDone.items[0].conversationId)

  const standaloneDir = makeTempDir(t, 'omen-gemini-bin-')
  const copiedBin = join(standaloneDir, 'gemini-run-mcp')
  copyFileSync(fixturePath, copiedBin)
  chmodSync(copiedBin, 0o700)
  const crashChild = spawn(copiedBin, [], {
    env: { ...process.env, GEMINI_MCP_DATA_DIR: dataDir },
    stdio: ['pipe', 'pipe', 'pipe'],
  })
  crashChild.stdin.write(
    JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method: 'tools/call',
      params: { name: 'gemini_run', arguments: { prompt: '[CRASH_AFTER_SUBMIT]' } },
    }) + '\n',
  )
  const exitCode = await new Promise((resolveExit) => crashChild.once('exit', resolveExit))
  assert.equal(exitCode, 1)

  child.stdin.end()
})
