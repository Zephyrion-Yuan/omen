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
  truncateSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { createInterface } from 'node:readline'
import { contextSpec } from '../dist/types.js'
import {
  captureGeminiHostPatch,
  cleanupSealedBundleDir,
  enforceGeminiContextEvidence,
  hasVerifiedContextEvidence,
  isCodeReviewRole,
  MAX_DIFF_BYTES,
  MAX_GEMINI_OUTPUT_BYTES,
  prepareGeminiContext,
  readBoundedGeminiOutput,
} from '../dist/gemini-context.js'
import { lstatSync, readFileSync, readlinkSync } from 'node:fs'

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

test('GEM-01: seal literal paths without glob expansion or collisions with declared roots', (t) => {
  const bundles = []
  t.after(() => bundles.forEach(cleanupSealedBundleDir))
  const cwd = makeTempDir(t)
  mkdirSync(join(cwd, 'pages'))
  const files = [
    'pages/[id].tsx', '!foo.ts', 'a*b', 'a?b', '{a,b}', 'a]', 'a\\b',
    '[id].ts', '[id].ts ', ' x', 'x ', 'x', '.omen-literal', 'pages/id.tsx',
  ]
  assert.equal(contextSpec.safeParse({ files: ['  '] }).success, false)
  const context = contextSpec.parse({ files: [...files, '!foo.ts'] })
  for (const file of files) writeFileSync(join(cwd, file), file)
  const prepare = (attempt) => {
    const bundleDir = join(cwd, attempt)
    const result = prepareGeminiContext({ cwd, context, bundleDir })
    bundles.push(bundleDir)
    return result
  }
  const first = prepare('first')
  assert.deepEqual(first.bundleFiles, prepare('second').bundleFiles)
  assert.deepEqual(first.files, files)
  assert.equal(first.evidence.expectedFiles, files.length)
  assert.deepEqual(first.bundleFiles.slice(-2), files.slice(-2))
  const map = JSON.parse(first.extraPromptPrefix.slice(first.extraPromptPrefix.indexOf('{')))
  first.bundleFiles.forEach((name, i) => {
    assert.doesNotMatch(name, /^!|[*?[\]{}\\]|^\s|\s$/)
    if (files[i] !== files[i].trim()) assert.match(name, /^\.omen-literal-1\//)
    assert.equal(map[name] ?? name, files[i])
    assert.equal(readFileSync(join(first.bundleDir, name), 'utf8'), files[i])
    assert.equal(first.evidence.files[i].path, files[i])
  })
})

test('Gemini identifies native media by content even when the extension disagrees', (t) => {
  const cwd = makeTempDir(t)
  const media = [
    Buffer.from('89504e470d0a1a0a', 'hex'), Buffer.from('ffd8ffe0', 'hex'),
    'GIF87a', 'GIF89a', 'RIFF....WEBP', 'RIFF....WAVE', '%PDF-', 'ID3x',
    Buffer.from('fffb9064', 'hex'), '....ftypmp42', '....ftypqt  ',
  ]
  const files = media.map((buf, i) => {
    const path = i + '.ts'
    writeFileSync(join(cwd, path), buf)
    return path
  })
  writeFileSync(join(cwd, 'text.png'), 'no image here')
  const { evidence } = prepareGeminiContext({ cwd, context: { files: [...files, 'text.png'] } })
  assert.equal(evidence.expectedMediaFiles, media.length)
  assert.equal(evidence.expectedTextFiles, 1)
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

test('R5-03: required Gemini context needs source bytes, including when a file is declared', (t) => {
  const cwd = makeTempDir(t)
  writeFileSync(join(cwd, 'empty.ts'), '')
  const context = { files: ['empty.ts'] }
  for (const opts of [
    { role: 'strict_auditor' },
    { requireContext: true },
    { expectedWriter: { digest: 'writer' } },
  ]) {
    assert.throws(
      () => prepareGeminiContext({ cwd, context, ...opts }),
      /GEMINI_CONTEXT_REQUIRED/,
    )
  }
  const empty = prepareGeminiContext({ cwd, context }).evidence
  assert.equal(empty.files.length, 1)
  assert.equal(hasVerifiedContextEvidence(empty), false)

  const patch = join(cwd, 'review.diff')
  writeFileSync(patch, '+export const value = 1\n')
  const { evidence, bundleFiles, bundleDir } = prepareGeminiContext({
    cwd,
    context,
    bundleDir: join(cwd, 'sealed'),
    role: 'strict_auditor',
    preparedDiff: { path: patch },
  })
  cleanupSealedBundleDir(bundleDir)
  assert.deepEqual(bundleFiles, ['empty.ts', '.omen-context.diff'])
  assert.equal(evidence.totalBytes, 0)
  assert.ok(evidence.gitDiffBytes > 0)
  assert.equal(evidence.expectedFiles, 2)
  assert.equal(hasVerifiedContextEvidence({ ...evidence, sentFiles: 1 }), true)
  assert.equal(hasVerifiedContextEvidence({ ...evidence, sentFiles: 0, unchangedFiles: 2 }), true)
  assert.equal(hasVerifiedContextEvidence(evidence), true)
  assert.equal(hasVerifiedContextEvidence({ ...evidence, inlineEncodedBytes: 0 }), true)
  assert.equal(hasVerifiedContextEvidence({ ...evidence, inlineEncodedBytes: 0, uploadedFiles: 1 }), true)

  const job = { endpoint: { engine: 'gemini' }, workspace: { writer: false }, role: 'strict_auditor' }
  for (const contextEvidence of [
    empty,
    { ...evidence, truncated: true },
    { ...evidence, sentFiles: 1, unchangedFiles: 0, inlineEncodedBytes: 100 },
    { ...evidence, inlineEncodedBytes: 0, uploadedFiles: 0 },
    { ...evidence, filesDelivered: 0, bytesDelivered: 0 },
  ]) {
    assert.equal(hasVerifiedContextEvidence(contextEvidence), false)
    const checked = enforceGeminiContextEvidence(job, {
      answer: 'reviewed',
      verified: true,
      verifiedDigest: 'stale',
      contextEvidence,
    })
    assert.equal(checked.fault, 'task')
    assert.equal(checked.verified, false)
    assert.equal(checked.verifiedDigest, undefined)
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
  assert.equal(MAX_GEMINI_OUTPUT_BYTES, 16 * 1024 * 1024)
  truncateSync(bigFile, MAX_GEMINI_OUTPUT_BYTES)
  assert.equal(readBoundedGeminiOutput(bigFile, allowedDir).length, MAX_GEMINI_OUTPUT_BYTES)
  truncateSync(bigFile, MAX_GEMINI_OUTPUT_BYTES + 1)
  assert.throws(() => readBoundedGeminiOutput(bigFile, allowedDir), /GEMINI_OUTPUT_TOO_LARGE/)

  assert.throws(
    () => readBoundedGeminiOutput(join(allowedDir, 'nonexistent.md'), allowedDir),
    /MISSING/,
  )
})

test('gemini-run-mcp fixture reports CLI auth status', (t) => {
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
})

test('gemini-run-mcp fixture matches a2b7dd1 MCP wire protocol (targets/sessionIds/items)', async (t) => {
  const fixturePath = resolve('tests/fixtures/gemini-run-mcp')
  const dataDir = makeTempDir(t, 'omen-gemini-fixture-')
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

  for (const [name, args] of [
    ['gemini_run', { prompt: 'x', effort: 'low' }],
    ['gemini_run', { prompt: 'x', reasoningEffort: 'xhigh' }],
    ['gemini_wait', { targets: [{ sessionId: 'bad' }] }],
    ['gemini_cancel', { sessionIds: [] }],
  ]) assert.equal((await callTool(name, args)).code, 'tool-error')

  const slow = await callTool('gemini_run', { prompt: '[SLOW_MS:5000] slow task', model: 'neon' })
  assert.equal(slow.ok, true)
  assert.match(slow.sessionId, /^g_[0-9a-f]{16}$/)
  assert.match(slow.runId, /^run_[0-9a-f]{16}$/)

  writeFileSync(join(dataDir, 'context.ts'), 'x'.repeat(49152))
  const fast = await callTool('gemini_run', {
    prompt: '[TRUNCATED:1500]', model: 'neon', reasoningEffort: 'high', cwd: dataDir, files: ['context.ts'],
  })
  assert.equal(fast.ok, true)
  assert.equal(fast.resolved.context.mode, 'bundle')
  assert.equal(fast.resolved.context.uploadedFiles, 1)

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
  const stopped = await callTool('gemini_wait', { sessionIds: [slow.sessionId], waitMs: 0 })
  assert.equal(stopped.items[0].cloudStopped, true)
  const late = await callTool('gemini_cancel', { sessionIds: [fast.sessionId] })
  assert.equal(late.items[0].status, 'already-terminal')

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

test('R1-03, R1-04, R1-05 & Neon #10: staged/working Git patch, Git untracked + Copy writer diffs, immutable bundle, and resume guard', (t) => {
  // R1-03: Real staged vs working Git semantics via captureGeminiHostPatch
  const repo = makeTempDir(t, 'omen-r103-git-')
  initGitRepo(repo)
  writeFileSync(join(repo, 'app.txt'), 'v1-committed\n')
  execFileSync('git', ['add', 'app.txt'], { cwd: repo })
  execFileSync('git', ['commit', '-q', '-m', 'init'], { cwd: repo })
  writeFileSync(join(repo, 'app.txt'), 'v2-staged\n')
  execFileSync('git', ['add', 'app.txt'], { cwd: repo })
  writeFileSync(join(repo, 'app.txt'), 'v3-working\n')

  const stagedPatch = captureGeminiHostPatch({
    repoPath: repo,
    workspacePath: repo,
    hasGit: true,
    context: { files: [], gitDiff: 'staged', includeWriterDiff: false },
  })
  assert.ok(stagedPatch && stagedPatch.bytes > 0)
  assert.match(stagedPatch.diff, /-v1-committed/)
  assert.match(stagedPatch.diff, /\+v2-staged/)
  assert.doesNotMatch(stagedPatch.diff, /v3-working/)

  const workingPatch = captureGeminiHostPatch({
    repoPath: repo,
    workspacePath: repo,
    hasGit: true,
    context: { files: [], gitDiff: 'working', includeWriterDiff: false },
  })
  assert.ok(workingPatch && workingPatch.bytes > 0)
  assert.match(workingPatch.diff, /-v2-staged/)
  assert.match(workingPatch.diff, /\+v3-working/)
  assert.doesNotMatch(workingPatch.diff, /v1-committed/)

  // R1-04: Git frozen writer with ONLY a newly created untracked file
  const gitWriter = makeTempDir(t, 'omen-r104-git-')
  initGitRepo(gitWriter)
  writeFileSync(join(gitWriter, 'existing.txt'), 'base\n')
  execFileSync('git', ['add', 'existing.txt'], { cwd: gitWriter })
  execFileSync('git', ['commit', '-q', '-m', 'base'], { cwd: gitWriter })
  const baseCommit = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: gitWriter, encoding: 'utf8' }).trim()
  writeFileSync(join(gitWriter, 'brand-new.ts'), 'export const added = 42\n')

  const newOnlyPatch = captureGeminiHostPatch({
    repoPath: gitWriter,
    workspacePath: gitWriter,
    hasGit: true,
    context: { files: [], includeWriterDiff: true },
    expectedWriter: {
      workspace: { kind: 'git', writer: true, path: gitWriter, identity: 'id1', common: join(gitWriter, '.git'), branch: 'omen/w', base: baseCommit },
      digest: 'sha256:git-new-only',
    },
  })
  assert.ok(newOnlyPatch && newOnlyPatch.bytes > 0, 'untracked new file must produce non-empty writer diff')
  assert.match(newOnlyPatch.diff, /\+\+\+ b\/brand-new\.ts/)
  assert.match(newOnlyPatch.diff, /\+export const added = 42/)

  // R1-04: Copy frozen writer covering add, modify, and delete
  const copyParent = makeTempDir(t, 'omen-r104-copy-')
  const baseDir = join(copyParent, 'base')
  const workDir = join(copyParent, 'work')
  mkdirSync(baseDir, { recursive: true })
  mkdirSync(workDir, { recursive: true })
  writeFileSync(join(baseDir, 'keep.txt'), 'line1\nold\n')
  writeFileSync(join(baseDir, 'removed.txt'), 'bye\n')
  writeFileSync(join(workDir, 'keep.txt'), 'line1\nnew\n')
  writeFileSync(join(workDir, 'added.txt'), 'hello\n')

  const copyPatch = captureGeminiHostPatch({
    repoPath: copyParent,
    workspacePath: workDir,
    hasGit: false,
    context: { files: [], includeWriterDiff: true },
    expectedWriter: {
      workspace: { kind: 'copy', writer: true, path: workDir, identity: 'id2', origin: copyParent, originIdentity: 'oid', baseline: 'b1' },
      digest: 'sha256:copy-writer',
    },
  })
  assert.ok(copyPatch && copyPatch.bytes > 0)
  assert.match(copyPatch.diff, /\+\+\+ b\/added\.txt/)
  assert.match(copyPatch.diff, /--- a\/removed\.txt/)
  assert.match(copyPatch.diff, /-old/)
  assert.match(copyPatch.diff, /\+new/)

  // R1-05 & R2-12: Immutable per-attempt bundle is exclusively created, sealed read-only (0o500/0o400),
  // resists post-preparation source mutation (zero TOCTOU), and cleans up via cleanupSealedBundleDir
  const srcDir = makeTempDir(t, 'omen-r105-src-')
  const bundleParent = makeTempDir(t, 'omen-r105-bundle-')
  const bundleDir = join(bundleParent, 'attempt-1')
  writeFileSync(join(srcDir, 'secret.ts'), 'const version = 1\n')
  const prepared = prepareGeminiContext({
    cwd: srcDir,
    role: 'strict_auditor',
    bundleDir,
    context: { files: ['secret.ts'], includeWriterDiff: false },
  })
  t.after(() => cleanupSealedBundleDir(bundleDir))
  assert.equal(lstatSync(prepared.bundleDir).mode & 0o777, 0o500, 'bundleDir must be sealed 0o500')
  assert.equal(lstatSync(join(prepared.bundleDir, 'secret.ts')).mode & 0o777, 0o400, 'bundled file must be sealed 0o400')
  assert.throws(
    () =>
      prepareGeminiContext({
        cwd: srcDir,
        role: 'strict_auditor',
        bundleDir,
        context: { files: ['secret.ts'], includeWriterDiff: false },
      }),
    /EEXIST|already exists|GEMINI_CONTEXT/i,
  )
  writeFileSync(join(srcDir, 'secret.ts'), 'const version = 999 // MUTATED AFTER PREP\n')
  const bundledContent = readFileSync(join(prepared.bundleDir, 'secret.ts'), 'utf8')
  assert.equal(bundledContent, 'const version = 1\n')
  assert.equal(sha256(bundledContent), prepared.evidence.files[0].sha256)
  cleanupSealedBundleDir(prepared.bundleDir)

  // Neon #10: Resuming strict_auditor without expectedWriter does not require re-uploading context
  const resumed = prepareGeminiContext({ cwd: srcDir, role: 'strict_auditor', resuming: true })
  assert.equal(resumed.evidence.files.length, 0)
  assert.equal(MAX_DIFF_BYTES, 16 * 1024 * 1024)
})

test('R2-02, R2-05 & R2-15: production frozenGit view capture, Copy mode/BOM/newline diffs, and 16 MiB diff cap', async (t) => {
  // R2-02: Real production frozen Git reader view (0-byte .git placeholder + frozenGit metadata)
  const prodRoot = makeTempDir(t, 'omen-r202-prod-')
  const prevState = process.env.XDG_STATE_HOME
  process.env.XDG_STATE_HOME = join(prodRoot, 'state')
  t.after(() => {
    if (prevState === undefined) delete process.env.XDG_STATE_HOME
    else process.env.XDG_STATE_HOME = prevState
  })
  const repoDir = join(prodRoot, 'repo')
  mkdirSync(repoDir, { recursive: true })
  initGitRepo(repoDir)
  writeFileSync(join(repoDir, '.gitignore'), 'important.ts\n')
  writeFileSync(join(repoDir, 'tracked.ts'), 'export const a = 1\n')
  execFileSync('git', ['add', '.gitignore', 'tracked.ts'], { cwd: repoDir })
  execFileSync('git', ['commit', '-q', '-m', 'base'], { cwd: repoDir })
  const baseCommit = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: repoDir, encoding: 'utf8' }).trim()
  const { allocate, checkpoint, ensureFrozenReaderViewSync } = await import('../dist/work.js')
  const { endpoint } = await import('../dist/types.js')
  const { privateDir, dir } = await import('../dist/paths.js')
  const repoObj = { path: repoDir, network: true, write: true, web: false, warmMs: 30000, cacheVerification: false, sources: '*', accountScope: 'shared', toolDirs: [], deps: [], verify: ['true'], egressHosts: [] }
  const writerLease = allocate(repoObj, 'r202-w1', true, { writerKind: 'git', deps: [], toolDirs: [], verify: ['true'], verifyKind: 'command' })
  t.after(() => rmSync(writerLease.path, { recursive: true, force: true }))
  writeFileSync(join(writerLease.path, 'tracked.ts'), 'export const a = 2\n')
  writeFileSync(join(writerLease.path, 'untracked-new.ts'), 'export const b = 99\n')
  // R3-02: Also include a new symlink and a force-added ignored file in the writer checkpoint!
  symlinkSync('tracked.ts', join(writerLease.path, 'alias.ts'))
  writeFileSync(join(writerLease.path, 'important.ts'), 'export const forced = true\n')
  execFileSync('git', ['add', '-f', 'important.ts'], { cwd: writerLease.path })
  privateDir(dir('r202-w1-att'))
  const writerJob = {
    attempt: 'r202-w1-att',
    task: 'r202-w1',
    run: 'r202-run',
    epoch: 1,
    source: 'codex/gpt-5.4-astra',
    endpoint: endpoint.parse({ engine: 'codex', provider: 'codex', model: 'gpt-5.4-astra', pool: 'astra', tier: 4, caps: ['read', 'code'], groups: ['codex'], quota: 'passive', enabled: true }),
    repo: repoObj,
    workspace: writerLease,
    goal: 'edit',
    timeout: 60000,
  }
  const ckpt = checkpoint(writerJob)
  const fakeJob = {
    attempt: 'r202-att',
    task: 'r202-task',
    run: 'r202-run',
    epoch: 1,
    source: 'gemini/carbon',
    endpoint: endpoint.parse({ engine: 'gemini', provider: 'gemini', model: 'ultra', pool: 'carbon', tier: 4, caps: ['read', 'audit'], groups: ['gemini'], quota: 'passive', enabled: true }),
    repo: repoObj,
    workspace: { kind: 'reader', path: writerLease.path, identity: writerLease.identity, writer: false },
    goal: 'audit',
    timeout: 60000,
    expectedWriter: { workspace: writerLease, digest: ckpt.digest },
  }
  const frozen = ensureFrozenReaderViewSync(fakeJob, [])
  try {
    assert.equal(lstatSync(join(frozen.viewPath, '.git')).size, 0, 'production frozen Git view has 0-byte .git placeholder')
    const frozenPatch = captureGeminiHostPatch({
      repoPath: repoDir,
      workspacePath: frozen.viewPath,
      hasGit: true,
      context: { files: [], includeWriterDiff: true },
      expectedWriter: fakeJob.expectedWriter,
      frozenGit: frozen.frozenGit,
    })
    assert.ok(frozenPatch && frozenPatch.bytes > 0)
    assert.match(frozenPatch.diff, /-export const a = 1/)
    assert.match(frozenPatch.diff, /\+export const a = 2/)
    assert.match(frozenPatch.diff, /\+\+\+ b\/untracked-new\.ts/)
    assert.match(frozenPatch.diff, /\+export const b = 99/)
    assert.match(frozenPatch.diff, /new file mode 120000[\s\S]*\+\+\+ b\/alias\.ts[\s\S]*\+tracked\.ts/, 'R3-02: frozen diff must include new symlink with mode 120000')
    assert.match(frozenPatch.diff, /\+\+\+ b\/important\.ts[\s\S]*\+export const forced = true/, 'R3-02: frozen diff must include force-added ignored file')
  } finally {
    cleanupSealedBundleDir(frozen.viewPath)
  }

  // R2-05: Copy writer diff detects exec mode change, UTF-8 BOM addition, and final-newline addition
  const copyParent = makeTempDir(t, 'omen-r205-copy-')
  const baseDir = join(copyParent, 'base')
  const workDir = join(copyParent, 'work')
  mkdirSync(baseDir, { recursive: true })
  mkdirSync(workDir, { recursive: true })
  writeFileSync(join(baseDir, 'run.sh'), '#!/bin/sh\necho hi\n', { mode: 0o644 })
  writeFileSync(join(workDir, 'run.sh'), '#!/bin/sh\necho hi\n', { mode: 0o755 })
  writeFileSync(join(baseDir, 'bom.txt'), 'hello\n')
  writeFileSync(join(workDir, 'bom.txt'), Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from('hello\n')]))
  writeFileSync(join(baseDir, 'nl.txt'), 'a\nold\nx')
  writeFileSync(join(workDir, 'nl.txt'), 'a\nnew\nx\n')

  const copyPatch = captureGeminiHostPatch({
    repoPath: copyParent,
    workspacePath: workDir,
    hasGit: false,
    context: { files: [], includeWriterDiff: true },
    expectedWriter: {
      workspace: { kind: 'copy', writer: true, path: workDir, identity: 'id-r205', origin: copyParent, originIdentity: 'oid', baseline: 'b1' },
      digest: 'sha256:r205',
    },
  })
  assert.ok(copyPatch && copyPatch.bytes > 0)
  assert.match(copyPatch.diff, /old mode 100644[\s\S]*new mode 100755/)
  assert.match(copyPatch.diff, /bom\.txt/)
  assert.match(copyPatch.diff, /No newline at end of file/)
  assert.match(copyPatch.diff, /\+x\n/)

  // R2-15: 16 MiB Git diff cap enforced
  const bigRepo = makeTempDir(t, 'omen-r215-big-')
  initGitRepo(bigRepo)
  writeFileSync(join(bigRepo, 'big.txt'), 'init\n')
  execFileSync('git', ['add', 'big.txt'], { cwd: bigRepo })
  execFileSync('git', ['commit', '-q', '-m', 'init'], { cwd: bigRepo })
  writeFileSync(join(bigRepo, 'big.txt'), 'A'.repeat(17 * 1024 * 1024) + '\n')
  execFileSync('git', ['add', 'big.txt'], { cwd: bigRepo })
  assert.throws(
    () =>
      captureGeminiHostPatch({
        repoPath: bigRepo,
        workspacePath: bigRepo,
        hasGit: true,
        context: { files: [], gitDiff: 'staged', includeWriterDiff: false },
      }),
    /GEMINI_CONTEXT_DIFF_TOO_LARGE/,
  )
})

test('R4-02: frozen writer diff, copy writer diff, and context.files preserve valid filenames beginning with ".."', async (t) => {
  // 1. Production frozen Git reader view with a force-added ignored file named "..config.ts"
  const prodRoot = makeTempDir(t, 'omen-r402-prod-')
  const prevState = process.env.XDG_STATE_HOME
  process.env.XDG_STATE_HOME = join(prodRoot, 'state')
  t.after(() => {
    if (prevState === undefined) delete process.env.XDG_STATE_HOME
    else process.env.XDG_STATE_HOME = prevState
  })

  const repoDir = join(prodRoot, 'repo')
  mkdirSync(repoDir, { recursive: true })
  initGitRepo(repoDir)
  writeFileSync(join(repoDir, '.gitignore'), '..config.ts\n')
  writeFileSync(join(repoDir, 'base.ts'), 'export const base = 1\n')
  execFileSync('git', ['add', '.gitignore', 'base.ts'], { cwd: repoDir })
  execFileSync('git', ['commit', '-q', '-m', 'base'], { cwd: repoDir })

  const { allocate, checkpoint, ensureFrozenReaderViewSync } = await import('../dist/work.js')
  const { endpoint } = await import('../dist/types.js')
  const { privateDir, dir } = await import('../dist/paths.js')

  const repoObj = {
    path: repoDir,
    network: true,
    write: true,
    web: false,
    warmMs: 30000,
    cacheVerification: false,
    sources: '*',
    accountScope: 'shared',
    toolDirs: [],
    deps: [],
    verify: ['true'],
    egressHosts: [],
  }
  const writerLease = allocate(repoObj, 'r402-w1', true, {
    writerKind: 'git',
    deps: [],
    toolDirs: [],
    verify: ['true'],
    verifyKind: 'command',
  })
  t.after(() => rmSync(writerLease.path, { recursive: true, force: true }))

  writeFileSync(join(writerLease.path, '..config.ts'), 'export const dotdot = "frozen"\n')
  execFileSync('git', ['add', '-f', '..config.ts'], { cwd: writerLease.path })
  privateDir(dir('r402-w1-att'))
  const writerJob = {
    attempt: 'r402-w1-att',
    task: 'r402-w1',
    run: 'r402-run',
    epoch: 1,
    source: 'codex/gpt-5.4-astra',
    endpoint: endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-5.4-astra',
      pool: 'astra',
      tier: 4,
      caps: ['read', 'code'],
      groups: ['codex'],
      quota: 'passive',
      enabled: true,
    }),
    repo: repoObj,
    workspace: writerLease,
    goal: 'edit',
    timeout: 60000,
  }
  const ckpt = checkpoint(writerJob)
  const fakeJob = {
    attempt: 'r402-att',
    task: 'r402-task',
    run: 'r402-run',
    epoch: 1,
    source: 'gemini/carbon',
    endpoint: endpoint.parse({
      engine: 'gemini',
      provider: 'gemini',
      model: 'ultra',
      pool: 'carbon',
      tier: 4,
      caps: ['read', 'audit'],
      groups: ['gemini'],
      quota: 'passive',
      enabled: true,
    }),
    repo: repoObj,
    workspace: { kind: 'reader', path: writerLease.path, identity: writerLease.identity, writer: false },
    goal: 'audit',
    timeout: 60000,
    expectedWriter: { workspace: writerLease, digest: ckpt.digest },
  }
  const frozen = ensureFrozenReaderViewSync(fakeJob, [])
  try {
    const frozenPatch = captureGeminiHostPatch({
      repoPath: repoDir,
      workspacePath: frozen.viewPath,
      hasGit: true,
      context: { files: [], includeWriterDiff: true },
      expectedWriter: fakeJob.expectedWriter,
      frozenGit: frozen.frozenGit,
    })
    assert.ok(frozenPatch && frozenPatch.bytes > 0, 'frozen writer diff must include ..config.ts')
    assert.match(frozenPatch.diff, /diff --git a\/\.\.config\.ts b\/\.\.config\.ts/)
    assert.match(frozenPatch.diff, /\+\+\+ b\/\.\.config\.ts/)
    assert.match(frozenPatch.diff, /\+export const dotdot = "frozen"/)

    // Verify prepareGeminiContext also accepts "..config.ts" directly
    const prepared = prepareGeminiContext({
      cwd: frozen.viewPath,
      role: 'strict_auditor',
      context: { files: ['..config.ts'] },
    })
    assert.deepEqual(prepared.files, ['..config.ts'])
  } finally {
    cleanupSealedBundleDir(frozen.viewPath)
  }

  // 2. Copy writer workspace with "..config.ts"
  const copyParent = makeTempDir(t, 'omen-r402-copy-')
  const baseDir = join(copyParent, 'base')
  const workDir = join(copyParent, 'work')
  mkdirSync(baseDir, { recursive: true })
  mkdirSync(workDir, { recursive: true })
  writeFileSync(join(baseDir, 'keep.ts'), 'export const keep = 1\n')
  writeFileSync(join(workDir, 'keep.ts'), 'export const keep = 1\n')
  writeFileSync(join(workDir, '..config.ts'), 'export const dotdot = "copy"\n')

  const copyPatch = captureGeminiHostPatch({
    repoPath: copyParent,
    workspacePath: workDir,
    hasGit: false,
    context: { files: [], includeWriterDiff: true },
    expectedWriter: {
      workspace: {
        kind: 'copy',
        writer: true,
        path: workDir,
        identity: 'id-r402',
        origin: copyParent,
        originIdentity: 'oid',
        baseline: 'b1',
      },
      digest: 'sha256:r402-copy',
    },
  })
  assert.ok(copyPatch && copyPatch.bytes > 0, 'copy writer diff must include ..config.ts')
  assert.match(copyPatch.diff, /diff --git a\/\.\.config\.ts b\/\.\.config\.ts/)
  assert.match(copyPatch.diff, /\+\+\+ b\/\.\.config\.ts/)
  assert.match(copyPatch.diff, /\+export const dotdot = "copy"/)
})

test('R4-03: added symlink patches with multiline targets apply byte-for-byte with real git apply', async (t) => {
  const prodRoot = makeTempDir(t, 'omen-r403-prod-')
  const prevState = process.env.XDG_STATE_HOME
  process.env.XDG_STATE_HOME = join(prodRoot, 'state')
  t.after(() => {
    if (prevState === undefined) delete process.env.XDG_STATE_HOME
    else process.env.XDG_STATE_HOME = prevState
  })

  const repoDir = join(prodRoot, 'repo')
  mkdirSync(repoDir, { recursive: true })
  initGitRepo(repoDir)
  writeFileSync(join(repoDir, 'base.txt'), 'base\n')
  execFileSync('git', ['add', 'base.txt'], { cwd: repoDir })
  execFileSync('git', ['commit', '-q', '-m', 'base'], { cwd: repoDir })

  const { allocate, checkpoint, ensureFrozenReaderViewSync } = await import('../dist/work.js')
  const { endpoint } = await import('../dist/types.js')
  const { privateDir, dir } = await import('../dist/paths.js')

  const repoObj = {
    path: repoDir,
    network: true,
    write: true,
    web: false,
    warmMs: 30000,
    cacheVerification: false,
    sources: '*',
    accountScope: 'shared',
    toolDirs: [],
    deps: [],
    verify: ['true'],
    egressHosts: [],
  }
  const writerLease = allocate(repoObj, 'r403-w1', true, {
    writerKind: 'git',
    deps: [],
    toolDirs: [],
    verify: ['true'],
    verifyKind: 'command',
  })
  t.after(() => rmSync(writerLease.path, { recursive: true, force: true }))

  const symlinkCases = [
    ['multi-no-nl', 'first\nsecond'],
    ['multi-with-nl', 'first\nsecond\n'],
    ['single-with-nl', 'base.txt\n'],
    ['crlf-no-nl', 'first\r\nsecond'],
    ['crlf-with-nl', 'first\r\nsecond\r\n'],
    ['only-nl', '\n'],
  ]
  for (const [name, target] of symlinkCases) {
    symlinkSync(target, join(writerLease.path, name))
  }

  privateDir(dir('r403-w1-att'))
  const writerJob = {
    attempt: 'r403-w1-att',
    task: 'r403-w1',
    run: 'r403-run',
    epoch: 1,
    source: 'codex/gpt-5.4-astra',
    endpoint: endpoint.parse({
      engine: 'codex',
      provider: 'codex',
      model: 'gpt-5.4-astra',
      pool: 'astra',
      tier: 4,
      caps: ['read', 'code'],
      groups: ['codex'],
      quota: 'passive',
      enabled: true,
    }),
    repo: repoObj,
    workspace: writerLease,
    goal: 'edit',
    timeout: 60000,
  }
  const ckpt = checkpoint(writerJob)
  const fakeJob = {
    attempt: 'r403-att',
    task: 'r403-task',
    run: 'r403-run',
    epoch: 1,
    source: 'gemini/carbon',
    endpoint: endpoint.parse({
      engine: 'gemini',
      provider: 'gemini',
      model: 'ultra',
      pool: 'carbon',
      tier: 4,
      caps: ['read', 'audit'],
      groups: ['gemini'],
      quota: 'passive',
      enabled: true,
    }),
    repo: repoObj,
    workspace: { kind: 'reader', path: writerLease.path, identity: writerLease.identity, writer: false },
    goal: 'audit',
    timeout: 60000,
    expectedWriter: { workspace: writerLease, digest: ckpt.digest },
  }
  const frozen = ensureFrozenReaderViewSync(fakeJob, [])
  try {
    const frozenPatch = captureGeminiHostPatch({
      repoPath: repoDir,
      workspacePath: frozen.viewPath,
      hasGit: true,
      context: { files: [], includeWriterDiff: true },
      expectedWriter: fakeJob.expectedWriter,
      frozenGit: frozen.frozenGit,
    })
    assert.ok(frozenPatch && frozenPatch.bytes > 0)
    assert.match(
      frozenPatch.diff,
      /diff --git a\/multi-no-nl b\/multi-no-nl\nnew file mode 120000\n--- \/dev\/null\n\+\+\+ b\/multi-no-nl\n@@ -0,0 \+1,2 @@\n\+first\n\+second\n\\ No newline at end of file\n/,
    )
    assert.match(
      frozenPatch.diff,
      /diff --git a\/multi-with-nl b\/multi-with-nl\nnew file mode 120000\n--- \/dev\/null\n\+\+\+ b\/multi-with-nl\n@@ -0,0 \+1,2 @@\n\+first\n\+second\n(?!\\ No newline at end of file)/,
    )

    // Apply the exact generated diff into a fresh git repo using real git apply
    const freshRepo = makeTempDir(t, 'omen-r403-apply-')
    initGitRepo(freshRepo)
    execFileSync('git', ['apply', '--whitespace=nowarn'], {
      cwd: freshRepo,
      input: frozenPatch.diff,
      stdio: ['pipe', 'pipe', 'pipe'],
    })
    for (const [name, expectedTarget] of symlinkCases) {
      assert.equal(lstatSync(join(freshRepo, name)).isSymbolicLink(), true, `${name} must be a symlink`)
      const actualTarget = readlinkSync(join(freshRepo, name), 'utf8')
      assert.equal(
        actualTarget,
        expectedTarget,
        `symlink target for ${name} must match byte-for-byte after git apply`,
      )
    }
  } finally {
    cleanupSealedBundleDir(frozen.viewPath)
  }
})
