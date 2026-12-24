import test from 'node:test'
import assert from 'node:assert/strict'
import { createServer as createHttpServer, request as httpRequest } from 'node:http'
import { createConnection, createServer as createTcpServer } from 'node:net'
import { once } from 'node:events'
import {
  chmodSync,
  closeSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { join } from 'node:path'
import { execFileSync, spawn, spawnSync } from 'node:child_process'

const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-darwin-test-')))
process.env.XDG_CONFIG_HOME = join(root, 'conf')
process.env.XDG_STATE_HOME = join(root, 'state')
process.on('exit', () => rmSync(root, { recursive: true, force: true }))

const {
  buildSeatbeltProfile,
  sbQuote,
  SANDBOX_EXEC,
  rewriteLocalBaseUrls,
  translateDarwinVerifyCmd,
  ensureOllamaMappedBaseUrl,
  resolveOllamaHostEnv,
  materializeDarwinDepLinks,
  buildDarwinReaderView,
  buildDarwinDepGitExcludeFile,
} = await import('../dist/sandbox-darwin.js')
const { resolveCodexNativeBinary } = await import('../dist/sandbox.js')
const { readBootId } = await import('../dist/supervisor.js')
const { parseDarwinVmStat, memoryAvailable } = await import('../dist/resources.js')
const {
  startEgressProxy,
  inspectProviderEgress,
  extractCodexBaseUrls,
  PROXY_KEY_SENTINEL,
} = await import('../dist/egress-proxy.js')
const { profileHome } = await import('../dist/profiles.js')
const { flockSync, flockAsync } = await import('../dist/flock.js')
const { kernelLock } = await import('../dist/work.js')
const { resolveProjectTools } = await import('../dist/toolchain.js')
const { parseDarwinScutilProxy } = await import('../dist/network.js')
const { privateDir, resolveSocketDir, state } = await import('../dist/paths.js')
privateDir(state)

test('buildSeatbeltProfile: generates strict fail-closed write/read/literal/network SBPL and rejects control chars', () => {
  const offlineReader = buildSeatbeltProfile({
    userHome: '/Users/alice',
    readRoots: ['/Users/alice/repos/demo', '/tmp/sb-home', '/tmp/sb-tmp'],
    readLiterals: ['/Users/alice/.local/bin/uv'],
    writeRoots: ['/tmp/sb-home', '/tmp/sb-tmp'],
    allowFullNetwork: false,
  })
  assert.match(offlineReader, /\(deny file-write\*\)/)
  assert.match(offlineReader, /\(deny file-read\* \(subpath "\/Users\/alice"\)\)/)
  assert.match(offlineReader, /\(literal "\/Users\/alice\/\.local\/bin"\)/)
  assert.match(offlineReader, /\(literal "\/Users\/alice\/\.local\/bin\/uv"\)/)
  assert.match(offlineReader, /\(deny network\*\)/)
  assert.match(offlineReader, /\(deny mach-lookup \(global-name "com\.apple\.SystemConfiguration\.configd"\)\)/)
  assert.equal(offlineReader.includes('network-outbound'), false)
  // Reader workdir must NOT appear in file-write* allow rule
  const writeLine = offlineReader.split('\n').find((l) => l.startsWith('(allow file-write*'))
  assert.ok(writeLine)
  assert.equal(writeLine.includes('/Users/alice/repos/demo'), false)

  const onlineWithPorts = buildSeatbeltProfile({
    userHome: '/Users/alice',
    readRoots: ['/Users/alice/repos/demo'],
    writeRoots: ['/Users/alice/repos/demo', '/tmp/sb-tmp'],
    allowFullNetwork: false,
    outboundLoopbackPorts: [41234, 41235],
    serverLoopbackPorts: [41236],
  })
  assert.match(onlineWithPorts, /\(allow network-outbound \(remote ip "localhost:41234"\)\)/)
  assert.match(onlineWithPorts, /\(allow network-outbound \(remote ip "localhost:41235"\)\)/)
  assert.match(onlineWithPorts, /\(allow network-bind \(local ip "localhost:41236"\)\)/)
  assert.match(onlineWithPorts, /\(allow network-inbound \(local ip "localhost:41236"\)\)/)

  assert.throws(() => sbQuote('/tmp/bad\npath'), /Invalid Seatbelt path/)
  assert.throws(() => sbQuote('/tmp/bad\0path'), /Invalid Seatbelt path/)
})

test('resolveSocketDir & paths.js init: no TDZ ReferenceError when hashing long macOS state paths at module load', () => {
  const shortMac = '/Users/alice/.local/state/omen'
  assert.equal(resolveSocketDir(shortMac, 'darwin', 501), shortMac)

  const longMac =
    '/private/var/folders/ab/cdefghijklmnopqrstuvwxyz012345/T/omen-grants-XXXXXX/state/omen'
  const mapped = resolveSocketDir(longMac, 'darwin', 501)
  assert.notEqual(mapped, longMac)
  const sampleHostSock = join(mapped, 'h-01234567-89ab-4cde-8abc-123456789abc.sock')
  assert.ok(
    Buffer.byteLength(sampleHostSock) <= 100,
    `Host socket path too long for macOS sun_path: ${sampleHostSock} (${Buffer.byteLength(sampleHostSock)} bytes)`,
  )
  // Linux is never redirected
  assert.equal(resolveSocketDir(longMac, 'linux', 1000), longMac)

  // Verify fresh module evaluation under simulated darwin platform + long HOME never hits TDZ on `hash`
  const probe = spawnSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `Object.defineProperty(process, 'platform', { value: 'darwin' }); const p = await import(${JSON.stringify(join(process.cwd(), 'dist/paths.js'))}); console.log(p.socketDir);`,
    ],
    {
      env: {
        ...process.env,
        HOME: '/private/var/folders/ab/cdefghijklmnopqrstuvwxyz012345/T/darwin-boxes/task-123456/home',
        XDG_STATE_HOME: '',
      },
      encoding: 'utf8',
    },
  )
  assert.equal(probe.status, 0, 'stderr: ' + probe.stderr)
  assert.ok(Buffer.byteLength(join(probe.stdout.trim(), 'h-' + '0'.repeat(36) + '.sock')) <= 100)
})

test('parseDarwinScutilProxy: parses macOS scutil --proxy HTTP/HTTPS settings safely', () => {
  const sample = `<dictionary> {
  HTTPEnable : 1
  HTTPPort : 8080
  HTTPProxy : 127.0.0.1
  HTTPSEnable : 1
  HTTPSPort : 8443
  HTTPSProxy : 127.0.0.1
}
`
  const parsed = parseDarwinScutilProxy(sample)
  assert.equal(parsed.HTTP_PROXY, 'http://127.0.0.1:8080')
  assert.equal(parsed.HTTPS_PROXY, 'http://127.0.0.1:8443')
  assert.equal(parsed.NO_PROXY, '127.0.0.1,localhost,::1')

  const disabled = parseDarwinScutilProxy('<dictionary> {\n  HTTPEnable : 0\n  HTTPSEnable : 0\n}\n')
  assert.deepEqual(disabled, {})
})

test('readBootId: returns cross-platform boot identifier without throwing', () => {
  const boot = readBootId()
  assert.equal(typeof boot, 'string')
  assert.ok(boot.length > 0)
})

test('parseDarwinVmStat: accurately parses Apple Silicon 16KiB vm_stat output', () => {
  const sample = `Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                                    19348.
Pages active:                                 756878.
Pages inactive:                               744928.
Pages speculative:                             11095.
Pages throttled:                                   0.
Pages wired down:                             183338.
Pages purgeable:                               40459.
`
  const mib = parseDarwinVmStat(sample)
  // (19348 + 744928 + 11095 + 40459) * 16384 / 1048576 = 12747.34 MiB
  assert.equal(mib, 12747)
  assert.ok(memoryAvailable() > 0)
})

test('flockSync, flockAsync & kernelLock: enforce exclusivity, reject invalid waits without leaking fds, and distinguish failures', async () => {
  const lockFile = join(root, 'test.lock')
  const fd1 = openSync(lockFile, 'a+', 0o600)
  const fd2 = openSync(lockFile, 'a+', 0o600)
  try {
    assert.throws(() => flockSync(fd1, { waitSeconds: -1 }), /Invalid flock waitSeconds/)
    assert.throws(() => flockSync(fd1, { waitSeconds: Number.NaN }), /Invalid flock waitSeconds/)
    assert.throws(() => flockSync(fd1, { waitSeconds: Number.POSITIVE_INFINITY }), /Invalid flock waitSeconds/)

    // Invalid waits in kernelLock MUST NOT leak descriptors.
    const fdDir = '/proc/self/fd'
    const beforeFds = existsSync(fdDir) ? readdirSync(fdDir).length : 0
    for (let i = 0; i < 5; i++) {
      assert.throws(() => kernelLock(lockFile, -1), /Invalid flock waitSeconds/)
      assert.throws(() => kernelLock(lockFile, Number.NaN), /Invalid flock waitSeconds/)
    }
    if (existsSync(fdDir)) {
      const afterFds = readdirSync(fdDir).length
      assert.ok(afterFds <= beforeFds + 1, `kernelLock leaked descriptors: ${beforeFds} -> ${afterFds}`)
    }

    assert.equal(flockSync(fd1).status, 0)
    assert.equal(flockSync(fd2).status, 75)
    assert.equal((await flockAsync(fd2)).status, 75)

    // Bounded wait times out cleanly with status 75 while fd1 holds the lock.
    const t0 = Date.now()
    const waitRes = await flockAsync(fd2, { waitSeconds: 0.08 })
    assert.equal(waitRes.status, 75)
    assert.ok(Date.now() - t0 < 3000)

    closeSync(fd1)
    assert.equal((await flockAsync(fd2)).status, 0)
  } finally {
    try {
      closeSync(fd1)
    } catch {}
    try {
      closeSync(fd2)
    } catch {}
  }
})

test('extractCodexBaseUrls, rewriteLocalBaseUrls & ensureOllamaMappedBaseUrl: handle multiline TOML, dotted keys, IPv6 SAN preservation, and implicit Ollama', () => {
  // TOML parser handles multiline strings + trailing comments + dotted keys + inline tables
  const complexToml = `
# base_url = "https://127.0.0.1:11434/v1"
prompt = """
line 1
base_url = "https://127.0.0.1:11434/v1"
""" # base_url = "https://127.0.0.1:11434/v1"
lit = '''
base_url = "https://127.0.0.1:11434/v1"
''' # base_url = "https://127.0.0.1:11434/v1"
quoted_end = """hello""""" # base_url = "https://127.0.0.1:11434/v1"
model_providers.local.base_url = "http://127.0.0.1:11434/v1"
model_providers.v6 = { experimental_base_url = 'https://[::1]:11434/v1' }
`
  assert.deepEqual(extractCodexBaseUrls(complexToml), [
    'http://127.0.0.1:11434/v1',
    'https://[::1]:11434/v1',
  ])

  const codexEp = { engine: 'codex', provider: 'openai', account: 'toml-multiline-test', model: 'm' }
  const codexRepo = { path: root, accountScope: 'shared', network: true }
  const codexHome = profileHome(codexRepo, codexEp)
  mkdirSync(join(codexHome, '.codex'), { recursive: true })
  writeFileSync(join(codexHome, '.codex/config.toml'), complexToml)
  const spec = inspectProviderEgress(codexRepo, codexEp)
  assert.deepEqual(spec.localTargets, [
    { family: 'v4', protocol: 'http:', port: 11434 },
    { family: 'v6', protocol: 'https:', port: 11434 },
  ])

  // Family-aware URL rewriting keeps IPv4 & IPv6 distinct and preserves [::1] TLS identity!
  const targetMap = new Map([
    ['v4:11434', 51234],
    ['v6:11434', 51236],
  ])
  const rewritten = rewriteLocalBaseUrls(
    Buffer.from(
      '{"a":"HTTP://LOCALHOST:11434/v1","b":"https://[::1]:11434/v1","c":"http://127.0.0.1:11434/v1"}',
    ),
    undefined,
    targetMap,
  ).toString('utf8')
  assert.match(rewritten, /HTTP:\/\/LOCALHOST:51234\/v1/)
  assert.match(rewritten, /https:\/\/\[::1\]:51236\/v1/)
  assert.match(rewritten, /http:\/\/127\.0\.0\.1:51234\/v1/)

  // Implicit Ollama with no config file creates opencode.json with mapped baseURL
  const homeA = join(root, 'ollama-a')
  mkdirSync(homeA, { recursive: true })
  ensureOllamaMappedBaseUrl(homeA, 51234)
  const cfgA = JSON.parse(readFileSync(join(homeA, '.config/opencode/opencode.json'), 'utf8'))
  assert.equal(cfgA.provider.ollama.options.baseURL, 'http://127.0.0.1:51234/v1')

  // Existing explicit baseURL is preserved untouched
  const homeB = join(root, 'ollama-b')
  mkdirSync(join(homeB, '.config/opencode'), { recursive: true })
  writeFileSync(
    join(homeB, '.config/opencode/opencode.json'),
    JSON.stringify({ provider: { ollama: { options: { baseURL: 'http://127.0.0.1:59999/v1' } } } }),
  )
  ensureOllamaMappedBaseUrl(homeB, 51234)
  const cfgB = JSON.parse(readFileSync(join(homeB, '.config/opencode/opencode.json'), 'utf8'))
  assert.equal(cfgB.provider.ollama.options.baseURL, 'http://127.0.0.1:59999/v1')

  // OLLAMA_HOST honors actual target protocol & address family (e.g. https://[::1]:11434)
  assert.equal(
    resolveOllamaHostEnv({
      spec: {
        patterns: [],
        localPorts: [],
        localTargets: [{ family: 'v6', protocol: 'https:', port: 11434 }],
        injections: new Map(),
        scrubProviders: [],
      },
      localTargetMap: new Map([['v6:11434', 54321]]),
    }),
    'https://[::1]:54321',
  )
  assert.equal(
    resolveOllamaHostEnv({
      spec: {
        patterns: [],
        localPorts: [11434],
        localTargets: [{ family: 'v4', protocol: 'http:', port: 11434 }],
        injections: new Map(),
        scrubProviders: [],
      },
      localTargetMap: new Map([['v4:11434', 54322]]),
    }),
    'http://127.0.0.1:54322',
  )
})

test('translateDarwinVerifyCmd: translates leading, redirected, and multiple /work paths including spaces in mountWork', () => {
  const work = '/private/tmp/vfy-123'
  assert.deepEqual(translateDarwinVerifyCmd(['/work/scripts/test.sh', '--dir', '/work', '/work/a.js'], work), [
    '/private/tmp/vfy-123/scripts/test.sh',
    '--dir',
    '/private/tmp/vfy-123',
    '/private/tmp/vfy-123/a.js',
  ])
  assert.deepEqual(translateDarwinVerifyCmd(['./bin/check.sh', 'src/index.ts'], work), [
    '/private/tmp/vfy-123/bin/check.sh',
    'src/index.ts',
  ])
  assert.deepEqual(
    translateDarwinVerifyCmd(['sh', '-c', '/work/check /work/input && cat </work/input'], work),
    ['sh', '-c', '/private/tmp/vfy-123/check /private/tmp/vfy-123/input && cat </private/tmp/vfy-123/input'],
  )
  assert.deepEqual(
    translateDarwinVerifyCmd(
      [
        'sh',
        '-c',
        'grep -q WRITER_EDIT /work/vendor/keep && test "$(cat "/work/vendor/item.txt")" = "OK" && echo /workspace foo/work/bar --cfg=/work/a.json',
      ],
      work,
    ),
    [
      'sh',
      '-c',
      'grep -q WRITER_EDIT /private/tmp/vfy-123/vendor/keep && test "$(cat "/private/tmp/vfy-123/vendor/item.txt")" = "OK" && echo /workspace foo/work/bar --cfg=/private/tmp/vfy-123/a.json',
    ],
  )

  // Live execution test with spaces inside mountWork, &&/|| operators, shell comments with apostrophes, and sh -ce!
  const spaceDir = join(root, 'my work dir')
  mkdirSync(spaceDir, { recursive: true })
  writeFileSync(join(spaceDir, 'input.txt'), 'SPACE_OK\n')
  const checkSh = join(spaceDir, 'check.sh')
  writeFileSync(checkSh, '#!/bin/sh\ngrep -q SPACE_OK "$1"\n')
  chmodSync(checkSh, 0o755)
  const cmd = translateDarwinVerifyCmd(
    [
      'sh',
      '-ce',
      "# don't break quoting\necho \"step #1\" && true&&/work/check.sh /work/input.txt && false||/work/check.sh /work/input.txt && test \"$(cat </work/input.txt)\" = \"SPACE_OK\"",
    ],
    spaceDir,
  )
  const runRes = spawnSync(cmd[0], cmd.slice(1), { cwd: spaceDir, encoding: 'utf8' })
  assert.equal(runRes.status, 0, 'stderr: ' + runRes.stderr)
  assert.match(runRes.stdout, /step #1/)
})

test('materializeDarwinDepLinks & buildDarwinReaderView: real CoW files let rg and Node package resolution succeed while isolating concurrent Readers', () => {
  const repoDir = join(root, 'dep-repo')
  const writerDir = join(root, 'dep-writer')
  mkdirSync(join(repoDir, 'vendor'), { recursive: true })
  mkdirSync(join(repoDir, 'node_modules/demo-pkg'), { recursive: true })
  writeFileSync(join(repoDir, 'vendor/keep.txt'), 'ORIGINAL\n')
  writeFileSync(join(repoDir, 'vendor/extra.js'), 'HOST_EXTRA\n')
  writeFileSync(join(repoDir, 'node_modules/demo-pkg/package.json'), '{"name":"demo-pkg","main":"index.js"}')
  writeFileSync(join(repoDir, 'node_modules/demo-pkg/index.js'), 'module.exports = { answer: 42 }\n')

  mkdirSync(join(writerDir, 'vendor'), { recursive: true })
  mkdirSync(join(writerDir, 'src'), { recursive: true })
  writeFileSync(join(writerDir, 'vendor/keep.txt'), 'WRITER_EDIT\n')
  writeFileSync(join(writerDir, 'src/app.js'), 'console.log(require("demo-pkg").answer)\n')

  const mounts = [
    { src: join(repoDir, 'vendor/extra.js'), target: '/work/vendor/extra.js' },
    { src: join(repoDir, 'node_modules'), target: '/work/node_modules' },
  ]
  const r1 = buildDarwinReaderView(writerDir, join(root, 'reader-view-1'), mounts)
  const r2 = buildDarwinReaderView(writerDir, join(root, 'reader-view-2'), mounts)
  assert.equal(existsSync(join(writerDir, 'vendor/extra.js')), false)
  assert.equal(existsSync(join(writerDir, 'node_modules')), false)
  // Source files are real files (not symlinks!) so `rg --files` and Node module resolution work!
  assert.equal(lstatSync(join(r1.viewWork, 'src')).isDirectory(), true)
  assert.equal(lstatSync(join(r1.viewWork, 'src/app.js')).isFile(), true)
  assert.equal(readFileSync(join(r1.viewWork, 'vendor/keep.txt'), 'utf8'), 'WRITER_EDIT\n')
  assert.equal(readFileSync(join(r1.viewWork, 'vendor/extra.js'), 'utf8'), 'HOST_EXTRA\n')
  assert.equal(execFileSync(process.execPath, [join(r1.viewWork, 'src/app.js')], { encoding: 'utf8' }).trim(), '42')

  // Destroying Reader 1's view does NOT affect Reader 2 or writerDir
  rmSync(r1.viewWork, { recursive: true, force: true })
  assert.equal(execFileSync(process.execPath, [join(r2.viewWork, 'src/app.js')], { encoding: 'utf8' }).trim(), '42')

  // Git Reader view with `node_modules/` in `.gitignore` reports clean `git status` (no `?? node_modules`),
  // while `vendor/.*`, `vendor/*` + `!vendor/keep.js`, and negated `!unignored/` do NOT falsely exclude!
  const gitRepo = join(root, 'dep-git-repo')
  mkdirSync(join(gitRepo, 'node_modules/demo-pkg'), { recursive: true })
  mkdirSync(join(gitRepo, 'vendor'), { recursive: true })
  mkdirSync(join(gitRepo, 'unignored'), { recursive: true })
  mkdirSync(join(gitRepo, 'src'), { recursive: true })
  writeFileSync(
    join(gitRepo, '.gitignore'),
    'node_modules/\nvendor/.*\nvendor/*\n!vendor/keep.js\nunignored/\n!unignored/\n',
  )
  writeFileSync(join(gitRepo, 'src/app.js'), 'export const x = 1\n')
  writeFileSync(join(gitRepo, 'node_modules/demo-pkg/index.js'), 'export default 1\n')
  writeFileSync(join(gitRepo, 'vendor/lib.js'), 'export default 2\n')
  writeFileSync(join(gitRepo, 'unignored/x.js'), 'export default 3\n')
  execFileSync('git', ['init', '-q', gitRepo])
  execFileSync('git', ['-C', gitRepo, 'add', '.gitignore', 'src/app.js'])
  execFileSync('git', [
    '-C',
    gitRepo,
    '-c',
    'user.name=T',
    '-c',
    'user.email=t@example.com',
    'commit',
    '-q',
    '-m',
    'init',
  ])
  const gitWt = join(root, 'dep-git-wt')
  execFileSync('git', ['-C', gitRepo, 'worktree', 'add', '-q', '-b', 'wt-1', gitWt])
  const gitReaderView = buildDarwinReaderView(gitWt, join(root, 'dep-git-reader-view'), [
    { src: join(gitRepo, 'node_modules'), target: '/work/node_modules' },
  ])
  const excl = buildDarwinDepGitExcludeFile(
    join(gitRepo, '.git'),
    gitWt,
    [
      { src: join(gitRepo, 'node_modules'), target: '/work/node_modules' },
      { src: join(gitRepo, 'vendor'), target: '/work/vendor' },
      { src: join(gitRepo, 'unignored'), target: '/work/unignored' },
    ],
    join(root, 'dep-git-exclude'),
  )
  assert.ok(excl, 'Expected core.excludesFile to be generated for gitignored node_modules/')
  assert.equal(readFileSync(excl, 'utf8'), '/node_modules\n')
  const stOut = execFileSync(
    'git',
    ['status', '--porcelain'],
    {
      cwd: gitReaderView.viewWork,
      env: {
        ...process.env,
        GIT_DIR: join(gitRepo, '.git'),
        GIT_WORK_TREE: gitReaderView.viewWork,
        GIT_CONFIG_NOSYSTEM: '1',
        GIT_CONFIG_GLOBAL: '/dev/null',
        GIT_CONFIG_COUNT: '1',
        GIT_CONFIG_KEY_0: 'core.excludesFile',
        GIT_CONFIG_VALUE_0: excl,
      },
      encoding: 'utf8',
    },
  )
  assert.equal(stOut.trim(), '', 'Symlinked gitignored dep must not appear as untracked: ' + stOut)

  // Verifier / Writer dep materialization leaves tampered 0-byte regular files behind for integrity detection
  const vfyDir = join(root, 'dep-vfy')
  mkdirSync(join(repoDir, 'node_modules/pkg-a'), { recursive: true })
  mkdirSync(join(repoDir, 'node_modules/pkg-b'), { recursive: true })
  writeFileSync(join(repoDir, 'node_modules/pkg-a/index.js'), 'export const a = 1\n')
  writeFileSync(join(repoDir, 'node_modules/pkg-b/index.js'), 'export const b = 2\n')
  mkdirSync(join(vfyDir, 'node_modules'), { recursive: true })
  writeFileSync(join(vfyDir, 'node_modules/tracked.js'), 'export const t = 3\n')

  const mat = materializeDarwinDepLinks(vfyDir, repoDir, [
    { src: join(repoDir, 'node_modules/pkg-a'), target: '/work/node_modules/pkg-a' },
    { src: join(repoDir, 'node_modules/pkg-b'), target: '/work/node_modules/pkg-b' },
    { src: join(repoDir, 'node_modules/pkg-a'), target: '/work/packages/sub/node_modules' },
  ])
  assert.ok(lstatSync(join(vfyDir, 'node_modules/pkg-a')).isSymbolicLink())
  assert.ok(lstatSync(join(vfyDir, 'packages/sub/node_modules')).isSymbolicLink())

  unlinkSync(join(vfyDir, 'node_modules/pkg-b'))
  writeFileSync(join(vfyDir, 'node_modules/pkg-b'), '')

  mat.cleanup()
  assert.equal(existsSync(join(vfyDir, 'node_modules/pkg-a')), false)
  assert.equal(existsSync(join(vfyDir, 'packages')), false)
  assert.equal(existsSync(join(vfyDir, 'node_modules/tracked.js')), true)
  assert.equal(lstatSync(join(vfyDir, 'node_modules/pkg-b')).isFile(), true)
  assert.equal(lstatSync(join(vfyDir, 'node_modules/pkg-b')).size, 0)
})

test('resolveCodexNativeBinary: resolves hoisted sibling @openai/codex-<platform>-<arch> packages', () => {
  const nm = join(root, 'hoisted/node_modules/@openai')
  const entryDir = join(nm, 'codex/bin')
  const darwinBin = join(nm, 'codex-darwin-arm64/vendor/aarch64-apple-darwin/bin/codex')
  const linuxBin = join(nm, 'codex-linux-x64/vendor/x86_64-unknown-linux-musl/bin/codex')
  mkdirSync(entryDir, { recursive: true })
  mkdirSync(join(nm, 'codex-darwin-arm64/vendor/aarch64-apple-darwin/bin'), { recursive: true })
  mkdirSync(join(nm, 'codex-linux-x64/vendor/x86_64-unknown-linux-musl/bin'), { recursive: true })
  const entry = join(entryDir, 'codex.js')
  writeFileSync(entry, '#!/usr/bin/env node\n')
  writeFileSync(join(nm, 'codex-darwin-arm64/package.json'), '{"name":"@openai/codex-darwin-arm64"}')
  writeFileSync(join(nm, 'codex-linux-x64/package.json'), '{"name":"@openai/codex-linux-x64"}')
  writeFileSync(darwinBin, '')
  writeFileSync(linuxBin, '')
  chmodSync(darwinBin, 0o755)
  chmodSync(linuxBin, 0o755)

  assert.equal(resolveCodexNativeBinary(entry, 'darwin', 'arm64'), darwinBin)
  assert.equal(resolveCodexNativeBinary(entry, 'linux', 'x64'), linuxBin)
})

test('resolveProjectTools: isolates single executable literal in ~/.local/bin without exposing whole directory', () => {
  const fakeHome = join(root, 'tool-home')
  const fakeRepo = join(root, 'tool-repo')
  mkdirSync(join(fakeHome, '.local/bin'), { recursive: true })
  mkdirSync(fakeRepo, { recursive: true })
  writeFileSync(join(fakeRepo, 'pyproject.toml'), '[project]\nname = "demo"\n')
  const uvBin = join(fakeHome, '.local/bin/uv')
  writeFileSync(uvBin, '#!/bin/sh\n')
  chmodSync(uvBin, 0o755)

  const prevPath = process.env.PATH
  process.env.PATH = join(fakeHome, '.local/bin')
  try {
    const resolved = resolveProjectTools(fakeRepo, fakeHome)
    assert.ok(resolved.binLinks.some((b) => b.name === 'uv' && b.target === uvBin))
    assert.ok(resolved.readLiterals.includes(uvBin))
    assert.equal(resolved.readRoots.includes(join(fakeHome, '.local/bin')), false)
  } finally {
    process.env.PATH = prevPath
  }
})

test('EgressProxy listenTcp mode: isolates IPv4 & IPv6 providers on same port, injects API keys, tunnels HTTPS on matching family, and rejects invalid loopback configs', async (t) => {
  let seenAuth = ''
  const mockProvider = createHttpServer((req, res) => {
    seenAuth = String(req.headers.authorization || '')
    res.writeHead(200, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify({ ok: true, family: 'ipv4', path: req.url }))
  })
  mockProvider.listen(0, '127.0.0.1')
  await once(mockProvider, 'listening')
  const sharedPort = mockProvider.address().port

  // Bind a DISTINCT IPv6 server on the EXACT SAME port number (sharedPort) on ::1!
  let seenV6Auth = ''
  const mockV6Provider = createHttpServer((req, res) => {
    seenV6Auth = String(req.headers.authorization || '')
    res.writeHead(200, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify({ ok: true, family: 'ipv6' }))
  })
  mockV6Provider.listen(sharedPort, '::1')

  const mockTlsV6 = createTcpServer((sock) => {
    sock.once('data', (chunk) => sock.end('V6-TLS-ECHO:' + chunk.toString('utf8')))
  })
  mockTlsV6.listen(0, '::1')
  t.after(() => {
    mockProvider.close()
    mockV6Provider.close()
    mockTlsV6.close()
  })
  await Promise.all([once(mockV6Provider, 'listening'), once(mockTlsV6, 'listening')])
  const realTlsV6Port = mockTlsV6.address().port
  const realKey = 'sk-darwin-proxy-injected-secret'

  const spec = {
    patterns: [
      { host: '127.0.0.1', wildcard: false, port: sharedPort, loopback: true },
      { host: 'localhost', wildcard: false, port: sharedPort, loopback: true },
      { host: '::1', wildcard: false, port: sharedPort, loopback: true },
      { host: '::1', wildcard: false, port: realTlsV6Port, loopback: true },
    ],
    localPorts: [sharedPort],
    localTargets: [
      { family: 'v4', protocol: 'http:', port: sharedPort },
      { family: 'v6', protocol: 'http:', port: sharedPort },
      { family: 'v6', protocol: 'https:', port: realTlsV6Port },
    ],
    injections: new Map([
      ['127.0.0.1:' + sharedPort, { header: 'authorization', value: 'Bearer ' + realKey }],
    ]),
    scrubProviders: ['provider-a'],
    activeProvider: 'provider-a',
  }

  const proxy = await startEgressProxy('darwin-tcp-test', spec, undefined, { listenTcp: true })
  t.after(() => proxy.close())
  assert.ok(proxy.tcpPort && proxy.tcpPort >= 1024)
  const mappedV4Port = proxy.localTargetMap?.get('v4:' + sharedPort)
  const mappedV6Port = proxy.localTargetMap?.get('v6:' + sharedPort)
  const mappedTlsV6Port = proxy.localTargetMap?.get('v6:' + realTlsV6Port)
  assert.ok(mappedV4Port && mappedV4Port >= 1024)
  assert.ok(mappedV6Port && mappedV6Port >= 1024 && mappedV6Port !== mappedV4Port)
  assert.ok(mappedTlsV6Port && mappedTlsV6Port >= 1024)

  // 1. IPv4 mapped port hits IPv4 upstream with API key injection
  const v4Resp = await new Promise((resolve, reject) => {
    const r = httpRequest(
      {
        host: '127.0.0.1',
        port: mappedV4Port,
        method: 'GET',
        path: '/v1/models',
        headers: { authorization: 'Bearer ' + PROXY_KEY_SENTINEL },
      },
      (res) => {
        let body = ''
        res.on('data', (c) => (body += c))
        res.on('end', () => resolve({ status: res.statusCode, body }))
      },
    )
    r.on('error', reject)
    r.end()
  })
  assert.equal(v4Resp.status, 200)
  assert.match(v4Resp.body, /"family":"ipv4"/)
  assert.equal(seenAuth, 'Bearer ' + realKey)

  // 2. IPv6 mapped port on ::1 hits the separate IPv6 upstream on the SAME port number!
  const v6Resp = await new Promise((resolve, reject) => {
    const r = httpRequest(
      {
        host: '::1',
        port: mappedV6Port,
        method: 'GET',
        path: '/v1/models',
        headers: { authorization: 'Bearer ' + PROXY_KEY_SENTINEL },
      },
      (res) => {
        let body = ''
        res.on('data', (c) => (body += c))
        res.on('end', () => resolve({ status: res.statusCode, body }))
      },
    )
    r.on('error', reject)
    r.end()
  })
  assert.equal(v6Resp.status, 200)
  assert.match(v6Resp.body, /"family":"ipv6"/)
  assert.equal(seenV6Auth, 'Bearer ' + realKey)

  // 3. IPv6 HTTPS mapped port listens on ::1 and tunnels raw TCP passthrough preserving [::1] identity
  const rawEcho = await new Promise((resolve, reject) => {
    const sock = createConnection(mappedTlsV6Port, '::1', () => sock.write('HELLO-V6-TLS'))
    let data = ''
    sock.on('data', (d) => (data += d.toString('utf8')))
    sock.on('end', () => resolve(data))
    sock.on('error', reject)
  })
  assert.equal(rawEcho, 'V6-TLS-ECHO:HELLO-V6-TLS')

  // 4. TCP proxy port blocks disallowed CONNECT hosts (403 Forbidden)
  const blocked = await new Promise((resolve, reject) => {
    const sock = createConnection(proxy.tcpPort, '127.0.0.1', () => {
      sock.write('CONNECT evil.example.com:443 HTTP/1.1\r\nHost: evil.example.com:443\r\n\r\n')
    })
    let text = ''
    sock.on('data', (d) => (text += d.toString()))
    sock.on('end', () => resolve(text))
    sock.on('error', reject)
  })
  assert.match(blocked, /^HTTP\/1\.1 403 Forbidden/)

  // 5. Rejects privileged loopback port (<1024) and same-family HTTP+HTTPS conflict fail-closed
  await assert.rejects(
    startEgressProxy(
      'darwin-priv-port',
      {
        patterns: [{ host: '127.0.0.1', wildcard: false, port: 443, loopback: true }],
        localPorts: [],
        injections: new Map(),
        scrubProviders: [],
      },
      undefined,
      { listenTcp: true },
    ),
    /Privileged loopback provider port/,
  )
  await assert.rejects(
    startEgressProxy(
      'darwin-conflict-port',
      {
        patterns: [{ host: '127.0.0.1', wildcard: false, port: sharedPort, loopback: true }],
        localPorts: [sharedPort],
        localTargets: [
          { family: 'v4', protocol: 'http:', port: sharedPort },
          { family: 'v4', protocol: 'https:', port: sharedPort },
        ],
        injections: new Map(),
        scrubProviders: [],
      },
      undefined,
      { listenTcp: true },
    ),
    /Conflicting HTTP and HTTPS loopback provider/,
  )
})

test(
  'macOS Seatbelt live kernel enforcement: blocks Reader write, HOME read, dep target write, and unallowed ports',
  { skip: process.platform !== 'darwin' || !existsSync(SANDBOX_EXEC) },
  async (t) => {
    const allowedSrv = createHttpServer((_req, res) => res.end('ALLOWED'))
    const blockedSrv = createHttpServer((_req, res) => res.end('BLOCKED'))
    t.after(() => {
      allowedSrv.close()
      blockedSrv.close()
    })
    allowedSrv.listen(0, '127.0.0.1')
    blockedSrv.listen(0, '127.0.0.1')
    await Promise.all([once(allowedSrv, 'listening'), once(blockedSrv, 'listening')])
    const pAllow = allowedSrv.address().port
    const pBlock = blockedSrv.address().port

    const workDir = join(root, 'darwin-ro-work')
    const depRepoDir = join(root, 'darwin-dep-repo')
    const tmpDir = join(root, 'darwin-sb-tmp')
    mkdirSync(workDir, { recursive: true })
    mkdirSync(join(depRepoDir, 'node_modules/demo-dep'), { recursive: true })
    mkdirSync(tmpDir, { recursive: true })
    writeFileSync(join(workDir, 'hello.txt'), 'world')
    writeFileSync(join(depRepoDir, 'node_modules/demo-dep/index.js'), 'module.exports = 42\n')

    const depMat = materializeDarwinDepLinks(workDir, depRepoDir, [
      { src: join(depRepoDir, 'node_modules'), target: '/work/node_modules' },
    ])
    t.after(() => depMat.cleanup())

    const home = realpathSync(homedir())
    const profile = buildSeatbeltProfile({
      userHome: home,
      readRoots: [workDir, tmpDir, ...depMat.readRoots],
      writeRoots: [tmpDir],
      allowFullNetwork: false,
      outboundLoopbackPorts: [pAllow],
    })

    const probeCode = `
      const fs = require('fs'), http = require('http');
      const get = (u) => new Promise((r) => {
        const req = http.get(u, (res) => { let b=''; res.on('data', d=>b+=d); res.on('end', ()=>r('OK:'+b)); });
        req.on('error', (e) => r('ERR:'+e.code));
      });
      (async () => {
        const out = {};
        out.readWork = fs.readFileSync(${JSON.stringify(join(workDir, 'hello.txt'))}, 'utf8');
        out.readDep = require(${JSON.stringify(join(workDir, 'node_modules/demo-dep/index.js'))});
        try { fs.writeFileSync(${JSON.stringify(join(workDir, 'node_modules/demo-dep/evil.txt'))}, 'x'); out.writeDep = 'FAIL'; }
        catch (e) { out.writeDep = e.code; }
        try { fs.writeFileSync(${JSON.stringify(join(workDir, 'bad.txt'))}, 'x'); out.writeWork = 'FAIL'; }
        catch (e) { out.writeWork = e.code; }
        try { fs.writeFileSync(${JSON.stringify(join(tmpDir, 'ok.txt'))}, 'x'); out.writeTmp = 'OK'; }
        catch (e) { out.writeTmp = e.code; }
        try { fs.readdirSync(${JSON.stringify(home)}); out.readHome = 'FAIL'; }
        catch (e) { out.readHome = e.code; }
        out.allowPort = await get('http://127.0.0.1:${pAllow}');
        out.blockPort = await get('http://127.0.0.1:${pBlock}');
        out.extNet = await get('http://1.1.1.1:80');
        console.log(JSON.stringify(out));
      })();
    `
    const child = spawn(SANDBOX_EXEC, ['-p', profile, process.execPath, '-e', probeCode], {
      cwd: workDir,
      env: { PATH: '/opt/homebrew/bin:/usr/bin:/bin', HOME: tmpDir, TMPDIR: tmpDir },
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    let stdout = '',
      stderr = ''
    child.stdout.on('data', (d) => (stdout += d))
    child.stderr.on('data', (d) => (stderr += d))
    const [code] = await once(child, 'close')

    assert.equal(code, 0, 'stderr: ' + stderr)
    const res = JSON.parse(stdout.trim())
    assert.equal(res.readWork, 'world')
    assert.equal(res.readDep, 42)
    assert.equal(res.writeDep, 'EPERM')
    assert.equal(res.writeWork, 'EPERM')
    assert.equal(res.writeTmp, 'OK')
    assert.equal(res.readHome, 'EPERM')
    assert.equal(res.allowPort, 'OK:ALLOWED')
    assert.equal(res.blockPort, 'ERR:EPERM')
    assert.equal(res.extNet, 'ERR:EPERM')
  },
)
