// End-to-end, no model traffic. A test-only executable exercises online profile locks.
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { mkdtempSync, mkdirSync, rmSync, writeFileSync, chmodSync, copyFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { spawn, execFileSync } from 'node:child_process'
import { once } from 'node:events'
import assert from 'node:assert/strict'
import { initial } from '../dist/registry.js'
import { endpoint } from '../dist/types.js'
const root = mkdtempSync(join(tmpdir(), 'omlat-'))
const env = {
  ...process.env,
  XDG_STATE_HOME: join(root, 'state'),
  XDG_CONFIG_HOME: join(root, 'config'),
  PATH: root + ':' + process.env.PATH,
}
const cfg = initial()
let daemon
const client = new Client({ name: 'bench', version: '1' })
try {
  copyFileSync('tests/fixtures/codex', join(root, 'codex'))
  chmodSync(join(root, 'codex'), 0o700)
  cfg.sources.fake = endpoint.parse({
    engine: 'codex',
    provider: 'fixture',
    model: 'local',
    pool: 'astra',
    tier: 4,
    caps: ['read'],
    groups: ['fixture'],
    enabled: true,
  })
  const scenarios = ['cold', 'warm', 'sameCold', 'sameWarm']
  for (const name of scenarios) {
    const account = name.startsWith('same') ? 'contended' : name
    cfg.sources[name] = { ...cfg.sources.fake, account }
    const path = join(root, name)
    mkdirSync(path)
    cfg.repos[name] = {
      path,
      sources: [name],
      write: false,
      network: true,
      accountScope: 'shared',
      verify: [],
      warmMs: name.toLowerCase().endsWith('warm') ? 30000 : 0,
    }
  }
  mkdirSync(join(root, 'config/omen'), { recursive: true, mode: 0o700 })
  writeFileSync(join(root, 'config/omen/models.jsonc'), JSON.stringify(cfg), { mode: 0o600 })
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
  await client.connect(
    new StdioClientTransport({ command: process.execPath, args: [resolve('dist/mcp.js')], env }),
  )
  const timings = Object.fromEntries(scenarios.map((k) => [k, []]))
  const seen = Object.fromEntries(scenarios.map((k) => [k, new Set()]))
  for (const [cold, warm] of [
    ['cold', 'warm'],
    ['sameCold', 'sameWarm'],
  ]) {
    for (let i = 0; i < 22; i++) {
      for (const repo of i % 2 ? [cold, warm] : [warm, cold]) {
        const start = performance.now()
        const res = await client.callTool({
          name: 'omen_run',
          arguments: { key: repo + i, repo, goal: 'fixture', waitMs: 10000 },
        })
        const elapsed = performance.now() - start
        const body = JSON.parse(res.content[0].text)
        assert.equal(body.state, 'succeeded', JSON.stringify(body))
        seen[repo].add(body.results.main.split(' ')[1])
        if (i >= 2) timings[repo].push(elapsed)
      }
    }
  }
  const metrics = JSON.parse(
    execFileSync(process.execPath, ['dist/cli.js', 'usage'], { env, encoding: 'utf8' }),
  ).metrics
  // Both domains stay warm even when their credentials came from one login.
  assert.equal(metrics.warm, 42)
  assert.equal(seen.sameCold.size, 22)
  assert.equal(seen.sameWarm.size, 1)
  assert.equal(seen.warm.size, 1)
  assert.equal(seen.cold.size, 22)
  for (const [label, ms] of Object.entries(timings)) {
    ms.sort((a, b) => a - b)
    console.log({
      label,
      n: ms.length,
      p50_ms: +ms[9].toFixed(2),
      p95_ms: +ms[18].toFixed(2),
      nativeProcessCount: seen[label].size,
      warmHitsIncludingWarmup: 22 - seen[label].size,
    })
  }
} finally {
  await client.close()
  if (daemon && daemon.exitCode === null) daemon.kill()
  rmSync(root, { recursive: true, force: true })
}
