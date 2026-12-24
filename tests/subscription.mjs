// Explicit manual integration test. No repository, tool work or user content in prompts.
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { execute } from '../dist/sandbox.js'
import { dir, id, privateDir } from '../dist/paths.js'
import assert from 'node:assert/strict'
const [engine, provider, model, effort] = process.argv.slice(2)
assert.equal(process.env.OMEN_ALLOW_SUBSCRIPTION, '1')
assert.ok(['codex', 'agy', 'opencode'].includes(engine))
assert.ok(
  provider === { codex: 'codex', agy: 'agy', opencode: 'google-ai-plan' }[engine] ||
    (engine === 'opencode' && provider === 'opencode' && model.endsWith('-free')),
)
const cwd = mkdtempSync(join(tmpdir(), 'omen-live-'))
const repo = { path: cwd, network: true, accountScope: 'shared' }
const endpoint = { engine, model, provider, effort, account: 'default' }
const attempt = id()
try {
  privateDir(dir(attempt))
  const output = await execute(
    {
      repo,
      endpoint,
      attempt,
      workspace: { path: cwd, writer: false },
      goal: 'Reply with exactly OMEN_OK. This is a connectivity test. Do not use tools or read any files.',
    },
    false,
    AbortSignal.timeout(90000),
  )
  console.log(
    JSON.stringify({
      engine,
      model,
      observed: output.model,
      match: output.answer.trim() === 'OMEN_OK',
      fault: output.fault,
      reason: output.reason?.replace(/https?:\S+|[A-Za-z0-9_-]{24,}/g, '[redacted]').slice(0, 160),
      usage: output.usage,
      attempt,
      quota: output.quota?.remaining,
    }),
  )
  assert.ok(!output.fault && output.answer.trim() === 'OMEN_OK', 'No confirmed reply')
} finally {
  rmSync(cwd, { recursive: true, force: true })
}
