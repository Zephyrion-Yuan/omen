// Runs only in an offline Omen bwrap. The native V2 server selects and executes
// real tools. This fixture provides only the model's tool calls and final message.
import { createServer } from 'node:http'
import { once } from 'node:events'
import { spawn, execFileSync } from 'node:child_process'
import { mkdirSync, writeFileSync, readFileSync, existsSync } from 'node:fs'
import assert from 'node:assert/strict'
import { openCode } from '/opt/omen/adapters/engines.js'

const writer = process.argv[2] === 'writer'
const version = execFileSync('/opt/engine', ['--version'], { encoding: 'utf8' }).trim()
let pending = [],
  calls = 0,
  advertised = []
const mock = createServer(async (req, res) => {
  let body = ''
  for await (const b of req) body += b
  const j = JSON.parse(body || '{}')
  if (j.tools?.length) advertised = j.tools.map((t) => t.function.name)
  const tools = j.tools?.length ? pending.splice(0) : []
  const msg = { role: 'assistant', content: tools.length ? '' : 'finished' }
  if (tools.length)
    msg.tool_calls = tools.map(([name, input], index) => ({
      index,
      id: 'call' + calls++,
      type: 'function',
      function: { name, arguments: JSON.stringify(input) },
    }))
  const chunk = {
    id: 'chatcmpl-' + calls,
    model: j.model,
    created: 1,
    object: 'chat.completion.chunk',
  }
  const finish = tools.length ? 'tool_calls' : 'stop'
  if (!j.stream) {
    res.writeHead(200, { 'Content-Type': 'application/json' })
    return res.end(
      JSON.stringify({
        ...chunk,
        object: 'chat.completion',
        choices: [{ index: 0, message: msg, finish_reason: finish }],
      }),
    )
  }
  res.writeHead(200, { 'Content-Type': 'text/event-stream' })
  for (const [delta, finish_reason] of [
    [msg, null],
    [{}, finish],
  ])
    res.write(
      'data: ' +
        JSON.stringify({ ...chunk, choices: [{ index: 0, delta, finish_reason }] }) +
        '\n\n',
    )
  res.end('data: [DONE]\n\n')
})
mock.listen(0, '127.0.0.1')
await once(mock, 'listening')
const home = process.env.HOME + '/.config/opencode'
mkdirSync(home, { recursive: true })
writeFileSync(
  home + '/opencode.json',
  JSON.stringify({
    model: 'fixture/model',
    providers: {
      fixture: {
        name: 'Fixture',
        env: ['FIXTURE_KEY'],
        package: '@opencode/ai/providers/openai-compatible',
        settings: { baseURL: 'http://127.0.0.1:' + mock.address().port + '/v1' },
        models: {
          model: { name: 'model', tool_call: true },
          'gpt-5.2': { name: 'gpt-5.2', tool_call: true },
        },
      },
    },
  }),
)
const pwd = 'fixture'
const child = spawn('/opt/engine', ['serve', '--port', '0', '--hostname', '127.0.0.1'], {
  env: { ...process.env, OPENCODE_SERVER_PASSWORD: pwd, FIXTURE_KEY: 'offline' },
  stdio: ['ignore', 'pipe', 'pipe'],
})
const timer = setTimeout(() => {
  child.kill()
  process.exit(2)
}, 30000)
try {
  const base = await new Promise((resolve, reject) => {
    child.once('exit', () => reject(Error('No OpenCode server')))
    const parse = (b) => {
      const url = b.toString().match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
      if (url) resolve(url)
    }
    child.stdout.on('data', parse)
    child.stderr.on('data', parse)
  })
  async function attempt(actions, model = 'model', denied = false) {
    pending = actions.slice()
    const events = []
    const result = await openCode(
      {
        workspace: { writer },
        repo: {},
        endpoint: { model, provider: 'fixture' },
        goal: 'offline tool test',
      },
      (m) => events.push(m),
      base,
      pwd,
    )
    assert.equal(pending.length, 0)
    assert.equal(result.fault, denied ? 'policy' : undefined, JSON.stringify(result))
    if (!denied && actions.some(([name]) => name === 'shell'))
      console.log(
        'TRACE ' + JSON.stringify(events.filter((x) => /tool|shell|command/.test(x.type))),
      )
    if (denied) {
      assert.ok(events.some((e) => e.type === 'session.tool.failed'))
      return
    }
    const r = await fetch(base + '/api/session/' + result.session + '/message', {
      headers: { authorization: 'Basic ' + Buffer.from('opencode:' + pwd).toString('base64') },
    })
    const parts = (await r.json()).data
      .flatMap((m) => m.content ?? [])
      .filter((x) => x.type === 'tool')
    assert.equal(parts.length, actions.length, JSON.stringify(parts))
    for (const p of parts) {
      assert.equal(p.state.status, 'completed', JSON.stringify(p.state))
      if (p.name === 'shell') assert.equal(p.state.metadata.exit, 0)
    }
    return parts
  }
  writeFileSync('/tmp/omen-cache/allowed.txt', 'ALLOWED')
  writeFileSync('/tmp/forbidden.txt', 'not in scope')
  if (!writer) {
    const values = await attempt([
      ['shell', { command: 'git status --short' }],
      ['read', { path: '/tmp/omen-cache/allowed.txt' }],
      ['shell', { command: 'rg hello note.txt && echo ok' }],
    ])
    assert.match(JSON.stringify(values), /ALLOWED/)
    assert.ok(!advertised.includes('edit') && !advertised.includes('write'))
    await attempt([['read', { path: '/tmp/forbidden.txt' }]], 'model', true)
    assert.ok(!existsSync('/work/forbidden-write'))
  } else {
    await attempt([['shell', { command: 'git status --short' }]])
    await attempt([['write', { path: '/work/fresh.txt', content: 'first' }]])
    assert.equal(readFileSync('fresh.txt', 'utf8'), 'first')
    await attempt([['edit', { path: '/work/fresh.txt', oldString: 'first', newString: 'second' }]])
    assert.equal(readFileSync('fresh.txt', 'utf8'), 'second')
    await attempt(
      [['patch', { patchText: '*** Begin Patch\n*** Add File: patched.txt\n+ok\n*** End Patch' }]],
      'gpt-5.2',
    )
    assert.equal(readFileSync('patched.txt', 'utf8').trim(), 'ok')
    await attempt([['write', { path: '/tmp/omen-cache/blocked', content: 'x' }]], 'model', true)
    await attempt([['write', { path: '../tmp/omen-cache/relative', content: 'x' }]], 'model', true)
    assert.ok(!existsSync('/tmp/omen-cache/relative'))
    assert.ok(!existsSync('/tmp/omen-cache/blocked'))
  }
  console.log(
    version,
    writer
      ? 'Writer write/edit/patch + external edit rejection OK'
      : 'Reader status/rg/scoped read + denied tool propagation OK',
  )
} finally {
  child.kill()
  mock.close()
  clearTimeout(timer)
}
