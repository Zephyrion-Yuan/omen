import { readerProfile, readerSandboxMatches, cacheRoots } from '../dist/policy.js'
import { proxies } from '../dist/network.js'
import { AgyMux } from '../dist/adapters/agy-mux.js'
import { rules } from '../dist/adapters/engines.js'
import { binary } from '../dist/sandbox.js'
import { spawn, execFileSync } from 'node:child_process'
import { createInterface } from 'node:readline'
import { once } from 'node:events'
import assert from 'node:assert/strict'
function wrap(name, args, probe = false) {
  const p = spawn(
    'bwrap',
    [
      '--unshare-all',
      '--die-with-parent',
      '--clearenv',
      ...(probe
        ? Object.entries(
            proxies({ http_proxy: 'http://127.0.0.1:1', HTTP_PROXY: 'http://127.0.0.1:1' }),
          ).flatMap(([k, v]) => ['--setenv', k, v])
        : []),
      '--setenv',
      'HOME',
      '/home/omen',
      '--setenv',
      'PATH',
      '/usr/bin:/bin',
      '--ro-bind',
      '/usr',
      '/usr',
      '--symlink',
      'usr/bin',
      'bin',
      '--symlink',
      'usr/lib',
      'lib',
      '--symlink',
      'usr/lib64',
      'lib64',
      '--proc',
      '/proc',
      '--dev',
      '/dev',
      '--tmpfs',
      '/tmp',
      ...cacheRoots.flatMap((p) => ['--dir', p]),
      '--dir',
      '/tmp/omen-cache/tmp',
      '--setenv',
      'TMPDIR',
      '/tmp/omen-cache/tmp',
      '--dir',
      '/work',
      '--dir',
      '/home/omen',
      ...(name === 'codex' ? ['--dir', '/home/omen/.codex/shell_snapshots'] : []),
      '--chdir',
      '/work',
      '--ro-bind',
      binary(name),
      '/opt/engine',
      '--ro-bind',
      process.execPath,
      '/opt/node',
      '--',
      probe ? '/opt/node' : '/opt/engine',
      ...args,
    ],
    { stdio: 'pipe', timeout: 15000 },
  )
  if (name === 'codex') p.stderr.on('data', (d) => process.stderr.write(d.toString().slice(0, 800)))
  return p
}
for (const [engine, args] of [
  ['agy', ['--help']],
  ['opencode', ['serve', '--help']],
]) {
  const p = wrap(engine, args)
  let s = ''
  for (const stream of [p.stdout, p.stderr]) stream.on('data', (d) => (s += d))
  const [code] = await once(p, 'close')
  assert.equal(code, 0)
  for (const flag of engine === 'agy'
    ? ['--input-format', '--output-format', '--no-server', '--sandbox', '--settings']
    : ['--port', '--hostname'])
    assert.ok(s.includes(flag), flag)
  console.log(engine, 'offline flags OK')
}
const p = wrap('codex', ['app-server', '--stdio', '-c', 'features.shell_snapshot=false'])
const send = (v) => p.stdin.write(JSON.stringify(v) + '\n')
const frames = createInterface({ input: p.stdout })
let ok = false
try {
  send({ id: 1, method: 'initialize', params: { clientInfo: { name: 'omen', version: '2.7.0' } } })
  for await (const line of frames) {
    const m = JSON.parse(line)
    if (m.error) throw Error(JSON.stringify(m.error).slice(0, 300))
    if (m.id === 1) {
      send({ method: 'initialized', params: {} })
      send({
        method: 'thread/start',
        id: 2,
        params: {
          model: 'offline',
          cwd: '/work',
          approvalPolicy: 'never',
          sandbox: 'read-only',
        },
      })
    }
    if (m.id === 2 || m.id === 3 || m.id === 4) {
      const { sandbox, approvalPolicy, model, cwd } = m.result
      console.log('Codex thread', JSON.stringify({ sandbox, approvalPolicy, model, cwd }))
      assert.equal(approvalPolicy, 'never')
      if (m.id === 2) {
        assert.equal(sandbox.type, 'readOnly')
        send({
          id: 3,
          method: 'thread/start',
          params: {
            model: 'offline',
            cwd: '/work',
            approvalPolicy: 'never',
            sandbox: 'workspace-write',
          },
        })
        continue
      }
      assert.equal(sandbox.type, 'workspaceWrite')
      if (m.id === 3) {
        send({
          id: 4,
          method: 'thread/start',
          params: {
            model: 'offline',
            cwd: '/work',
            approvalPolicy: 'never',
            config: readerProfile,
          },
        })
        continue
      }
      assert.ok(readerSandboxMatches(m.result, '/tmp/omen-cache/tmp'))
      ok = true
      break
    }
  }
} finally {
  p.kill()
}
assert.ok(ok, 'No Codex response')

const sessionCheck = String.raw`
const {spawn,execFileSync}=require("node:child_process")
const fs=require('node:fs')
if(process.env.http_proxy!=='http://127.0.0.1:1'||!process.env.NO_PROXY?.includes('::1'))throw Error('missing proxy test fixture')
const {randomUUID}=require("node:crypto")
const pass=randomUUID()
const p=spawn('/opt/engine',['serve','--hostname','127.0.0.1','--port','0'],{env:{...process.env,OPENCODE_SERVER_PASSWORD:pass},stdio:['ignore','pipe','pipe']})
const headers={authorization:'Basic '+Buffer.from('opencode:'+pass).toString('base64'),'content-type':'application/json'}
const timeout=setTimeout(()=>{p.kill();process.exit(1)},12000)
let started=false
async function onData(b){
 const base=b.toString().match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
 if(!base||started)return
 started=true
 try{
 for(const permissions of ${JSON.stringify([rules(false), rules(true)])}){
 const res=await fetch(base+'/api/session',{method:'POST',headers,body:JSON.stringify({location:{directory:'/work'},model:{providerID:'fixture',id:'offline'},permissions})})
 const sid=(await res.json()).data.id
 const current=(await (await fetch(base+'/api/session/'+sid,{headers})).json()).data
 const log=await fetch(base+'/api/experimental/session/'+sid+'/log?after=0&follow=false',{headers})
 if(!log.ok||current.model.id!=='offline'||current.location.directory!=='/work'||!permissions.every((rule,i)=>Object.entries(rule).every(([key,value])=>current.permissions.slice(-permissions.length)[i]?.[key]===value)))throw Error('session mismatch')
 const record=execFileSync('/opt/engine',['session','export',sid,'--server',base],{env:{...process.env,OPENCODE_SERVER_PASSWORD:pass}})
 if(JSON.parse(record).info.id!==sid)throw Error('wrong session export')
 const home=fs.mkdtempSync('/tmp/oc-restore-')
 fs.writeFileSync('/tmp/restore.json',record)
 const options={env:{...process.env,HOME:home},stdio:['ignore','pipe','pipe']}
 execFileSync('/opt/engine',['session','import','/tmp/restore.json','--directory','/work','--standalone'],options)
 const restored=JSON.parse(execFileSync('/opt/engine',['session','list','--standalone','--format','json'],options))
 if(!restored.some(s=>s.id===sid))throw Error('Missing restored session')
 }
 console.log('OpenCode V2 reader/writer + loopback under bad proxy + cold export/import OK')
 }catch(e){console.error(e.message);process.exitCode=1}
 finally{clearTimeout(timeout);p.kill()}
}
p.stdout.on('data',onData);p.stderr.on('data',onData)
`
const oc = wrap(
  'opencode',
  [
    ...(process.allowedNodeEnvironmentFlags.has('--use-env-proxy') ? ['--use-env-proxy'] : []),
    '-e',
    sessionCheck,
  ],
  true,
)
oc.stdout.pipe(process.stdout)
oc.stderr.pipe(process.stderr)
assert.equal((await once(oc, 'close'))[0], 0)

// Avoid reusing paths.js from the parent, which was loaded before test XDG roots.
execFileSync(process.execPath, ['tests/real-permissions.mjs'], { stdio: 'inherit' })

// All readers must reach the offline sign-in check through one native ACP process.
// The temporary sandbox HOME has no credentials and no provider network.
const acp = wrap('agy', ['acp', '--disable-telemetry', '--include-default-customizations=false', '--sandbox'])
acp.stderr.resume()
const acpClosed = once(acp, 'close')
const agy = new AgyMux(acp)
try {
  const results = await Promise.all(
    Array.from({length: 8}, (_,i) =>
      agy.run({
        attempt: 'offline-' + i,
        endpoint: {engine:'agy', model:'offline'},
        workspace: {writer:false},
        repo: {network:false},
        goal: 'offline',
      }, () => {}),
    ),
  )
  for (const r of results) {
    assert.equal(r.prepareFailed, true)
    assert.equal(r.fault, 'auth', r.reason)
  }
  console.log('Agy ACP: 8 isolated session requests reached authentication on one process')
} finally {
  acp.stdin.end()
  await acpClosed
}
