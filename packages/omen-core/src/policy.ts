import type { Job } from './types.js'

// No runtime package dependencies: also used in the isolated engine process.
// Under Omen 3.0's kernel lease boundary (Linux bwrap --ro-bind /work + --unshare-net,
// or macOS Seatbelt sandbox-exec + per-port EgressProxy), shell inspection commands run
// freely without regex filtering.
export const cacheRoots = ['/tmp/omen-cache', '/tmp/target', '/tmp/pip-cache']
export function activeCacheRoots() {
  const base = process.env.OMEN_CACHE_BASE?.replace(/\/+$/, '')
  return base ? [base + '/omen-cache', base + '/target', base + '/pip-cache'] : cacheRoots
}
export function activeWorkDir() {
  return process.env.OMEN_WORK_DIR?.replace(/\/+$/, '') || '/work'
}
export function buildReaderProfile(roots = activeCacheRoots()) {
  return {
    default_permissions: 'omen-reader',
    permissions: {
      'omen-reader': {
        extends: ':read-only',
        filesystem: Object.fromEntries(roots.map((p) => [p, 'write'])),
      },
    },
  }
}
export const readerProfile = buildReaderProfile(cacheRoots)
export function readerSandboxMatches(r: any, tmpdir = process.env.TMPDIR) {
  const roots = activeCacheRoots()
  const s = r.sandbox
  const tmpAllowed =
    typeof tmpdir === 'string' &&
    roots.some((root) => tmpdir === root || tmpdir.startsWith(root + '/'))
  return (
    r.activePermissionProfile?.id === 'omen-reader' &&
    r.activePermissionProfile.extends === ':read-only' &&
    s?.type === 'workspaceWrite' &&
    s.networkAccess === false &&
    s.excludeSlashTmp === true &&
    (s.excludeTmpdirEnvVar === true || (s.excludeTmpdirEnvVar === false && tmpAllowed)) &&
    Array.isArray(s.writableRoots) &&
    s.writableRoots.length === roots.length &&
    roots.every((k) => s.writableRoots.includes(k))
  )
}
export function directoryScopes(j: Job) {
  const work = activeWorkDir()
  const roots = activeCacheRoots()
  const depsList = j.facts?.deps ?? j.repo?.deps ?? []
  const toolsList = j.facts?.toolDirs ?? j.repo?.toolDirs ?? []
  const deps = depsList.flatMap((d) => [
    work + '/' + d,
    ...(['.venv', 'venv'].includes(d) ? [j.repo.path + '/' + d] : []),
  ])
  return [...new Set([...roots, ...toolsList, ...deps])].filter(
    (p) => /^\/[a-zA-Z0-9._+ /-]+$/.test(p) && p !== '/',
  )
}
export function nativeRules(write: boolean, paths = activeCacheRoots()) {
  const work = activeWorkDir()
  const rule = (action: string, resource = '*', effect = 'allow') => ({ action, resource, effect })
  return [
    rule('*', '*', 'deny'),
    ...['read', 'glob', 'grep', 'shell'].map((k) => rule(k)),
    ...(write ? [rule('edit'), rule('edit', '/*', 'deny'), rule('edit', work + '/*')] : []),
    ...paths.map((p) => rule('external_directory', p + '/*')),
    ...['mcp', 'browser', 'subagent', 'question', 'skill'].map((k) => rule(k, '*', 'deny')),
  ]
}
// Agy cloud-side tools (read_url, browser*, search_web) bypass network isolation because
// they execute on Agy's cloud backend over the provider API channel. Deny them explicitly
// (allowing search_web only when Grant.web === true).
export function agyPolicy(write: boolean, web = false) {
  const work = activeWorkDir()
  return {
    permissions: {
      allow: ['command(*)'],
      deny: [
        'mcp(*)',
        ...(write ? [] : [`write_file(${work}/*)`, `edit_file(${work}/*)`]),
        'read_url(*)',
        'read_url_content(*)',
        'browser*',
        ...(web ? [] : ['search_web', 'search_web(*)']),
      ],
    },
  }
}
