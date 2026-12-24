import type { Job } from './types.js'

// No runtime package dependencies: also used in the isolated engine process.
// Under Omen 3.0's kernel lease boundary (bwrap --ro-bind /work + --unshare-net + host
// provider-only EgressProxy), shell inspection commands run freely without regex filtering.
export const cacheRoots = ['/tmp/omen-cache', '/tmp/target', '/tmp/pip-cache']
export const readerProfile = {
  default_permissions: 'omen-reader',
  permissions: {
    'omen-reader': {
      extends: ':read-only',
      filesystem: Object.fromEntries(cacheRoots.map((p) => [p, 'write'])),
    },
  },
}
export function readerSandboxMatches(r: any, tmpdir = process.env.TMPDIR) {
  const s = r.sandbox
  const tmpAllowed =
    typeof tmpdir === 'string' &&
    cacheRoots.some((root) => tmpdir === root || tmpdir.startsWith(root + '/'))
  return (
    r.activePermissionProfile?.id === 'omen-reader' &&
    r.activePermissionProfile.extends === ':read-only' &&
    s?.type === 'workspaceWrite' &&
    s.networkAccess === false &&
    s.excludeSlashTmp === true &&
    (s.excludeTmpdirEnvVar === true || (s.excludeTmpdirEnvVar === false && tmpAllowed)) &&
    Array.isArray(s.writableRoots) &&
    s.writableRoots.length === cacheRoots.length &&
    cacheRoots.every((k) => s.writableRoots.includes(k))
  )
}
export function directoryScopes(j: Job) {
  const depsList = j.facts?.deps ?? j.repo?.deps ?? []
  const toolsList = j.facts?.toolDirs ?? j.repo?.toolDirs ?? []
  const deps = depsList.flatMap((d) => [
    '/work/' + d,
    ...(['.venv', 'venv'].includes(d) ? [j.repo.path + '/' + d] : []),
  ])
  return [...new Set([...cacheRoots, ...toolsList, ...deps])].filter(
    (p) => /^\/[a-zA-Z0-9._+ /-]+$/.test(p) && p !== '/',
  )
}
export function nativeRules(write: boolean, paths = cacheRoots) {
  const rule = (action: string, resource = '*', effect = 'allow') => ({ action, resource, effect })
  return [
    rule('*', '*', 'deny'),
    ...['read', 'glob', 'grep', 'shell'].map((k) => rule(k)),
    ...(write ? [rule('edit'), rule('edit', '/*', 'deny'), rule('edit', '/work/*')] : []),
    ...paths.map((p) => rule('external_directory', p + '/*')),
    ...['mcp', 'browser', 'subagent', 'question', 'skill'].map((k) => rule(k, '*', 'deny')),
  ]
}
// Agy cloud-side tools (read_url, browser*, search_web) bypass --unshare-net because
// they execute on Agy's cloud backend over the provider API channel. Deny them explicitly
// (allowing search_web only when Grant.web === true). Local shell commands run freely
// inside Agy's --sandbox + Omen's kernel --ro-bind /work + --unshare-net + EgressProxy.
export function agyPolicy(write: boolean, web = false) {
  return {
    permissions: {
      allow: ['command(*)'],
      deny: [
        'mcp(*)',
        ...(write ? [] : ['write_file(/work/*)', 'edit_file(/work/*)']),
        'read_url(*)',
        'read_url_content(*)',
        'browser*',
        ...(web ? [] : ['search_web', 'search_web(*)']),
      ],
    },
  }
}
