import { accessSync, constants, existsSync, realpathSync, statSync } from 'node:fs'
import { homedir } from 'node:os'
import { join, dirname, basename, isAbsolute } from 'node:path'
import { inside, toolRoot } from './project.js'

// Search only the named tool's installation locations. Never bind a user's bin tree.
export function projectTools(root: string, home = homedir()) {
  const needs = (...markers: string[]) => markers.some((f) => existsSync(join(root, f)))
  const wanted: string[] = []
  if (needs('pyproject.toml', 'uv.lock')) wanted.push('uv')
  if (needs('bun.lock', 'bun.lockb')) wanted.push('bun')
  if (needs('pnpm-lock.yaml')) wanted.push('pnpm')
  if (needs('Cargo.toml')) wanted.push('cargo', 'rustc')
  if (needs('go.mod')) wanted.push('go')
  if (needs('package.json')) wanted.push('node', 'npm')
  const search = [
    ...(process.env.PATH ?? '').split(':'),
    ...['.local/bin', '.bun/bin', '.npm-global/bin', '.cargo/bin', 'go/bin'].map((p) =>
      join(home, p),
    ),
    '/usr/local/go/bin',
  ]
  const mounts = new Map<string, string>()
  for (const name of wanted) {
    if (name === 'node') continue // already mounted from process.execPath
    for (const dir of search) {
      if (!isAbsolute(dir) || inside(root, dir)) continue
      try {
        let exe = realpathSync(join(dir, name))
        if (['cargo', 'rustc'].includes(name) && basename(exe) === 'rustup') {
          const channel =
            'stable-' + (process.arch === 'arm64' ? 'aarch64' : 'x86_64') + '-unknown-linux-gnu'
          exe = realpathSync(join(home, '.rustup', 'toolchains', channel, 'bin', name))
        }
        if (inside(root, exe) || !statSync(exe).isFile()) continue
        accessSync(exe, constants.X_OK)
        const mount = (p: string) => {
          const path = toolRoot(p)
          if (
            [home, join(home, '.local'), join(home, '.local/bin')].includes(path) ||
            inside(path, root)
          )
            throw Error('Refusing a shared tool prefix')
          if (!inside('/usr', path)) mounts.set(path, path)
        }
        if (!inside('/usr', exe)) {
          if (name === 'npm' || name === 'pnpm') {
            // Follow package shims to a specific package, not to the global prefix.
            const pkg = exe.match(
              /^(.+\/node_modules\/(?:npm|pnpm|corepack))\/(?:bin|dist)\/[^/]+$/,
            )
            if (pkg) mount(pkg[1])
            else if (basename(exe) !== name) continue
          } else if (['cargo', 'rustc', 'go'].includes(name)) {
            if (basename(exe) !== name || basename(dirname(exe)) !== 'bin') continue
            const prefix = dirname(dirname(exe))
            if (
              name === 'go'
                ? !existsSync(join(prefix, 'src', 'runtime'))
                : !existsSync(join(prefix, 'lib', 'rustlib'))
            )
              continue
            // Preserve the real prefix for sysroot and dynamic library resolution.
            mount(prefix)
          } else if (basename(exe) !== name) continue
          if (!mounts.has(exe)) mounts.set(exe, join('/opt/omen-bin', name))
        } else if (!['/usr/bin', '/usr/local/bin'].includes(dir))
          mounts.set(exe, join('/opt/omen-bin', name))
        break
      } catch {
        continue
      }
    }
  }
  return [...mounts].flatMap(([src, dest]) =>
    src === dest
      ? ['--ro-bind', src, dest]
      : inside('/usr', src) || [...mounts].some(([root, to]) => root === to && inside(root, src))
        ? ['--symlink', src, dest]
        : ['--ro-bind', src, dest],
  )
}
