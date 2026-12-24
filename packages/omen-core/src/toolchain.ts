import { accessSync, constants, existsSync, realpathSync, statSync } from 'node:fs'
import { homedir } from 'node:os'
import { join, dirname, basename, isAbsolute } from 'node:path'
import { inside, toolRoot } from './project.js'

export type ResolvedProjectTools = {
  /** Directory roots that must be readable inside the sandbox (e.g. rustup toolchain, Go root, npm package). */
  readRoots: string[]
  /** Single-file executable paths that must be readable without exposing their parent directory (e.g. ~/.local/bin/uv). */
  readLiterals: string[]
  /** Executables to expose on PATH (equivalent to /opt/omen-bin/<name> on Linux). */
  binLinks: { name: string; target: string }[]
  /** Raw Linux bwrap mount table preserved verbatim for `projectTools()`. */
  bwrapMounts: Map<string, string>
}

// Search only the named tool's installation locations. Never bind a user's bin tree.
export function resolveProjectTools(root: string, home = homedir()): ResolvedProjectTools {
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
    ...(process.platform === 'darwin' ? ['/opt/homebrew/bin', '/usr/local/bin'] : []),
  ]
  const mounts = new Map<string, string>()
  const readRoots = new Set<string>()
  const readLiterals = new Set<string>()
  const binLinks: { name: string; target: string }[] = []
  for (const name of wanted) {
    if (name === 'node') continue // already mounted from process.execPath
    for (const dir of search) {
      if (!isAbsolute(dir) || inside(root, dir)) continue
      try {
        let exe = realpathSync(join(dir, name))
        if (['cargo', 'rustc'].includes(name) && basename(exe) === 'rustup') {
          const targetTriple =
            process.platform === 'darwin'
              ? (process.arch === 'arm64' ? 'aarch64' : 'x86_64') + '-apple-darwin'
              : (process.arch === 'arm64' ? 'aarch64' : 'x86_64') + '-unknown-linux-gnu'
          const channel = 'stable-' + targetTriple
          exe = realpathSync(join(home, '.rustup', 'toolchains', channel, 'bin', name))
        }
        if (inside(root, exe) || !statSync(exe).isFile()) continue
        accessSync(exe, constants.X_OK)
        let mountedPrefix: string | undefined
        const mount = (p: string) => {
          const path = toolRoot(p)
          if (
            [home, join(home, '.local'), join(home, '.local/bin')].includes(path) ||
            inside(path, root)
          )
            throw Error('Refusing a shared tool prefix')
          mountedPrefix = path
          readRoots.add(path)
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
          if (!mountedPrefix || !inside(mountedPrefix, exe)) readLiterals.add(exe)
          binLinks.push({ name, target: exe })
          if (!mounts.has(exe)) mounts.set(exe, join('/opt/omen-bin', name))
        } else if (!['/usr/bin', '/usr/local/bin'].includes(dir)) {
          readLiterals.add(exe)
          binLinks.push({ name, target: exe })
          mounts.set(exe, join('/opt/omen-bin', name))
        }
        break
      } catch {
        continue
      }
    }
  }
  return {
    readRoots: [...readRoots],
    readLiterals: [...readLiterals],
    binLinks,
    bwrapMounts: mounts,
  }
}

export function projectTools(root: string, home = homedir()) {
  const { bwrapMounts: mounts } = resolveProjectTools(root, home)
  return [...mounts].flatMap(([src, dest]) =>
    src === dest
      ? ['--ro-bind', src, dest]
      : inside('/usr', src) || [...mounts].some(([r, to]) => r === to && inside(r, src))
        ? ['--symlink', src, dest]
        : ['--ro-bind', src, dest],
  )
}
