import { readFileSync } from 'node:fs'

function readVersionFrom(url: URL): string | undefined {
  try {
    const parsed = JSON.parse(readFileSync(url, 'utf8')) as { version?: unknown }
    if (typeof parsed.version === 'string' && parsed.version.trim()) {
      return parsed.version.trim()
    }
  } catch {}
  return undefined
}

// `dist/version.json` is emitted by `npm run build` from `package.json` so version lookups
// work identically inside Linux `bwrap` (`/opt/omen`) and macOS Seatbelt sandboxes that
// mount/allow `dist/` without exposing the parent directory's `package.json`.
export const VERSION =
  readVersionFrom(new URL('./version.json', import.meta.url)) ??
  readVersionFrom(new URL('../package.json', import.meta.url)) ??
  '0.0.0'
