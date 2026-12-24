import { createInterface } from 'node:readline/promises'
import { check, err } from './paths.js'
import { name, type Config } from './types.js'
import { change, save, load } from './registry.js'
import type { Client } from './ipc.js'
type Observation = {
  source: string
  repo: string
  remaining: number | null
  success: number
  status: string
  attempts: number
}
export function table(cfg: Config, stats: Observation[], filter = '') {
  const keys = Object.keys(cfg.sources)
  const lines = [
    ' #    use  tier  pri  pool          quota   success   health             provider/model',
  ]
  keys.forEach((key, i) => {
    const ep = cfg.sources[key],
      obs = stats.filter((s) => s.source === key)
    if (![key, ep.pool, ep.engine].join(' ').includes(filter)) return
    const q = obs.flatMap((o) => (o.remaining === null ? [] : [o.remaining]))
    const percent = q.length ? Math.min(...q).toFixed(0) + '%' : '—'
    const health = ep.enabled
      ? [...new Set(obs.map((o) => o.status))].join('/') || 'unbound'
      : 'off'
    const success = obs[0]?.attempts ? Math.round(100 * obs[0].success) + '%' : '—'
    lines.push(
      [
        String(i + 1).padStart(3),
        ep.enabled ? '  [x]' : '  [ ]',
        ('T' + ep.tier).padStart(5),
        String(ep.priority).padStart(5),
        '  ' + ep.pool.padEnd(13),
        percent.padEnd(8),
        success.padEnd(10),
        health.padEnd(19),
        key,
      ].join(''),
    )
  })
  return lines
    .concat('', ...Object.entries(cfg.roles).map(([k, r]) => k + '  ' + r.chain.join(' → ')))
    .join('\n')
}
export async function modelsMenu(client: Client, snap: ReturnType<typeof load>, cfg: Config) {
  check(process.stdin.isTTY, 'Use omen models table or omen models list')
  const rl = createInterface({ input: process.stdin, output: process.stdout })
  let filter = ''
  try {
    for (;;) {
      const usage = await client.call('usage').catch(() => ({ sources: [] }))
      console.log(table(cfg, usage.sources, filter))
      const input = await rl.question(
        'N toggle | p N PRIORITY | c ROLE POOL... | /FILTER | r refresh | s save | q quit > ',
      )
      const [op, num, ...args] = input.trim().split(/\s+/)
      try {
        if (op === 'q') return
        if (op === 's') {
          save(snap, cfg)
          return
        }
        if (op === 'r') {
          await client.call('usage', { refresh: true })
          continue
        }
        if (op.startsWith('/')) {
          filter = op.slice(1)
          continue
        }
        if (op === 'c') {
          check(
            args.length && args.every((p) => Object.values(cfg.sources).some((s) => s.pool === p)),
            'Unknown pool',
          )
          change(cfg, {
            scope: 'user',
            op: 'chain',
            chain: args.map((p) => name.parse(p)),
            role: name.parse(num),
          })
          continue
        }
        const ep = cfg.sources[Object.keys(cfg.sources)[Number(op === 'p' ? num : op) - 1]]
        check(ep, 'Unknown row')
        if (op === 'p') {
          const pr = Number(args[0])
          check(Number.isSafeInteger(pr) && pr >= 0, 'Invalid priority')
          ep.priority = pr
        } else {
          check(ep.tier || ep.enabled, 'Classify first')
          ep.enabled = !ep.enabled
        }
      } catch (e) {
        console.error(err(e))
      }
    }
  } finally {
    rl.close()
  }
}
