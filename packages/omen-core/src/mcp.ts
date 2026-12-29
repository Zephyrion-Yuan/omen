#!/usr/bin/env node
import { Server } from '@modelcontextprotocol/sdk/server/index.js'
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js'
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js'
import { tools } from './tools.js'
import { Client } from './ipc.js'
import { SerialWaits } from './serial-wait.js'
import { requests } from './types.js'
import { collectCallerMeta } from './caller.js'
import { err } from './paths.js'
import { VERSION } from './version.js'
const server = new Server({ name: 'omen', version: VERSION }, { capabilities: { tools: {} } })
const client = new Client(false, () => {
  const info = server.getClientVersion()
  return collectCallerMeta({
    via: 'mcp',
    client: info?.name,
    clientVersion: info?.version,
  })
})
const serial = new SerialWaits(client)
server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools }))
server.setRequestHandler(CallToolRequestSchema, async (req, extra) => {
  let heartbeat: NodeJS.Timeout | undefined
  try {
    const name = req.params.name
    if (!tools.some((t) => t.name === name)) throw Error('Unknown tool')
    const op = name.slice(5)
    const args: Record<string, any> = { ...(req.params.arguments ?? {}) }
    const progressToken = req.params._meta?.progressToken
    if (op === 'wait' && Array.isArray(args.runs) && args.ms === undefined)
      args.ms = progressToken === undefined ? 120000 : 600000
    // Without MCP progressToken heartbeats, cap inline waits at 120s to avoid client timeouts.
    if (progressToken === undefined) {
      if (op === 'wait' && typeof args.ms === 'number' && args.ms > 120000)
        throw Error('omen_wait ms exceeds 120000 without MCP progressToken')
      if (op === 'run' && typeof args.waitMs === 'number' && args.waitMs > 120000)
        throw Error('omen_run waitMs exceeds 120000 without MCP progressToken')
    } else if ((op === 'wait' && (args.ms ?? 0) > 0) || (op === 'run' && (args.waitMs ?? 0) > 0)) {
      let progress = 0
      const total = op === 'wait' ? args.ms : args.waitMs
      heartbeat = setInterval(() => {
        progress += 20000
        void server
          .notification({
            method: 'notifications/progress',
            params: {
              progressToken,
              progress: Math.min(progress, total),
              total,
              message: 'Omen run still in progress',
            },
          })
          .catch(() => {})
      }, 20000)
      heartbeat.unref()
    }
    const agy = server.getClientVersion()?.name === 'antigravity-client'
    const value =
      agy && op === 'wait'
        ? await serial.wait(requests.wait.parse(args), extra.signal)
        : await client.call(op, args, extra.signal)
    if (agy && op === 'run') serial.remember(args.repo, args.key, value)
    // Suggest a longer *next* wait for slow single runs. Never lengthen an
    // explicit deadline or delay a ready event. Reset on progress.
    if (op === 'wait' && !args.runs && value.expired && !value.ready?.length && value.next) {
      const ceiling = progressToken === undefined ? 120000 : 600000
      value.next.ms = Math.min(ceiling, Math.max(value.next.ms, args.ms * 2))
    }
    return { content: [{ type: 'text', text: JSON.stringify(value) }] }
  } catch (e) {
    return { isError: true, content: [{ type: 'text', text: err(e) }] }
  } finally {
    if (heartbeat) clearInterval(heartbeat)
  }
})
server.onclose = () => client.close()
await server.connect(new StdioServerTransport())
