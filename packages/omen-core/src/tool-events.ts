const discovery = /\/(?:startupStatus\/[^/]+|status\/updated|list[^/]*)$/i
const invocation = /tool|call|(?:^|[./])action|command|shell|fileChange|imageGeneration|webSearch|webFetch|read_url/i
const remote = /remote|mcp|browser|web|external|plugin|imageGeneration|read_url/i
const hook = /^hook\//i
const local = /^(?:commandExecution|localShell|fileChange|shell|bash|read|write|edit|patch|grep|glob|search|find|list|view|apply_patch|read_file|write_file|edit_file|list_dir|run_command)$/i
const localAcpKinds = new Set(['read', 'edit', 'delete', 'move', 'search', 'execute', 'think'])
const envelope = /^(?:item|tool|session|message|part|step_update|outputDelta|terminalInteraction)$/i
const lifecycle = /^(?:started|completed|called|updated|done|failed|error|active|pending|in_progress|denied|cancelled|update)$/i

// Inspect execution identities only. Arguments, message text and discovery lists
// can mention arbitrary tools without invoking them.
export function toolEvent(method: string, data: Record<string, any>) {
  if (hook.test(method) || (data.run && typeof data.run === 'object')) {
    const run = data.run ?? {}
    const kind = [run.handlerType, run.eventName, method].filter(Boolean).join(' ')
    const confined = run.handlerType === 'command' && [run.type, run.name, run.tool].every((v) =>
      v === undefined || v === 'command' || (typeof v === 'string' && local.test(v)))
    const isRemote = remote.test(kind) || [run, data].some((v) => v.remote === true || !!v.plugin)
    return { kind, id: run.id, external: isRemote || !confined }
  }
  const item = data.item ?? data.part ?? data.tool_info ?? data.step_update ?? data
  const descriptors = [item, item.tool, item.toolCall, item.action, item.function]
  const types = descriptors.map((v) => v?.type).filter((type) => type !== undefined)
  const invoked = types.some((type) => invocation.test(type) || local.test(type)) || data.tool_info ||
    item.tool != null || item.toolName || item.tool_name || data.tool_name || item.toolID ||
    item.function || item.action || item.callID || item.toolCall || data.toolCallID || data.toolCallId || data.toolCall
  if (!invoked && discovery.test(method)) return
  const names = [item.name, item.toolName, item.tool_name, item !== data && data.tool_name, item.toolID,
    item.tool, item.tool?.name, item.toolCall?.name, item.function?.name, item.action?.name]
    .filter((v) => typeof v === 'string')
  const kind = [...types, ...names, item.namespace, item.server].filter(Boolean).join(' ')
  const isRemote = remote.test(method) || remote.test(kind) ||
    [...descriptors, data].some((v) => v?.remote === true || !!v?.plugin)
  // ACP kinds can contradict a local name, but cannot identify a tool on their own.
  const acp = method.startsWith('agy.tool.') && lifecycle.test(method.slice('agy.tool.'.length))
  const methods = acp ? []
    : method.split(/[./]/).filter((part) => part && !envelope.test(part) && !lifecycle.test(part))
  if (!invoked && !isRemote && !methods.some((part) => local.test(part)) && !invocation.test(method) &&
      !(data.item && names.length)) return
  const identities = [...types.filter((type) => type !== 'tool'), ...methods, ...names]
  const acpLocal = names.length > 0 && (data.kind === undefined || localAcpKinds.has(data.kind))
  const confined = (!acp || acpLocal) && identities.length > 0 &&
    identities.every((v) => typeof v === 'string' && local.test(v))
  const id = item.id ?? item.callID ?? item.tool?.id ?? data.callID ?? data.toolCallID ?? data.toolCallId
  return { kind, id, external: isRemote || !confined }
}

export function needsAttribution(method: string, data: Record<string, any>) {
  return typeof method !== 'string' || !method || hook.test(method) ||
    (/^item\//i.test(method) && !discovery.test(method)) || method === 'error' ||
    method.startsWith('session.execution.') || method === 'thread/tokenUsage/updated' ||
    !!toolEvent(method, data) || (method === 'turn/completed' && !!data.turn?.items?.length)
}

// Delta IDs are local to an item. Prefer wire IDs over journal-only fallbacks.
export function deltaIdentity(envelope: Record<string, any>, params?: Record<string, any>) {
  const event = envelope.event ?? envelope
  const p = params ?? event.params
  const id = [event.eventId, p?.eventId, p?.deltaId, p?.id, event.deltaId, envelope.eventId, envelope.deltaId]
    .find((v) => typeof v === 'number' || (typeof v === 'string' && v.length > 0))
  if (id !== undefined) return JSON.stringify([p?.itemId ?? p?.item?.id, id])
}

// Distinguish an absent scope from a malformed or contradictory one.
export function routingId(...candidates: unknown[]) {
  const id = candidates.find((v) => v !== undefined)
  if (id === undefined) return
  return typeof id === 'string' && id.trim() && candidates.every((v) => v === undefined || v === id) ? id : null
}
