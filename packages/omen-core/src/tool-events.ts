const discovery = /\/(?:startupStatus\/[^/]+|status\/updated|list[^/]*)$/i
const invocation = /tool|call|(?:^|[./])action|command|shell|fileChange|webSearch|webFetch|read_url/i
const remote = /remote|mcp|browser|web|external|plugin|read_url/i
const local = /^(?:commandExecution|localShell|fileChange|shell|bash|read|write|edit|patch|grep|glob|search|find|list|view|apply_patch|read_file|write_file|edit_file|list_dir|run_command)$/i

// Inspect execution identities only. Arguments, message text and discovery lists
// can mention arbitrary tools without invoking them.
export function toolEvent(method: string, data: Record<string, any>) {
  const item = data.item ?? data.part ?? data.tool_info ?? data
  const type = item.type ?? ''
  const invoked = invocation.test(type) || local.test(type) || data.tool_info ||
    item.tool != null || item.toolName || item.toolID || item.function || item.action ||
    item.callID || item.toolCall || data.toolCallID || data.toolCallId || data.toolCall
  if (!invoked && discovery.test(method)) return
  const names = [item.name, item.toolName, item.toolID, item.tool, item.tool?.name, item.toolCall?.name,
    item.function?.name, item.action?.type, item.action?.name].filter((v) => typeof v === 'string')
  const kind = [type, ...names, item.tool?.type, item.namespace, item.server].filter(Boolean).join(' ')
  const isRemote = remote.test(method) || remote.test(kind) || item.remote === true || !!item.plugin
  const localMethod = method.split('/').some((part) => local.test(part))
  if (!invoked && !isRemote && !localMethod && !invocation.test(method) &&
      !(data.item && names.length)) return
  const confined = names.every((name) => local.test(name)) &&
    (local.test(type) || ((!type || type === 'tool') && (localMethod || names.length > 0)))
  const id = item.id ?? item.callID ?? item.tool?.id ?? data.callID ?? data.toolCallID ?? data.toolCallId
  return { kind, id, external: isRemote || !confined }
}

export function needsAttribution(method: string, data: Record<string, any>) {
  return typeof method !== 'string' || !method || (/^item\//i.test(method) && !discovery.test(method)) ||
    !!toolEvent(method, data) || (method === 'turn/completed' && !!data.turn?.items?.length)
}
