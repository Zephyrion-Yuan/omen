// Keep advertised input shapes small. Strict validation and limits live in types.ts.
const s = { type: 'string' },
  i = { type: 'integer' },
  b = { type: 'boolean' },
  a = { type: 'array', items: s }
const en = (...values: string[]) => ({ type: 'string', enum: values })
const tool = (
  op: string,
  description: string,
  properties: Record<string, unknown>,
  required: string[] = [],
) => ({
  name: 'omen_' + op,
  description,
  ...(op === 'wait' || op === 'read'
    ? {
        annotations: {
          readOnlyHint: true,
          destructiveHint: false,
          idempotentHint: true,
          openWorldHint: false,
        },
      }
    : {}),
  inputSchema: { type: 'object' as const, properties, required, additionalProperties: false },
})
export const tools = [
  tool(
    'run',
    'Submits a task or DAG to Omen models under kernel sandbox isolation. Prefer absolute repo path. Never shell out directly to opencode/codex/agy/gemini-run-mcp when Omen is available. Use context or nodes[i].context for explicit read-only context bundles. Check omen_wait by key before retrying.',
    {
      key: s,
      repo: s,
      goal: s,
      role: {
        ...s,
        description:
          'Optional for single tasks. Defaults to scout, or core_coder with both model and rw access. Standard roles: coordinator, core_coder, strict_auditor, scout, bulk_reader, quick_runner, algorithm_specialist, documentation_artisan, sanitized_auditor. Use omen_roster(op: "list") for configured roles.',
      },
      model: { ...s, description: 'Pool name or exact source ID. Node model overrides run model.' },
      caps: a,
      access: en('ro', 'rw'),
      profile: s,
      overrides: { type: 'object', additionalProperties: a },
      resume: s,
      workflow: en('single', 'plan', 'review4', 'implement-audit'),
      waitMs: i,
      context: {
        type: 'object',
        description:
          'Explicit read-only context bundle (files, gitDiff, includeWriterDiff). Also accepted on nodes[i].context.',
        properties: {
          files: a,
          gitDiff: {
            oneOf: [
              en('working', 'staged'),
              {
                type: 'object',
                properties: { mode: en('working', 'staged', 'ref'), ref: s },
                required: ['mode'],
                additionalProperties: false,
              },
            ],
          },
          includeWriterDiff: b,
        },
        additionalProperties: false,
      },
      nodes: {
        type: 'array',
        items: { type: 'object' },
        description:
          'Each node requires id, role and goal. Optional model, deps, access, verify (narrowed repo verify command), context.',
      },
    },
    ['key', 'repo', 'goal'],
  ),
  tool(
    'wait',
    'For concurrent runs make ONE call with runs:[id,...], mode:any. Omit ms for a long wait. Each new terminal result can wake you. Pass next unchanged. Single run or key also supported. Agy may yield early with alsoReady run IDs. ms:0 checks once. Max 600s with progressToken, 120s without. Never starts work.',
    {
      run: s,
      key: s,
      runs: { ...a, minItems: 1, maxItems: 256, uniqueItems: true },
      cursors: {
        type: 'object',
        additionalProperties: i,
        description: 'Per-run event offsets from next. Batch only.',
      },
      targets: a,
      after: i,
      mode: en('any', 'all'),
      ms: i,
    },
  ),
  tool(
    'read',
    'Read evidence by attempt ref (answer, transcript, diff, verify, events, stderr, operations, result). Use partial for an incomplete, unverified final-answer draft.',
    {
      ref: s,
      task: s,
      cursor: i,
      tokens: i,
      part: en(
        'answer',
        'partial',
        'transcript',
        'events',
        'diff',
        'staged',
        'verify',
        'checkpoint',
        'changes',
        'stderr',
        'operations',
        'result',
      ),
    },
    ['ref'],
  ),
  tool(
    'control',
    'Target a run ID at current epoch. Supports pause, resume, cancel, retry, adopt, accept, and integrate (zero-side-effect merge-tree + final verify to omen/run-<id>).',
    {
      key: s,
      target: s,
      epoch: i,
      op: en('pause', 'resume', 'cancel', 'retry', 'adopt', 'accept', 'integrate'),
      input: s,
      merge: b,
    },
    ['key', 'target', 'epoch', 'op'],
  ),
  tool('roster', 'List repo grants, check repo/access/facts without running, or resolve roles.', {
    op: en(
      'list',
      'check',
      'show',
      'resolve',
      'sync',
      'enable',
      'disable',
      'prefer',
      'bind',
      'chain',
      'add',
      'remove',
    ),
    repo: s,
    access: en('ro', 'rw'),
    role: s,
    source: s,
    pool: s,
    chain: a,
    rev: s,
    scope: en('session', 'user'),
  }),
]
