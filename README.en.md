# Omen · A local scheduler for AI agents

[中文](./README.md) · [Download v3.1.0](https://github.com/Zephyrion-Yuan/omen/releases/tag/v3.1.0) · [Operations guide in Chinese](./GUIDE.md) · [MIT](./LICENSE)

**Run Codex, OpenCode, Antigravity (Agy) and Gemini Web (`gemini-run-mcp`) through one MCP server.** Omen queues work on Linux and macOS, chooses eligible models, isolates changes and keeps results available after the client disconnects.

Submit one `review4` request to review correctness, tests, concurrency and maintainability in parallel. The four readers can share environment discovery. When a local build puts memory under pressure, Omen reduces cold starts and defers new work until capacity returns.

## What changed in 3.1

- **Adaptive memory budgeting.** Allow for OS headroom, applicable cgroup limits, pending commitments and recent peaks. Green admits work within budget. Amber reduces cold starts and pauses new writers. Red pauses new reader and writer admissions.
- **Less repeated I/O.** Readers share a repository signature check within a scheduling pass. Compatible requests share in-flight view preparation. Host events reach SQLite in bounded batches.
- **Fair access to capacity.** Long-waiting writers can accumulate headroom. Reserve slots and memory for readers and verification. Compatible read-only Codex, OpenCode, Antigravity and Gemini Web (`gemini-run-mcp`) sessions share a Host, with 8 lanes by default and up to 64.
- **Antigravity session sharing on this branch.** Omen uses [Agy ACP](https://antigravity.google/docs/ide/extensions/acp/) for readers, with independent sessions and cancellation. Writers, explicit resumes and reviews of writer snapshots keep dedicated Hosts. After upgrading Omen, change an existing `admission.maxMux.agy` of 1 to 8 for concurrent sharing. Run `agy update` if your CLI lacks the required ACP capabilities.
- **Gemini Web Swarm support.** Route read-only cloud reasoning, planning and code review to `gemini-run-mcp` under the same `bwrap`/Seatbelt kernel sandbox with a strict 4-host Google egress allowlist, explicit `context` (`files`, `gitDiff`, `includeWriterDiff`) delivery, and sanitized credential import via `omen auth import gemini`.
- **Actionable role errors.** Single tasks can omit `role`. A rejected role comes back with the configured names. Use `omen_roster` with `{"op":"list"}` to inspect them.

**The main branch defaults to an adaptive budget capped at 12 GiB across workers**, with 4 GiB reserved for the host. Available memory and cgroup limits can reduce admission further. Explicit numeric budgets and custom ceilings are preserved.

Writer concurrency on the main branch follows available resources by default. With 1.5 GiB reserved per writer, a 12 GiB budget can fit up to eight writers when no other tasks consume it. After upgrading to the main branch, remove an old `"maxWriters": 3` setting or set it to `"auto"` to lift that limit.

The published v3.1.0 package accepts only numeric writer limits and defaults to a fixed 6144 MiB budget. To enable adaptive memory budgeting on that version, merge these fields into `admission` in `~/.config/omen/models.jsonc` and run `omen models validate`.

```json
{"workerBudgetMiB":"auto","workerMaxMiB":12288,"hostReserveMiB":4096}
```

### One signature check for 100 readers

A Linux microbenchmark submitted a read-only graph and scanned the first scheduling pass in a fresh Node process per size. All four sizes triggered **one signature check and one environment warmup** each.

| Nodes | Storage reads / writes (KiB) | Sampled RSS (MiB) |
| ---: | ---: | ---: |
| 1 | 0 / 88 | 96 |
| 10 | 0 / 100 | 97 |
| 50 | 0 / 128 | 96 |
| 100 | 0 / 212 | 97 |

Reproduce from source with `npm ci --ignore-scripts`, `npm run build` and `node tests/bench-io.mjs`. Linux `/proc/self/io` can show zero storage reads when the page cache serves file accesses. The single-process harness resolves environment facts locally and excludes model execution, builds and database close. Live concurrency depends on memory, quotas and provider windows.

**Checkpoint writes also benefit.** Omen reuses verified, unchanged content-addressed objects. In the [historical 3.0.1 benchmark](./AUDIT.md), batching cut SQLite commits for 100 changed files from 200 to 14. Reusing trusted objects required no temporary payload files.

## First review

Install Node.js 22.13+ on 22.x or 23.5+, Git and a supported engine CLI. Linux uses bubblewrap and systemd by default. macOS uses Seatbelt and launchd. For Gemini Web, select Node via `OMEN_GEMINI_NODE` or `PATH`. Current `gemini-run-mcp` builds check for the proxy API and require Node >=24.14.0 with `NODE_USE_ENV_PROXY=1` support, including Node 25.0–25.4. Older builds that call `http.setGlobalProxyFromEnv` unconditionally still require that API.

Download the tarball and checksum from [Releases](https://github.com/Zephyrion-Yuan/omen/releases/tag/v3.1.0).

```bash
shasum -a 256 -c SHA256SUMS.txt
npm install -g ./omen-mcp-3.1.0.tgz
omen init
omen auth import codex    # or: omen auth import gemini / omen auth import all
omen models table
omen doctor
```

From your project directory, grant read access and provider connectivity.

```bash
omen repo my-app "$PWD" --network
omen run '{"key":"map-001","repo":"my-app","goal":"Locate entry points and tests. Cite paths."}'
omen ps
omen wait '{"key":"map-001"}'
```

Use the absolute path from `command -v omen-mcp` in your MCP client.

```json
{"mcpServers":{"omen":{"command":"/absolute/path/to/omen-mcp","args":[]}}}
```

Once the required model pools are enabled, call `omen_run` with the following request.

```json
{"key":"review-001","repo":"my-app","workflow":"review4","goal":"Review queue cancellation. Cite files and lines."}
```

## Beyond reviews

Route by role or select a model pool. Omen can retry recoverable failures on eligible sources. Use `plan` for a dependency graph or `implement-audit` for one writer followed by two reviewers. Explicitly authorized Git writers work in separate worktrees. `omen integrate <RUN>` checks conflicts and verifies the combined tree on a dedicated branch. Gemini Web (`gemini-run-mcp`) is strictly read-only (no local writes or worktrees) and receives verified `context` bundles (`files`, `gitDiff`, `includeWriterDiff`) for cloud reasoning, planning and post-writer audits.

On this branch, submit independent runs first, then make **one** `omen_wait` call with `{"runs":["run-a","run-b"],"mode":"any"}`. Process `ready` immediately and pass the full `next` object to the next wait. In a terminal, `omen watch run-a run-b` streams results as they arrive. [Wait semantics and recovery](./GUIDE.md#wait-many)

Use `omen_wait` with the original key after a disconnect, `omen_read` for evidence and `omen_control` for lifecycle operations. Inspect uncertain side effects before reconciling.

Networked tasks can transmit data to authorized providers. OAuth engines may require read-only credential projections. Separate accounts across trust domains. Forward only `omend.sock` over SSH. Keep `admin.sock` local.

Inspired by [WncFht/codex-run-mcp](https://github.com/WncFht/codex-run-mcp); Gemini Web execution powered by [WncFht/gemini-run-mcp](https://github.com/WncFht/gemini-run-mcp).
