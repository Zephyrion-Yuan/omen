# Omen Core 3.0.0 架构改造与独立验收记录

2026-12-23。基线为 2.8.0，由 Gemini Neon（XHigh）与 Agy Claude Opus 5.5（High）联合定稿 Grant / Facts / Lease / Evidence 统一架构，按 P0 → P1 → P2 一次性落地并经实测与独立复审。运行环境：Linux、Node.js 22.23.4、SQLite 3.53.4、Git 2.43.0、bubblewrap 0.9.0、systemd 255。

## 前置实测结论（Spike 与延迟拆解）

1. **Agy 嵌套沙箱 Spike**：在 Omen `bwrap` 内使用真实 Agy 与投影凭据实测 `--sandbox --mode plan` + `permissions: { allow: ["command(*)"], deny: ["mcp(*)"] }` 执行组合命令 `echo a && echo b | tr a-z A-Z && cat /work/sample.txt | wc -l`，结果 `SUCCESS`（`denied_actions: undefined`，输出 `a\nB\n3`）。证实原 2.8.0 误杀源于 `toolPermission: "request-review"` + 窄前缀白名单，而非嵌套沙箱失效。
2. **冷启动开销拆解（P2-1 决策依据）**：
   - `systemd-run --user --wait /bin/true`：**12.3 ms**（仅占 2.8.0 440 ms 冷启动的 ~2.8%，远低于 30% 门槛 → **明确跳过自定义 cgroup 委托**，保留标准 `systemd-run` 监管）。
   - `bwrap /bin/true`：6.7 ms；`node` 空启动：19.1 ms；`node` import `host-manager`：71.3 ms → 62.4 ms（开启 `NODE_COMPILE_CACHE` 省 ~9 ms）；`spawnSync flock`：1.9 ms。
   - 2.8.0 热路径真实瓶颈：单次热调用 12 次 NVMe `fsync`（~96 ms）、`HostManager.soon()` 50 ms 固定轮询、全量 `load()` 重复解析、以及阻塞 `outcome` 返回的同步会话归档（0.1–10 s）。

## 百路验收（全量 `--unshare-net` + 宿主机 `EgressProxy` + 代理侧凭据注入 + 异步归档）

`npm run test:hosts` 在真实 `systemd`、`bwrap --unshare-all`（无 `--share-net`）、宿主机 `EgressProxy`、原生 Codex / OpenCode 二进制与本地回环 Provider 下全部一次通过：

| 引擎与工况 | 同时在途 | Host / 原生实例 | 取消 | 正确完成 | Provider 收到 | 异步归档 | 到齐 ms | 总耗时 ms（vs 2.8.0） | 峰值内存 MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Codex 定向取消 | 16 | 1 / 1 | 1 | 15 | 16 | 15 | 957 | **1503**（原 3137，-52%） | 166.1 |
| OpenCode 定向取消 | 16 | 1 / 1 | 1 | 15 | 16 | 15 | 1497 | **2242**（原 3334，-33%） | 434.8 |
| Codex 100 路重启接管 | 100 | 7 / 7 | 10 | 90 | 100 | 90 | 2569 | **4231**（原 8278，-49%） | 1100.9 |
| OpenCode 100 路重启接管 | 100 | 7 / 7 | 10 | 90 | 100 | 90 | 3769 | **5485**（原 8112，-32%） | 2388.2 |
| Codex 100 路强杀满载 Host | 100 | 7 / 7 | 0 | 100 | 116 | 100 | 2613 | **4771**（原 9494，-50%） | 1036.7 |
| OpenCode 100 路强杀满载 Host | 100 | 7 / 7 | 0 | 100 | 116 | 100 | 3776 | **6749**（原 9726，-31%） | 2348.8 |

- 六组测试 `leases=0`、`held=0`、`oom=0`、`supervisors watches=0`、`scheduler watches=2`（`conf` + `state` 各 1）。
- 异步会话归档不阻塞 `omen_wait` 返回，且 Host 排空前确保 100% 归档落盘（90/90 与 100/100）。

## 调度延迟与存储性能实测（vs 2.8.0）

### 合成引擎 MCP 端到端调度（`node tests/dispatch-bench.mjs`，保持 `PRAGMA synchronous=FULL` + `owner`/`claimed` 父目录 `fsync`）

| 场景 | 2.8.0 p50 ms | **3.0.0 p50 ms** | 2.8.0 p95 ms | **3.0.0 p95 ms** | 提升 |
|---|---:|---:|---:|---:|---:|
| 不同账号冷启动 | 434.61 | **298.53** | 464.66 | **316.46** | **-31%（1.46×）** |
| 不同账号热复用 | 146.93 | **65.17** | 165.03 | **75.20** | **-56%（2.25×）** |
| 同账号冷启动 | 442.66 | **292.54** | 463.46 | **327.95** | **-34%（1.51×）** |
| 同账号热复用 | 142.13 | **68.52** | 163.57 | **75.90** | **-52%（2.07×）** |

### 已备妥任务到 SQLite 提交（`npm run bench`，`PRAGMA synchronous=FULL`）

| 项目数 | 2.8.0 p50 ms | **3.0.0 p50 ms** | **3.0.0 p95 ms** | 提升 |
|---|---:|---:|---:|---:|
| 1 | 8.647 | **7.833** | 8.499 | **1.10×** |
| 4 | 10.803 | **8.974** | 15.653 | **1.20×** |
| 32 批量 | 20.160 | **15.630** | 25.164 | **1.29×** |
| 32 逐条 | 271.908 | **253.977** | 396.195 | **1.07×** |
| 128 批量 | 44.977 | **56.360** | 71.311 | 0.80×（含 schema v6 索引） |

## 核心变更模块（`packages/omen-core/src/`）

| 模块 | 说明 |
|---|---|
| `facts.ts`（新增） | 每 attempt 现算 `deps`/`toolDirs`/`verify`/`writerKind`，彻底移除 `@integrity`，实现严格收窄的 `resolveScopedVerify` 与 1 ms `preflightVerify` |
| `egress-proxy.ts`（新增） | 宿主机 Unix socket HTTP/CONNECT Provider 白名单代理、本地回环 Provider 端口转发、上游代理链与直连私有 IP 防 SSRF、OpenCode HTTP API Key 代理侧注入 |
| `integrate.ts`（新增） | 严格基于冻结 CAS checkpoint 对象及清单摘要绑定的批量异步提交（直接由不可变 `base` `ls-tree -r -z` 构建预期树并防子模块 gitlink 误删、冻结 `attrTree` `.gitattributes` 全集复核 + O(1) 批量 `--no-filters` 导入 `.gitattributes`/符号链接 + 单次 `--attr-source=<attrTree>` `hash-object --stdin-paths` + FD 夹逼/目录链防篡改验证使全属性场景保持 O(1) 子进程 + 最终 `write-tree` 全树 `ls-tree -r -z` 密码学核验防临时索引篡改 + `ignoreBOM: true` 严格 UTF-8 无损往返路径解码）、进程内 FIFO 异步锁 + 非阻塞 `flock`、Phase 1/2 统一 `integration_resources` 持久化所有权（`stage-*`/`rstage-*`/`idx-*`/`vexec-*`/`vidx-*` 非递归独占 `mkdir` 独立容器目录固定 inode + 持久化 `claim_path` `claiming→claimed→removed/preserved` 崩溃可恢复原子删除 + 非空物理身份强制校验）、单一权威冻结候选验证架构（彻底移除可变 `tmpTree` 工作树，直接由 `candidateTree` 物化 `vexec-*`/`vidx-*` + `gitViewFromCommit` 冻结只读 Git 投影 + O(1) 祖先前缀 `resolveSafeDepMounts` 非遮挡/防删除复活依赖合并与 `.cache`/`.vite` 统一覆盖决策/`VERIFY_DEPENDENCY_COLLISION` 保护 + `bwrap` 空桩清理）、全量 `spawnGitStrictAsync` 退出码/信号校验、Phase 3 无异步让出同步发布临界区与条件 SQLite `publishing` 预占、`--no-renames` 碰撞检测、`git merge-tree --write-tree` 冲突预检、首发与复用双路径统一 `update-ref --stdin verify` 复核、统一 `assessMergeOutcome` 与 `reconcile` 崩溃恢复 |
| `gc.ts`、`gc-restore.ts`、`proc-handles.ts`（新增） | 运行级批次跨轮次静默隔离 TTL 垃圾回收（`gc_batches` + `gc_reclaims` 持久化状态机、进程内 `activeGcBatches`/`activeGcRuns` 与调度器 `runCoordinatedGc` 并发协调、锁内重读与条件状态迁移、异步检查后单事务条件提交 `all_verified→deletion_committed`、单向 `deletion_committed` 前推恢复与实时/恢复统一 `finalizeCommittedMember` 终检、`runGcAsync` 真异步让出事件循环与按仓独立锁、独立任务分支回收、删除前后 `/proc` 开放句柄/cwd 校验、`git worktree repair` 半途移动恢复、`restore_conflict` 防目录嵌套、全量已跟踪+未跟踪物理字节/权限盘点含文件↔目录双向替换与自顶向下符号链接边界隔离、Git 与 Copy 全链路严格无损 UTF-8 路径保护、`copies/<task>/` 完整容器边界校验、`integration_resources` 孤儿清理、每 socket 即时重查 DB + `st.isSocket()` + fail-closed `/proc/net/unix`、`cas_objects`+`cas_refs`+`cas_pending` 两阶段持久与锁外校验自愈 CAS 回收、Step 1B 删产物前单事务复核、`retry` 幂等预占与按仓加锁取消隔离恢复、v9/v10 升级恢复） |
| `reader.ts`（删除） | 随内核 `--unshare-net` + 出口代理落地而彻底废除 |
| `projection-cache.ts`、`profiles.ts` | 支持 OpenCode HTTP API-Key 投影脱敏（替换为 `omen-proxy-injected`）并纳入缓存签名 |
| `sandbox.ts`、`engine.ts`、`shared-box.ts` | 全量 `--unshare-all`（无 `--share-net`）、沙箱回环出口桥接、异步会话归档移出关键路径、去每事件 `fsync`、只对远程云端工具标 `possiblyExternal` |
| `adapters/engines.ts`、`policy.ts` | Agy `denied_actions` 与结构化 `TOOL_ERROR` 权限拒绝归因 `policy`、最终回复与 `transcript` 分离、云端工具（`read_url`/`browser*`/`search_web`）显式拒绝 |
| `storage/store.ts`、`registry.ts` | SQLite schema v17（`source_latency` EWMA、单调物理 `attemptSeq` 与逻辑 `tries` 解耦、统一 `requests.status` 幂等预占（含 `retry` 异步恢复前预占与启动清理）、不可变 `resumeFrom`/`resumeSession`/`resumeSource`/`resumeUsage` 快照绑定与 v16→v17 历史 `resume` 事务修复、`verifiedDigest` 全链路验证摘要绑定与 Git Writer 零绕过锁外 CAS 校验/自愈终态提交、`cas_objects`（含 `verified_{identity,size,mtime_ns,ctime_ns}` 自愈复用）+ `cas_refs` + `cas_pending` 崩溃可回收持久 CAS 生命周期、`integrations` 含 `initial_index_tree`/`cleanup_state`/`internal_expected_old_oid`、`integrate_worktrees` + `integration_resources`（含 `claim_path` 持久化 `claiming→claimed` 崩溃恢复所有权）、`ref_ownership`、`integration_artifacts`、`gc_batches`（`quarantining→quarantined→all_verified→deletion_committed→completed / restoring→aborted / reconcile`）+ `gc_reclaims` 原子多 Writer 批次隔离与 v9/v10/v14/v15/v16 升级恢复、派发前 `environment_changed` 零计费重入队）、保持 `PRAGMA synchronous=FULL` 断电持久性、`loadCached()`、有界公平滑动调度、保守字段迁移 `mergeDiscovered()`、`sources: "*"`、`omen_wait.next` |
| `host-manager.ts`、`host-supervisor.ts` | 事件驱动 `fs.watch(state)` + 快速退避、`NODE_COMPILE_CACHE`、`policy_changed` 推送、`owner`/`claimed` 含父目录 fsync + `result` 三道持久化栅栏、全生命周期 `timings` |
| `mcp.ts`、`tools.ts`、`cli.ts`、`scripts/sync-skills.mjs` | MCP `_meta.progressToken` 600s/20s 心跳、`omen integrate`/`omen gc`、SKILL.md 从 schema 自动生成 |

## 残余风险与边界声明

- 联网沙箱在 Provider 域名白名单下仍可能经由同一 Provider 域名外发到其他账号；离线沙箱与验证沙箱不挂载任何出口 socket 或凭据。
- Codex / Agy OAuth 凭据仍以只读投影挂载至 `/home/omen`；OpenCode HTTP API-Key Provider 真实密钥仅留在宿主机出口代理侧。
- Agy `--no-server --input-format stream-json` 绑定单一会话上下文，保持 `maxMux: 1` 独占沙箱以防跨任务上下文串话。

## 全套验证命令

| 命令 | 结果 |
|---|---|
| `npm run typecheck && npm run build && npm run sync:skills` | 退出 0 |
| `npm run test:system` | **122/122** 通过（含 `tests/v3.test.mjs` 30 组专项回归，覆盖 25 轮独立审计与 Opus 5.5 联合复核全量回归） |
| `OMEN_SYSTEM_TEST=1 OMEN_SUPERVISION=process node --test tests/system.test.mjs` | 通过 |
| `npm run test:engines` | 通过（真实 Codex / OpenCode / Agy 隔离检查 + `real-permissions.mjs`） |
| `npm run test:hosts` | 6/6 百路实测全过（见上表） |
| `npm run stress` | 6400 任务 / 7680 尝试 / 1280 换源全过，零租约/预算残留 |
| `npm run bench` & `node tests/dispatch-bench.mjs` | 见上表实测数据 |
| `grep -rn "$HOME"`（公开仓源码/测试/文档/SKILL/编译产物） | **0 命中** |

---

## Omen Core 3.0.1 第一阶段性能优化与 B2 崩溃一致性加固（2026-12-24）

经 Gemini Neon 与 Codex GPT 6.3 Astra 联合性能审计与 4 轮故障注入复审（最终结论 `VERDICT: APPROVED (0 substantive findings)`，50/50 编译产物字节一致），在 **100% 保留前 26 轮安全与崩溃不变量** 的前提下落地 4 项 Phase-1 优化及并发 GC / 异步事件循环修复：

### 改动摘要

| 模块 | 说明 |
|---|---|
| `work.ts` | ① `snapshot(w, save=true)` 实现有界 CAS 分批事务（`CAS_BATCH_SIZE=16` / `1 MiB` 单文件缓冲上限 / `8 MiB` 批次上限，大文件保留流式路径）、已信任 CAS 对象零写盘复用（锁内 `lstat` 复核 + 并发驱逐自动回退完整写盘校验）、复用时跨 `COMMIT` 保留 `cas_pending` 归属（零空窗 B2）+ `safeUnlinkOwnedPending` 改名前持久化 `claim_path` + `finally` 三阶段（先关全批 FD → 逐项容错清理 → 批量更新 DB）；② `materializeFrozenGitVerifyDir` / `verifyFrozenGitVerifyDir` 二次方路径扫描替换为有序二分前缀查找（`lowerBoundPath` / `forEachPathWithPrefix` / `hasPathWithPrefix`）；③ `verifyWorkspaceAsync` 改用 6 路并发异步 `inspectGitWriterAsync` 消除 70～90 ms 事件循环阻塞；④ 懒加载 `node:sqlite` |
| `storage/store.ts` | 修复 `live_hosts` 查询漏写 `state!='dead'` 导致的局部索引失效；补齐 Schema v17 增量索引：`events_applied_by_task`（局部索引 `WHERE kind='applied'`，常规事件零写放大）、`integration_artifacts_by_run`、`gc_reclaims_by_batch`（位于 `<13` 迁移之后，兼容 v9 升级）、`cas_pending.claim_path` + `cas_pending_by_claim` |
| `gc.ts` | `recoverCasPendingSync` / `recoverCasPendingAsync` 同步覆核 `path` 与 `claim_path`、`tryReclaimUntrackedPendingLocked` 在 `BEGIN IMMEDIATE` 内重查 `cas_pending(path/claim_path)` 防止并发 GC 误删已保留替换文件、`promoteClaimRowForReclaim` 单事务提升 `.rm-A` 保持回滚全程双路径覆盖 |
| `resource-cleanup.ts`（新增）、`integrate.ts`、`supervisor.ts`、`host-supervisor.ts`、`egress-proxy.ts` | 拆出轻量化 `resource-cleanup.ts` 供 `supervisor.ts` 复用、`host-supervisor.ts` 仅对 Writer 动态懒加载 `supervisor.js`、`egress-proxy.ts` 懒加载 `node:sqlite`（Reader 与 MCP 冷启动零加载 `node:sqlite`） |
| `registry.ts` | `discover()` 执行外部引擎查询剥离桌面 `DISPLAY`/`WAYLAND_DISPLAY`/`DBUS_SESSION_BUS_ADDRESS`/`XDG_CURRENT_DESKTOP` 与 `BROWSER=''` |

### 3.0.1 实测性能提升（vs 3.0.0 R26）

| 指标 | 3.0.0 R26 | **3.0.1** | 提升 |
|---|---:|---:|---|
| 100 改动文件 `checkpoint()`（新建 CAS 对象，真实 `omen.db`） | 2426.0 ms（200 次 SQLite 提交） | **1009～1023 ms**（14 次 SQLite 提交） | **-58%（2.4× 提速，SQLite 刷盘 -93%）** |
| 100 改动文件 `checkpoint()`（已信任 CAS 对象复用） | 2426.0 ms | **261.9 ms**（0 临时文件 / 0 `fsyncSync`） | **-89%（9.3× 提速）** |
| 50 / 10 改动文件 `checkpoint()`（新建 CAS） | 1314.1 / 444.9 ms | **539～658 / 259～275 ms** | **-42%～-59%** |
| 50,000 历史死 Host 下 `live_hosts` 查询 p50 | 2.163 ms（全表扫描） | **0.0045 ms**（`USING INDEX live_hosts`） | **~480×～705× 提速** |
| `host-supervisor` 依赖图冷加载（热 compile-cache） | 112.97 ms | **99.54 ms** | **-13.4 ms** |
| `verifyWorkspaceAsync` Git 检查事件循环阻塞 | 67～90 ms（6 次同步串行 `git`） | **< 2 ms**（6 路异步并行） | **消除调度器卡顿** |
| 全套验证 | `OMEN_SYSTEM_TEST=1 node --test tests/*.test.mjs` **123/123 PASS**、`npm run stress` 6400/6400 PASS、`npm run test:hosts` 6/6 PASS、`node tests/engine-smoke.mjs` PASS、`grep -rn "$HOME"` 0 命中 | — | — |

### 3.0.1 后续安全加固与工具链修复（2026-12-24）

经 Codex GPT 6.3 Astra 6 轮代码审校与故障注入验证（最终结论 `VERDICT: APPROVED`）：

- **`sandbox.ts` (`engineMounts`)**：自动检测并只读挂载 Codex 同目录辅助二进制 `codex-code-mode-host` 到 `/opt/codex-code-mode-host`（校验普通文件与 `X_OK` 可执行权限，目录或不可执行文件 fail-closed 显式报错），修复新版 Codex `code_mode` 终端工具不可用问题并在生产 `omend.service` 实测通过。
- **`auth-import.ts` + `cli.ts` (`omen auth import`)**：新增一键从宿主机导入沙盒登录态命令（支持 `all` / 单引擎 / 单 OpenCode Provider / `REPO SOURCE` / `--account` / `--from` / `--offline`），内置严格白名单、OpenCode SQLite 历史表与 `env_secret` / 非活跃密钥清洗 + `VACUUM` + 5 列 schema 校验（`id`/`integration_id`/`value`/`active`/`time_updated`）、宿主 `mcp`/`plugin` 剥离、跨容器与 DB-only 轮换陈旧密钥清理、防纯配置擦除既有登录态、同文件系统零分配 `ENOSPC` 安全回滚与精确 `generation` 轮转控制。
- **专项回归**：新增 `tests/auth-import.test.mjs`（7 组专项安全与功能测试 + `inspectProviderEgress` 实测校验，全绿）。

### 3.0.1 原生 macOS（Apple Seatbelt + `launchd`）跨平台兼容（2026-12-24）

经 Codex GPT 6.3 Astra 8 轮独立代码审校与边缘复现验证（最终结论 `VERDICT: APPROVED`，0 遗留问题），在零破坏 Linux 行为（`OMEN_SYSTEM_TEST=1 node --test tests/*.test.mjs` **141/141 PASS**）的前提下完成原生 macOS（Darwin）后端落地：

- **`sandbox-darwin.ts`（新增）+ `sandbox.ts`**：实现 Apple Seatbelt（`/usr/bin/sandbox-exec`）SBPL 内核隔离策略（默认 `(deny file-write*)`、禁止读取 `$HOME` + 显式工作区/单文件 `readLiterals` 白名单、`(deny network*)` + 单端口本地回环白名单）；复用 `planDepMounts` 并对并发共享隔离 Reader 提供基于 APFS CoW（`COPYFILE_FICLONE`）的独立读视图（保证 `rg --files`、Node 包解析与 `GIT_WORK_TREE` 一致性），并通过 `git check-ignore -v --no-index` 精确识别目录级忽略规则写入 `core.excludesFile`；完整翻译验证命令中的 `/work` 路径（支持引号、嵌套 `$(...)`、`&&`/`||`、重定向、`sh -ce`、注释与含空格路径）；Linux `bwrap` 空桩清理严格限定在 `linux` 平台避免遮蔽 Darwin 篡改检测。
- **`egress-proxy.ts`**：新增 `listenTcp` 单端口回环代理模式与按地址族（IPv4 `127.0.0.1` / IPv6 `::1`）分离的 `localTargets` / `localTargetMap` HTTP 注入与 HTTPS 原始 TCP 透传桥接（保留 `[::1]` TLS 证书 SAN 身份并拒绝 `<1024` 特权端口及同族 HTTP/HTTPS 端口冲突）；新增全文件状态机 TOML 扫描器 `extractCodexBaseUrls`（兼容多行字符串、尾注与点分键）。
- **`flock.ts`（新增）+ `work.ts` / `profiles.ts` / `projection-cache.ts` / `resources.ts`**：跨平台 BSD/Linux 文件锁封装（macOS 经 `/usr/bin/python3` 继承 FD `fcntl.flock` 实现截止前检查与有界超时，严格区分 `75` 锁竞争与辅助进程失败，防止非法参数泄漏 FD）；新增 `vm_stat`（含 Apple Silicon 16 KiB 页）可用内存解析；`supervisor.ts` 新增跨平台 `readBootId()`（Darwin 经 `sysctl -n kern.bootsessionuuid`，仅在启用 `cacheVerification` 时读取）。
- **`paths.ts` / `pool.ts` / `daemon.ts` / `host-supervisor.ts` / `host-manager.ts` / `proc-handles.ts` / `gc.ts` / `cli.ts` / `toolchain.ts` / `facts.ts`**：macOS `/var`、`/tmp`、`/etc` 系统前缀规范化与 103 字节 `sun_path` 自适应短 Socket 目录 `resolveSocketDir()`；非阻塞异步 `lsof` 句柄与 Socket 巡检（`stderr` 非空即 fail-closed）；`installDarwin()` LaunchAgent 注册并经 `launchctl print` 实校验；支持 hoisted `@openai/codex-*` 发现与 `projectTools` 单文件字面量授权；`package.json` 精确约束 `node >=22.13.0 <23.0.0 || >=23.4.0`。
- **专项回归**：新增 `tests/darwin.test.mjs`（11 组跨平台单元/集成回归 + macOS 实机 Seatbelt 内核强测），全绿通过。
- **macOS 实机补充加固（`796f563` + Keychain 导入）**：Seatbelt 封锁 `com.apple.SystemConfiguration.configd` 防止 Rust `reqwest` 读取系统代理绕过 `EgressProxy`；`installDarwin()` 自动回退读取 `scutil --proxy` 并在 `launchctl bootout` 后轮询等待卸载完成再 `bootstrap`；`auth-import.ts` 支持 macOS 本地终端自动从 Keychain（`gemini / antigravity-unified`，兼容 JSON / `go-keyring-base64:` / Hex）导入 Agy 凭据至 `0600` 隔离文件，`sandbox-darwin.ts` 对沙箱内 Agy 固定走文件存储（`SSH_CONNECTION`），`registry.ts:discover()` 优先使用一次性只读快照沙箱内的已导入 Agy 凭据发现模型（零污染账号目录）。
