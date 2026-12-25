# Omen

> **把 Codex、OpenCode、Antigravity（Agy）拧成一股绳的无头多引擎 AI Agent 调度器与 MCP Server。**  
> 一句话下单，百路模型并行干活、自动防撞车、自动换源兜底、**Linux（`bwrap`）与 macOS（Apple Seatbelt）双平台内核级防泄密**，全程**零弹窗、免人工点确认**。

[![npm](https://img.shields.io/npm/v/omen-mcp?color=6366f1)](https://www.npmjs.com/package/omen-mcp)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)
[![Node](https://img.shields.io/badge/node-22.13%2B%20%7C%2023.5%2B%20%7C%2024%2B-339933.svg)](./package.json)
[![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20macOS%20Native-0ea5e9.svg)](#平台支持矩阵)
[![Sandbox](https://img.shields.io/badge/sandbox-bwrap%20%7C%20Apple%20Seatbelt-f59e0b.svg)](#内核级无感沙箱与安全边界)
[![Protocol](https://img.shields.io/badge/protocol-MCP%20Stdio-10b981.svg)](#五工具极简-mcp-接口)

---

## 为什么做 Omen？

以前同时驱使多个 AI 模型协作写代码、做交叉审计，就像在工地上**手动开十几个终端窗口当监工**：

| 以前的痛点 | 现在的 Omen |
|---|---|
| 开一堆 TUI 终端窗口，动不动卡住等你手动点 `Allow / Trust` | **纯无头后台执行**，通过原生 MCP 协议直连，**零弹窗、免人工确认** |
| 某家模型额度用光、限流或宕机，整条任务直接中断白跑 | **多源池化路由 + 自动换源**：按优先级、剩余额度与历史延迟择优，故障自动切换同级/上位替代 |
| 多个 Agent 同时改文件互相覆盖，弄脏你未提交的工作区 | **物理隔离写工作区**：Git 写手在独立 linked worktree 干活，绝不触碰你当前工作目录或 `git stash` |
| 为了安全用脆弱的正则拦截命令，导致 `&&`、管道 `\|`、`rg` 全被误杀 | **内核隔离取代正则黑名单**：Linux `bwrap --unshare-all` / macOS Apple Seatbelt 死守读写与网络边界，只读边界内命令自由组合 |
| 返回一大堆过程旁白消耗上下文，甚至权限被拒也“假装完成” | **证据驱动，拒绝假成功**：终稿与过程日志分离；权限拒绝一律标记 `fault: "policy"` 失败 |
| 客户端断线、重连或工作进程被强杀，进度丢失只能重来 | **幂等可接管 + 崩溃自愈**：SQLite WAL + `synchronous=FULL`，按提交 `key` 续等，强杀满载 Host 自动补齐交卷 |

---

## 架构总览（Grant / Facts / Lease / Evidence）

Omen 3.0 采用统一的四层抽象：**Grant（用户授权）**、**Facts（实时环境事实）**、**Lease（内核隔离租约）**、**Evidence（可核验证据与安全合入）**。所有本机配置（模型池、仓库授权、账号凭据、代理）完全独立存放在 `~/.config/omen/` 与 `~/.local/state/omen/`，代码仓本身**零本机硬编码绑定**。

```mermaid
flowchart LR
    Client["主 Agent / MCP 客户端\n(Agy · Codex · Claude · OpenCode)"]
    MCP["omen-mcp (Stdio)\n5 个极简工具 + 600s 心跳"]
    Daemon["omend 守护进程\nSQLite WAL · 智能路由 · 内存准入 · 自动 GC"]
    HM["HostManager\n事件驱动复用池 (maxMux)"]
    Proxy["EgressProxy (宿主机)\nProvider 白名单 + API Key 代理侧注入"]
    Box["内核沙箱\nLinux bwrap --unshare-all · macOS Apple Seatbelt"]
    Engines["原生引擎\nCodex · OpenCode · Agy"]
    WT["隔离写工作区\nGit Worktree / Copy + CAS 冻结快照"]
    Int["omen integrate\ngit merge-tree 检冲突 + 合并树全量验证\n→ omen/run-<id>"]

    Client <--> MCP
    MCP <-->|Unix Socket / SSH OMEN_SOCKET| Daemon
    Daemon --> HM
    HM --> Box
    Box <-->|Unix Socket / 单端口 Loopback| Proxy
    Box --> Engines
    Engines -->|access: rw| WT
    WT --> Int
```

---

## 核心特性

### 1. 统一多引擎路由与无感自动换源
- 一个守护进程同时纳管 **Codex**、**OpenCode**（支持任意官方与自定义/本地回环 Provider）、**Antigravity（`agy`）** 三大引擎。
- **双模式点单**：
  - 传 **角色 / 逻辑模型池**（如 `strict_auditor`、`core_coder`、`flash`、`neon`、`astra`、`opus`）：按 `priority` → 新鲜剩余额度 → 10% 成功率分桶 → 历史响应延迟（EWMA）严格可传递择优，遇限流/超额/故障自动溢出同池或按链升级替代。
  - 传 **精确源 ID**（如 `codex/gpt-6.3-astra`、`my-provider/deepseek-v4.1-flash`）：强锁定指定供应商，绝不偷偷漂移。

### 2. 五工具极简 MCP 接口与内置工作流
只需 5 个 MCP 工具（定义见 [tools.ts](./packages/omen-core/src/tools.ts)）即可覆盖从派单、并行编排到验收合入的全流程：

| 工具 | 职责 |
|---|---|
| `omen_run` | 下发单任务、内置工作流（`single` / `plan` / `review4` / `implement-audit`）或自定义多节点 **DAG**，支持 `resume` 冷续接 |
| `omen_wait` | 等待并追踪运行进度（携带 MCP `progressToken` 时支持最长 600s 等待 + 每 20s 进度心跳），支持按原始 `key` 断线续等 |
| `omen_read` | 按需分页拉取证据：`answer`（终稿）、`transcript`（完整过程）、`diff`、`verify`、`events`、`operations`、`stderr`、`result` |
| `omen_control` | 精确控制运行生命周期：`pause`、`resume`、`cancel`、`retry`、`adopt`、`accept`、`integrate` |
| `omen_roster` | 查询仓库授权与实时环境事实（`check`）、查看模型路由表、在当前会话内临时收窄角色链 |

### 3. 内核级无感沙箱与安全边界
- **双平台内核断网与读写隔离**：
  - **Linux**：全员运行在 `bwrap --unshare-all`（含 `--unshare-net`）+ `--clearenv` 命名空间，彻底废除 `--share-net`；
  - **macOS**：全员运行在原生 **Apple Seatbelt（`sandbox-exec`）** 内核沙箱内，默认 `(deny file-write*)`、禁止读取宿主机 `$HOME`（仅放行显式工作区/单文件工具白名单）、`(deny network*)` 并仅开放单端口本地回环出口代理（精确区分 IPv4/IPv6 与 TLS 证书身份）。
- **宿主机白名单出口代理（`EgressProxy`）**：联网任务仅通过私有 Unix Socket（Linux）或单端口回环代理（macOS）通信，只放行当前引擎/Provider 官方域名或配置中的 `baseURL`（含显式本地回环端口与 IPv4/IPv6 独立转发），拦截一切非授权外发与内网 SSRF；离线任务与验证沙箱不挂载任何出口通道。
- **OpenCode API Key 代理侧注入**：HTTP / 本地回环型 OpenCode Provider 的真实 API Key 仅保留在宿主机出口代理按请求动态注入 `Authorization` 头，投影进入沙箱的配置文件与数据库仅含占位符 `omen-proxy-injected`。
- **Grant 与 Facts 解耦**：项目目录新长出 `node_modules` 或 `package.json` 不会吊销在途写手；`intent()` 在 1 ms 内预检验证命令可达性，缺依赖立即快速失败（`VERIFY_UNAVAILABLE`），避免写手白跑数分钟。

### 4. 多写手并行开发与零副作用安全合入
- **不碰你正在改的代码**：Git Writer 通过 `git stash create` 生成确定性单父基线，让写手看得到你未提交的已跟踪修改，却完全不改写你的当前工作区或 `refs/stash`。
- **节点级窄验证 + 合入全量验证**：每个并发写手可配置 `node.verify` 先跑本模块单测；全部完成后执行 `omen_control(op: "integrate")` 或 `omen integrate <RUN> [--merge]`，Omen 使用零副作用的 `git merge-tree --write-tree` 预检冲突并在冻结的合并树里执行一次全量验证，默认推进到安全分支 `omen/run-<id>`（仅显式 `--merge` 且主工作区干净可快进时才合并当前分支）。
- **普通目录与未提交 Git 仓库同样受支持**：自动降级为隔离副本，验证通过后由本机操作者显式执行 `omen apply <TASK>` 核对回写。

### 5. 工业级断电耐操与自动资源回收
- 持久化状态全程运行于 **SQLite WAL + `PRAGMA synchronous=FULL`**，关键状态栅栏带父目录 `fsync`，强杀进程或断电重启后可自动接管游标并零丢失交付。
- 内置 **CAS（内容寻址快照）** 绑定验证摘要与代码内容，确保你审过的内容与最终合入的字节完全一致。
- 后台每 6 小时自动执行 `omen gc`（也支持手动按 TTL 清理），安全回收过期工作树、任务分支、隔离副本、孤儿 CAS 对象与失效 socket，绝不误伤活跃或 `reconcile` 任务。

---

## 实测性能成绩单

以下全部为真实 Linux 环境（Node.js 22.23、SQLite 3.53、Git 2.43、bubblewrap 0.9、systemd 255）下的实测验收数据，完整记录与复现命令见 [AUDIT.md](./AUDIT.md)：

### 调度延迟与百路原生并发（全量 `--unshare-net` + 宿主机 `EgressProxy` + 异步归档）

| 实测场景 | 2.8.0 基线 | **3.0.x 实测** | 提升 |
|---|---:|---:|---|
| 热 Host 复用调度（MCP 端到端 p50） | 146.93 ms | **65.17 ms** | **-56%（2.25×）** |
| 冷启动沙箱调度（MCP 端到端 p50） | 442.66 ms | **292.54 ms** | **-34%（1.51×）** |
| **Codex 100 路重启接管**（7 Host 复用，峰值 1.10 GiB） | 8278 ms | **4231 ms** | **-49%** |
| **Codex 100 路满载强杀自愈**（100/100 全部正确交卷） | 9494 ms | **4771 ms** | **-50%** |
| **OpenCode 100 路重启接管**（7 Host 复用） | 8112 ms | **5485 ms** | **-32%** |
| **OpenCode 100 路满载强杀自愈**（100/100 全部正确交卷） | 9726 ms | **6749 ms** | **-31%** |

### 存储、索引与事件循环优化（3.0.1 vs 3.0.0）

| 实测场景 | 3.0.0 | **3.0.1 实测** | 提升 |
|---|---:|---:|---|
| 100 改动文件 `checkpoint()`（新建 CAS 对象） | 2426.0 ms（200 次提交） | **1009 ms**（14 次提交） | **-58%（2.4×，刷盘 -93%）** |
| 100 改动文件 `checkpoint()`（已信任 CAS 复用） | 2426.0 ms | **261.9 ms**（0 临时文件 / 0 `fsync`） | **-89%（9.3×）** |
| 5 万条历史死 Host 下 `live_hosts` 查询 p50 | 2.163 ms（全表扫描） | **0.0045 ms**（走局部索引） | **~480×～705×** |
| Git 工作区巡检事件循环阻塞 | 67～90 ms（串行） | **< 2 ms**（6 路异步并行） | **消除调度抖动** |
| 自动化回归与压力验收 | `tests/*.test.mjs` **141/141 PASS** · `npm run stress` **6400/6400 PASS** · `npm run test:hosts` **6/6 PASS** | — | 零租约/预算/句柄泄漏 |

---

## 平台支持矩阵

| 运行环境 | 支持能力 | 说明 |
|---|---|---|
| **Linux 主机（systemd + cgroup v2）** | **完整原生支持（推荐）** | 完整 `bwrap --unshare-all` 隔离、硬件级 `MemoryMax` / `MemorySwapMax=0` 监管、`omend.service` 守护进程、本地 MCP & CLI |
| **macOS 主机（Apple Silicon / Intel）** | **完整原生支持** | 原生 **Apple Seatbelt（`sandbox-exec`）** 内核读写/网络单端口隔离、`launchd` LaunchAgent（`io.omen.omend`）、`vm_stat` 内存准入、`lsof` 异步 GC 句柄守护、APFS CoW 隔离读视图与多写手并行合入 |
| **Linux 容器（无 systemd）** | **原生执行支持** | 使用 `OMEN_SUPERVISION=process omend` 启动进程组监管模式（容器需允许 `bwrap` 创建命名空间） |
| **任意远程客户端（SSH 转发）** | **远程 MCP & CLI 客户端** | 可选通过 SSH 将远端 Linux/macOS 执行机的普通 `omend.sock` 转发到本地并设置 `OMEN_SOCKET`，把重活留在算力机 |

---

## 5 分钟快速上手（Linux & macOS）

### 1. 环境准备
- **Node.js**：`22.13+`（22.x）或 `23.5+` / `24.x` / `25.x` / `26.x`（均内置无须 flag 的 `node:sqlite`）
- **Linux 系统依赖**：`bubblewrap`（`bwrap`）、`flock`、`git`、`diff`、`systemd`（或容器进程组模式）
- **macOS 系统依赖**：系统自带 `sandbox-exec`、`python3`（`/usr/bin/python3`，用于 BSD `flock`）、`lsof`、`vm_stat`、`git`、`launchctl`（零额外 root/内核扩展依赖）
- **至少一个底层引擎 CLI**：`codex`、`opencode` 或 `agy`

### 2. 安装并初始化服务

**方式 A（推荐）：通过 npm 全局安装**

```bash
npm install -g omen-mcp

# 自动发现本机可用模型并安装/启动后台守护进程
# Linux 自动注册 systemd 用户服务 omend.service；macOS 自动注册 ~/Library/LaunchAgents/io.omen.omend.plist
omen init
omen doctor
```

**方式 B：从源码构建安装（或从 GitHub Releases 下载 `.tgz` 包后安装）**

```bash
git clone https://github.com/Zephyrion-Yuan/omen.git
cd omen
npm ci --ignore-scripts
npm run build

# 将可执行入口链接到 ~/.local/bin（确保已在 PATH 中）
mkdir -p ~/.local/bin
ln -sf "$PWD/dist/cli.js" ~/.local/bin/omen
ln -sf "$PWD/dist/daemon.js" ~/.local/bin/omend
ln -sf "$PWD/dist/mcp.js" ~/.local/bin/omen-mcp

omen init
omen doctor
```

### 3. 检查模型池与配置沙盒登录态

```bash
# 查看已发现的模型源、逻辑池与启停状态（或运行 `omen models` 进入交互式编辑器）
omen models table

# 方式 A（推荐）：一键从宿主机已登录的 CLI 安全导入到 Omen 隔离目录
# 自动按白名单导入，自动清洗 OpenCode 会话历史/env_secret/宿主 MCP，绝不带入聊天记录
omen auth import all

# 或按引擎 / 单个 OpenCode Provider 精准导入
omen auth import codex
omen auth import opencode <provider-name>
omen auth import agy

# 方式 B：在独立无项目挂载的 bwrap 沙箱内全新交互式登录
omen auth login codex
omen auth login opencode <provider-name>
omen auth login agy

# 核验所有引擎的沙盒登录态
omen auth status
```

### 4. 授权你的项目目录

```bash
# 方式 A：对单个仓库授权（默认 sources: "*"，所有已启用模型源立即可用）
omen repo my-app /path/to/my-app --network --write

# 方式 B：对工作空间根目录启用自动授权（其下所有项目开箱即用）
omen auto "$HOME/repos" --network --write
```

### 5. 接入 MCP 客户端

将以下配置添加到你的 AI CLI（Antigravity / Codex / Claude Code / OpenCode）的 MCP 配置中（路径替换为本机绝对路径）：

```json
{
  "mcpServers": {
    "omen": {
      "command": "/absolute/path/to/omen-mcp",
      "args": []
    }
  }
}
```

> **远程算力机模式（可选）**：如果希望把多路任务卸载到远端 Linux 算力机，只需通过 SSH 转发远端普通 `omend.sock` 并给 `omen-mcp` 注入 `OMEN_SOCKET` 环境变量即可。详见 [GUIDE.md](./GUIDE.md#14-远程-ssh-接入模式可选)。

### 6. 试跑第一单与实时查看后台 Agent

```bash
# CLI 直调或让已接入 MCP 的主 Agent 调用 omen_run
omen run '{"key":"hello-001","repo":"/path/to/my-app","role":"scout","goal":"概览仓库结构与测试覆盖情况","waitMs":30000}'

# 随时查看后台跑着哪些 Agent、分别被哪个目录的哪个会话调用
omen ps            # 当前活跃 Agent + 调用方会话/目录分组 + 宿主容器概览
omen ps -a -w      # 含历史运行、完整路径与目标摘要
omen ps --watch    # 实时刷新面板
```

### 7. 无缝升级（配置、凭据与历史数据库平滑保留）

用户配置（`${XDG_CONFIG_HOME:-~/.config}/omen/models.jsonc`）与运行状态/数据库/沙箱凭据（`${XDG_STATE_HOME:-~/.local/state}/omen/`）与程序目录解耦。日常升级步骤如下：

```bash
# 1. 确认当前无在途任务（active: 0），校验 Omen 数据库后用 SQLite VACUUM INTO 生成含全部 WAL 事务的一致性备份
omen ps
STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/omen"
BAK="$STATE_DIR/omen.db.bak.$(date +%Y%m%d-%H%M%S)"
node -e '
  const fs = require("node:fs");
  const { DatabaseSync } = require("node:sqlite");
  const [src, dst] = process.argv.slice(1);
  if (!fs.existsSync(src)) throw new Error("Database not found: " + src);
  const db = new DatabaseSync(src);
  db.exec("PRAGMA busy_timeout=5000");
  const uv = db.prepare("PRAGMA user_version").get().user_version;
  const tables = db.prepare("SELECT count(*) AS n FROM sqlite_master WHERE type=\x27table\x27 AND name IN (\x27runs\x27,\x27tasks\x27,\x27events\x27,\x27attempts\x27)").get().n;
  if (!uv || uv <= 0 || tables !== 4) throw new Error(`Not a valid Omen DB (user_version=${uv}, tables=${tables})`);
  db.exec("VACUUM INTO \x27" + dst.replaceAll("\x27", "\x27\x27") + "\x27");
  db.close();
' "$STATE_DIR/omen.db" "$BAK" && test -s "$BAK" && echo "Backup OK: $BAK"
```

确认上方输出 `Backup OK` 后，再更新全局包：
```bash
npm install -g omen-mcp@latest
```

按操作系统刷新守护进程并重启：
- **Linux（systemd）**（`--preserve-proxy` 保留既有 `proxy.env` 不被覆盖）：
  ```bash
  omen init --offline --preserve-proxy && systemctl --user restart omend.service
  ```
- **macOS（launchd）**（`omen init --offline` 内部已自动 `bootout` + 等待退出 + `bootstrap` 重载）：
  ```bash
  omen init --offline
  ```

最后校验版本与连通性：
```bash
omen doctor   # 核对输出的 version 与 daemonVersion 一致，且 service 为 "connected"
```

> 若现有机器此前是从源码软链安装（如 `~/.local/lib/omen*` + `~/.local/bin/omen*`），完整迁移步骤（含 `~/.local` prefix 避坑、技能软链更新、WAL 备份与跨 Schema 回滚）详见 [GUIDE.md](./GUIDE.md#16-无缝升级与现有机器迁移)。

---

## 文档与配套技能导航

| 文档 / 目录 | 说明 |
|---|---|
| [GUIDE.md](./GUIDE.md) | **完整使用与运维手册**：安装部署、macOS 远程接入、模型路由、账号隔离、五大工具与 DAG 实战、多写手合入、内存准入与预算调优、故障排查 |
| [AUDIT.md](./AUDIT.md) | **架构改造与性能验收记录**：3.0.0 / 3.0.1 全量设计决策、百路实测与压测数据、模块变更清单一览 |
| [squad-omen/SKILL.md](./squad-omen/SKILL.md) | 单工程目标的并行编排与独立审校技能说明（由 `npm run sync:skills` 从工具 schema 自动同步） |
| [swarm-omen/SKILL.md](./swarm-omen/SKILL.md) | 多独立顶层目标的并行派发技能说明 |
| [roster-omen/SKILL.md](./roster-omen/SKILL.md) | 模型源、逻辑池优先级与会话路由管理技能说明 |
| [pinitial/SKILL.md](./pinitial/SKILL.md) | 仓库 Day-0 治理初始化技能说明 |

---

## 安全边界与明确接受的残余风险

Omen 致力于最小权限与默认安全（Fail-Closed），同时坦诚说明架构权衡边界：

- **同 Provider 域外发权衡**：联网沙箱在 `--unshare-net` + Provider 域名白名单出口代理下，恶意代码理论上仍可通过已授权的同一 Provider 域名向外部发送数据（这是允许边界内本地命令自由组合的必要权衡）；离线任务与验证沙箱不挂载任何出口 socket 与凭据。
- **凭据投影边界**：HTTP / 本地回环 API-Key 型 OpenCode Provider 的真实密钥仅保存在宿主机代理侧、沙箱内不可见；OAuth 型 CLI（Codex / Agy）目前仍需将只读 OAuth 投影挂载到 `/home/omen`。对高敏或互不信任的仓库，请使用 `--isolated` 独立账号隔离。
- **单用户信任域**：`omend.sock` 与 `admin.sock` 均为 `0600`（父目录 `0700`），同 UID 进程可访问管理 socket；远程跨机转发时**严禁转发 `admin.sock`**，仅转发普通 `omend.sock`。
- **Agy 独占复用约束**：Agy `--no-server --input-format stream-json` 绑定单一会话上下文，默认保持 `maxMux: 1` 独占沙箱以防跨任务上下文串话。

---

## 致谢与灵感来源（Acknowledgments）

Omen 最初的构想受到 [**WncFht/codex-run-mcp**](https://github.com/WncFht/codex-run-mcp) 的启发——它展示了通过 MCP 让主规划 Agent 无头调用独立审校/验证模型的极高协作效率。在此基础上，Omen 以 TypeScript 从零独立设计并实现了面向多引擎（Codex / OpenCode / Agy）、百路复用调度、双平台内核沙箱（Linux `bwrap --unshare-all` / macOS Apple Seatbelt + `EgressProxy`）、多写手 Git Worktree 隔离合入与 SQLite WAL 断电持久化的完整本地调度引擎。

## 开源许可（License）

本项目采用 [MIT License](./LICENSE) 开源。
