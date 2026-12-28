# ⚡ Omen

**让 Codex、OpenCode、Antigravity 互相调用，组建你的跨模型 AI Agent 团队。**

[English](./README.en.md) · [快速开始](#quickstart) · [谁能调用谁](#compatibility) · [完整手册](./GUIDE.md) · [下载 v3.1.0](https://github.com/Zephyrion-Yuan/omen/releases/tag/v3.1.0) · [MIT](./LICENSE)

## 如果你的 AI 编程助手也能摇人呢？

你正在用 Codex 重构任务队列。改到一半，发现取消任务偶尔会让队列卡住。你想找人查原因、补测试，还想有人独立审查最后的改动。

接入 Omen 后，你可以直接在当前对话里说：

> 用 Omen 让 Antigravity 先查清任务从入队到取消的完整路径。接着派两个 Codex，一个修复问题，一个补回归测试。最后让 OpenCode 独立审查合并后的改动。你负责统筹，告诉我怎么复现、改了什么、哪些测试过了。

你不用再开四个终端，来回复制代码和审查意见。主 Agent 通过 **一个 MCP** 派工，Omen 在后台启动各个执行引擎、隔离工作区、保存结果。你还可以留在原来的对话里追问：

> 审查的人提到的那条竞态，能不能写个测试证明一下？

```mermaid
flowchart TD
    A["你和主 Agent 的对话"] <-->|"派工与汇报"| B["Omen"]
    B --> C["Antigravity · 追踪取消路径"]
    C --> D["Codex A · 修复实现"]
    C --> E["Codex B · 补回归测试"]
    D --> F["检查冲突，验证合并结果"]
    E --> F
    F --> G["OpenCode · 独立审查"]
    G --> B
```

上面是一种分工示例。先在本机配置要用的引擎和模型，再给项目授权。只安装了一种引擎也能用，同一个 Codex 可以同时派出多个独立的 Codex Agent。

<a id="compatibility"></a>

## 🔥 一个 MCP，三大引擎，任意组合

### 谁可以指挥谁？

**左边是你正在聊天的主客户端，顶部是 Omen 在后台启动的执行引擎。** 想知道能不能在 OpenCode 里叫 Codex 帮忙？看第二行第一列。

| 主客户端 ↓ / 执行引擎 → | Codex CLI | OpenCode | Antigravity CLI | Claude Code CLI |
| --- | :---: | :---: | :---: | :---: |
| **Codex CLI** | ✅ | ✅ | ✅ | ❌ |
| **OpenCode** | ✅ | ✅ | ✅ | ❌ |
| **Antigravity CLI** | ✅ | ✅ | ✅ | ❌ |
| **Claude Code** | 🟡 | 🟡 | 🟡 | ❌ |
| **其他支持 MCP stdio 的客户端** | 🟡 | 🟡 | 🟡 | ❌ |

✅ 已实现对应调用路径　·　🟡 可通过标准 MCP 接入，尚未逐项实测　·　❌ 尚无原生执行引擎

**想请 Claude 审查代码？** 如果 Antigravity 或 OpenCode 已配置可用的 Claude 模型，就可以通过该引擎派工。右侧一列的 ❌ 表示 Omen 目前还不能直接启动 Claude Code CLI。用 `omen models table` 查看本机实际可用的模型。

### 各执行引擎支持哪些能力？

| 功能 | Codex CLI | OpenCode | Antigravity CLI | Claude Code CLI |
| --- | :---: | :---: | :---: | :---: |
| 原生无头执行 | ✅ | ✅ | ✅ | ❌ |
| 多 Agent 并行 | ✅ | ✅ | ✅ | ❌ |
| 跨引擎协作 | ✅ | ✅ | ✅ | ❌ |
| 独立会话上下文 | ✅ | ✅ | ✅ | ❌ |
| 动态内存预算 | ✅ | ✅ | ✅ | ❌ |
| 智能路由与故障换源 | ✅ | ✅ | ✅ | ❌ |
| 原生账号导入 | ✅ | ✅ | ✅ | ❌ |
| 内核级沙箱隔离 | ✅ | ✅ | ✅ | ❌ |
| 独立 Git Worktree | ✅ | ✅ | ✅ | ❌ |
| 单进程多会话复用 | ✅ | ✅ | ❌ | ❌ |
| 单个 Host 最大会话数 | 64 | 64 | 1 | — |

一个 Host 是 Omen 管理的一个引擎宿主进程。兼容的 Codex 和 OpenCode 只读会话默认每个 Host 最多 8 路，可调至 64 路。Antigravity 每个会话独占一个 Host，**仍然可以启动多个 Host 并行工作**。写任务也使用独立 Host。

## 🎮 你可以拿它干什么？

下面这些提示词可以直接发给接入 Omen 的主 Agent。

### 01 / 让四个 Agent 同时审查你的代码

> 用 Omen 的 review4 审查这个项目。分别检查正确性、测试覆盖、并发和可维护性。每条发现都要给出文件路径和行号。最后合并重复意见，按严重程度排序。

`review4` 一次派出四个只读任务。想知道某条结论是怎么来的，可以单独调出那个 Agent 的执行记录。

### 02 / 一个人带一支开发团队

> 把导出功能拆成后端接口、前端下载和测试三个任务。先约定接口，再让三个 Agent 在各自的工作区实现。合并前检查冲突，跑完测试，把结果交给我确认。

Git 写手在独立工作树中开发。`omen integrate <RUN>` 检查冲突、验证合并树，再生成 `omen/run-<id>` 分支供你审阅。你可以继续在原目录工作，保留尚未提交的改动。

### 03 / 让不同模型互相挑刺

> 让 GPT 和 Gemini 各自设计一套缓存失效方案，先别给它们看对方的答案。再请 Claude 针对两套方案各找一个反例，最后告诉我哪一套更适合现有代码。

用不同模型独立推演，再把两份结果交给第三方复核。主 Agent 可以只取最终答案，遇到争议再按需读取日志和证据。

### 04 / 把大仓库分给几十个 Agent 阅读

> 按模块拆分仓库，派 20 个只读 Agent 并行分析。每人找出负责模块的入口、依赖和最容易改坏的地方。最后给我一张架构图和一份新人阅读路线。

多个任务可以一次提交。Omen 根据机器余量和模型配额安排启动顺序，主客户端断线后仍可用原提交键续等。

### 05 / 让已有的模型订阅一起干活

> 批量阅读优先用便宜、快速的模型，把复杂推理留给能力更强的模型。某个来源限流时，在允许的候选池里找替代。

配置好角色和模型池后，Omen 会结合优先级、可用额度和历史表现选择来源。遇到可恢复故障时，按策略退避或切换。[模型路由与配置](./GUIDE.md#2-模型发现逻辑池与智能路由)

## 🚀 v3.1 · 百路任务一起提交，电脑还能干别的

上午只开了一个终端，下午又打开 IDE、浏览器和 Docker，旁边还跑着编译。你大概不想每次都手动修改并发数。

### 让 Agent 看机器余量开工

把以下字段合并到 `~/.config/omen/models.jsonc` 已有的 `admission` 对象中，运行 `omen models validate` 检查配置。默认仍是固定的 6144 MiB 预算。

```json
{
  "workerBudgetMiB": "auto",
  "hostReserveMiB": 4096
}
```

开启后，Omen 会参考系统可用内存、主机预留、进程近期峰值和适用的 cgroup 限额。

- 🟢 **余量充足**，在预算和模型窗口内并行派工。
- 🟡 **内存吃紧**，减少冷启动，暂停新增写任务。
- 🔴 **内存高压**，暂停新增读写任务，等待资源释放。

小任务源源不断时，调度器还会为久候的写任务逐步留出空间。你也可以为读取和验证预留容量。[16 / 32 / 64 GiB 配置示例](./GUIDE.md#adaptive-memory)

### 100 个 Agent，不必重复做 100 次准备工作

**同一轮调度里，100 个同仓库只读节点只计算了一次环境签名。** 相同的读视图可以合并构建，Host 事件分批写入数据库，保存检查点时还能复用已验证且未变化的文件内容。

- **读取侧**。Linux 本机分别提交 1、10、50、100 个只读节点，每档均只触发 1 次环境探测和 1 次预热。首轮调度实测写入量依次为 88、100、128、212 KiB。
- **写入侧**。在此前的 100 文件检查点测试中，批处理让 SQLite 提交次数从 200 次降到 14 次。再次命中可信的内容寻址对象（CAS）时，复用路径没有创建临时内容文件。

第一组测试只测提交和首轮调度。Agent 自行阅读源码、写文件和编译产生的 I/O 另计。实际同时运行的任务数取决于硬件、模型窗口和账号配额。

[复现调度基准](./GUIDE.md#io-bench) · [历史百路并发与快照测试](./AUDIT.md)

## 🛡️ 放手让 AI 干活，也要守住边界

Linux 使用 Bubblewrap，macOS 使用 Apple Seatbelt。项目默认只读，写入需要单独授权。后台服务由 systemd 或 launchd 管理，任务状态保存在 SQLite 中。

联网任务可以向获准的模型供应商发送数据。OAuth 引擎可能需要只读凭据投影。不同信任域建议使用独立账号。远程接入时只转发普通 `omend.sock`，切勿转发 `admin.sock`。

[仓库授权](./GUIDE.md#4-仓库授权与自动授权) · [账号隔离](./GUIDE.md#3-认证管理账号隔离与代理配置)

<a id="quickstart"></a>

## ⚡ 5 分钟快速开始

### 1. 安装 Omen

准备好 Node.js 22.13+（22.x）或 23.5+、Git 和至少一种已登录的引擎 CLI。先核对 [Linux / macOS 系统依赖](./GUIDE.md#1-安装与部署)。

下载 [v3.1.0 安装包](https://github.com/Zephyrion-Yuan/omen/releases/download/v3.1.0/omen-mcp-3.1.0.tgz) 和 [校验文件](https://github.com/Zephyrion-Yuan/omen/releases/download/v3.1.0/SHA256SUMS.txt) 到同一目录。

```bash
shasum -a 256 -c SHA256SUMS.txt
npm install -g ./omen-mcp-3.1.0.tgz
omen init
omen doctor
```

### 2. 导入已有账号，查看可用模型

```bash
omen auth import all
omen models table
```

只想导入一个引擎时，可以改用 `omen auth import codex` 等[按引擎导入命令](./GUIDE.md#3-认证管理账号隔离与代理配置)。

### 3. 授权项目

进入要审查的项目目录，允许联网调用模型，保留项目只读权限。

```bash
omen repo my-project "$PWD" --network
```

需要 Agent 修改代码时，再运行 `omen repo my-project --write`。

### 4. 接入你喜欢的 AI 编程工具

运行 `command -v omen-mcp` 获取绝对路径。支持 `mcpServers` 的客户端可以使用下面的配置，其他客户端则按各自的 stdio 配置方式注册同一个可执行文件。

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

### 5. 开始第一次 Swarm

重连 MCP 客户端，回到你的主 Agent，对它说：

> 先用 omen_roster 看看有哪些可用角色和模型，再用 Omen 派出多个只读 Agent，从不同角度审查 my-project，最后向我汇总发现。

想看看谁在干活？打开另一个终端。

```bash
omen ps --watch
```

也可以直接从 CLI 试跑单个任务。

```bash
omen run '{"key":"map-001","repo":"my-project","goal":"找出项目入口和主要测试，引用文件路径。"}'
omen wait '{"key":"map-001"}'
```

单任务可以省略 `role`。名字猜错时，错误会列出当前可用角色。超时后用原 `key` 继续等待，避免重复派工。

## 🧰 五个工具，四种工作流

- `omen_run` 派出单个 Agent 或整支团队。
- `omen_wait` 等待进度，断线后继续查询。
- `omen_read` 读取回答、日志、代码差异和验证证据。
- `omen_control` 控制任务、重试和合入。
- `omen_roster` 查询模型、角色和配置。

单任务用 `single`，四视角审查用 `review4`，一人实现、两人复核用 `implement-audit`，需要先规划再执行时用 `plan`。想自己安排依赖关系，还可以提交自定义任务图。

[工作流与 DAG 示例](./GUIDE.md#5-五大-mcp-工具与工作流实战) · [角色速查](./GUIDE.md#roles) · [多写手合入](./GUIDE.md#6-多写手并行开发自动验证与安全合入)

## 📚 深入了解

[完整手册](./GUIDE.md) · [历史验收记录](./AUDIT.md) · [版本更新](https://github.com/Zephyrion-Yuan/omen/releases)

可选技能包括 [Squad Omen](./squad-omen/SKILL.md)（协作完成一个复杂目标）、[Swarm Omen](./swarm-omen/SKILL.md)（并行处理多个独立目标）和 [Roster Omen](./roster-omen/SKILL.md)（管理角色与模型）。

灵感来自 [WncFht/codex-run-mcp](https://github.com/WncFht/codex-run-mcp)。Omen 以 TypeScript 独立实现，采用 [MIT 许可](./LICENSE)。

**One MCP. Any Agent. Your Swarm.**
