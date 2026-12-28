<div align="center">

# ⚡ Omen

### 让 Codex、OpenCode、Antigravity 互相调用，组建你的跨模型 AI Agent 军团。

**一个 MCP，打通三大 AI 编程工具。谁都可以当指挥官，谁都可以当执行者。**

[![Release](https://img.shields.io/github/v/release/Zephyrion-Yuan/omen?label=Release&color=5865F2)](https://github.com/Zephyrion-Yuan/omen/releases/latest)
![Platform](https://img.shields.io/badge/Linux%20%7C%20macOS-24292f)
![MCP](https://img.shields.io/badge/MCP-Multi--Agent%20Swarm-0e8388)
[![License](https://img.shields.io/badge/License-MIT-27834a)](./LICENSE)

[English](./README.en.md)　·　[快速开始](#quickstart)　·　[谁能调用谁](#compatibility)　·　[五种玩法](#examples)　·　[完整手册](./GUIDE.md)　·　[性能测试](./AUDIT.md)

</div>

---

## 如果你的 AI 编程助手也能摇人呢？

想象一下，你正在使用 Codex 开发一个复杂项目。

你只需要对它说：

> 帮我重构这个项目的任务调度模块。先让 Gemini 通读整个仓库，找出潜在问题，再让两个 Codex 分别负责核心实现和测试，最后请 Claude 独立审查他们的代码。你负责统筹，全部完成后向我汇报。

然后，你就可以去喝杯咖啡了。☕

Omen 在后台启动多个 Agent，让它们并行探索、独立开发、交叉验证，并将结果交回你的主 Agent。

你依然待在自己最喜欢的编程工具里。

**不用打开十几个终端，不用在不同模型之间复制粘贴，不用自己充当 AI 之间的传话筒。**

```mermaid
flowchart TB
    User["你"] <--> Lead["主 Agent · 你正在使用的编程助手"]
    Lead <-->|MCP| Omen["⚡ Omen"]
    Omen --> A["Antigravity · Gemini<br/>通读仓库，定位问题"]
    Omen --> B["Codex × 2<br/>实现与测试并行"]
    Omen --> C["OpenCode · Claude<br/>独立审查代码"]
    A --> Report["汇总发现、代码改动和验证结果"]
    B --> Report
    C --> Report
    Report --> Lead
    style Omen fill:#4f46e5,stroke:#4338ca,color:#fff
```

> Omen 复用你已有的 CLI、模型订阅和 API 配置。上图是一种分工示例，具体可用模型取决于你的账号与供应商。

---

<a id="compatibility"></a>

## 🔥 一个 MCP，三大引擎，任意组合

你喜欢在哪个工具里工作，就让哪个工具担任指挥官。

### 谁可以指挥谁？

**左边是你正在使用的主客户端，顶部是 Omen 在后台启动的执行引擎。**

| 主客户端 ↓ / 执行引擎 → | Codex CLI | OpenCode | Antigravity CLI | Claude Code CLI |
| --- | :---: | :---: | :---: | :---: |
| **Codex CLI** | ✅ | ✅ | ✅ | ❌ |
| **OpenCode** | ✅ | ✅ | ✅ | ❌ |
| **Antigravity CLI** | ✅ | ✅ | ✅ | ❌ |
| **Claude Code** | 🟡 | 🟡 | 🟡 | ❌ |
| **其他支持 MCP stdio 的客户端** | 🟡 | 🟡 | 🟡 | ❌ |

✅ 已实现对应调用路径　·　🟡 可通过标准 MCP 接入，尚未逐项实测　·　❌ 尚无原生执行引擎

**对角线上的 ✅ 也很重要。** Codex 可以摇来更多 Codex，OpenCode 和 Antigravity 同样可以组建自己的并行团队。只装了一种引擎，也能用上 Swarm。

> **想请 Claude 审查代码？** 只要 Antigravity 或 OpenCode 已配置可用的 Claude 模型，就能把任务交给它。右侧一列的 ❌ 表示 Omen 目前还不能直接启动 Claude Code CLI。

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

---

<a id="examples"></a>

## 🎮 你可以拿它干什么？

以下提示词可以直接发给接入 Omen 的主 Agent。

### 01 / 让一群 AI 同时审查你的代码

> 派出 4 个独立 Agent，分别从代码正确性、测试覆盖、并发安全和可维护性审查这个仓库。让它们独立给出结论，最后汇总去重，按严重程度排序。

四个视角，四份独立意见。Omen 内置 `review4` 工作流，一次提交即可并行执行。

### 02 / 派出 10 个 Agent，只新增 2 棵 Git 工作树

> 让两个 Agent 分别实现前端和后端。每人写完后，再各派四个只读 Agent 检查正确性、测试、并发和可维护性。最后检查合并冲突，跑完验证交给我审阅。

多叫几个人帮忙看代码，打开 `git worktree list` 会不会多出一长串工作树？

**在已有提交的 Git 仓库里，只有写任务才需要新建工作树。** 这个例子中，两个写手各用一棵，目录放在 Omen 的状态目录下。其余八个审查员读取各自上游写手的冻结快照，既不能改动写手的文件，也不会额外注册工作树或创建任务分支。

```mermaid
flowchart LR
    A["前端写手 · 工作树 A"] --> B["4 个只读审查员<br/>新增工作树 0"]
    C["后端写手 · 工作树 B"] --> D["4 个只读审查员<br/>新增工作树 0"]
    B --> E["冲突检查与合并验证"]
    D --> E
    E --> F["独立 Git 分支"]
    style F fill:#0f766e,stroke:#115e59,color:#fff
```

执行 `omen integrate <RUN>` 时，Omen 直接验证待合并的文件快照，也不用再登记一棵临时工作树。验证通过后，你可以在 `omen/run-<id>` 分支上审阅成果，原工作目录里的未提交修改照常保留。

**写任务多了怎么办？** 默认最多同时运行 3 个写任务（`maxWriters`），其余排队。这个上限只管并发，已完成的工作树会保留一段时间供你复查。后台每 6 小时检查一次，回收超过保留期（默认 7 天）且通过安全检查的任务工作树和分支。用 [`omen gc --dry-run`](./GUIDE.md#82-自动与手动垃圾回收omen-gc) 可以预览清理范围。

### 03 / 让不同模型互相挑刺

> 让 GPT 和 Gemini 分别独立设计解决方案，再让 Claude 对比两种方案的正确性、复杂度和工程可行性。最后综合各方意见，给出推荐方案。

遇到复杂算法、架构选型、疑难 Bug 时，多一个独立视角，往往比让同一个模型反复思考更有价值。

### 04 / 把整个大型仓库分给几十个 Agent 阅读

> 这个仓库太大了。按模块拆分，派出 20 个只读 Agent 并行分析。每个 Agent 负责一个模块，最后生成完整的架构图、依赖关系和技术债清单。

让适合批量阅读的模型负责收集信息，把昂贵的推理能力留给真正需要决策的地方。

### 05 / 榨干你已经购买的模型额度

> 优先使用我已有订阅里的模型处理任务。简单工作交给便宜快速的模型，复杂问题交给高能力模型。遇到限流时自动寻找其他可用来源。

Omen 支持[逻辑模型池、优先级、额度感知路由](./GUIDE.md#2-模型发现逻辑池与智能路由)、故障切换和费用预算。让你的多个模型订阅真正协同工作。

---

## 🧠 为什么需要 Omen？

启动几个 Agent 并不难。真正麻烦的是，当它们同时开始工作之后。

- **跑到一半，某个模型限流了。** Omen 按策略退避，或从允许的候选池里选择其他来源。
- **几个 Agent 改到了同一个文件。** 各自的改动留在独立工作树里，合入前先检查冲突，再验证合并结果。
- **十几个 Agent 同时汇报，主对话被日志淹没。** 最终答案、过程日志和验证证据分开保存，遇到争议再按需调阅。
- **关掉终端，回头才想起任务还没跑完。** 后台服务继续工作，重新连接后用原来的提交键就能找回进度。

## 🚀 v3.1 新特性：让你的电脑从容应对百路任务

能同时启动 100 个 Agent，和能让 100 个 Agent 高效地完成工作，是两件不同的事。

### 动态内存预算，让 Agent 学会看机器脸色

上午，你的电脑只开着一个终端，有大量空闲内存。

下午，你打开了 IDE、浏览器、Docker，还在编译一个大型项目。

为什么这两种情况下要使用相同的并发配置？

**默认按需分配，所有任务共享 12 GiB 预算上限。** 当前主分支新建配置时，Omen 会给主机预留 4 GiB，再结合可用内存、进程近期峰值和适用的 cgroup 限额决定还能启动多少任务。12 GiB 是调度上限，启动时不会一次占满。

- 🟢 **余量充足**，在预算和模型窗口内并行派工。
- 🟡 **内存吃紧**，减少冷启动，暂停新增写任务。
- 🔴 **内存高压**，暂停新增读写任务，等待资源释放。

已发布的 v3.1.0 安装包默认使用固定预算。升级会保留你显式设置的数值。想在现有配置中使用新默认值，将以下字段合并到 `~/.config/omen/models.jsonc` 的 `admission` 中，再运行 `omen models validate`。

```json
{
  "workerBudgetMiB": "auto",
  "workerMaxMiB": 12288,
  "hostReserveMiB": 4096
}
```

[查看 16 / 32 / 64 GiB 配置示例 →](./GUIDE.md#adaptive-memory)

### 100 个 Agent，不必重复做 100 次准备工作

**同一轮调度里，100 个同仓库只读节点只计算了一次环境签名。** 相同的读视图可以合并构建，Host 事件分批写入数据库，保存检查点时还能复用已验证且未变化的文件内容。

- **读取侧**。Linux 本机分别提交 1、10、50、100 个只读节点，每档均只触发 1 次环境探测和 1 次预热。首轮调度实测写入量依次为 88、100、128、212 KiB。
- **写入侧**。在此前的 100 文件检查点测试中，批处理让 SQLite 提交次数从 200 次降到 14 次。再次命中可信的内容寻址对象（CAS）时，复用路径没有创建临时内容文件。

第一组测试只测提交和首轮调度。Agent 自行阅读源码、写文件和编译产生的 I/O 另计。实际同时运行的任务数取决于硬件、模型窗口和账号配额。

[复现调度基准](./GUIDE.md#io-bench) · [历史百路并发与快照测试](./AUDIT.md)

### 别让大任务永远排在队尾

当小型只读任务持续涌入时，大型编码任务很容易因为始终凑不齐资源而长期等待。

Omen 会为等待已久的写任务逐步腾出资源，同时支持为读取、验证和冷启动预留独立容量。

## 🛡️ 放手让 AI 干活，也要守住边界

Linux 使用 Bubblewrap，macOS 使用 Apple Seatbelt。项目默认只读，写入需要单独授权。后台服务由 systemd 或 launchd 管理，任务状态保存在 SQLite 中。

联网任务可以向获准的模型供应商发送数据。OAuth 引擎可能需要只读凭据投影。不同信任域建议使用独立账号。远程接入时只转发普通 `omend.sock`，切勿转发 `admin.sock`。

[仓库授权](./GUIDE.md#4-仓库授权与自动授权) · [账号隔离](./GUIDE.md#3-认证管理账号隔离与代理配置)

---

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

> 使用 Omen，派出多个独立 Agent，从不同角度审查当前项目，最后向我汇总它们的发现。

打开另一个终端，看看你的 AI 团队正在做什么。

```bash
omen ps --watch
```

<details>
<summary>也想从命令行试跑一单？</summary>

```bash
omen run '{"key":"map-001","repo":"my-project","goal":"找出项目入口和主要测试，引用文件路径。"}'
omen wait '{"key":"map-001"}'
```

单任务可以省略 `role`。名字猜错时，错误会列出当前可用角色。超时后用原 `key` 继续等待，避免重复派工。

</details>

## 🧰 只有五个 MCP 工具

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

## 致谢

Omen 的最初灵感来自 [WncFht/codex-run-mcp](https://github.com/WncFht/codex-run-mcp)。

感谢所有让 AI 编程工具变得更加开放、更加自由的开发者。

---

<div align="center">

**One MCP. Any Agent. Your Swarm.**

[MIT](./LICENSE) © Zephyrion-Yuan

</div>
