# Omen · 多模型 Agent 调度器

[English](./README.en.md) · [使用与运维手册](./GUIDE.md) · [下载 v3.1.0](https://github.com/Zephyrion-Yuan/omen/releases/tag/v3.1.0) · [历史验收记录](./AUDIT.md) · [MIT](./LICENSE)

**用一个 MCP 把任务交给 Codex、OpenCode 和 Antigravity（Agy），让本机根据内存余量安排并发。** Omen 在 Linux 和 macOS 后台运行，负责排队、选模型、隔离写入和保存执行证据。

例如，提交一次 `review4`，四个只读任务分别检查正确性、测试、并发和可维护性。它们可以复用同一轮仓库环境探测。此时如果本机正在编译，调度器会根据内存压力减少新进程启动，等资源释放再继续派工。

## v3.1 的重点

| 当你遇到… | Omen 如何处理 |
| --- | --- |
| 上午空闲，下午开着 IDE、浏览器和编译器，同一套并发数不再合适 | **动态内存预算**结合可用内存、主机预留、适用的 cgroup 限额与进程近期峰值，决定下一项任务能否启动 |
| 几十个任务同时审查同一仓库 | **减少重复 I/O**。同轮共享环境探测，合并相同的读视图构建，分批写入执行事件 |
| 任务很多，进程启动代价高 | **Host 复用**。兼容的 Codex 和 OpenCode 只读会话默认每个 Host 最多 8 路，可调到 64 路 |
| 读任务持续涌入，大型写任务一直排队 | **防饥饿调度**会为久候的写任务留出资源，也可显式预留读任务和验证所需容量 |

### 按机器余量派工

在 `~/.config/omen/models.jsonc` 的 `admission` 对象中合并以下字段，执行 `omen models validate` 检查配置。默认预算为固定的 6144 MiB，升级保留现有选择。

```json
{
  "workerBudgetMiB": "auto",
  "hostReserveMiB": 4096
}
```

**绿灯**按预算放行，**黄灯**暂停新写任务并缩减冷启动并发，**红灯**暂停新读写任务。百路任务可以一起提交，实际同时运行多少路还取决于模型窗口、配额和硬件。[查看 16 / 32 / 64 GiB 配置示例](./GUIDE.md#adaptive-memory)

### 100 个同仓库节点，一轮只探测一次

Linux 本机实测，提交一个只读任务图并执行首轮调度扫描。每档使用一个独立 Node.js 进程。

| 只读节点 | 环境签名计算 | 环境预热 | 进程读 / 写（KiB） | 采样 RSS（MiB） |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 1 | 0 / 88 | 96 |
| 10 | 1 | 1 | 0 / 100 | 97 |
| 50 | 1 | 1 | 0 / 128 | 96 |
| 100 | 1 | 1 | 0 / 212 | 97 |

`/proc/self/io` 记录的存储读取为 0，页缓存命中仍会发生文件访问。该实验没有启动模型，Agent 自行读代码、写文件和编译的 I/O 另计。[复现方法与限制](./GUIDE.md#io-bench) · [历史百路引擎验收](./AUDIT.md)

**写入侧也会去重。** 保存检查点时，已验证且未变化的内容寻址对象（CAS）可直接复用。此前 [3.0.1 的 100 文件实测](./AUDIT.md)中，首次保存的 SQLite 提交从 200 次降至 14 次。再次命中可信对象时，内容复用路径创建了 0 个临时文件。

## 跑通第一次审查

需要 Node.js 22.13+（22.x）或 23.5+、Git 和至少一种已登录的引擎 CLI。Linux 使用 bubblewrap 和 systemd，macOS 使用 Seatbelt 与 launchd。[依赖与容器部署](./GUIDE.md#1-安装与部署)

下载 [Release 安装包](https://github.com/Zephyrion-Yuan/omen/releases/download/v3.1.0/omen-mcp-3.1.0.tgz) 和 [校验文件](https://github.com/Zephyrion-Yuan/omen/releases/download/v3.1.0/SHA256SUMS.txt) 到同一目录，执行以下命令。

```bash
shasum -a 256 -c SHA256SUMS.txt
npm install -g ./omen-mcp-3.1.0.tgz
omen init
omen auth import codex       # 按实际引擎选择，也可使用 agy 或 opencode
omen models table
omen doctor
```

进入要审查的项目目录。下面的授权允许联网调用模型，保留项目只读权限。

```bash
omen repo my-app "$PWD" --network
omen run '{"key":"map-001","repo":"my-app","goal":"找出项目入口和主要测试，引用文件路径。"}'
omen ps
omen wait '{"key":"map-001"}'
```

单任务可以省略 `role`。查看本机角色可用 `omen roster '{"op":"list"}'`。猜错时，错误会直接列出当前可选项。超时后用原 `key` 继续等待。

### 接入 MCP 客户端

用 `command -v omen-mcp` 找到绝对路径。支持 `mcpServers` 的客户端可使用以下配置，其他客户端见 [接入说明](./GUIDE.md#15-mcp-客户端接入与技能安装)。

```json
{"mcpServers":{"omen":{"command":"/absolute/path/to/omen-mcp","args":[]}}}
```

现在可以让主 Agent 调用 `omen_run`，例如在已配置相应角色模型池的仓库里做四视角审查。

```json
{"key":"review-001","repo":"my-app","workflow":"review4","goal":"检查队列取消逻辑，给出路径、行号和复现步骤。"}
```

## 从审查到并行开发

```mermaid
flowchart LR
  A["MCP 客户端 / CLI"] --> B["omend · 预算和路由"]
  B --> C["只读审查"]
  B --> D["隔离写入 A"]
  B --> E["隔离写入 B"]
  D --> F["冲突检查与合并验证"]
  E --> F
  F --> G["独立 Git 分支"]
  C --> H["执行证据"]
  F --> H
```

- **选模型**。按角色、能力和来源优先级路由，结合额度与历史表现选择候选源。可恢复故障按策略退避或切换来源。
- **分工**。`plan` 生成有依赖的任务图，`implement-audit` 让两个只读节点检查一个写手的成果。自定义图可以安排多个独立写手。
- **验收**。显式授权写入后，Git 写手在独立工作树完成任务。`omen integrate <RUN>` 检查冲突、验证合并树，并生成 `omen/run-<id>` 分支供审阅。
- **续接**。SQLite WAL 持久化任务状态。用 `omen_wait` 续等、`omen_read` 取证、`omen_control` 控制任务、`omen_roster` 查询角色和模型。遇到 `reconcile` 先核对已有副作用。

## 安全边界与更多资料

联网任务可向获准的供应商发送数据。OAuth 引擎可能需要只读凭据投影。不同信任域建议使用隔离账号。远程接入仅转发普通 `omend.sock`，同一用户的进程可以访问管理接口，切勿转发 `admin.sock`。

[安装、升级和回滚](./GUIDE.md#1-安装与部署) · [仓库授权](./GUIDE.md#4-仓库授权与自动授权) · [角色速查](./GUIDE.md#roles) · [完整手册](./GUIDE.md) · [源码](https://github.com/Zephyrion-Yuan/omen)

灵感来自 [WncFht/codex-run-mcp](https://github.com/WncFht/codex-run-mcp)。Omen 以 TypeScript 独立实现，采用 [MIT 许可](./LICENSE)。
